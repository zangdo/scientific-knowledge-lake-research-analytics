"""Per-run metrics from the Spark monitoring REST API.

Each benchmark run executes under its own Spark job group; afterwards we read
    /applications/<app>/jobs                    -> jobs of that group -> stage ids
    /applications/<app>/stages/<id>             -> all attempts (retries) with aggregated task metrics
    /applications/<app>/stages/<id>/<a>/taskSummary  -> per-task max peak execution memory
    /applications/<app>/stages/<id>/<a>/taskList     -> task durations of the bottleneck stage (skew)
    /applications/<app>/sql                     -> final (AQE) physical plan + SQL node metrics
from the live driver UI (default) or a Spark History Server (same API, `--history-url`).
Pure-Python (urllib), so it also runs outside Spark for post-processing.
"""

from __future__ import annotations

import json
import math
import re
import time
import urllib.parse
import urllib.request

JOIN_NODES = ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin", "BroadcastNestedLoopJoin",
              "CartesianProduct")
STRAGGLER_FACTOR = 2.0   # a task is a straggler if duration > 2 x median of its stage ...
STRAGGLER_MIN_MS = 1000  # ... and at least 1 s longer than the median


# ------------------------------------------------------------------------------------ statistics
def quantile(sorted_values: list[float], q: float) -> float:
    """Nearest-rank quantile on an already sorted list (q in [0, 1])."""
    if not sorted_values:
        return math.nan
    idx = min(len(sorted_values) - 1, max(0, math.ceil(q * len(sorted_values)) - 1))
    return sorted_values[idx]


def task_skew_summary(durations_ms: list[float]) -> dict:
    d = sorted(durations_ms)
    if not d:
        return {"task_count": 0}
    p50 = quantile(d, 0.5)
    stragglers = sum(1 for x in d if x > STRAGGLER_FACTOR * p50 and x - p50 >= STRAGGLER_MIN_MS)
    return {
        "task_count": len(d),
        "task_min_ms": d[0],
        "task_p50_ms": p50,
        "task_p95_ms": quantile(d, 0.95),
        "task_max_ms": d[-1],
        "stragglers": stragglers,
        "skew_ratio": round(d[-1] / p50, 3) if p50 > 0 else None,
    }


def plan_tree(plan: str) -> str:
    """Operator tree of a formatted plan; for AQE plans only the '== Final Plan ==' part."""
    tree = (plan or "").split("\n\n")[0]
    if "== Final Plan ==" in tree:
        tree = tree.split("== Final Plan ==", 1)[1].split("== Initial Plan ==", 1)[0]
    return tree


def plan_features(plan: str) -> dict:
    """Join operators, shuffle exchanges and AQE skew splits in a (formatted) physical plan."""
    tree = plan_tree(plan)
    joins = {name: len(re.findall(rf"\b{name}\b", tree)) for name in JOIN_NODES}
    return {
        "joins": ",".join(f"{k}:{v}" for k, v in sorted(joins.items()) if v),
        "exchanges": len(re.findall(r"\bExchange\b", tree)),          # shuffles (not broadcasts)
        "broadcast_exchanges": len(re.findall(r"\bBroadcastExchange\b", tree)),
        "skew_splits": len(re.findall(r"skew=true|isSkewJoin=true", tree)),
    }


_SIZE_UNITS = {"B": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "TiB": 1024 ** 4,
               "KB": 1e3, "MB": 1e6, "GB": 1e9, "TB": 1e12}


def parse_metric_value(text: str) -> float | None:
    """'1,234' -> 1234; '12.5 MiB' -> bytes; 'total (min, med, max ...)\n10 (1, 2, 3)' -> 10."""
    if text is None:
        return None
    s = str(text).strip().split("\n")[-1].split("(")[0].strip().replace(",", "")
    m = re.match(r"^(-?[\d.]+)\s*([KMGT]i?B|B)?", s)
    if not m:
        return None
    v = float(m.group(1))
    return v * _SIZE_UNITS.get(m.group(2) or "B", 1) if m.group(2) else v


def scan_metrics(sql_nodes: list[dict]) -> dict:
    """Sum Iceberg BatchScan custom metrics (files / bytes scanned, files skipped) of one query."""
    out = {"files_scanned": 0, "files_skipped": 0, "bytes_scanned": 0, "scans": []}
    for node in sql_nodes or []:
        name = node.get("nodeName", "")
        if not (name.startswith("BatchScan") or name.startswith("Scan")):
            continue
        metrics = {m["name"]: m.get("value") for m in node.get("metrics", [])}
        out["scans"].append({"node": name, "metrics": metrics})
        low = {k.lower(): (parse_metric_value(v) or 0) for k, v in metrics.items()}
        # Iceberg: "number of result data files", "number of skipped data files",
        # "total data file size (bytes)"; Spark V1 file scans: "number of files read", "size of files read"
        out["files_scanned"] += int(sum(v for k, v in low.items()
                                        if "result data files" in k or k == "number of files read"))
        out["files_skipped"] += int(sum(v for k, v in low.items() if "skipped data files" in k))
        size_keys = [k for k in low if "total data file size" in k] or \
                    [k for k in low if "total file size" in k or k == "size of files read"]
        out["bytes_scanned"] += int(sum(low[k] for k in size_keys))
    return out


# ------------------------------------------------------------------------------------ REST client
class SparkRest:
    def __init__(self, base_url: str, app_id: str, timeout: float = 60):
        self.base = base_url.rstrip("/") + "/api/v1/applications/" + urllib.parse.quote(app_id)
        self.timeout = timeout

    def get(self, path: str, **params):
        url = self.base + path + (("?" + urllib.parse.urlencode(params)) if params else "")
        with urllib.request.urlopen(url, timeout=self.timeout) as r:
            return json.loads(r.read().decode("utf-8"))

    def jobs(self, group: str) -> list[dict]:
        return [j for j in self.get("/jobs") if j.get("jobGroup") == group]

    def wait_until_settled(self, group: str, timeout: float = 30) -> list[dict]:
        """The listener bus is asynchronous: wait until every job of the group has finished."""
        deadline = time.time() + timeout
        jobs = []
        while time.time() < deadline:
            jobs = self.jobs(group)
            if jobs and all(j.get("status") in ("SUCCEEDED", "FAILED") for j in jobs):
                time.sleep(0.5)
                return self.jobs(group)
            time.sleep(0.5)
        return jobs

    def stage_attempts(self, stage_id: int) -> list[dict]:
        try:
            data = self.get(f"/stages/{stage_id}", details="false")
        except Exception:
            return []
        return data if isinstance(data, list) else [data]

    def task_durations(self, stage_id: int, attempt: int) -> list[float]:
        tasks = self.get(f"/stages/{stage_id}/{attempt}/taskList", offset=0, length=1_000_000)
        return [t["duration"] for t in tasks if t.get("status") == "SUCCESS" and t.get("duration") is not None]

    def max_peak_memory(self, stage_id: int, attempt: int) -> float:
        try:
            s = self.get(f"/stages/{stage_id}/{attempt}/taskSummary", quantiles="1.0")
            return float((s.get("peakExecutionMemory") or [0])[-1])
        except Exception:
            return 0.0

    def sql_executions(self) -> list[dict]:
        return self.get("/sql", details="true", planDescription="true", offset=0, length=100_000)

    def executors(self) -> list[dict]:
        return [e for e in self.get("/executors") if e.get("id") != "driver"]


_STAGE_SUMS = {
    "executor_run_ms": "executorRunTime", "executor_cpu_ns": "executorCpuTime", "gc_ms": "jvmGcTime",
    "input_bytes": "inputBytes", "input_records": "inputRecords",
    "output_bytes": "outputBytes", "output_records": "outputRecords",
    "shuffle_read_bytes": "shuffleReadBytes", "shuffle_read_records": "shuffleReadRecords",
    "shuffle_write_bytes": "shuffleWriteBytes", "shuffle_write_records": "shuffleWriteRecords",
    "memory_spill_bytes": "memoryBytesSpilled", "disk_spill_bytes": "diskBytesSpilled",
    "tasks": "numTasks", "failed_tasks": "numFailedTasks",
}


def collect_run(rest: SparkRest, group: str) -> dict:
    jobs = rest.wait_until_settled(group)
    job_ids = {j["jobId"] for j in jobs}
    stage_ids = sorted({s for j in jobs for s in j.get("stageIds", [])})
    totals = {k: 0 for k in _STAGE_SUMS}
    stages_run, retries, peak_mem = 0, 0, 0.0
    bottleneck = None
    for sid in stage_ids:
        attempts = [a for a in rest.stage_attempts(sid) if a.get("status") not in ("SKIPPED", "PENDING")]
        if not attempts:
            continue
        stages_run += 1
        retries += max(0, len(attempts) - 1)
        for a in attempts:
            for k, src in _STAGE_SUMS.items():
                totals[k] += a.get(src) or 0
            peak_mem = max(peak_mem, rest.max_peak_memory(sid, a["attemptId"]))
            if a.get("status") == "COMPLETE" and (
                    bottleneck is None or (a.get("executorRunTime") or 0) > bottleneck[2]):
                bottleneck = (sid, a["attemptId"], a.get("executorRunTime") or 0)

    out = {
        "jobs": len(jobs), "failed_jobs": sum(1 for j in jobs if j.get("status") == "FAILED"),
        "stages": stages_run, "stage_retries": retries,
        "tasks": totals["tasks"], "failed_tasks": totals["failed_tasks"],
        "executor_run_s": round(totals["executor_run_ms"] / 1e3, 3),
        "executor_cpu_s": round(totals["executor_cpu_ns"] / 1e9, 3),
        "gc_s": round(totals["gc_ms"] / 1e3, 3),
        "peak_exec_mem_max": int(peak_mem),
    }
    out.update({k: int(totals[k]) for k in ("input_bytes", "input_records", "output_bytes", "output_records",
                                             "shuffle_read_bytes", "shuffle_read_records", "shuffle_write_bytes",
                                             "shuffle_write_records", "memory_spill_bytes", "disk_spill_bytes")})
    if bottleneck:
        out["bottleneck_stage"] = bottleneck[0]
        out.update(task_skew_summary(rest.task_durations(bottleneck[0], bottleneck[1])))

    # SQL execution(s) of this run: the one with the most jobs carries the main plan
    execs = []
    for e in rest.sql_executions():
        ids = set(e.get("successJobIds", [])) | set(e.get("failedJobIds", [])) | set(e.get("runningJobIds", []))
        if ids & job_ids:
            execs.append((len(ids & job_ids), e.get("duration", 0), e))
    if execs:
        execs.sort(key=lambda x: (x[0], x[1]))
        main = execs[-1][2]
        plan = main.get("planDescription", "")
        out["plan_final"] = plan
        out.update(plan_features(plan))
        nodes = [n for _, _, e in execs for n in e.get("nodes", [])]
        sm = scan_metrics(nodes)
        out.update({k: sm[k] for k in ("files_scanned", "files_skipped", "bytes_scanned")})
        out["scan_details"] = sm["scans"]
    try:
        ex = rest.executors()
        out["executors"] = len(ex)
        out["executor_cores"] = sum(e.get("totalCores", 0) for e in ex)
    except Exception:
        pass
    return out
