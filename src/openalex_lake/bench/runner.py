"""Benchmark harness: run experiment cases E1-E4 and record metrics (CSV/JSONL + Iceberg).

    openalex-bench list
    openalex-bench prepare --tier small                      # CTAS lake.exp.* layouts (timed, E4 write cost)
    openalex-bench run --experiments E1a,E1b --tier small --repeat 3 --warmup 1 --verify
    openalex-bench run --experiments E2 --tier large --label executors=4
    openalex-bench skew-profile --tier large                 # hot keys + expected per-task pair load (E3)

Each measured run: reset touched confs -> apply variant confs -> clearCache -> own job group ->
spark.sql(query).write.format("noop") (full execution, no result transfer) -> metrics from the
Spark REST API (see metrics.py). Results go to
    <out>/<tier>/runs.csv, runs.jsonl, plans/<case>.txt     (local; default benchmarks/results)
    lake.bench.runs                                         (Iceberg, survives driver pods; --results-table none to skip)
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import os
import time
import uuid

from ..resources import retarget, split_sql, sql_path
from ..spark import catalog_name, get_spark
from .experiments import E3_PAIRS, EXPERIMENTS, NEEDS_EXP_TABLES, TOUCHED_CONFS, Case, select_cases
from .metrics import SparkRest, collect_run, plan_features

FLAT_COLUMNS = [
    ("run_id", "STRING"), ("run_ts", "TIMESTAMP"), ("batch_id", "STRING"), ("experiment", "STRING"),
    ("workload", "STRING"), ("variant", "STRING"), ("tier", "STRING"), ("label", "STRING"),
    ("repeat", "INT"), ("is_warmup", "BOOLEAN"), ("status", "STRING"), ("error", "STRING"),
    ("wall_s", "DOUBLE"), ("jobs", "INT"), ("stages", "INT"), ("stage_retries", "INT"),
    ("tasks", "INT"), ("failed_tasks", "INT"), ("executor_run_s", "DOUBLE"), ("executor_cpu_s", "DOUBLE"),
    ("gc_s", "DOUBLE"), ("input_bytes", "BIGINT"), ("input_records", "BIGINT"),
    ("output_bytes", "BIGINT"), ("output_records", "BIGINT"),
    ("shuffle_read_bytes", "BIGINT"), ("shuffle_read_records", "BIGINT"),
    ("shuffle_write_bytes", "BIGINT"), ("shuffle_write_records", "BIGINT"),
    ("memory_spill_bytes", "BIGINT"), ("disk_spill_bytes", "BIGINT"), ("peak_exec_mem_max", "BIGINT"),
    ("bottleneck_stage", "INT"), ("task_count", "INT"), ("task_min_ms", "DOUBLE"), ("task_p50_ms", "DOUBLE"),
    ("task_p95_ms", "DOUBLE"), ("task_max_ms", "DOUBLE"), ("stragglers", "INT"), ("skew_ratio", "DOUBLE"),
    ("joins", "STRING"), ("exchanges", "INT"), ("broadcast_exchanges", "INT"), ("skew_splits", "INT"),
    ("files_scanned", "BIGINT"), ("files_skipped", "BIGINT"), ("bytes_scanned", "BIGINT"),
    ("throughput_rows_s", "DOUBLE"), ("executors", "INT"), ("executor_cores", "INT"),
    ("result_rows", "BIGINT"), ("result_checksum", "STRING"), ("conf", "STRING"), ("params", "STRING"),
]
RESULTS_TABLE_EXTRA = [("plan_final", "STRING"), ("details", "STRING")]


# The console progress bar overwrites the per-run summary lines; metrics come from the REST API anyway.
BENCH_SPARK_CONF = {"spark.ui.showConsoleProgress": "false"}


def now_utc() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


def _coerce(value, type_name: str):
    """Python value -> the Spark column type (createDataFrame verifies types strictly)."""
    if value is None:
        return None
    if type_name == "double":
        return float(value)
    if type_name in ("integer", "long"):
        return int(value)
    if type_name == "boolean":
        return bool(value)
    if type_name == "string":
        return value if isinstance(value, str) else json.dumps(value, default=str)
    return value


# ---------------------------------------------------------------------------------------- helpers
class Harness:
    def __init__(self, spark, args):
        self.spark = spark
        self.args = args
        cat = catalog_name()
        self.silver = f"{cat}.{args.silver}"
        self.exp = f"{cat}.{args.exp}"
        self.defaults = {k: spark.conf.get(k, None) for k in TOUCHED_CONFS}
        sc = spark.sparkContext
        ui = args.history_url or sc.uiWebUrl
        if not ui:
            raise SystemExit("Spark UI is disabled (spark.ui.enabled=false); metrics need the REST API")
        self.rest = SparkRest(ui, sc.applicationId)
        self.batch_id = f"{args.tier}-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:4]}"
        self.out_dir = os.path.join(args.out, args.tier)
        os.makedirs(os.path.join(self.out_dir, "plans"), exist_ok=True)
        self.results_table = None if args.results_table.lower() == "none" else args.results_table

    # -- confs
    def apply_conf(self, conf: dict, params: dict) -> dict:
        for k, v in self.defaults.items():
            if v is None:
                self.spark.conf.unset(k)
            else:
                self.spark.conf.set(k, v)
        applied = {}
        for k, v in conf.items():
            val = str(v).format(**params)
            self.spark.conf.set(k, val)
            applied[k] = val
        return applied

    def effective_conf(self) -> dict:
        keys = list(TOUCHED_CONFS) + ["spark.sql.shuffle.partitions", "spark.master", "spark.executor.instances",
                                      "spark.executor.cores", "spark.executor.memory"]
        return {k: self.spark.conf.get(k, None) for k in keys}

    # -- one measured execution
    def execute(self, key: str, sql: str, action: str = "noop") -> tuple[dict, float, str, str | None]:
        sc = self.spark.sparkContext
        group = f"bench-{uuid.uuid4().hex[:12]}"
        sc.setJobGroup(group, key, interruptOnCancel=False)
        status, err = "ok", None
        t0 = time.perf_counter()
        try:
            if action == "noop":
                self.spark.sql(sql).write.format("noop").mode("overwrite").save()
            else:
                self.spark.sql(sql).collect()
        except Exception as e:  # keep going: a failed variant is a result too (e.g. OOM, killed pod)
            status, err = "failed", f"{type(e).__name__}: {str(e)[:1500]}"
        wall = time.perf_counter() - t0
        sc.setLocalProperty("spark.jobGroup.id", None)
        try:
            metrics = collect_run(self.rest, group)
        except Exception as e:
            metrics = {"collector_error": f"{type(e).__name__}: {e}"}
        return metrics, wall, status, err

    def checksum(self, sql: str) -> tuple[int, str]:
        r = self.spark.sql(f"SELECT COUNT(*) AS n, CAST(SUM(CAST(xxhash64(*) AS DECIMAL(38,0))) AS STRING) AS h "
                           f"FROM ({sql}) q").collect()[0]
        return int(r["n"]), r["h"] or "0"

    def record(self, case_key: str, experiment: str, workload: str, variant: str, rep: int, warm: bool,
               metrics: dict, wall: float, status: str, err: str | None, conf: dict, params: dict,
               result: tuple | None = None, extra: dict | None = None) -> dict:
        rec = {c: None for c, _ in FLAT_COLUMNS}
        rec.update({k: metrics.get(k) for k in rec if k in metrics})
        rec.update({
            "run_id": f"{case_key}-{self.batch_id}-r{rep}", "run_ts": now_utc(), "batch_id": self.batch_id,
            "experiment": experiment, "workload": workload, "variant": variant, "tier": self.args.tier,
            "label": self.args.label, "repeat": rep, "is_warmup": warm, "status": status, "error": err,
            "wall_s": round(wall, 3), "conf": json.dumps(conf, sort_keys=True),
            "params": json.dumps(params, sort_keys=True, default=str),
        })
        if rec.get("input_records") and wall > 0:
            rec["throughput_rows_s"] = round(rec["input_records"] / wall, 1)
        if result:
            rec["result_rows"], rec["result_checksum"] = result
        full = {**rec, "run_ts": rec["run_ts"].isoformat(), "plan_final": metrics.get("plan_final"),
                "details": {"scan_details": metrics.get("scan_details"), "collector_error":
                            metrics.get("collector_error"), **(extra or {})}}
        self._write_local(rec, full)
        self._write_table(rec, full)
        flag = "warm" if warm else f"r{rep}"
        print(f"  {case_key:<52} {flag:>4} {status:<6} wall={wall:8.2f}s "
              f"shuffleR={(rec['shuffle_read_bytes'] or 0) / 1e6:9.1f}MB "
              f"spill={(rec['disk_spill_bytes'] or 0) / 1e6:7.1f}MB "
              f"task p50/max={rec['task_p50_ms'] or 0:.0f}/{rec['task_max_ms'] or 0:.0f}ms "
              f"joins={rec['joins'] or '-'}", flush=True)
        return rec

    # -- outputs
    def _write_local(self, rec: dict, full: dict) -> None:
        with open(os.path.join(self.out_dir, "runs.jsonl"), "a", encoding="utf-8") as f:
            f.write(json.dumps({k: v for k, v in full.items() if k != "plan_final"}, default=str) + "\n")
        path = os.path.join(self.out_dir, "runs.csv")
        new = not os.path.exists(path)
        with open(path, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=[c for c, _ in FLAT_COLUMNS])
            if new:
                w.writeheader()
            w.writerow({k: (v.isoformat() if isinstance(v, dt.datetime) else v) for k, v in rec.items()})

    def ensure_results_table(self) -> None:
        if not self.results_table:
            return
        ns = self.results_table.rsplit(".", 1)[0]
        cols = ",\n  ".join(f"{c} {t}" for c, t in FLAT_COLUMNS + RESULTS_TABLE_EXTRA)
        self.spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS {self.results_table} (\n  {cols}\n) USING iceberg "
                       f"TBLPROPERTIES ('format-version' = '2')")

    def _write_table(self, rec: dict, full: dict) -> None:
        if not self.results_table:
            return
        sc = self.spark.sparkContext
        sc.setJobGroup("bench-results-writer", "append results", interruptOnCancel=False)
        try:
            schema = self.spark.table(self.results_table).schema
            row = {**rec, "plan_final": full.get("plan_final"), "details": json.dumps(full["details"], default=str)}
            df = self.spark.createDataFrame([tuple(_coerce(row.get(f.name), f.dataType.typeName())
                                                   for f in schema)], schema=schema)
            df.writeTo(self.results_table).append()
        except Exception as e:
            print(f"  ! could not append to {self.results_table}: {e}")
        finally:
            sc.setLocalProperty("spark.jobGroup.id", None)

    def save_plan(self, case_key: str, initial: str, final: str | None) -> None:
        path = os.path.join(self.out_dir, "plans", f"{case_key}.txt")
        with open(path, "w", encoding="utf-8") as f:
            f.write(f"-- {case_key}  batch={self.batch_id}\n\n== EXPLAIN FORMATTED (before execution) ==\n")
            f.write(initial or "")
            f.write("\n\n== Final physical plan from the Spark UI (after execution, AQE applied) ==\n")
            f.write(final or "(not available)")
            f.write("\n")


# ---------------------------------------------------------------------------------------- params
def resolve_params(spark, silver: str, args) -> dict:
    """Concrete literals for E4 filters (most frequent year / domain, one existing work_id)."""
    params = {"silver": silver, "exp": f"{catalog_name()}.{args.exp}", "salt": args.salt, "seed": 42,
              "skew_threshold": args.skew_threshold}
    for name, spec in E3_PAIRS.items():
        params[f"hot_min_{name}"] = args.hot_min or spec["hot_min"]
    try:
        r = spark.sql(f"SELECT publication_year y FROM {silver}.works GROUP BY 1 ORDER BY COUNT(*) DESC, 1 DESC "
                      f"LIMIT 1").collect()
        params["year"] = args.year or (r[0]["y"] if r else 2020)
        r = spark.sql(f"SELECT primary_domain_id d FROM {silver}.works WHERE primary_domain_id IS NOT NULL "
                      f"GROUP BY 1 ORDER BY COUNT(*) DESC LIMIT 1").collect()
        params["domain"] = r[0]["d"] if r else "1"
        r = spark.sql(f"SELECT MIN(work_id) w FROM {silver}.works WHERE publication_year = {params['year']}").collect()
        params["work_id"] = r[0]["w"] if r else "W0"
    except Exception as e:
        print(f"  ! could not resolve E4 params from {silver}.works: {e}")
        params.update({"year": args.year or 2020, "domain": "1", "work_id": "W0"})
    return params


# ---------------------------------------------------------------------------------------- commands
def cmd_list(_args) -> None:
    from .experiments import all_cases
    for exp, title in EXPERIMENTS.items():
        print(f"{exp:<4} {title}")
        for c in all_cases():
            if c.experiment == exp:
                print(f"       {c.workload:<28} {c.variant:<16} {c.note}")


def cmd_prepare(args) -> None:
    spark = get_spark(f"openalex-bench-prepare-{args.tier}", BENCH_SPARK_CONF)
    h = Harness(spark, args)
    h.ensure_results_table()
    cat = catalog_name()
    text = retarget(sql_path("ddl", "experiments.sql").read_text(encoding="utf-8"),
                    {"lake.silver": f"{cat}.{args.silver}", "lake.exp": f"{cat}.{args.exp}"})
    for stmt in split_sql(text):
        if not stmt.upper().startswith("CREATE OR REPLACE TABLE"):
            spark.sql(stmt)
            continue
        table = stmt.split()[4]
        print(f"  CTAS {table}")
        metrics, wall, status, err = h.execute(f"prepare.{table}", stmt, action="collect")
        storage = table_storage(spark, table) if status == "ok" else {}
        h.record(f"E4.write_ctas.{table.split('.')[-1]}", "E4", "write_ctas", table.split(".")[-1], 0, False,
                 metrics, wall, status, err, {}, {}, extra={"storage": storage})


def table_storage(spark, table: str) -> dict:
    r = spark.sql(f"SELECT COUNT(*) files, COALESCE(SUM(file_size_in_bytes), 0) bytes, "
                  f"COALESCE(SUM(record_count), 0) records, COALESCE(MIN(file_size_in_bytes), 0) min_file, "
                  f"COALESCE(MAX(file_size_in_bytes), 0) max_file FROM {table}.files").collect()[0].asDict()
    r["partitions"] = spark.sql(f"SELECT COUNT(*) FROM {table}.partitions").collect()[0][0]
    r["small_files_lt_16mb"] = spark.sql(
        f"SELECT COUNT(*) FROM {table}.files WHERE file_size_in_bytes < 16777216").collect()[0][0]
    return r


def cmd_run(args) -> None:
    experiments = [e.strip() for e in args.experiments.split(",") if e.strip()]
    if experiments == ["all"]:
        experiments = list(EXPERIMENTS)
    unknown = set(experiments) - set(EXPERIMENTS)
    if unknown:
        raise SystemExit(f"unknown experiments {sorted(unknown)}; see `openalex-bench list`")
    cases = select_cases(experiments, _split(args.workloads), _split(args.variants))
    if not cases:
        raise SystemExit("no case selected")
    spark = get_spark(f"openalex-bench-{args.tier}", BENCH_SPARK_CONF)
    h = Harness(spark, args)
    h.ensure_results_table()
    if NEEDS_EXP_TABLES & set(experiments):
        missing = [t for t in ("works_bucketed", "work_citations_bucketed", "works_unpartitioned")
                   if not spark.catalog.tableExists(f"{h.exp}.{t}")]
        if missing:
            raise SystemExit(f"missing {h.exp}.{missing}: run `openalex-bench prepare --tier {args.tier}` first")
    params = resolve_params(spark, h.silver, args)
    print(f"batch {h.batch_id}: {len(cases)} cases x ({args.warmup} warmup + {args.repeat} runs); params={params}")

    if "E4" in experiments:  # storage layout facts (files, bytes, partitions) once per batch
        from .experiments import E4_LAYOUTS
        for layout, tables in E4_LAYOUTS.items():
            for role, t in tables.items():
                table = t.format(**params)
                if spark.catalog.tableExists(table):
                    st = table_storage(spark, table)
                    h.record(f"E4.storage.{layout}.{role}", "E4", f"storage_{role}", layout, 0, False, {}, 0.0,
                             "ok", None, {}, {"table": table}, extra={"storage": st})

    for case in cases:
        sql = case.sql.format(**params)
        conf = h.apply_conf(case.conf, params)
        try:
            initial = spark.sql("EXPLAIN FORMATTED " + sql).collect()[0][0]
        except Exception as e:
            initial = f"EXPLAIN failed: {e}"
        final_plan = None
        for rep in range(-args.warmup, args.repeat):
            h.apply_conf(case.conf, params)
            spark.catalog.clearCache()
            metrics, wall, status, err = h.execute(case.key, sql)
            if final_plan is None and metrics.get("plan_final"):
                final_plan = metrics["plan_final"]
            result = h.checksum(sql) if (args.verify and rep == args.repeat - 1 and status == "ok") else None
            h.record(case.key, case.experiment, case.workload, case.variant, max(rep, 0), rep < 0, metrics, wall,
                     status, err, {**conf, **h.effective_conf()}, {k: params[k] for k in params
                                                                  if k not in ("silver", "exp")},
                     result=result, extra={"plan_initial_features": plan_features(initial)})
        h.save_plan(case.key, initial, final_plan)
    h.apply_conf({}, params)
    print(f"done: {h.out_dir}/runs.csv" + (f" and {h.results_table}" if h.results_table else ""))


def cmd_skew_profile(args) -> None:
    """Hot keys of the collaboration self-joins and the expected pair load per shuffle partition."""
    spark = get_spark(f"openalex-bench-skew-{args.tier}", BENCH_SPARK_CONF)
    silver = f"{catalog_name()}.{args.silver}"
    n_parts = int(spark.conf.get("spark.sql.shuffle.partitions"))
    out = {"tier": args.tier, "shuffle_partitions": n_parts, "workloads": {}}
    for name, spec in E3_PAIRS.items():
        t = f"{silver}.{spec['table']}"
        hot = args.hot_min or spec["hot_min"]
        spark.sql(f"SELECT work_id, COUNT(*) AS k FROM {t} GROUP BY work_id").createOrReplaceTempView("k")
        s = spark.sql(f"""
            SELECT COUNT(*) works, SUM(k) bridge_rows, SUM(k * (k - 1) DIV 2) pairs, MAX(k) max_k,
                   percentile_approx(k, 0.5) p50_k, percentile_approx(k, 0.99) p99_k,
                   SUM(CASE WHEN k >= {hot} THEN 1 ELSE 0 END) hot_works,
                   SUM(CASE WHEN k >= {hot} THEN k * (k - 1) DIV 2 ELSE 0 END) hot_pairs FROM k""").collect()[0].asDict()
        # Spark's HashPartitioning = pmod(murmur3 hash(key), n): reproduce the reduce-task load of the join
        p = spark.sql(f"""
            SELECT pmod(hash(work_id), {n_parts}) part, SUM(k * (k - 1) DIV 2) pairs FROM k GROUP BY 1""")
        q = p.selectExpr("percentile_approx(pairs, 0.5) p50", "MAX(pairs) mx", "MIN(pairs) mn").collect()[0]
        top = spark.sql(f"""
            SELECT k.work_id, k.k, k.k * (k.k - 1) DIV 2 AS pairs, w.publication_year, w.type,
                   SUBSTRING(w.title, 1, 80) AS title
            FROM k LEFT JOIN {silver}.works w ON k.work_id = w.work_id ORDER BY k.k DESC LIMIT {args.top}""")
        s.update({"partition_pairs_min": q["mn"], "partition_pairs_p50": q["p50"], "partition_pairs_max": q["mx"],
                  "expected_straggler_ratio": round(q["mx"] / q["p50"], 2) if q["p50"] else None,
                  "hot_min": hot, "top_works": [r.asDict() for r in top.collect()]})
        out["workloads"][name] = s
        print(f"\n== {name} ({t}) ==")
        for k_, v in s.items():
            if k_ != "top_works":
                print(f"  {k_:<26} {v}")
        top.show(args.top, truncate=False)
    countries = spark.sql(f"""SELECT country_code, COUNT(*) works FROM {silver}.work_institutions
                              GROUP BY 1 ORDER BY 2 DESC LIMIT {args.top}""").collect()
    out["top_countries"] = [r.asDict() for r in countries]
    os.makedirs(os.path.join(args.out, args.tier), exist_ok=True)
    path = os.path.join(args.out, args.tier, "skew_profile.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2, default=str)
    print(f"\nwritten {path}")


def _split(s: str | None) -> list[str] | None:
    return [x.strip() for x in s.split(",") if x.strip()] if s else None


def main(argv=None) -> None:
    p = argparse.ArgumentParser(prog="openalex-bench", description="Benchmark harness for E1-E4")
    sub = p.add_subparsers(dest="cmd", required=True)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--tier", default="micro", help="label + output folder (data comes from --silver)")
    common.add_argument("--silver", default="silver", help="Silver namespace (default: silver)")
    common.add_argument("--exp", default="exp", help="namespace of the E1b/E4 layout copies (default: exp)")
    common.add_argument("--out", default="benchmarks/results", help="local output dir")
    common.add_argument("--results-table", default=f"{catalog_name()}.bench.runs",
                        help="Iceberg table for results, or 'none'")
    common.add_argument("--history-url", default=None,
                        help="Spark History Server URL instead of the live driver UI")
    common.add_argument("--label", default="", help="free text, e.g. executors=4 or nodes=2")
    common.add_argument("--top", type=int, default=10)
    common.add_argument("--hot-min", type=int, default=0, help="E3 hot-key threshold (default per workload)")
    common.add_argument("--salt", type=int, default=16, help="E3 salt buckets")
    common.add_argument("--skew-threshold", default="64MB",
                        help="E3 AQE skewedPartitionThresholdInBytes (Spark default 256MB)")
    common.add_argument("--year", type=int, default=0, help="E4 filter year (default: most frequent)")
    sub.add_parser("list", parents=[common]).set_defaults(fn=cmd_list)
    sub.add_parser("prepare", parents=[common]).set_defaults(fn=cmd_prepare)
    r = sub.add_parser("run", parents=[common])
    r.add_argument("--experiments", required=True, help="comma list of E1a,E1b,E2,E3,E4 or 'all'")
    r.add_argument("--workloads", default=None, help="filter, e.g. inst_pairs")
    r.add_argument("--variants", default=None, help="filter, e.g. smj,bhj")
    r.add_argument("--repeat", type=int, default=3)
    r.add_argument("--warmup", type=int, default=1)
    r.add_argument("--verify", action="store_true",
                   help="after the last repeat, compute row count + order-independent checksum of the result")
    r.set_defaults(fn=cmd_run)
    sub.add_parser("skew-profile", parents=[common]).set_defaults(fn=cmd_skew_profile)
    args = p.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
