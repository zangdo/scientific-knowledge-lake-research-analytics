#!/usr/bin/env python3
# =============================================================================
# 50_check.py — đọc bench_runs_scale.csv (xuất từ lake.bench.runs) và in:
#   A. Data scale  : E2 trên micro/small/medium/large, 3 executor (label scale:exec=3)
#   B. Scale-out   : E2 trên large với 1/2/3 executor -> speedup T1/Tn, efficiency
#   C. Drift       : lần chạy lại 3 executor cuối buổi so với đầu buổi
#   D. E5b         : stage_retries / failed_tasks / checksum sau khi kill giữa shuffle
#   + CẢNH BÁO: số executor thực tế khác dự định, run lỗi, thiếu lần lặp, checksum lệch.
# Chỉ dùng thư viện chuẩn (chạy được trong VM không có pandas).
#   python3 scripts/scale/50_check.py benchmarks/results/scale/bench_runs_scale.csv
# =============================================================================
import csv
import math
import sys

# Checksum E2 trên large đo ngày 10-11/12 (benchmarks/results/large/bench_runs.csv).
OLD_LARGE_CHECKSUM = {
    "join5": "337219526065710903778",
    "inst_collab": "-432893494549928132961",
    "cite_flow": "17114437304017244094",
}
TIER_ORDER = ["micro", "small", "medium", "large"]
WORKLOADS = ["join5", "inst_collab", "cite_flow"]

warnings = []


def to_float(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def median(values):
    vals = []
    for v in values:
        if v is not None:
            vals.append(v)
    if not vals:
        return None
    vals.sort()
    n = len(vals)
    if n % 2 == 1:
        return vals[n // 2]
    return (vals[n // 2 - 1] + vals[n // 2]) / 2.0


def fmt(v, nd=2):
    if v is None:
        return "-"
    return ("{:." + str(nd) + "f}").format(v)


def intended_executors(label):
    # "scale:exec=3" hoặc "scale:exec=3:drift" -> 3
    for part in label.split(":"):
        if part.startswith("exec="):
            return int(part.split("=")[1])
    return None


def load(path):
    csv.field_size_limit(1 << 30)  # plan_final rất dài
    rows = []
    with open(path, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        for r in reader:
            rows.append(r)
    return rows


def group_measured(rows):
    # key = (label, tier, workload) -> danh sách run đo thật (bỏ warmup); kiểm tra lỗi luôn.
    groups = {}
    for r in rows:
        if r.get("experiment") != "E2":
            continue
        label = r.get("label") or ""
        if r.get("status") != "ok":
            warnings.append("run lỗi: " + r.get("run_id", "?") + " status=" + str(r.get("status"))
                            + " error=" + (r.get("error") or "")[:200])
            continue
        if (r.get("is_warmup") or "").lower() == "true":
            continue
        key = (label, r.get("tier"), r.get("workload"))
        if key not in groups:
            groups[key] = []
        groups[key].append(r)
    return groups


def summarize(runs):
    walls = []
    run_s = []
    shuffle = []
    inrec = []
    execs = set()
    checksums = set()
    retries = 0
    failed = 0
    for r in runs:
        walls.append(to_float(r.get("wall_s")))
        run_s.append(to_float(r.get("executor_run_s")))
        shuffle.append(to_float(r.get("shuffle_read_bytes")))
        inrec.append(to_float(r.get("input_records")))
        if r.get("executors"):
            execs.add(int(float(r["executors"])))
        if r.get("result_checksum"):
            checksums.add(r["result_checksum"])
        retries += int(float(r.get("stage_retries") or 0))
        failed += int(float(r.get("failed_tasks") or 0))
    real_walls = []
    for w in walls:
        if w is not None:
            real_walls.append(w)
    return {
        "n": len(runs),
        "wall": median(walls),
        "wall_min": min(real_walls) if real_walls else None,
        "wall_max": max(real_walls) if real_walls else None,
        "run_s": median(run_s),
        "shuffle_mib": (median(shuffle) or 0) / 1048576.0,
        "input_records": median(inrec),
        "executors": execs,
        "checksums": checksums,
        "retries": retries,
        "failed": failed,
    }


def main():
    if len(sys.argv) < 2:
        print("cách dùng: 50_check.py <bench_runs_scale.csv>")
        sys.exit(1)
    rows = load(sys.argv[1])
    groups = group_measured(rows)
    stats = {}
    for key in groups:
        stats[key] = summarize(groups[key])
        label, tier, wl = key
        want = intended_executors(label)
        if want is not None and stats[key]["executors"] and stats[key]["executors"] != {want}:
            warnings.append("SAI SỐ EXECUTOR: " + str(key) + " dự định " + str(want)
                            + " nhưng ghi nhận " + str(sorted(stats[key]["executors"])))
        if label.startswith("scale:exec=") and not label.endswith("drift") and stats[key]["n"] < 2:
            warnings.append("ít lần đo: " + str(key) + " n=" + str(stats[key]["n"]))

    # ------------------------------------------------------------------ A. Data scale
    print("\n=== A. DATA SCALE (E2, 3 executor, label scale:exec=3) ===")
    print("{:<12} {:<7} {:>3} {:>9} {:>17} {:>13} {:>12} {:>11} {:>8}".format(
        "workload", "tier", "n", "median_s", "min..max", "input_rows", "rows/s", "shuffleMiB", "exp_b"))
    for wl in WORKLOADS:
        prev = None
        for tier in TIER_ORDER:
            s = stats.get(("scale:exec=3", tier, wl))
            if s is None:
                continue
            thr = None
            if s["input_records"] and s["wall"]:
                thr = s["input_records"] / s["wall"]
            # số mũ scaling b: wall ~ rows^b giữa 2 tier liền kề (b<1: dưới tuyến tính)
            b = None
            if prev is not None and prev["input_records"] and s["input_records"] and prev["wall"] and s["wall"]:
                if s["input_records"] > prev["input_records"]:
                    b = math.log(s["wall"] / prev["wall"]) / math.log(s["input_records"] / prev["input_records"])
            print("{:<12} {:<7} {:>3} {:>9} {:>17} {:>13} {:>12} {:>11} {:>8}".format(
                wl, tier, s["n"], fmt(s["wall"]), fmt(s["wall_min"], 1) + ".." + fmt(s["wall_max"], 1),
                fmt(s["input_records"], 0), fmt(thr, 0), fmt(s["shuffle_mib"], 1), fmt(b)))
            prev = s

    # ------------------------------------------------------------------ B. Scale-out
    print("\n=== B. SCALE-OUT (E2, tier large) — speedup S(n)=T(1)/T(n), efficiency E(n)=S(n)/n ===")
    print("{:<12} {:>4} {:>3} {:>9} {:>17} {:>9} {:>7} {:>14} {:>11} {:>11}".format(
        "workload", "exec", "n", "median_s", "min..max", "speedup", "eff", "task_time_s", "shuffleMiB", "checksum_ok"))
    for wl in WORKLOADS:
        t1 = None
        s1 = stats.get(("scale:exec=1", "large", wl))
        if s1 is not None:
            t1 = s1["wall"]
        for n_ex in (1, 2, 3):
            s = stats.get(("scale:exec=" + str(n_ex), "large", wl))
            if s is None:
                continue
            sp = None
            eff = None
            if t1 and s["wall"]:
                sp = t1 / s["wall"]
                eff = sp / n_ex
            ck = "-"
            if s["checksums"]:
                ck = "yes" if s["checksums"] == {OLD_LARGE_CHECKSUM[wl]} else "NO"
                if ck == "NO":
                    warnings.append("CHECKSUM LỆCH: " + wl + " exec=" + str(n_ex) + " " + str(s["checksums"]))
            print("{:<12} {:>4} {:>3} {:>9} {:>17} {:>9} {:>7} {:>14} {:>11} {:>11}".format(
                wl, n_ex, s["n"], fmt(s["wall"]), fmt(s["wall_min"], 1) + ".." + fmt(s["wall_max"], 1),
                fmt(sp), fmt(eff), fmt(s["run_s"], 1), fmt(s["shuffle_mib"], 1), ck))

    # ------------------------------------------------------------------ C. Drift
    print("\n=== C. DRIFT (3 executor cuối buổi vs đầu buổi, large) ===")
    for wl in WORKLOADS:
        a = stats.get(("scale:exec=3", "large", wl))
        b = stats.get(("scale:exec=3:drift", "large", wl))
        if a is None or b is None or not a["wall"] or not b["wall"]:
            continue
        d = (b["wall"] - a["wall"]) / a["wall"] * 100.0
        print("{:<12} đầu {:>8}s  cuối {:>8}s  lệch {:>6}%".format(wl, fmt(a["wall"]), fmt(b["wall"]), fmt(d, 1)))
        if abs(d) > 10:
            warnings.append("DRIFT >10% cho " + wl + " (" + fmt(d, 1) + "%): so sánh scale-out cần nêu nhiễu môi trường")

    # ------------------------------------------------------------------ D. E5b
    print("\n=== D. E5b (kill executor giữa shuffle, cite_flow large) ===")
    e5 = stats.get(("E5b_midshuffle", "large", "cite_flow"))
    if e5 is None:
        print("(chưa có)")
    else:
        ck_ok = e5["checksums"] == {OLD_LARGE_CHECKSUM["cite_flow"]}
        print("wall={}s stage_retries={} failed_tasks={} executors_cuối={} checksum_khớp={}".format(
            fmt(e5["wall"]), e5["retries"], e5["failed"], sorted(e5["executors"]), ck_ok))
        if e5["retries"] == 0:
            warnings.append("E5b không có stage retry -> chưa chứng minh được recompute (chạy lại KILL_FRAC lớn hơn)")
        if not ck_ok:
            warnings.append("E5b checksum không khớp bản chuẩn!")

    print("\n=== CẢNH BÁO ({}) ===".format(len(warnings)))
    if not warnings:
        print("không có")
    for w in warnings:
        print(" - " + w)


if __name__ == "__main__":
    main()
