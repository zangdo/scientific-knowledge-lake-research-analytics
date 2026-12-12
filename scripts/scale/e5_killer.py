#!/usr/bin/env python3
# =============================================================================
# e5_killer.py — tiêm lỗi E5b: kill 1 executor ĐÚNG LÚC stage reduce (đọc shuffle) đang chạy.
#
# Khác lần E5 ngày 11/12: lần đó exec-2 bị kill khi đang rảnh giữa 2 stage và shuffle output
# của nó đã được dùng xong -> stage_retries = 0, failed_tasks = 0 (không có tính lại theo lineage).
# Ở đây ta chờ tới khi:
#   - có job của case cần đo (mặc định "E2.cite_flow.default") đang chạy,
#   - trong job đó có 1 stage ĐANG đọc shuffle (shuffleReadBytes > 0, còn task đang chạy),
#   - stage đó đã xong >= --min-complete-frac số task (mặc định 25%),
# rồi xóa (force) pod của executor đang chạy nhiều task nhất của stage đó.
# Khi đó: task đang chạy trên executor chết -> ExecutorLostFailure; task còn lại cần block
# shuffle nằm trên executor chết -> FetchFailedException -> Spark chạy lại (attempt 1) phần map
# bị mất theo lineage. Script ghi timeline ra JSON để đưa vào báo cáo.
#
# Chỉ dùng thư viện chuẩn + kubectl. Đọc Spark REST API bằng `kubectl exec <driver> -- python`.
#   python3 e5_killer.py --tag <bench-tag> --out logs/<tag>.kill.json
# =============================================================================
import argparse
import json
import subprocess
import sys
import time
from datetime import datetime, timezone


def now_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def say(msg):
    print("[" + now_utc() + " UTC] " + msg, flush=True)


def kubectl(ns, args, check=True):
    # Chạy kubectl -n <ns> <args...>, trả về stdout dạng chuỗi.
    cmd = ["kubectl", "-n", ns]
    for a in args:
        cmd.append(a)
    res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if check and res.returncode != 0:
        raise RuntimeError("kubectl lỗi: " + " ".join(cmd) + "\n" + res.stderr)
    return res.stdout.strip()


# Đoạn Python chạy BÊN TRONG pod driver: GET http://localhost:4040/api/v1/<path>
FETCH_SNIPPET = (
    "import sys, urllib.request\n"
    "u = 'http://localhost:4040/api/v1/' + sys.argv[1]\n"
    "print(urllib.request.urlopen(u, timeout=10).read().decode())\n"
)


def rest(ns, driver, path):
    # Gọi Spark REST API của driver. Trả về object JSON, hoặc None nếu lỗi tạm thời.
    try:
        out = kubectl(ns, ["exec", driver, "--", "python", "-c", FETCH_SNIPPET, path])
        return json.loads(out)
    except Exception:
        return None


def find_driver(ns, tag, timeout_s):
    # Chờ pod driver (nhãn bench-tag=<tag>) chuyển sang Running.
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        name = kubectl(ns, ["get", "pod", "-l", "spark-role=driver,bench-tag=" + tag,
                            "-o", "jsonpath={.items[0].metadata.name}"], check=False)
        if name:
            phase = kubectl(ns, ["get", "pod", name, "-o", "jsonpath={.status.phase}"], check=False)
            if phase == "Running":
                return name
            if phase in ("Succeeded", "Failed"):
                return None
        time.sleep(3)
    return None


def is_measured_job(j, description):
    # Job của lần đo: description = case key VÀ job group "bench-<uuid>" do harness đặt
    # (loại job ghi kết quả "bench-results-writer" và job checksum chạy sau, không có group).
    group = j.get("jobGroup") or ""
    if j.get("description") != description:
        return False
    if not group.startswith("bench-"):
        return False
    if group == "bench-results-writer":
        return False
    return True


def active_executor_ids(ns, driver, app_id):
    # Danh sách id executor đang sống (không tính driver).
    data = rest(ns, driver, "applications/" + app_id + "/executors")
    ids = []
    if data is None:
        return ids
    for e in data:
        if e.get("id") != "driver":
            ids.append(e.get("id"))
    return ids


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--ns", default="lake")
    p.add_argument("--tag", required=True, help="giá trị nhãn bench-tag của app cần tiêm lỗi")
    p.add_argument("--description", default="E2.cite_flow.default", help="job description của case")
    p.add_argument("--min-complete-frac", type=float, default=0.25)
    p.add_argument("--poll-s", type=float, default=2.0)
    p.add_argument("--watch-after-kill-s", type=int, default=1800)
    p.add_argument("--out", required=True)
    args = p.parse_args()

    timeline = {"tag": args.tag, "description": args.description, "events": []}

    def event(kind, **kw):
        rec = {"ts_utc": now_utc(), "event": kind}
        for k in kw:
            rec[k] = kw[k]
        timeline["events"].append(rec)
        say(kind + " " + json.dumps(kw, ensure_ascii=False))

    def save():
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(timeline, f, indent=2, ensure_ascii=False)

    # ------------------------------------------------------------------ 1) chờ driver + app id
    driver = find_driver(args.ns, args.tag, 600)
    if driver is None:
        event("no_driver")
        save()
        sys.exit(1)
    app_id = None
    while app_id is None:
        apps = rest(args.ns, driver, "applications")
        if apps:
            app_id = apps[0]["id"]
        else:
            time.sleep(3)
    event("driver_found", driver=driver, app_id=app_id,
          executors=active_executor_ids(args.ns, driver, app_id))

    # ------------------------------------------------------------------ 2) chờ đúng thời điểm
    victim = None
    kill_info = None
    seen_target_job = False
    while victim is None:
        phase = kubectl(args.ns, ["get", "pod", driver, "-o", "jsonpath={.status.phase}"], check=False)
        if phase in ("Succeeded", "Failed", ""):
            event("missed_window", driver_phase=phase)
            save()
            sys.exit(2)

        jobs = rest(args.ns, driver, "applications/" + app_id + "/jobs?status=running")
        if not jobs:
            time.sleep(args.poll_s)
            continue

        # Các stage thuộc job của case cần đo
        target_stage_ids = set()
        for j in jobs:
            if is_measured_job(j, args.description):
                for sid in j.get("stageIds", []):
                    target_stage_ids.add(sid)
        if not target_stage_ids:
            time.sleep(args.poll_s)
            continue
        if not seen_target_job:
            seen_target_job = True
            event("target_job_running", stage_ids=sorted(target_stage_ids))

        stages = rest(args.ns, driver, "applications/" + app_id + "/stages?status=active")
        if not stages:
            time.sleep(args.poll_s)
            continue

        for s in stages:
            if s.get("stageId") not in target_stage_ids:
                continue
            n_tasks = s.get("numTasks", 0)
            n_done = s.get("numCompleteTasks", 0)
            n_active = s.get("numActiveTasks", 0)
            read_b = s.get("shuffleReadBytes", 0)
            if n_active <= 0 or read_b <= 0 or n_tasks <= 0:
                continue
            if n_done < args.min_complete_frac * n_tasks:
                continue

            # Executor đang chạy nhiều task nhất của stage này
            tl = rest(args.ns, driver, "applications/" + app_id + "/stages/" + str(s["stageId"]) + "/"
                      + str(s.get("attemptId", 0)) + "/taskList?status=RUNNING&length=1000")
            counts = {}
            if tl:
                for t in tl:
                    ex = t.get("executorId")
                    counts[ex] = counts.get(ex, 0) + 1
            if not counts:
                continue
            best_ex = None
            best_n = -1
            for ex in counts:
                if counts[ex] > best_n:
                    best_ex = ex
                    best_n = counts[ex]

            pod_and_node = kubectl(args.ns, [
                "get", "pod", "-l", "spark-role=executor,bench-tag=" + args.tag + ",spark-exec-id=" + str(best_ex),
                "-o", "jsonpath={.items[0].metadata.name}@{.items[0].spec.nodeName}"], check=False)
            if "@" not in pod_and_node or pod_and_node.startswith("@"):
                continue
            victim = pod_and_node.split("@")[0]
            kill_info = {"stage_id": s["stageId"], "stage_attempt": s.get("attemptId", 0),
                         "stage_name": s.get("name", "")[:120], "tasks_total": n_tasks,
                         "tasks_complete": n_done, "tasks_active": n_active,
                         "shuffle_read_bytes_so_far": read_b, "victim_executor": best_ex,
                         "victim_running_tasks": best_n, "victim_pod": victim,
                         "victim_node": pod_and_node.split("@")[1]}
            break
        if victim is None:
            time.sleep(args.poll_s)

    # ------------------------------------------------------------------ 3) kill
    before = active_executor_ids(args.ns, driver, app_id)
    kubectl(args.ns, ["delete", "pod", victim, "--grace-period=0", "--force"], check=False)
    kill_info["executors_before"] = before
    event("killed", **kill_info)
    save()

    # ------------------------------------------------------------------ 4) theo dõi phục hồi
    t_kill = time.time()
    known = set(before)
    lost_reported = False
    retry_reported = set()
    watched = set()
    watched.add(kill_info["stage_id"])
    while time.time() - t_kill < args.watch_after_kill_s:
        phase = kubectl(args.ns, ["get", "pod", driver, "-o", "jsonpath={.status.phase}"], check=False)
        if phase in ("Succeeded", "Failed", ""):
            event("driver_finished", driver_phase=phase, seconds_after_kill=round(time.time() - t_kill, 1))
            break

        ids = active_executor_ids(args.ns, driver, app_id)
        if ids:
            if (not lost_reported) and (str(kill_info["victim_executor"]) not in ids):
                lost_reported = True
                event("driver_marked_executor_lost", executor=kill_info["victim_executor"],
                      seconds_after_kill=round(time.time() - t_kill, 1), executors=ids)
            for ex in ids:
                if ex not in known:
                    known.add(ex)
                    event("replacement_executor_registered", executor=ex,
                          seconds_after_kill=round(time.time() - t_kill, 1))

        # Stage nào của job có attempt >= 1 (tức là bị chạy lại)?
        jobs = rest(args.ns, driver, "applications/" + app_id + "/jobs")
        if jobs:
            for j in jobs:
                if is_measured_job(j, args.description):
                    for sid in j.get("stageIds", []):
                        watched.add(sid)
        for sid in sorted(watched):
            atts = rest(args.ns, driver, "applications/" + app_id + "/stages/" + str(sid))
            if not atts:
                continue
            for a in atts:
                key = str(sid) + "." + str(a.get("attemptId", 0))
                if a.get("attemptId", 0) >= 1 and key not in retry_reported:
                    retry_reported.add(key)
                    event("stage_retry", stage_id=sid, attempt=a.get("attemptId"), status=a.get("status"),
                          failure=(a.get("failureReason") or "")[:300],
                          seconds_after_kill=round(time.time() - t_kill, 1))
                if a.get("numFailedTasks", 0) > 0 and ("fail-" + key) not in retry_reported:
                    retry_reported.add("fail-" + key)
                    event("stage_has_failed_tasks", stage_id=sid, attempt=a.get("attemptId"),
                          failed_tasks=a.get("numFailedTasks"), status=a.get("status"),
                          failure=(a.get("failureReason") or "")[:300],
                          seconds_after_kill=round(time.time() - t_kill, 1))
        save()
        time.sleep(args.poll_s)

    save()
    n_retry = 0
    for e in timeline["events"]:
        if e["event"] == "stage_retry":
            n_retry += 1
    say("xong: " + str(n_retry) + " stage attempt chạy lại; timeline -> " + args.out)


if __name__ == "__main__":
    main()
