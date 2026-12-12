#!/usr/bin/env bash
# =============================================================================
# lib.sh — cấu hình chung + hàm tiện ích cho đợt chạy lại Scale (E2 data scale /
# scale-out, E5b). Được `source` bởi mọi script khác trong scripts/scale/.
#
# Chạy được trên:
#   - VM Master k3s-node-3 (khuyến nghị, trong tmux): bash + kubectl của k3s.
#   - Git Bash trên Windows (dự phòng): đã tắt chuyển đổi đường dẫn MSYS bên dưới.
#
# Mọi tham số đều đổi được qua biến môi trường (xem khối CONFIG).
# =============================================================================
set -euo pipefail

# Git Bash trên Windows tự đổi "/opt/app/..." thành "C:/Program Files/Git/opt/app/..."
# khi truyền cho kubectl.exe -> hỏng lệnh. Tắt hẳn cơ chế này.
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL='*'

# ----------------------------------------------------------------------------- CONFIG
NS="${NS:-lake}"
IMAGE="${SPARK_IMAGE:-openalex-spark:3.5.6}"
DRIVER_NODE="${DRIVER_NODE:-k3s-node-3}"          # giống scripts/spark-submit-k8s.sh
NODES="${NODES:-k3s-node-1 k3s-node-2 k3s-node-3}"
# Thứ tự gốc của MinIO theo format.json (sync.md lỗi #19). Sai thứ tự -> pool không lên.
MINIO_EXPECT="${MINIO_EXPECT:-minio-0=k3s-node-2 minio-1=k3s-node-3 minio-2=k3s-node-1}"
MINIO_NODEPORT_URL="${MINIO_NODEPORT_URL:-http://192.168.1.242:30900}"
SPREAD_EXECUTORS="${SPREAD_EXECUTORS:-1}"          # 1 = mỗi node tối đa 1 executor (pod template)
EXEC_WAIT_S="${EXEC_WAIT_S:-240}"                  # chờ đủ executor Running tối đa bấy nhiêu giây
STEP_TIMEOUT_S="${STEP_TIMEOUT_S:-14400}"          # 4 giờ / 1 lần submit
MONITOR_EVERY_S="${MONITOR_EVERY_S:-20}"

SCALE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCALE_DIR/../.." && pwd)"
OUT_DIR="${OUT_DIR:-$REPO_ROOT/benchmarks/results/scale}"
LOG_DIR="$OUT_DIR/logs"
DONE_DIR="$OUT_DIR/logs/done"
mkdir -p "$LOG_DIR" "$DONE_DIR"

# Python 3 (chỉ dùng thư viện chuẩn). Trên Windows "python3" có thể là stub của Store.
if [[ -z "${PY:-}" ]]; then
  if python3 -c 'import sys' >/dev/null 2>&1; then PY=python3
  elif py -3 -c 'import sys' >/dev/null 2>&1; then PY="py -3"
  elif python -c 'import sys; assert sys.version_info >= (3, 8)' >/dev/null 2>&1; then PY=python
  else PY=""
  fi
fi

# Khi script thoát (kể cả do die), dừng mọi tiến trình nền (vòng monitor).
trap 'jobs -p | xargs -r kill 2>/dev/null || true' EXIT

# ----------------------------------------------------------------------------- helpers
log() { printf '[%s] %s\n' "$(date '+%F %T')" "$*" | tee -a "$LOG_DIR/session.log" >&2; }
warn() { log "WARN: $*"; }
die() { log "ERROR: $*"; exit 1; }
kc() { kubectl -n "$NS" "$@"; }

need() { command -v "$1" >/dev/null 2>&1 || die "thiếu lệnh '$1' trong PATH"; }

mark_done() { date '+%F %T' > "$DONE_DIR/$1"; }
is_done() { [[ -f "$DONE_DIR/$1" ]]; }

# Tag dùng làm nhãn K8s: chỉ [a-z0-9-], tối đa 40 ký tự.
mk_tag() {
  local raw="$1" t
  t="$(printf '%s' "$raw" | tr 'A-Z' 'a-z' | tr -c 'a-z0-9-' '-' | sed 's/--*/-/g; s/^-//; s/-$//')"
  printf '%s-%s' "${t:0:28}" "$(date +%H%M%S)"
}

# JSON-escape 1 chuỗi (đủ cho các tham số dòng lệnh của ta: không có ký tự điều khiển).
json_str() {
  local s="$1"
  s="${s//\\/\\\\}"
  s="${s//\"/\\\"}"
  printf '"%s"' "$s"
}

json_array() {
  local out="[" first=1 a
  for a in "$@"; do
    if [[ $first -eq 1 ]]; then first=0; else out+=","; fi
    out+="$(json_str "$a")"
  done
  printf '%s]' "$out"
}

# ----------------------------------------------------------------------------- Trino
trino_pod() {
  kc get pod -l app=trino-coordinator -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true
}

# trino_sql "<sql>" [extra trino CLI args...]  -> in kết quả ra stdout
trino_sql() {
  local sql="$1"; shift
  local pod; pod="$(trino_pod)"
  [[ -n "$pod" ]] || die "không thấy pod trino-coordinator (đã scale Trino lên chưa?)"
  kc exec "$pod" -- trino --server localhost:8080 --catalog lake --execute "$sql" "$@"
}

# ----------------------------------------------------------------------------- scale dịch vụ
# Lưu số replica cũ vào file để bật lại đúng như trước.
services_down() {
  local f="$LOG_DIR/services_replicas.txt" d r
  : > "$f"
  for d in trino-coordinator trino-worker superset; do
    if kc get deploy "$d" >/dev/null 2>&1; then
      r="$(kc get deploy "$d" -o jsonpath='{.spec.replicas}')"
      echo "$d=$r" >> "$f"
      kc scale deploy "$d" --replicas=0 >/dev/null
    fi
  done
  log "đã tắt Trino/Superset để không tranh tài nguyên với Spark (lưu replica ở $f)"
}

services_up() {
  # Mặc định: coordinator 1, worker 2, superset 1 (cấu hình cụm 3 node).
  local want_coord="${1:-1}" want_worker="${2:-2}" want_superset="${3:-1}"
  kc scale deploy trino-coordinator --replicas="$want_coord" >/dev/null 2>&1 || true
  kc scale deploy trino-worker --replicas="$want_worker" >/dev/null 2>&1 || true
  kc scale deploy superset --replicas="$want_superset" >/dev/null 2>&1 || true
  log "đang bật Trino ($want_coord+$want_worker) và Superset ($want_superset)..."
  kc rollout status deploy/trino-coordinator --timeout=300s >/dev/null || warn "trino-coordinator chưa sẵn sàng"
  if [[ "$want_worker" -gt 0 ]]; then
    kc rollout status deploy/trino-worker --timeout=300s >/dev/null || warn "trino-worker chưa sẵn sàng"
  fi
  # Trino cần thêm vài giây sau khi Ready mới nhận query.
  local i
  for i in $(seq 1 30); do
    if trino_sql "SELECT 1" >/dev/null 2>&1; then log "Trino trả lời OK"; return 0; fi
    sleep 5
  done
  warn "Trino chưa trả lời SELECT 1 sau 150 s"
}

trino_only_up() { services_up 1 2 0; }

# ----------------------------------------------------------------------------- executor template
ensure_exec_template() {
  kc create configmap scale-exec-template \
    --from-file=executor-spread.yaml="$SCALE_DIR/executor-spread.yaml" \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
}

# ----------------------------------------------------------------------------- pods của 1 app
driver_pod() { kc get pod -l "spark-role=driver,bench-tag=$1" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true; }
pod_phase() { kc get pod "$1" -o jsonpath='{.status.phase}' 2>/dev/null || true; }

running_executors() {
  kc get pod -l "spark-role=executor,bench-tag=$1" \
    -o jsonpath='{range .items[?(@.status.phase=="Running")]}{.metadata.name}{"@"}{.spec.nodeName}{"\n"}{end}' 2>/dev/null || true
}

count_running_executors() { running_executors "$1" | grep -c '@' || true; }

# Ghi timeline số executor Running mỗi MONITOR_EVERY_S giây (bằng chứng cho báo cáo).
monitor_loop() {
  local tag="$1" file="$LOG_DIR/$1.executors.csv" n nodes
  echo "ts_utc,running_executors,placement" > "$file"
  while true; do
    n="$(count_running_executors "$tag")"
    nodes="$(running_executors "$tag" | tr '\n' ' ' | sed 's/ $//')"
    echo "$(date -u '+%F %T'),$n,\"$nodes\"" >> "$file"
    sleep "$MONITOR_EVERY_S"
  done
}

# ----------------------------------------------------------------------------- submit
# submit_and_wait TAG EXECUTORS JOB_SCRIPT [job args...]
#   Tạo 1 pod "submitter" (spark-submit cluster mode, cấu hình y hệt scripts/spark-submit-k8s.sh),
#   chờ đủ EXECUTORS executor Running, theo dõi tới khi driver kết thúc, lưu log.
#   Trả 0 nếu driver Succeeded.
submit_and_wait() {
  local tag="$1" execs="$2" job="$3"; shift 3
  local name="submit-$tag" jobname
  jobname="$(basename "$job" .py)"

  local -a sargs=(
    --master "k8s://https://kubernetes.default.svc:443"
    --deploy-mode cluster
    --name "openalex-$jobname"
    --conf "spark.kubernetes.container.image=$IMAGE"
    --conf "spark.kubernetes.container.image.pullPolicy=IfNotPresent"
    --conf "spark.executor.instances=$execs"
    --conf "spark.executor.cores=2"
    --conf "spark.executor.memory=4g"
    --conf "spark.executor.memoryOverhead=1536m"
    --conf "spark.kubernetes.executor.request.cores=1500m"
    --conf "spark.kubernetes.driver.nodeSelector.kubernetes.io/hostname=$DRIVER_NODE"
    --conf "spark.kubernetes.driver.label.bench-tag=$tag"
    --conf "spark.kubernetes.executor.label.bench-tag=$tag"
    --conf "spark.kubernetes.driverEnv.AWS_ACCESS_KEY_ID=minioadmin"
    --conf "spark.kubernetes.driverEnv.AWS_SECRET_ACCESS_KEY=minioadmin123"
    --conf "spark.kubernetes.driverEnv.LAKE_BRONZE_ROOT=s3a://bronze/openalex/2026-10-14"
    --conf "spark.executorEnv.AWS_ACCESS_KEY_ID=minioadmin"
    --conf "spark.executorEnv.AWS_SECRET_ACCESS_KEY=minioadmin123"
    --conf "spark.hadoop.fs.s3a.access.key=minioadmin"
    --conf "spark.hadoop.fs.s3a.secret.key=minioadmin123"
    --conf "spark.local.dir=/tmp/spark-scratch"
    --conf "spark.sql.catalog.lake.s3.access-key-id=minioadmin"
    --conf "spark.sql.catalog.lake.s3.secret-access-key=minioadmin123"
  )
  if [[ "$SPREAD_EXECUTORS" == "1" ]]; then
    ensure_exec_template
    sargs+=(--conf "spark.kubernetes.executor.podTemplateFile=/opt/templates/executor-spread.yaml")
  fi
  sargs+=("local:///opt/app/$job" "$@")

  local args_json; args_json="$(json_array "${sargs[@]}")"
  printf '%s %s\n' "spark-submit" "${sargs[*]}" > "$LOG_DIR/$tag.command.txt"

  # Pod submitter: KHÔNG dùng --rm -i như spark-submit-k8s.sh -> mất SSH cũng không sao.
  kubectl apply -f - >/dev/null <<EOF
{
  "apiVersion": "v1", "kind": "Pod",
  "metadata": {"name": "$name", "namespace": "$NS",
               "labels": {"app": "scale-submit", "bench-tag": "$tag"}},
  "spec": {
    "serviceAccountName": "spark",
    "restartPolicy": "Never",
    "nodeSelector": {"kubernetes.io/hostname": "$DRIVER_NODE"},
    "volumes": [{"name": "tpl", "configMap": {"name": "scale-exec-template", "optional": true}}],
    "containers": [{
      "name": "submit",
      "image": "$IMAGE",
      "imagePullPolicy": "IfNotPresent",
      "env": [
        {"name": "AWS_ACCESS_KEY_ID", "value": "minioadmin"},
        {"name": "AWS_SECRET_ACCESS_KEY", "value": "minioadmin123"},
        {"name": "AWS_REGION", "value": "us-east-1"},
        {"name": "LAKE_BRONZE_ROOT", "value": "s3a://bronze/openalex/2026-10-14"}
      ],
      "volumeMounts": [{"name": "tpl", "mountPath": "/opt/templates"}],
      "command": ["/opt/spark/bin/spark-submit"],
      "args": $args_json
    }]
  }
}
EOF
  log "[$tag] đã submit: executors=$execs job=$job $*"

  # 1) chờ driver xuất hiện
  local drv="" t0 now
  t0="$(date +%s)"
  while [[ -z "$drv" ]]; do
    drv="$(driver_pod "$tag")"
    now="$(date +%s)"
    if (( now - t0 > 300 )); then
      kc logs "$name" > "$LOG_DIR/$tag.submit.log" 2>&1 || true
      die "[$tag] 5 phút vẫn chưa có driver pod (xem $LOG_DIR/$tag.submit.log)"
    fi
    sleep 5
  done
  log "[$tag] driver = $drv"

  # 2) theo dõi executor ở nền (bị dừng ở cuối hàm, hoặc bởi trap EXIT nếu script die)
  monitor_loop "$tag" &
  local mon_pid=$!

  # 3) chờ đủ executor (bằng chứng cấu hình đúng trước khi tốn hàng giờ)
  local n=0 ph
  t0="$(date +%s)"
  while true; do
    n="$(count_running_executors "$tag")"
    ph="$(pod_phase "$drv")"
    if [[ "$n" -ge "$execs" ]]; then break; fi
    if [[ "$ph" == "Succeeded" || "$ph" == "Failed" ]]; then break; fi
    now="$(date +%s)"
    if (( now - t0 > EXEC_WAIT_S )); then
      running_executors "$tag" > "$LOG_DIR/$tag.placement.txt"
      kc get pod -l "spark-role=executor,bench-tag=$tag" -o wide >> "$LOG_DIR/$tag.placement.txt" 2>&1 || true
      kc delete pod "$drv" "$name" --wait=false >/dev/null 2>&1 || true
      die "[$tag] chỉ có $n/$execs executor Running sau ${EXEC_WAIT_S}s -> đã hủy app. Xem $LOG_DIR/$tag.placement.txt (node nào NotReady/thiếu RAM?)"
    fi
    sleep 5
  done
  running_executors "$tag" > "$LOG_DIR/$tag.placement.txt"
  log "[$tag] executor Running: $(tr '\n' ' ' < "$LOG_DIR/$tag.placement.txt")"

  # 4) chờ driver kết thúc
  t0="$(date +%s)"
  while true; do
    ph="$(pod_phase "$drv")"
    if [[ "$ph" == "Succeeded" || "$ph" == "Failed" ]]; then break; fi
    now="$(date +%s)"
    if (( now - t0 > STEP_TIMEOUT_S )); then
      warn "[$tag] quá ${STEP_TIMEOUT_S}s, driver vẫn $ph -> dừng chờ (app vẫn chạy tiếp trên cụm)"
      break
    fi
    sleep 15
  done

  kill "$mon_pid" 2>/dev/null || true
  kc logs "$drv" > "$LOG_DIR/$tag.driver.log" 2>&1 || true
  kc logs "$name" > "$LOG_DIR/$tag.submit.log" 2>&1 || true
  kc delete pod "$name" --wait=false >/dev/null 2>&1 || true

  # Tóm tắt các dòng kết quả harness in ra (r0 ok wall=...)
  grep -E '^\s+E[0-9].* (ok|failed) ' "$LOG_DIR/$tag.driver.log" | sed "s/^/[$tag] /" | tee -a "$LOG_DIR/session.log" >&2 || true
  if [[ "$ph" == "Succeeded" ]]; then
    log "[$tag] XONG (driver Succeeded). Log: $LOG_DIR/$tag.driver.log"
    return 0
  fi
  warn "[$tag] driver kết thúc với phase=$ph. Log: $LOG_DIR/$tag.driver.log"
  return 1
}
