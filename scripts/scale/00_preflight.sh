#!/usr/bin/env bash
# =============================================================================
# 00_preflight.sh — kiểm tra cụm trước khi chạy (không thay đổi gì, trừ khi FIX=1).
#   ./scripts/scale/00_preflight.sh
# Thoát mã 0 = sẵn sàng; mã khác = có mục FAIL cần xử lý trước (xem từng dòng).
# Cần Trino đang chạy để đếm số dòng Silver (script tự bật Trino nếu đang tắt).
# =============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
need kubectl

fails=0
ok()   { log "  [ OK ] $*"; }
bad()  { log "  [FAIL] $*"; fails=$((fails + 1)); }
note() { log "  [ !! ] $*"; }

log "=== PREFLIGHT $(date -u '+%F %T') UTC ==="

# 1) API server + 3 node Ready ---------------------------------------------------------------
if ! kubectl version >/dev/null 2>&1; then
  die "kubectl không nói chuyện được với API server (kubeconfig? Master 192.168.1.242:6443 lên chưa?)"
fi
kubectl get nodes -o wide | tee "$LOG_DIR/preflight_nodes.txt" >&2
for n in $NODES; do
  st="$(kubectl get node "$n" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)"
  if [[ "$st" == "True" ]]; then ok "$n Ready"; else bad "$n không Ready (status='$st')"; fi
  dp="$(kubectl get node "$n" -o jsonpath='{.status.conditions[?(@.type=="DiskPressure")].status}' 2>/dev/null || true)"
  [[ "$dp" == "False" ]] || bad "$n DiskPressure=$dp"
  mp="$(kubectl get node "$n" -o jsonpath='{.status.conditions[?(@.type=="MemoryPressure")].status}' 2>/dev/null || true)"
  [[ "$mp" == "False" ]] || bad "$n MemoryPressure=$mp"
  if [[ "$(kubectl get node "$n" -o jsonpath='{.spec.unschedulable}' 2>/dev/null)" == "true" ]]; then
    bad "$n đang bị cordon (chạy: kubectl uncordon $n)"
  fi
  # image Spark phải có sẵn trong containerd của node (imagePullPolicy IfNotPresent, không có registry)
  if kubectl get node "$n" -o jsonpath='{.status.images[*].names}' 2>/dev/null | grep -q "$IMAGE"; then
    ok "$n có image $IMAGE"
  else
    bad "$n KHÔNG thấy image $IMAGE (import lại: docker save ... | sudo k3s ctr images import -)"
  fi
done

# 2) MinIO: đúng thứ tự pod -> node + health -------------------------------------------------
for pair in $MINIO_EXPECT; do
  pod="${pair%%=*}"; want="${pair##*=}"
  got="$(kc get pod "$pod" -o jsonpath='{.spec.nodeName}' 2>/dev/null || true)"
  phase="$(kc get pod "$pod" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  if [[ "$got" == "$want" && "$phase" == "Running" ]]; then ok "$pod chạy trên $want"
  else bad "$pod trên '$got' (phase=$phase), cần '$want' -> chạy ./scripts/scale/01_fix_minio_order.sh"
  fi
done
code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 "$MINIO_NODEPORT_URL/minio/health/cluster" || true)"
if [[ "$code" == "200" ]]; then ok "MinIO cluster health = 200 ($MINIO_NODEPORT_URL)"
else bad "MinIO cluster health = '$code' (quorum chưa đủ / thứ tự drive sai / lệch giờ giữa các node?)"
fi
if kc logs minio-0 --tail=200 2>/dev/null | grep -qi "unexpected drive ordering"; then
  bad "log minio-0 có 'unexpected drive ordering' (sync.md lỗi #19)"
fi

# 3) Dịch vụ lõi ---------------------------------------------------------------------------
for d in iceberg-rest postgres spark-history; do
  ready="$(kc get deploy "$d" -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true)"
  if [[ "${ready:-0}" -ge 1 ]]; then ok "deploy/$d ready=$ready"; else bad "deploy/$d chưa ready"; fi
done

# 4) Không có app Spark nào đang chạy dở --------------------------------------------------------
running="$(kc get pod -l spark-role=driver --field-selector=status.phase=Running -o name 2>/dev/null || true)"
if [[ -z "$running" ]]; then ok "không có driver Spark nào đang chạy"
else bad "đang có driver chạy: $running (đợi xong hoặc xóa trước khi benchmark)"
fi

# 5) Silver large + exp còn nguyên (đếm qua Trino, khớp evidence/iceberg_row_counts.csv) ------
if [[ -z "$(trino_pod)" ]] || [[ "$(kc get deploy trino-coordinator -o jsonpath='{.spec.replicas}')" == "0" ]]; then
  note "Trino đang tắt -> bật tạm để đếm số dòng"
  trino_only_up
fi
expect="works=3971813 authors=6569764 work_authorships=14990926 work_citations=52240847 work_institutions=5203798 institutions=143455 topics=4516"
sql="SELECT 'works', count(*) FROM lake.silver.works"
for t in authors work_authorships work_citations work_institutions institutions topics; do
  sql+=" UNION ALL SELECT '$t', count(*) FROM lake.silver.$t"
done
if out="$(trino_sql "$sql" --output-format TSV 2>&1)"; then
  echo "$out" > "$LOG_DIR/preflight_silver_counts.tsv"
  for pair in $expect; do
    t="${pair%%=*}"; want="${pair##*=}"
    got="$(awk -F'\t' -v t="$t" '$1==t {print $2}' <<< "$out")"
    if [[ "$got" == "$want" ]]; then ok "lake.silver.$t = $got"; else bad "lake.silver.$t = '$got' (kỳ vọng $want)"; fi
  done
else
  bad "Trino query lỗi: $out"
fi
# Namespace tier đã có từ lần trước? (chỉ thông báo)
trino_sql "SHOW SCHEMAS FROM lake" --output-format TSV 2>/dev/null | tr '\n' ' ' | sed 's/^/  schemas: /' >&2 || true
echo >&2

# 6) Đồng hồ các node (MinIO/K8s nhạy lệch giờ; sync.md lỗi #18) ------------------------------
note "Tự kiểm tra trên mỗi VM: timedatectl show -p NTPSynchronized  (phải 'yes'), và cut -d' ' -f1 /proc/uptime hai lần cách 20 s"
note "Windows Update đã TẠM DỪNG trên cả 3 máy host chưa? (sync.md lỗi #21)"

log "=== PREFLIGHT xong: $fails mục FAIL ==="
[[ $fails -eq 0 ]] && mark_done preflight
exit "$fails"
