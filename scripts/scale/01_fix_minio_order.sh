#!/usr/bin/env bash
# =============================================================================
# 01_fix_minio_order.sh — đặt lại minio-0/1/2 về đúng node gốc (sync.md lỗi #19),
# KHÔNG đụng tới dữ liệu trên /data/minio/disk{1,2}.
#
# Vì sao: StatefulSet dùng hostPath + podAntiAffinity, nên sau khi 1 node reboot,
# K8s có thể xếp minio-N sang node khác -> drive của node đó không khớp vị trí trong
# format.json -> "unexpected drive ordering on pool". Cách sửa: cordon các node còn lại
# để mỗi ordinal chỉ có đúng 1 node hợp lệ, rồi scale 1 -> 2 -> 3.
#
#   ./scripts/scale/01_fix_minio_order.sh          # chỉ sửa nếu đang sai
#   FORCE=1 ./scripts/scale/01_fix_minio_order.sh  # làm lại từ đầu dù đang đúng
# =============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
need kubectl

# Đọc mapping mong muốn: POD_NODE[0]=k3s-node-2 ...
declare -a POD_NODE
for pair in $MINIO_EXPECT; do
  pod="${pair%%=*}"; node="${pair##*=}"
  idx="${pod##*-}"
  POD_NODE[$idx]="$node"
done

all_ok=1
for idx in 0 1 2; do
  got="$(kc get pod "minio-$idx" -o jsonpath='{.spec.nodeName}' 2>/dev/null || true)"
  log "minio-$idx: đang ở '$got', cần '${POD_NODE[$idx]}'"
  [[ "$got" == "${POD_NODE[$idx]}" ]] || all_ok=0
done
if [[ $all_ok -eq 1 && "${FORCE:-0}" != "1" ]]; then
  log "Thứ tự MinIO đã đúng, không làm gì."
  exit 0
fi

uncordon_all() { local n; for n in $NODES; do kubectl uncordon "$n" >/dev/null 2>&1 || true; done; }
trap 'uncordon_all; jobs -p | xargs -r kill 2>/dev/null || true' EXIT

wait_pod_on() {  # wait_pod_on minio-0 k3s-node-2
  local pod="$1" node="$2" i got ph
  for i in $(seq 1 60); do
    got="$(kc get pod "$pod" -o jsonpath='{.spec.nodeName}' 2>/dev/null || true)"
    ph="$(kc get pod "$pod" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
    if [[ "$got" == "$node" && "$ph" == "Running" ]]; then log "  $pod Running trên $node"; return 0; fi
    if [[ -n "$got" && "$got" != "$node" ]]; then die "$pod lại bị xếp lên $got (mong $node) — kiểm tra cordon"; fi
    sleep 5
  done
  die "$pod không Running trên $node sau 300 s"
}

log "Scale MinIO về 0 (dữ liệu trên hostPath giữ nguyên)..."
kc scale sts minio --replicas=0
for i in $(seq 1 60); do
  [[ -z "$(kc get pod -l app=minio -o name 2>/dev/null)" ]] && break
  sleep 5
done

# minio-0: chỉ để lại node đích của nó
for n in $NODES; do [[ "$n" == "${POD_NODE[0]}" ]] || kubectl cordon "$n" >/dev/null; done
kc scale sts minio --replicas=1
wait_pod_on minio-0 "${POD_NODE[0]}"

# minio-1: mở node đích của nó (node của minio-0 đã bị anti-affinity loại)
kubectl uncordon "${POD_NODE[1]}" >/dev/null
kc scale sts minio --replicas=2
wait_pod_on minio-1 "${POD_NODE[1]}"

# minio-2: mở node còn lại
kubectl uncordon "${POD_NODE[2]}" >/dev/null
kc scale sts minio --replicas=3
wait_pod_on minio-2 "${POD_NODE[2]}"
uncordon_all

log "Chờ MinIO ghép pool (health/cluster = 200)..."
for i in $(seq 1 60); do
  code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$MINIO_NODEPORT_URL/minio/health/cluster" || true)"
  if [[ "$code" == "200" ]]; then log "MinIO OK (200)."; exit 0; fi
  sleep 5
done
die "MinIO vẫn chưa healthy sau 300 s — xem: kubectl -n $NS logs minio-0 --tail=50"
