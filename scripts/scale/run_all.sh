#!/usr/bin/env bash
# =============================================================================
# run_all.sh — chạy đợt bổ sung Scale theo thứ tự ưu tiên; chạy lại được tiếp từ chỗ dừng
# (mỗi bước xong ghi dấu ở benchmarks/results/scale/logs/done/).
#
#   tmux new -s scale                               # trên VM Master k3s-node-3
#   ./scripts/scale/run_all.sh                      # gói RÚT GỌN (mặc định, ~2.5-3 h)
#   PROFILE=full ./scripts/scale/run_all.sh         # gói ĐẦY ĐỦ (~6 h)
#   EXTRA="e5b e4-c1c2 e1a-more" ./scripts/scale/run_all.sh  # thêm mục tùy chọn (chạy cuối, trước export)
#   ./scripts/scale/run_all.sh e2-large-x2          # chỉ chạy vài bước
#   FORCE=1 ./scripts/scale/run_all.sh e5b          # làm lại 1 bước đã xong
#
# PROFILE=lite (mặc định): tier small, medium (+ large có sẵn); 1 warmup + 2 lần đo; không verify;
#                          scale-out chỉ inst_collab + cite_flow (bỏ join5 ~ nửa thời gian 1 vòng).
# PROFILE=full           : tier micro, small, medium; 1 warmup + 3 lần đo; verify trên large;
#                          scale-out đủ 3 workload.
# Mục tùy chọn (EXTRA): e5b (~10'): kill executor giữa shuffle -> FetchFailed + stage retry
#                       e4-c1c2 (~20'): chạy lại E4 layout C1/C2 với 3 executor (lần cũ chỉ còn 4 core)
#                       e1a-more (~12'): E1a smj/shj/bhj thêm 5 lần đo (bhj vs shj đang trong nhiễu)
# =============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
need kubectl

PROFILE="${PROFILE:-lite}"
EXTRA="${EXTRA:-}"
if [[ "$PROFILE" == "full" ]]; then
  TIERS="${TIERS:-micro small medium}"
  export REPEAT="${REPEAT:-3}" WARMUP="${WARMUP:-1}"
  LARGE_VERIFY="${LARGE_VERIFY:-1}"
  SCALEOUT_WL="${SCALEOUT_WL:-join5,inst_collab,cite_flow}"
  EST="preflight 5' | smoke 4' | build-tiers ~55' | large-x3 ~35' | tiers ~25' | x2 ~50' | x1 ~95' | drift 9' | export 5'  => ~5.5 h"
else
  TIERS="${TIERS:-small medium}"
  export REPEAT="${REPEAT:-2}" WARMUP="${WARMUP:-1}"
  LARGE_VERIFY="${LARGE_VERIFY:-0}"
  SCALEOUT_WL="${SCALEOUT_WL:-inst_collab,cite_flow}"
  EST="preflight 5' | smoke 4' | build-tiers ~50' | large-x3 ~20' | medium ~9' | small ~4' | x2 ~15' | x1 ~27' | drift 7' | export 5'  => ~2.5 h (+ bật cụm ~30')"
fi
export TIERS

BASE_STEPS="preflight smoke build-tiers e2-large-x3 e2-medium-x3 e2-small-x3 e2-micro-x3 e2-large-x2 e2-large-x1 drift-large-x3"
ALL_STEPS="$BASE_STEPS $EXTRA export"
STEPS="${*:-$ALL_STEPS}"

has_tier() { [[ " $TIERS " == *" $1 "* ]]; }

run_step() {
  local s="$1"
  log "################ BƯỚC: $s (PROFILE=$PROFILE) ################"
  case "$s" in
    preflight)
      bash "$SCALE_DIR/00_preflight.sh" || die "preflight còn mục FAIL — sửa xong rồi chạy lại (MinIO sai thứ tự: 01_fix_minio_order.sh)"
      ;;
    smoke)
      # 1 lần inst_collab (~40 s), không ghi vào bench.runs: kiểm tra submit, pod template, 3 executor/3 node
      WORKLOADS=inst_collab REPEAT=1 WARMUP=0 VERIFY=0 LABEL=smoke \
        bash "$SCALE_DIR/20_bench.sh" smoke large 3 --results-table none \
        || die "smoke test thất bại — đừng chạy tiếp; xem logs/ (submit-*.log, *.placement.txt)"
      ;;
    build-tiers) bash "$SCALE_DIR/10_build_tiers.sh" ;;
    # large 3 executor: điểm 'large' của data scale VÀ mốc T(3) của scale-out -> đủ 3 workload
    e2-large-x3) VERIFY="$LARGE_VERIFY" bash "$SCALE_DIR/20_bench.sh" e2-large-x3 large 3 ;;
    e2-medium-x3) if has_tier medium; then bash "$SCALE_DIR/20_bench.sh" e2-medium-x3 medium 3; fi ;;
    e2-small-x3)  if has_tier small;  then bash "$SCALE_DIR/20_bench.sh" e2-small-x3 small 3; fi ;;
    e2-micro-x3)  if has_tier micro;  then bash "$SCALE_DIR/20_bench.sh" e2-micro-x3 micro 3; fi ;;
    e2-large-x2)
      VERIFY="$LARGE_VERIFY" WORKLOADS="$SCALEOUT_WL" bash "$SCALE_DIR/20_bench.sh" e2-large-x2 large 2 ;;
    e2-large-x1)
      VERIFY="$LARGE_VERIFY" WORKLOADS="$SCALEOUT_WL" bash "$SCALE_DIR/20_bench.sh" e2-large-x1 large 1 ;;
    drift-large-x3)
      WORKLOADS=inst_collab,cite_flow REPEAT=1 WARMUP=1 VERIFY=0 LABEL=scale:exec=3:drift \
        bash "$SCALE_DIR/20_bench.sh" drift-large-x3 large 3
      ;;
    e5b) bash "$SCALE_DIR/30_e5_midshuffle.sh" ;;
    e4-c1c2)
      EXPERIMENTS=E4 VARIANTS=C1_year_domain,C2_bucket32 REPEAT=3 WARMUP=1 VERIFY=1 LABEL=rerun:E4:exec=3 \
        bash "$SCALE_DIR/20_bench.sh" e4-c1c2 large 3
      ;;
    e1a-more)
      # bhj vs shj đang nằm trong nhiễu (n=3) -> 1 warmup + 5 lần đo, cùng buổi (không gộp với số 10/12)
      EXPERIMENTS=E1a REPEAT=5 WARMUP=1 VERIFY=1 LABEL=rerun:E1a:exec=3 \
        bash "$SCALE_DIR/20_bench.sh" e1a-more large 3
      ;;
    export) bash "$SCALE_DIR/40_export.sh" ;;
    *) die "không biết bước '$s' (các bước: $BASE_STEPS e5b e4-c1c2 e1a-more export)" ;;
  esac
}

log "Bắt đầu run_all (PROFILE=$PROFILE, TIERS='$TIERS', REPEAT=$REPEAT, EXTRA='$EXTRA'): $STEPS"
log "Ước lượng: $EST"
t_all="$(date +%s)"
for s in $STEPS; do
  t0="$(date +%s)"
  run_step "$s" || true
  log "bước $s: $(( ($(date +%s) - t0) / 60 )) phút"
done
log "HẾT run_all sau $(( ($(date +%s) - t_all) / 60 )) phút. Các bước đã xong: $(ls "$DONE_DIR" | tr '\n' ' ')"
