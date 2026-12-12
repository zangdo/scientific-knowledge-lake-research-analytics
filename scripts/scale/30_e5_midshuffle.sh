#!/usr/bin/env bash
# =============================================================================
# 30_e5_midshuffle.sh — E5b: chạy E2.cite_flow trên large (3 executor, --verify) và kill 1
# executor GIỮA lúc stage reduce đang đọc shuffle -> kỳ vọng thấy FetchFailed + stage retry.
#
#   ./scripts/scale/30_e5_midshuffle.sh
#   KILL_FRAC=0.4 ./scripts/scale/30_e5_midshuffle.sh     # kill muộn hơn (40% task của stage)
#
# Kết quả: dòng label=E5b_midshuffle trong lake.bench.runs (stage_retries, failed_tasks, checksum)
#          + logs/<tag>.kill.json (timeline: kill -> lost -> executor thay thế -> stage retry)
#          + logs/<tag>.executors.csv (số executor Running theo thời gian)
# =============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
need kubectl
[[ -n "$PY" ]] || die "cần python3 (chỉ thư viện chuẩn) để chạy e5_killer.py"

step="e5b-midshuffle"
if is_done "$step" && [[ "${FORCE:-0}" != "1" ]]; then
  log "[$step] đã xong lúc $(cat "$DONE_DIR/$step"), bỏ qua (FORCE=1 để chạy lại)"
  exit 0
fi

services_down
tag="$(mk_tag "$step")"
# Killer chạy nền: tự chờ driver của đúng tag này rồi canh thời điểm.
# shellcheck disable=SC2086
$PY "$SCALE_DIR/e5_killer.py" --ns "$NS" --tag "$tag" \
    --min-complete-frac "${KILL_FRAC:-0.25}" --out "$LOG_DIR/$tag.kill.json" \
    > "$LOG_DIR/$tag.killer.log" 2>&1 &
killer_pid=$!

submit_and_wait "$tag" 3 jobs/bench.py run --experiments E2 --workloads cite_flow \
    --tier large --silver silver --repeat 1 --warmup 0 --verify --label E5b_midshuffle \
  || warn "[$step] app kết thúc không thành công (xem log) — vẫn lưu timeline"

wait "$killer_pid" || true
cat "$LOG_DIR/$tag.killer.log" >&2
if grep -q '"stage_retry"' "$LOG_DIR/$tag.kill.json" 2>/dev/null; then
  log "[$step] CÓ stage retry sau khi kill -> đủ bằng chứng recompute theo lineage."
  mark_done "$step"
elif grep -q '"killed"' "$LOG_DIR/$tag.kill.json" 2>/dev/null; then
  warn "[$step] đã kill nhưng KHÔNG thấy stage retry. Chạy lại với KILL_FRAC lớn hơn (vd 0.5): FORCE=1 KILL_FRAC=0.5 $0"
  mark_done "$step"
else
  warn "[$step] killer không bắt được cửa sổ kill (xem $LOG_DIR/$tag.killer.log). Thử KILL_FRAC=0.1 FORCE=1 $0"
fi
