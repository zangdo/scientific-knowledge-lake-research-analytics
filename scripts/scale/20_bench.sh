#!/usr/bin/env bash
# =============================================================================
# 20_bench.sh — chạy E2 (join5, inst_collab, cite_flow) trên 1 tier với N executor.
#
#   ./scripts/scale/20_bench.sh <tên-bước> <tier> <executors> [tham số harness thêm...]
#   ví dụ:
#     ./scripts/scale/20_bench.sh e2-large-x3 large 3
#     REPEAT=2 ./scripts/scale/20_bench.sh e2-large-x1 large 1
#     WORKLOADS=inst_collab,cite_flow REPEAT=1 VERIFY=0 LABEL=scale:exec=3:drift \
#       ./scripts/scale/20_bench.sh drift-large-x3 large 3
#
# Biến môi trường (thêm EXPERIMENTS=E4 VARIANTS=... để chạy lại thí nghiệm khác):
#   REPEAT (3)  WARMUP (1)  VERIFY (1 nếu tier=large, 0 nếu tier nhỏ — checksum chỉ so được
#   giữa các biến thể CÙNG dữ liệu)  WORKLOADS (cả 3)  LABEL (scale:exec=<N>)  FORCE (0)
# Kết quả: thêm dòng vào lake.bench.runs (label/tier như trên) + log trong benchmarks/results/scale/logs.
# =============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
need kubectl

[[ $# -ge 3 ]] || die "cách dùng: $0 <tên-bước> <tier> <executors> [args...]"
step="$1"; tier="$2"; execs="$3"; shift 3

if is_done "$step" && [[ "${FORCE:-0}" != "1" ]]; then
  log "[$step] đã xong lúc $(cat "$DONE_DIR/$step"), bỏ qua (FORCE=1 để chạy lại)"
  exit 0
fi

if [[ "$tier" == "large" ]]; then silver="silver"; default_verify=1; else silver="silver_$tier"; default_verify=0; fi
REPEAT="${REPEAT:-3}"
WARMUP="${WARMUP:-1}"
VERIFY="${VERIFY:-$default_verify}"
EXPERIMENTS="${EXPERIMENTS:-E2}"
WORKLOADS="${WORKLOADS:-}"
VARIANTS="${VARIANTS:-}"
LABEL="${LABEL:-scale:exec=$execs}"

args=(run --experiments "$EXPERIMENTS" --tier "$tier" --silver "$silver"
      --repeat "$REPEAT" --warmup "$WARMUP" --label "$LABEL")
[[ -n "$WORKLOADS" ]] && args+=(--workloads "$WORKLOADS")
[[ -n "$VARIANTS" ]] && args+=(--variants "$VARIANTS")
[[ "$VERIFY" == "1" ]] && args+=(--verify)
args+=("$@")

log "[$step] $EXPERIMENTS tier=$tier silver=$silver executors=$execs repeat=$REPEAT warmup=$WARMUP verify=$VERIFY workloads=${WORKLOADS:-all} variants=${VARIANTS:-all} label=$LABEL"
services_down
tag="$(mk_tag "$step")"
t0="$(date +%s)"
submit_and_wait "$tag" "$execs" jobs/bench.py "${args[@]}" || die "[$step] thất bại — xem $LOG_DIR/$tag.driver.log"
log "[$step] tổng thời gian bước: $(( ($(date +%s) - t0) / 60 )) phút"
mark_done "$step"
