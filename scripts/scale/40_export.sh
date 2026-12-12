#!/usr/bin/env bash
# =============================================================================
# 40_export.sh — bật lại Trino + Superset, xuất kết quả ra benchmarks/results/scale/:
#   bench_runs_scale.csv  : các run mới (label 'scale:%' và 'E5b_midshuffle')
#   bench_runs_all.csv    : toàn bộ lake.bench.runs (141 run cũ + run mới), để đối chiếu
#   evidence_nodes.txt / evidence_pods.txt : trạng thái cụm lúc xuất
# Rồi chạy 50_check.py để in bảng tóm tắt + cảnh báo.
# =============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
need kubectl

services_up 1 2 1

trino_sql "SELECT * FROM lake.bench.runs
           WHERE label LIKE 'scale:%' OR label LIKE 'rerun:%' OR label = 'E5b_midshuffle'
           ORDER BY run_ts" --output-format CSV_HEADER > "$OUT_DIR/bench_runs_scale.csv"
trino_sql "SELECT * FROM lake.bench.runs ORDER BY run_ts" --output-format CSV_HEADER > "$OUT_DIR/bench_runs_all.csv"
log "đã xuất -> $OUT_DIR/bench_runs_scale.csv và bench_runs_all.csv"

kubectl get nodes -o wide > "$OUT_DIR/evidence_nodes.txt" 2>&1 || true
kc get pods -o wide > "$OUT_DIR/evidence_pods.txt" 2>&1 || true
kc get pods -l spark-role=driver -o wide --sort-by=.metadata.creationTimestamp > "$OUT_DIR/evidence_drivers.txt" 2>&1 || true

if [[ -n "$PY" ]]; then
  # shellcheck disable=SC2086
  $PY "$SCALE_DIR/50_check.py" "$OUT_DIR/bench_runs_scale.csv" | tee "$OUT_DIR/check_summary.txt" >&2 || true
else
  warn "không có python3 -> bỏ qua 50_check.py (chạy sau trên Windows: py -3 scripts/scale/50_check.py ...)"
fi
mark_done export
log "XONG export. Mở Superset: http://192.168.1.242:30888 (admin/admin), Spark History: http://192.168.1.242:31808"
