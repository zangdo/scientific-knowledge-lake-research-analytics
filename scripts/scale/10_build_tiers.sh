#!/usr/bin/env bash
# =============================================================================
# 10_build_tiers.sh — dựng Silver cho các tier nhỏ (mặc định: micro small medium) vào
# namespace riêng lake.silver_<tier>, KHÔNG đụng lake.silver (large) đang có.
#
#   ./scripts/scale/10_build_tiers.sh                 # micro small medium
#   TIERS="small medium" ./scripts/scale/10_build_tiers.sh
#   AUTHORS_MODE=etl ./scripts/scale/10_build_tiers.sh  # đọc lại authors từ Bronze (chậm, ~15-30 phút/tier)
#
# Cách làm (mặc định AUTHORS_MODE=trino):
#   1) Spark ETL Bronze -> Silver chỉ cho 4 bảng fact mà E2 dùng (works, work_authorships,
#      work_institutions, work_citations), đọc đúng manifest_<tier>.json.
#   2) Trino chép 3 bảng dimension (giống hệt mọi tier vì dùng chung manifest_dimensions.json)
#      và authors = silver.authors SEMI-JOIN author_id của tier.
#      Tương đương 100% với đường ETL vì: tier lồng nhau (micro ⊆ small ⊆ medium ⊆ large, đã
#      kiểm manifest) và large có duplicate_versions = 0 -> mỗi work của tier nhỏ là đúng bản
#      ghi đó trong large. Script kiểm lại giả định này (works tier ⊄ large phải = 0).
#   Tiết kiệm ~45 phút so với đọc lại 517 file authors Parquet (lần large mất 3,303 s).
# =============================================================================
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
need kubectl

TIERS="${TIERS:-micro small medium}"
AUTHORS_MODE="${AUTHORS_MODE:-trino}"
FACTS="works,work_authorships,work_institutions,work_citations"

# --------------------------------------------------------------------------- 1) Spark ETL
services_down
for tier in $TIERS; do
  if is_done "etl-$tier" && [[ "${FORCE:-0}" != "1" ]]; then
    log "[etl-$tier] đã làm trước đó ($(cat "$DONE_DIR/etl-$tier")), bỏ qua (FORCE=1 để làm lại)"
    continue
  fi
  tables="$FACTS"
  if [[ "$AUTHORS_MODE" == "etl" ]]; then tables="institutions,topics,$FACTS,authors"; fi
  tag="$(mk_tag "etl-$tier")"
  submit_and_wait "$tag" 3 jobs/silver.py \
      --tier "$tier" --namespace "silver_$tier" --tables "$tables" --no-dq \
    || die "ETL $tier thất bại — xem $LOG_DIR/$tag.driver.log"
  grep -E "wrote |works staged|done in" "$LOG_DIR/$tag.driver.log" | sed "s/^/[etl-$tier] /" >&2 || true
  mark_done "etl-$tier"
done

# --------------------------------------------------------------------------- 2) Trino: dims + authors
trino_only_up
sizes="$OUT_DIR/tier_sizes.tsv"
printf 'tier\ttable\trows\tdata_files\tdata_bytes\n' > "$sizes"

table_size_rows() {  # table_size_rows <tier> <namespace>
  local tier="$1" ns="$2" t sql
  for t in works work_authorships work_institutions work_citations authors institutions topics; do
    sql="SELECT '$tier', '$t', (SELECT count(*) FROM lake.$ns.$t),
                (SELECT count(*) FROM lake.$ns.\"$t\$files\"),
                (SELECT coalesce(sum(file_size_in_bytes), 0) FROM lake.$ns.\"$t\$files\")"
    trino_sql "$sql" --output-format TSV >> "$sizes"
  done
}

for tier in $TIERS; do
  ns="silver_$tier"
  if [[ "$AUTHORS_MODE" == "trino" ]]; then
    log "[dims-$tier] chép institutions/topics/sources + authors (semi-join) bằng Trino..."
    trino_sql "
      DELETE FROM lake.$ns.institutions;
      INSERT INTO lake.$ns.institutions SELECT * FROM lake.silver.institutions;
      DELETE FROM lake.$ns.topics;
      INSERT INTO lake.$ns.topics SELECT * FROM lake.silver.topics;
      DELETE FROM lake.$ns.sources;
      INSERT INTO lake.$ns.sources SELECT * FROM lake.silver.sources;
      DELETE FROM lake.$ns.authors;
      SET SESSION join_distribution_type = 'PARTITIONED';
      INSERT INTO lake.$ns.authors
      SELECT a.* FROM lake.silver.authors a
      JOIN (SELECT DISTINCT author_id FROM lake.$ns.work_authorships WHERE author_id IS NOT NULL) u
        ON a.author_id = u.author_id;
    " > "$LOG_DIR/dims-$tier.trino.log" 2>&1 \
      || die "Trino chép dims/authors cho $tier lỗi — xem $LOG_DIR/dims-$tier.trino.log (có thể chạy lại với AUTHORS_MODE=etl FORCE=1)"
  fi

  # Kiểm tra: tier phải nằm trọn trong large; độ phủ authors ~ 99.98% như large
  orphan="$(trino_sql "SELECT count(*) FROM lake.$ns.works t LEFT JOIN lake.silver.works l
                       ON t.work_id = l.work_id WHERE l.work_id IS NULL" --output-format TSV)"
  cov="$(trino_sql "SELECT count(DISTINCT wa.author_id), count(DISTINCT a.author_id)
                    FROM lake.$ns.work_authorships wa LEFT JOIN lake.$ns.authors a ON wa.author_id = a.author_id
                    WHERE wa.author_id IS NOT NULL" --output-format TSV)"
  log "[check-$tier] works không có trong large = $orphan (phải = 0); authors dùng/tìm thấy = $cov"
  [[ "$orphan" == "0" ]] || die "$tier có $orphan works không nằm trong large -> giả định lồng nhau sai, dùng AUTHORS_MODE=etl FORCE=1"
  table_size_rows "$tier" "$ns"
done
table_size_rows large silver

# Báo cáo thời gian ETL từng tier (run_report do openalex-silver ghi vào <ns>.dq_report)
for tier in $TIERS; do
  trino_sql "SELECT details FROM lake.silver_$tier.dq_report WHERE check_name = 'run_report'
             ORDER BY run_ts DESC LIMIT 1" --output-format TSV_HEADER > "$OUT_DIR/etl_run_report_$tier.tsv" 2>/dev/null || true
done

log "Kích thước từng tier:"
column -t -s $'\t' "$sizes" >&2 2>/dev/null || cat "$sizes" >&2
services_down
mark_done build-tiers
log "XONG dựng tier: $TIERS"
