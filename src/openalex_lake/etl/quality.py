"""Data-quality checks for the Silver layer (docs/DATA_MODEL.md section 4.4).

Every check yields one row: (table_name, check_name, value, denominator, ratio, status, details).
status = ok | warn | fail | info. Rows are appended to Iceberg `<ns>.dq_report` together with one
`run_report` row holding the full ETL report as JSON, so the history survives driver pods.
"""

from __future__ import annotations

import datetime as dt
import json
import os


def _status(ratio: float | None, ok: float, warn: float, higher_is_better: bool = False) -> str:
    if ratio is None:
        return "info"
    if higher_is_better:
        return "ok" if ratio >= ok else ("warn" if ratio >= warn else "fail")
    return "ok" if ratio <= ok else ("warn" if ratio <= warn else "fail")


def _row(table, check, value, denominator=None, status=None, details=None, ok=None, warn=None,
         higher_is_better=False):
    ratio = (value / denominator) if denominator else None
    if status is None:
        status = _status(ratio, ok, warn, higher_is_better) if ok is not None else "info"
    return {"table_name": table, "check_name": check, "value": int(value),
            "denominator": None if denominator is None else int(denominator),
            "ratio": None if ratio is None else round(ratio, 6), "status": status,
            "details": None if details is None else json.dumps(details, ensure_ascii=False)}


def run_checks(spark, ns: str, report: dict) -> list[dict]:
    def one(sql: str):
        return spark.sql(sql).collect()[0]

    checks: list[dict] = []
    stage = report.get("works_stage")
    if stage:
        n = stage["bronze_rows"]
        checks.append(_row("bronze.works", "rows_parsed", n, details={"tier": report["tier"]}))
        for reason, cnt in sorted(stage["by_reason"].items()):
            if reason != "ok":
                checks.append(_row("bronze.works", f"excluded_{reason}", cnt, n))
        checks.append(_row("bronze.works", "duplicate_versions", stage["duplicate_rows"], n, ok=0.0, warn=0.01))

    for name, t in report["tables"].items():
        checks.append(_row(f"silver.{name}", "rows", t["rows"],
                           details={"data_files": t.get("data_files"), "data_bytes": t.get("data_bytes")}))

    w, wa, wi = f"{ns}.works", f"{ns}.work_authorships", f"{ns}.work_institutions"
    wt, wc, au = f"{ns}.work_topics", f"{ns}.work_citations", f"{ns}.authors"
    inst, src, top = f"{ns}.institutions", f"{ns}.sources", f"{ns}.topics"

    r = one(f"""SELECT COUNT(*) n, COUNT(DISTINCT work_id) d,
                       SUM(CASE WHEN publication_date IS NULL THEN 1 ELSE 0 END) no_date,
                       SUM(CASE WHEN cited_by_count < 0 THEN 1 ELSE 0 END) neg_cites,
                       SUM(CASE WHEN primary_topic_id IS NULL THEN 1 ELSE 0 END) no_topic,
                       SUM(CASE WHEN source_id IS NULL THEN 1 ELSE 0 END) no_source,
                       MAX(authors_count) max_authors, MAX(institutions_distinct_count) max_insts
                FROM {w}""")
    n_works = r["n"] or 0
    checks += [
        _row("silver.works", "pk_duplicates", n_works - r["d"], n_works, ok=0.0, warn=0.0),
        _row("silver.works", "null_publication_date", r["no_date"] or 0, n_works, ok=0.01, warn=0.05),
        _row("silver.works", "negative_cited_by_count", r["neg_cites"] or 0, n_works, ok=0.0, warn=0.0),
        _row("silver.works", "null_primary_topic", r["no_topic"] or 0, n_works),
        _row("silver.works", "null_source", r["no_source"] or 0, n_works),
    ]
    years = spark.sql(f"SELECT publication_year y, COUNT(*) c FROM {w} GROUP BY 1 ORDER BY 1").collect()
    checks.append(_row("silver.works", "year_distribution", n_works,
                       details={str(x["y"]): x["c"] for x in years}))
    top_mega = spark.sql(f"""SELECT work_id, institutions_distinct_count insts, authors_count authors,
                                    publication_year FROM {w}
                             ORDER BY institutions_distinct_count DESC, authors_count DESC LIMIT 5""").collect()
    checks.append(_row("silver.works", "skew_max_institutions_per_work", r["max_insts"] or 0,
                       details=[x.asDict() for x in top_mega]))
    checks.append(_row("silver.works", "skew_max_authors_per_work", r["max_authors"] or 0))

    def orphan(table, label, sql_missing, sql_total, ok=0.01, warn=0.05):
        missing, total = one(sql_missing)[0] or 0, one(sql_total)[0] or 0
        checks.append(_row(table, label, missing, total, ok=ok, warn=warn))

    orphan("silver.works", "orphan_source_id",
           f"SELECT COUNT(*) FROM {w} x LEFT ANTI JOIN {src} s ON x.source_id = s.source_id "
           f"WHERE x.source_id IS NOT NULL",
           f"SELECT COUNT(*) FROM {w} WHERE source_id IS NOT NULL")
    orphan("silver.works", "orphan_primary_topic_id",
           f"SELECT COUNT(*) FROM {w} x LEFT ANTI JOIN {top} t ON x.primary_topic_id = t.topic_id "
           f"WHERE x.primary_topic_id IS NOT NULL",
           f"SELECT COUNT(*) FROM {w} WHERE primary_topic_id IS NOT NULL")
    orphan("silver.work_authorships", "orphan_institution_id",
           f"SELECT COUNT(*) FROM {wa} x LEFT ANTI JOIN {inst} i ON x.institution_id = i.institution_id "
           f"WHERE x.institution_id IS NOT NULL",
           f"SELECT COUNT(*) FROM {wa} WHERE institution_id IS NOT NULL")
    orphan("silver.work_topics", "orphan_topic_id",
           f"SELECT COUNT(*) FROM {wt} x LEFT ANTI JOIN {top} t ON x.topic_id = t.topic_id",
           f"SELECT COUNT(*) FROM {wt}")

    r = one(f"""SELECT COUNT(*) n, SUM(CASE WHEN author_id IS NULL THEN 1 ELSE 0 END) no_author,
                       COUNT(DISTINCT author_id) authors FROM {wa}""")
    # OpenAlex itself leaves ~3-6% of authorships unresolved (author.id = null, raw name only).
    # They are kept: institution / country statistics still use them; author joins skip them.
    checks.append(_row("silver.work_authorships", "null_author_id", r["no_author"] or 0, r["n"],
                       ok=0.08, warn=0.15, details={"note": "unresolved authors in source (author.id null)"}))
    if "authors" in report["tables"]:
        found = one(f"SELECT COUNT(*) FROM {au}")[0]
        checks.append(_row("silver.authors", "author_coverage", found, r["authors"], ok=0.99, warn=0.90,
                           higher_is_better=True,
                           details={"authors_files_read": report.get("authors_files")}))

    dup_pairs = one(f"SELECT COUNT(*) - COUNT(DISTINCT work_id, institution_id) FROM {wi}")[0] or 0
    n_wi = one(f"SELECT COUNT(*) FROM {wi}")[0]
    checks.append(_row("silver.work_institutions", "pk_duplicates", dup_pairs, n_wi, ok=0.0, warn=0.001))

    n_cit = one(f"SELECT COUNT(*) FROM {wc}")[0]
    in_subset = one(f"SELECT COUNT(*) FROM {wc} c LEFT SEMI JOIN {w} x ON c.cited_work_id = x.work_id")[0]
    checks.append(_row("silver.work_citations", "cited_in_subset", in_subset, n_cit))
    return checks


def write_report(spark, ns: str, report: dict, local_path: str | None) -> None:
    text = json.dumps(report, indent=2, ensure_ascii=False, default=str)
    if local_path:
        os.makedirs(os.path.dirname(os.path.abspath(local_path)), exist_ok=True)
        with open(local_path, "w", encoding="utf-8") as f:
            f.write(text)
    for c in report.get("checks", []):
        flag = {"ok": " ", "info": " ", "warn": "!", "fail": "X"}[c["status"]]
        ratio = "" if c["ratio"] is None else f" ({c['ratio']:.4%})"
        print(f"  [{flag}] {c['table_name']:<26} {c['check_name']:<34} {c['value']:>14,}{ratio}")

    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    base = {"run_id": report["run_id"], "run_ts": now, "tier": report["tier"]}
    records = [{**base, **c} for c in report.get("checks", [])]
    records.append({**base, "table_name": "*", "check_name": "run_report",
                    "value": int(report.get("elapsed_seconds", 0)), "denominator": None, "ratio": None,
                    "status": "info", "details": text})
    table = f"{ns}.dq_report"
    target = spark.table(table).schema
    df = spark.createDataFrame([tuple(r.get(f.name) for f in target) for r in records], schema=target)
    df.writeTo(table).append()
