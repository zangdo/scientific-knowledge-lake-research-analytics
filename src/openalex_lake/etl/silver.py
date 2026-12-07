"""Bronze -> Silver ETL (PySpark + Iceberg).

Reads the Bronze files listed in manifests/manifest_<tier>.json (+ manifest_dimensions.json),
parses JSONL with an explicit projection schema, normalises IDs, explodes nested arrays into bridge
tables and overwrites the Silver Iceberg tables defined in sql/ddl/silver.sql.

    uv run --extra spark openalex-silver --tier micro --bronze-root file:///data/bronze/openalex/2026-10-14
    spark-submit ... jobs/silver.py --tier large            # on K3s (Bronze root from LAKE_BRONZE_ROOT)

Works pipeline (one JSON pass, one shuffle):
    JSON (projection) -> reason flag -> repartition(work_id) -> keep latest version per work_id
    -> persist -> works / work_authorships / work_institutions / work_topics / work_citations
Scope `research` (default) keeps the manifest's "eligible" rule: 2015 <= year <= 2025, core research
types, not xpac, not paratext. Scope `year` keeps every type in the year range. Excluded rows are
counted per reason in the data-quality report.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import time
import uuid

from ..bronze import TIERS, default_bronze_root, tier_inputs, tier_totals
from ..manifest import CORE_TYPES
from ..resources import retarget, split_sql, sql_path
from ..spark import catalog_name, get_spark, run_sql_script

YEAR_MIN, YEAR_MAX = 2015, 2025
FACT_TABLES = ("works", "work_authorships", "work_institutions", "work_topics", "work_citations")
DIM_TABLES = ("institutions", "sources", "topics", "authors")
SILVER_TABLES = FACT_TABLES + DIM_TABLES


def log(msg: str) -> None:
    print(f"[{dt.datetime.now():%H:%M:%S}] {msg}", flush=True)


# ----------------------------------------------------------------------------------- expressions
def _f():
    from pyspark.sql import functions as F
    return F


def oa_id(col):
    """https://openalex.org/W123 -> W123 (also I/S/T/A/P ids)."""
    F = _f()
    return F.regexp_replace(col, r"^https://openalex\.org/", "")


def num_id(col):
    """https://openalex.org/fields/27 -> '27' (domain/field/subfield keep the number only)."""
    F = _f()
    x = F.regexp_extract(col, r"(\d+)$", 1)
    return F.when(x != "", x)


def iso_date(col):
    F = _f()
    return F.to_date(F.substring(col.cast("string"), 1, 10))


def size0(col):
    F = _f()
    return F.when(col.isNull(), F.lit(0)).otherwise(F.size(col))


def latest_by(df, key: str, order_col: str = "updated_date"):
    from pyspark.sql import Window
    F = _f()
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc_nulls_last())
    return (df.where(F.col(key).isNotNull()).withColumn("_rn", F.row_number().over(w))
            .where("_rn = 1").drop("_rn"))


# ----------------------------------------------------------------------------------- works
def stage_works(spark, paths: list[str], scope: str):
    """Parse works once; flag exclusion reason; keep the latest version per work_id; persist."""
    from pyspark import StorageLevel
    from pyspark.sql import Window

    from ..schemas import WORKS
    F = _f()

    raw = spark.read.schema(WORKS).json(paths)
    parsed = raw.select(
        oa_id(F.col("id")).alias("work_id"),
        F.regexp_replace("doi", r"^https://doi\.org/", "").alias("doi"),
        "title", "publication_year", "publication_date", "type", "language",
        "is_xpac", "is_retracted", "is_paratext", "cited_by_count", "fwci",
        "open_access", "primary_location", "primary_topic", "topics", "authorships", "referenced_works",
        F.col("updated_date").alias("_updated_raw"),
        F.regexp_extract(F.input_file_name(), r"(updated_date=[^/]+/[^/]+)$", 1).alias("_source_file"),
    )
    year_ok = F.col("publication_year").between(YEAR_MIN, YEAR_MAX)
    reason = F.when(F.col("work_id").isNull() | (F.col("work_id") == ""), "null_id") \
              .when(F.col("publication_year").isNull() | ~year_ok, "year_out_of_range")
    if scope == "research":
        reason = reason.when(~F.col("type").isin(*sorted(CORE_TYPES)) | F.col("type").isNull(), "type_excluded") \
                       .when(F.coalesce(F.col("is_xpac"), F.lit(False)), "xpac") \
                       .when(F.coalesce(F.col("is_paratext"), F.lit(False)), "paratext")
    staged = parsed.withColumn("_reason", reason.otherwise("ok"))
    # excluded rows only feed counters -> drop their heavy nested columns before caching
    for c in ("authorships", "topics", "referenced_works"):
        staged = staged.withColumn(c, F.when(F.col("_reason") == "ok", F.col(c)))
    w = Window.partitionBy("work_id").orderBy(F.col("_updated_raw").desc_nulls_last(),
                                              F.col("_source_file").desc())
    staged = staged.repartition("work_id").withColumn("_rn", F.row_number().over(w))
    return staged.persist(StorageLevel.MEMORY_AND_DISK)


def works_stats(staged) -> dict:
    F = _f()
    rows = (staged.groupBy("_reason")
            .agg(F.count(F.lit(1)).alias("rows"),
                 F.sum(F.when((F.col("_rn") > 1) & (F.col("_reason") != "null_id"), 1).otherwise(0))
                 .alias("dup_rows"))
            .collect())
    by_reason = {r["_reason"]: int(r["rows"]) for r in rows}
    return {
        "bronze_rows": sum(by_reason.values()),
        "by_reason": by_reason,
        "duplicate_rows": sum(int(r["dup_rows"]) for r in rows),
        "duplicate_rows_ok": sum(int(r["dup_rows"]) for r in rows if r["_reason"] == "ok"),
    }


def build_facts(clean) -> dict:
    """DataFrames for the 5 fact/bridge tables from the cleaned, de-duplicated works."""
    F = _f()
    inst_structs = F.flatten(F.filter(F.transform("authorships", lambda a: a["institutions"]),
                                      lambda x: x.isNotNull()))
    inst_ids = F.array_distinct(F.filter(F.transform(inst_structs, lambda i: i["id"]),
                                         lambda x: x.isNotNull()))
    countries = F.array_distinct(F.flatten(F.filter(F.transform("authorships", lambda a: a["countries"]),
                                                    lambda x: x.isNotNull())))
    works = clean.select(
        "work_id", "doi", "title", "publication_year",
        iso_date(F.col("publication_date")).alias("publication_date"),
        "type", "language", "is_xpac", "is_retracted", "is_paratext", "cited_by_count", "fwci",
        size0(F.array_distinct("referenced_works")).alias("referenced_works_count"),
        size0(F.col("authorships")).alias("authors_count"),
        size0(inst_ids).alias("institutions_distinct_count"),
        size0(countries).alias("countries_distinct_count"),
        F.col("open_access.is_oa").alias("is_oa"),
        F.col("open_access.oa_status").alias("oa_status"),
        oa_id(F.col("primary_location.source.id")).alias("source_id"),
        oa_id(F.col("primary_topic.id")).alias("primary_topic_id"),
        num_id(F.col("primary_topic.subfield.id")).alias("primary_subfield_id"),
        num_id(F.col("primary_topic.field.id")).alias("primary_field_id"),
        num_id(F.col("primary_topic.domain.id")).alias("primary_domain_id"),
        iso_date(F.col("_updated_raw")).alias("updated_date"),
        "_source_file",
    )

    au = clean.select("work_id", "publication_year",
                      F.posexplode("authorships").alias("author_seq", "au"))
    authorships = au.select(
        "work_id", "author_seq", "publication_year",
        oa_id(F.col("au.author.id")).alias("author_id"),
        F.col("au.author.display_name").alias("author_display_name"),
        F.col("au.author_position").alias("author_position"),
        F.col("au.is_corresponding").alias("is_corresponding"),
        F.col("au.countries").getItem(0).alias("_country0"),
        F.explode_outer("au.institutions").alias("inst"),
    ).select(
        "work_id", "author_seq", "author_id", "author_display_name", "author_position",
        "is_corresponding",
        oa_id(F.col("inst.id")).alias("institution_id"),
        F.coalesce(F.col("inst.country_code"), F.col("_country0")).alias("country_code"),
        "publication_year",
    )

    institutions = clean.select(
        "work_id", "publication_year",
        F.explode(F.array_distinct(F.filter(inst_structs, lambda i: i["id"].isNotNull()))).alias("inst"),
    ).select("work_id", oa_id(F.col("inst.id")).alias("institution_id"),
             F.col("inst.country_code").alias("country_code"), "publication_year")

    topics = clean.select(
        "work_id", "publication_year", oa_id(F.col("primary_topic.id")).alias("_pt"),
        F.explode("topics").alias("t"),
    ).select("work_id", oa_id(F.col("t.id")).alias("topic_id"), F.col("t.score").alias("score"),
             F.coalesce(oa_id(F.col("t.id")) == F.col("_pt"), F.lit(False)).alias("is_primary"),
             "publication_year").where(F.col("topic_id").isNotNull())

    citations = clean.select(
        F.col("work_id").alias("citing_work_id"), F.col("publication_year").alias("citing_year"),
        F.explode(F.array_distinct("referenced_works")).alias("ref"),
    ).select("citing_work_id", oa_id(F.col("ref")).alias("cited_work_id"), "citing_year") \
     .where(F.col("cited_work_id").isNotNull())

    return {"works": works, "work_authorships": authorships, "work_institutions": institutions,
            "work_topics": topics, "work_citations": citations}


# ----------------------------------------------------------------------------------- dimensions
def build_institutions(spark, paths):
    from ..schemas import INSTITUTIONS
    F = _f()
    df = spark.read.schema(INSTITUTIONS).json(paths).select(
        oa_id(F.col("id")).alias("institution_id"),
        F.regexp_replace("ror", r"^https://ror\.org/", "").alias("ror"),
        "display_name", "country_code", "type",
        F.col("geo.city").alias("city"), F.col("geo.latitude").alias("latitude"),
        F.col("geo.longitude").alias("longitude"), "is_super_system", "works_count", "cited_by_count",
        iso_date(F.col("updated_date")).alias("updated_date"))
    return latest_by(df, "institution_id")


def build_sources(spark, paths):
    from ..schemas import SOURCES
    F = _f()
    df = spark.read.schema(SOURCES).json(paths).select(
        oa_id(F.col("id")).alias("source_id"), "display_name", "type", "issn_l", "is_oa", "is_in_doaj",
        "is_core", oa_id(F.col("host_organization")).alias("host_organization_id"),
        "host_organization_name", "country_code", "works_count", "cited_by_count",
        iso_date(F.col("updated_date")).alias("updated_date"))
    return latest_by(df, "source_id")


def build_topics(spark, paths):
    from ..schemas import TOPICS
    F = _f()
    df = spark.read.schema(TOPICS).json(paths).select(
        oa_id(F.col("id")).alias("topic_id"), "display_name",
        num_id(F.col("subfield.id")).alias("subfield_id"), F.col("subfield.display_name").alias("subfield_name"),
        num_id(F.col("field.id")).alias("field_id"), F.col("field.display_name").alias("field_name"),
        num_id(F.col("domain.id")).alias("domain_id"), F.col("domain.display_name").alias("domain_name"),
        "works_count", "cited_by_count", iso_date(F.col("updated_date")).alias("updated_date"))
    return latest_by(df, "topic_id")


def build_authors(spark, paths, authorships_table: str):
    """Authors Parquet (projected columns) semi-joined to the author ids used by the tier."""
    F = _f()
    raw = spark.read.parquet(*paths)
    ss = F.col("summary_stats")
    lki = F.col("last_known_institutions").getItem(0)
    df = raw.select(
        oa_id(F.col("id")).alias("author_id"),
        F.regexp_replace("orcid", r"^https://orcid\.org/", "").alias("orcid"),
        "display_name", "works_count", "cited_by_count",
        ss.getField("h_index").alias("h_index"), ss.getField("i10_index").alias("i10_index"),
        ss.getField("2yr_mean_citedness").alias("two_yr_mean_citedness"),
        oa_id(lki.getField("id")).alias("last_known_inst_id"),
        lki.getField("country_code").alias("last_known_country_code"),
        iso_date(F.col("updated_date")).alias("updated_date"))
    used = spark.table(authorships_table).where(F.col("author_id").isNotNull()).select("author_id").distinct()
    return latest_by(df.join(used, "author_id", "left_semi"), "author_id")


# ----------------------------------------------------------------------------------- writing
def create_tables(spark, namespace: str) -> None:
    text = sql_path("ddl", "silver.sql").read_text(encoding="utf-8")
    text = retarget(text, {"lake.silver": f"{catalog_name()}.{namespace}"})
    run_sql_script(spark, split_sql(text), log)


def write_table(spark, df, table: str) -> dict:
    """Align df to the Iceberg table schema (order + types) and atomically replace its contents."""
    F = _f()
    target = spark.table(table).schema
    aligned = df.select([F.col(f.name).cast(f.dataType).alias(f.name) for f in target])
    t0 = time.time()
    aligned.writeTo(table).overwrite(F.lit(True))
    secs = time.time() - t0
    rows = spark.table(table).count()
    log(f"  wrote {table}: {rows:,} rows in {secs:.1f}s")
    return {"rows": rows, "write_seconds": round(secs, 2)}


def table_storage(spark, table: str) -> dict:
    r = spark.sql(f"SELECT COUNT(*) AS files, COALESCE(SUM(file_size_in_bytes), 0) AS bytes "
                  f"FROM {table}.files").collect()[0]
    return {"data_files": int(r["files"]), "data_bytes": int(r["bytes"])}


# ----------------------------------------------------------------------------------- main
def parse_args(argv=None):
    p = argparse.ArgumentParser(prog="openalex-silver", description=__doc__.split("\n\n")[0])
    p.add_argument("--tier", choices=TIERS, required=True)
    p.add_argument("--bronze-root", default=default_bronze_root(),
                   help="Bronze snapshot root (default $LAKE_BRONZE_ROOT or s3a://bronze/openalex/2026-10-14)")
    p.add_argument("--namespace", default="silver", help="Iceberg namespace for Silver (default: silver)")
    p.add_argument("--scope", choices=("research", "year"), default="research")
    p.add_argument("--tables", default=",".join(SILVER_TABLES),
                   help="comma list of tables to (re)build; default all")
    p.add_argument("--authors-path", default=None,
                   help="override authors input (dir or file); default = manifest files under Bronze")
    p.add_argument("--authors-limit-files", type=int, default=0,
                   help="dev only: read only the first N authors files")
    p.add_argument("--report-path", default=None, help="also write the run report JSON to this local path")
    p.add_argument("--no-dq", action="store_true", help="skip data-quality checks")
    return p.parse_args(argv)


def run(argv=None) -> dict:
    args = parse_args(argv)
    from .quality import run_checks, write_report

    wanted = [t.strip() for t in args.tables.split(",") if t.strip()]
    unknown = set(wanted) - set(SILVER_TABLES)
    if unknown:
        raise SystemExit(f"unknown tables: {sorted(unknown)}")
    run_id = f"silver-{args.tier}-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
    spark = get_spark(f"openalex-silver-{args.tier}",
                      need_s3a=args.bronze_root.startswith("s3a://") or
                      bool(args.authors_path and args.authors_path.startswith("s3a://")))
    ns = f"{catalog_name()}.{args.namespace}"
    inputs = tier_inputs(args.tier, args.bronze_root)
    log(f"run {run_id}: tier={args.tier} scope={args.scope} bronze={args.bronze_root} -> {ns}")
    log(f"  works files: {len(inputs['works'])}  ({tier_totals(args.tier)['content_length'] / 1e9:.2f} GB .gz)")
    create_tables(spark, args.namespace)

    report = {"run_id": run_id, "tier": args.tier, "scope": args.scope, "namespace": ns,
              "bronze_root": args.bronze_root, "started_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
              "tables": {}, "works_stage": None}
    t_start = time.time()

    # dimensions first (small; authors needs work_authorships, so it goes last)
    builders = {"institutions": build_institutions, "sources": build_sources, "topics": build_topics}
    for name, fn in builders.items():
        if name in wanted:
            report["tables"][name] = write_table(spark, fn(spark, inputs[name]), f"{ns}.{name}")

    if any(t in wanted for t in FACT_TABLES):
        t0 = time.time()
        staged = stage_works(spark, inputs["works"], args.scope)
        stats = works_stats(staged)  # materialises the cache
        stats["stage_seconds"] = round(time.time() - t0, 2)
        report["works_stage"] = stats
        log(f"  works staged: {stats}")
        clean = staged.where("_reason = 'ok' AND _rn = 1")
        facts = build_facts(clean)
        for name in FACT_TABLES:
            if name in wanted:
                report["tables"][name] = write_table(spark, facts[name], f"{ns}.{name}")
        staged.unpersist()

    if "authors" in wanted:
        paths = [args.authors_path] if args.authors_path else inputs["authors"]
        if args.authors_limit_files:
            paths = paths[: args.authors_limit_files]
        report["authors_files"] = len(paths)
        report["tables"]["authors"] = write_table(
            spark, build_authors(spark, paths, f"{ns}.work_authorships"), f"{ns}.authors")

    for name in report["tables"]:
        report["tables"][name].update(table_storage(spark, f"{ns}.{name}"))
    report["elapsed_seconds"] = round(time.time() - t_start, 2)
    report["silver_bytes_total"] = sum(t["data_bytes"] for t in report["tables"].values())

    if not args.no_dq:
        report["checks"] = run_checks(spark, ns, report)
    write_report(spark, ns, report, args.report_path)
    log(f"done in {report['elapsed_seconds']}s; Silver data = {report['silver_bytes_total'] / 1e9:.3f} GB")
    return report


def main(argv=None) -> None:
    """Console-script entry point (returns None so the exit code is 0)."""
    run(argv)


if __name__ == "__main__":
    main()
