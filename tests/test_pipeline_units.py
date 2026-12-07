"""Pure-Python tests (no Spark): SQL helpers, Bronze path mapping, benchmark metric maths, SQL syntax."""

import json
import re

import pytest

from openalex_lake.bench import experiments as ex
from openalex_lake.bench.metrics import (parse_metric_value, plan_features, quantile, scan_metrics,
                                         task_skew_summary)
from openalex_lake.bronze import bronze_path, tier_inputs
from openalex_lake.resources import render_sql, retarget, split_sql, sql_path


# ------------------------------------------------------------------------------- resources
def test_split_sql_handles_comments_and_quotes():
    text = "-- header; not a statement\nSELECT 'a;b' AS x; -- trailing\n\nSELECT 2;\n"
    assert split_sql(text) == ["SELECT 'a;b' AS x", "SELECT 2"]


def test_render_sql_requires_every_placeholder():
    assert render_sql("SELECT * FROM ${t}", {"t": "lake.silver.works"}) == "SELECT * FROM lake.silver.works"
    with pytest.raises(KeyError):
        render_sql("SELECT ${missing}", {})


def test_retarget_namespaces_only_exact_matches():
    sql = "CREATE NAMESPACE IF NOT EXISTS lake.silver;\nSELECT * FROM lake.silver.works JOIN lake.silver_x.t"
    out = retarget(sql, {"lake.silver": "lake.silver_small"})
    assert "lake.silver_small;" in out and "lake.silver_small.works" in out and "lake.silver_x.t" in out


# ------------------------------------------------------------------------------- bronze
def test_bronze_path_mapping():
    url = "s3://openalex/data/jsonl/works/updated_date=2026-05-21/part_0001.gz"
    assert bronze_path(url, "s3a://bronze/openalex/2026-10-14/") == \
        "s3a://bronze/openalex/2026-10-14/jsonl/works/updated_date=2026-05-21/part_0001.gz"
    assert bronze_path(url, "s3a://openalex/data") == \
        "s3a://openalex/data/jsonl/works/updated_date=2026-05-21/part_0001.gz"
    with pytest.raises(ValueError):
        bronze_path("https://example.org/x.gz", "s3a://b")


def test_tier_inputs_follow_frozen_manifests():
    micro = tier_inputs("micro", "file:///bronze")
    large = tier_inputs("large", "file:///bronze")
    assert len(micro["works"]) == 4 and len(large["works"]) == 37
    assert set(micro["works"]) <= set(large["works"])           # nested tiers
    assert micro["authors"][0].endswith(".parquet") and len(micro["authors"]) == 517
    assert micro["institutions"] == large["institutions"]          # shared dimensions
    with pytest.raises(ValueError):
        tier_inputs("huge", "file:///bronze")


# ------------------------------------------------------------------------------- metrics
def test_quantile_and_skew_summary():
    assert quantile([1, 2, 3, 4], 0.5) == 2 and quantile([1, 2, 3, 4], 1.0) == 4
    s = task_skew_summary([100] * 19 + [5000])
    assert s["task_p50_ms"] == 100 and s["task_max_ms"] == 5000 and s["stragglers"] == 1
    assert s["skew_ratio"] == 50.0
    assert task_skew_summary([])["task_count"] == 0


AQE_PLAN = """== Physical Plan ==
AdaptiveSparkPlan (20)
+- == Final Plan ==
   HashAggregate (12)
   +- SortMergeJoin(skew=true) Inner (9)
      :- Sort (4)
      :  +- AQEShuffleRead (3)
      :     +- ShuffleQueryStage (2)
      :        +- Exchange (1)
      +- BroadcastHashJoin Inner BuildRight (8)
         +- BroadcastQueryStage (7)
            +- BroadcastExchange (6)
+- == Initial Plan ==
   SortMergeJoin Inner (15)
   :- Exchange (13)
   +- Exchange (14)

(1) Exchange
Arguments: hashpartitioning(work_id#1, 200)
"""


def test_plan_features_reads_only_final_aqe_plan():
    f = plan_features(AQE_PLAN)
    assert f["joins"] == "BroadcastHashJoin:1,SortMergeJoin:1"
    assert f["exchanges"] == 1 and f["broadcast_exchanges"] == 1 and f["skew_splits"] == 1


def test_metric_parsing_and_scan_metrics():
    assert parse_metric_value("1,234") == 1234
    assert parse_metric_value("2.0 MiB") == 2 * 1024 ** 2
    assert parse_metric_value("total (min, med, max)\n10.0 KiB (1.0 KiB, 2.0 KiB, 3.0 KiB)") == 10 * 1024
    nodes = [{"nodeName": "BatchScan lake.silver.works", "metrics": [
        {"name": "number of result data files", "value": "3"},
        {"name": "number of skipped data files", "value": "8"},
        {"name": "total data file size (bytes)", "value": "1.5 MiB"},
        {"name": "total file size (bytes)", "value": "1.5 MiB"}]},
        {"nodeName": "Project", "metrics": []}]
    m = scan_metrics(nodes)
    assert (m["files_scanned"], m["files_skipped"], m["bytes_scanned"]) == (3, 8, int(1.5 * 1024 ** 2))


# ------------------------------------------------------------------------------- SQL syntax
sqlglot = pytest.importorskip("sqlglot")

PARAMS = {"silver": "lake.silver", "exp": "lake.exp", "year": 2020, "domain": "3", "work_id": "W1",
          "salt": 16, "seed": 42, "hot_min_inst_pairs": 50, "hot_min_author_pairs": 100,
          "skew_threshold": "64MB"}


def test_gold_scripts_render_and_parse():
    from openalex_lake.etl.gold import DEFAULT_PARAMS, TBLPROPS, gold_scripts, render_script
    files = gold_scripts()
    assert [f.name[:2] for f in files] == ["01", "02", "03", "04", "05"]
    tables = []
    for f in files:
        for stmt in render_script(f, "lake.silver", "lake.gold", DEFAULT_PARAMS):
            assert "${" not in stmt
            if stmt.upper().startswith("CREATE OR REPLACE TABLE"):
                tables.append(stmt.split()[4])
                # sqlglot does not know Iceberg TBLPROPERTIES placement; parse the query part
                sqlglot.parse_one(stmt.split(TBLPROPS + " AS", 1)[1], read="spark")
    assert len(tables) == len(set(tables)) >= 14


def test_trino_queries_parse():
    files = sorted(sql_path("analytics", "trino").glob("*.sql"))
    assert len(files) == 5
    names = []
    for f in files:
        text = f.read_text(encoding="utf-8")
        names += re.findall(r"--\s*name:\s*(\S+)", text)
        for stmt in split_sql(text):
            sqlglot.parse_one(stmt, read="trino")
    assert len(names) == len(set(names)) >= 15


def test_experiment_cases_render_and_parse():
    cases = ex.all_cases()
    keys = [c.key for c in cases]
    assert len(keys) == len(set(keys))
    assert {c.experiment for c in cases} == {"E1a", "E1b", "E2", "E3", "E4"}
    for c in cases:
        sql = c.sql.format(**PARAMS)
        assert "{" not in sql, c.key
        sqlglot.parse_one(sql, read="spark")
        for v in c.conf.values():
            str(v).format(**PARAMS)
        assert set(c.conf) <= set(ex.TOUCHED_CONFS), c.key


def test_e3_variants_share_the_same_output_shape():
    by_wl = {}
    for c in ex.e3_cases():
        by_wl.setdefault(c.workload, {})[c.variant] = c
    for wl, variants in by_wl.items():
        assert set(variants) == {"baseline", "aqe", "salted"}
        assert variants["baseline"].sql == variants["aqe"].sql
        assert "SEQUENCE(0, {salt} - 1)" in variants["salted"].sql


def test_manifest_json_is_valid():
    from openalex_lake.resources import manifests_dir
    for p in manifests_dir().glob("manifest_*.json"):
        json.loads(p.read_text(encoding="utf-8"))
