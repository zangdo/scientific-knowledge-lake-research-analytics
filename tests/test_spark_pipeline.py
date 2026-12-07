"""End-to-end Spark test on synthetic OpenAlex records: Bronze -> Silver -> Gold -> benchmark harness.

Needs pyspark + Java 17 + the Iceberg runtime jar (fetched once by spark.jars.packages), so it is
marked `spark` and skipped when pyspark is missing. Run inside the Linux VM:
    uv run --extra spark pytest -m spark -q
"""

import csv
import gzip
import json
import os

import pytest

pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark

SNAP = "2026-10-14"


def _oa(x):
    return f"https://openalex.org/{x}"


def _au(aid, insts, countries=None, pos="middle"):
    return {"author": {"id": _oa(aid) if aid else None, "display_name": f"Name {aid}"}, "author_position": pos,
            "is_corresponding": pos == "first", "countries": countries or [i[1] for i in insts],
            "institutions": [{"id": _oa(i), "country_code": c} for i, c in insts]}


def _work(wid, year, typ="article", authors=(), topics=("T1",), refs=(), cites=0, updated="2026-09-30T00:00:00Z",
          source="S1", **kw):
    rec = {"id": _oa(wid) if wid else None, "doi": f"https://doi.org/10.1/{wid}", "title": f"Title {wid}",
           "publication_year": year, "publication_date": f"{year}-03-01", "type": typ, "language": "en",
           "is_xpac": False, "is_retracted": False, "is_paratext": False, "cited_by_count": cites, "fwci": 1.5,
           "open_access": {"is_oa": True, "oa_status": "gold"},
           "primary_location": {"source": {"id": _oa(source)}},
           "primary_topic": {"id": _oa(topics[0]), "subfield": {"id": _oa("subfields/1702")},
                             "field": {"id": _oa("fields/17")}, "domain": {"id": _oa("domains/3")}}
           if topics else None,
           "topics": [{"id": _oa(t), "score": 0.9 - i * 0.1} for i, t in enumerate(topics)],
           "authorships": list(authors), "referenced_works": [_oa(r) for r in refs], "updated_date": updated,
           "abstract_inverted_index": {"ignored": [0]}}
    rec.update(kw)
    return rec


MEGA = [_au(f"A9{i}", [(f"I{100 + i}", "CH" if i % 2 else "US")]) for i in range(6)]

WORKS_P1 = [  # updated_date=2026-09-30
    _work("W1", 2020, authors=[_au("A1", [("I1", "US"), ("I2", "CN")], pos="first"),
                               _au("A2", [], countries=["FR"], pos="last")],
          topics=("T1", "T2"), refs=("W2", "W999"), cites=10, updated="2026-09-30T10:00:00Z"),
    _work("W2", 2021, typ="review", authors=[_au("A1", [("I1", "US")], pos="first")], topics=("T2",),
          refs=("W1",), cites=3),
    _work("W3", 2014, authors=[_au("A3", [("I1", "US")])]),                       # year out of range
    _work("W4", 2020, typ="dataset", authors=[_au("A3", [("I1", "US")])]),        # type excluded
    _work(None, 2020),                                                             # null id
]
WORKS_P2 = [  # updated_date=2026-10-06
    _work("W1", 2020, cites=1, updated="2026-01-01T00:00:00Z"),                   # older version of W1
    _work("W5", 2021, authors=MEGA, topics=("T1",), refs=("W1", "W2"), cites=50, source="S404"),
    _work("W6", 2021, authors=[_au("A4", [("I1", "US"), ("I3", "VN")])], topics=("T1",), cites=0,
          is_xpac=True),                                                           # xpac
]


def _write_gz(path, records):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    root = tmp_path_factory.mktemp("lake")
    bronze = root / "bronze"
    mdir = root / "manifests"
    mdir.mkdir()
    rel = {
        "works": ["jsonl/works/updated_date=2026-09-30/part_0000.gz", "jsonl/works/updated_date=2026-10-06/part_0000.gz"],
        "institutions": ["jsonl/institutions/updated_date=2026-02-06/part_0000.gz"],
        "sources": ["jsonl/sources/updated_date=2026-02-09/part_0000.gz"],
        "topics": ["jsonl/topics/updated_date=2026-10-05/part_0000.gz"],
        "authors": ["parquet/authors/updated_date=2026-04-08/part_0000.parquet"],
    }
    _write_gz(bronze / rel["works"][0], WORKS_P1)
    _write_gz(bronze / rel["works"][1], WORKS_P2)
    insts = [("I1", "US"), ("I2", "CN"), ("I3", "VN")] + [(f"I{100 + i}", "CH" if i % 2 else "US") for i in range(6)]
    _write_gz(bronze / rel["institutions"][0], [
        {"id": _oa(i), "ror": f"https://ror.org/{i}", "display_name": f"Inst {i}", "country_code": c,
         "type": "education", "is_super_system": False, "geo": {"city": "X", "latitude": 1.0, "longitude": 2.0},
         "works_count": 10, "cited_by_count": 5, "updated_date": "2026-02-06T00:00:00Z"} for i, c in insts])
    _write_gz(bronze / rel["sources"][0], [
        {"id": _oa("S1"), "display_name": "Journal One", "type": "journal", "issn_l": "1234-5678", "is_oa": True,
         "is_in_doaj": True, "is_core": True, "host_organization": _oa("P1"), "host_organization_name": "Pub",
         "country_code": "US", "works_count": 1, "cited_by_count": 1, "updated_date": "2026-02-09T00:00:00Z"}])
    _write_gz(bronze / rel["topics"][0], [
        {"id": _oa(t), "display_name": f"Topic {t}", "subfield": {"id": _oa("subfields/1702"), "display_name": "AI"},
         "field": {"id": _oa("fields/17"), "display_name": "Computer Science"},
         "domain": {"id": _oa("domains/3"), "display_name": "Physical Sciences"}, "works_count": 1,
         "cited_by_count": 1, "updated_date": "2026-10-05T00:00:00Z"} for t in ("T1", "T2")])

    def manifest(entities):
        return {"manifest_version": 1, "snapshot": {"date": SNAP}, "entities": entities,
                "totals": {"content_length": 1000, "files": 2}}

    files = lambda ent: {"files": [{"url": f"s3://openalex/data/{p}", "content_length": 1, "record_count": 1}
                                   for p in rel[ent]]}
    (mdir / "manifest_micro.json").write_text(json.dumps(manifest({"works": files("works")})))
    (mdir / "manifest_dimensions.json").write_text(json.dumps(
        manifest({e: files(e) for e in ("institutions", "sources", "topics", "authors")})))

    os.environ.update({"LAKE_MANIFESTS_DIR": str(mdir), "LAKE_WAREHOUSE": f"file://{root}/warehouse",
                       "SPARK_MASTER": "local[2]", "SPARK_DRIVER_MEMORY": "2g"})
    os.environ.pop("LAKE_CATALOG_URI", None)
    from openalex_lake.spark import get_spark
    spark = get_spark("test-pipeline", {"spark.sql.shuffle.partitions": "4"})

    from pyspark.sql import Row
    authors = [Row(id=_oa(a), orcid=f"https://orcid.org/0000-{a}", display_name=f"Name {a}", works_count=5, cited_by_count=7,
                   summary_stats=Row(**{"2yr_mean_citedness": 1.0, "h_index": 3, "i10_index": 1}),
                   last_known_institutions=[Row(id=_oa("I1"), country_code="US")],
                   created_date="2020-01-01", updated_date="2026-04-08T00:00:00Z")
               for a in ["A1", "A2", "A4", "A77"] + [f"A9{i}" for i in range(6)]]
    spark.createDataFrame(authors).coalesce(1).write.mode("overwrite").parquet(str(bronze / "parquet_tmp"))
    part = next(p for p in (bronze / "parquet_tmp").iterdir() if p.name.endswith(".parquet"))
    target = bronze / rel["authors"][0]
    target.parent.mkdir(parents=True, exist_ok=True)
    part.rename(target)
    yield {"spark": spark, "root": root, "bronze": f"file://{bronze}"}
    spark.stop()


def test_bronze_to_silver(env):
    from openalex_lake.etl import silver
    report = silver.run(["--tier", "micro", "--bronze-root", env["bronze"],
                          "--report-path", str(env["root"] / "report.json")])
    spark = env["spark"]
    st = report["works_stage"]
    assert st["by_reason"] == {"ok": 4, "null_id": 1, "year_out_of_range": 1, "type_excluded": 1, "xpac": 1}
    assert st["duplicate_rows_ok"] == 1

    works = {r["work_id"]: r for r in spark.table("lake.silver.works").collect()}
    assert set(works) == {"W1", "W2", "W5"}                    # W6 (xpac) dropped as research scope
    w1 = works["W1"]
    assert w1["cited_by_count"] == 10                          # latest version kept
    assert (w1["authors_count"], w1["institutions_distinct_count"], w1["countries_distinct_count"]) == (2, 2, 3)
    assert (w1["primary_domain_id"], w1["primary_field_id"], w1["doi"]) == ("3", "17", "10.1/W1")
    assert w1["_source_file"] == "updated_date=2026-09-30/part_0000.gz"

    wa = spark.table("lake.silver.work_authorships").where("work_id = 'W1'").orderBy("author_seq", "institution_id").collect()
    assert [(r["author_seq"], r["author_id"], r["institution_id"], r["country_code"]) for r in wa] == \
        [(0, "A1", "I1", "US"), (0, "A1", "I2", "CN"), (1, "A2", None, "FR")]
    assert spark.table("lake.silver.work_institutions").where("work_id = 'W5'").count() == 6
    wt = {r["topic_id"]: r["is_primary"] for r in spark.table("lake.silver.work_topics").where("work_id='W1'").collect()}
    assert wt == {"T1": True, "T2": False}
    refs = {r["cited_work_id"] for r in spark.table("lake.silver.work_citations").where("citing_work_id='W1'").collect()}
    assert refs == {"W2", "W999"}
    assert {r["author_id"] for r in spark.table("lake.silver.authors").collect()} == \
        {"A1", "A2"} | {f"A9{i}" for i in range(6)}            # semi-join: A4/A77 not used by kept works
    a1 = spark.table("lake.silver.authors").where("author_id = 'A1'").collect()[0]
    assert (a1["h_index"], a1["two_yr_mean_citedness"], a1["last_known_inst_id"]) == (3, 1.0, "I1")

    checks = {c["check_name"]: c for c in report["checks"]}
    assert checks["pk_duplicates"]["value"] == 0
    assert checks["orphan_source_id"]["value"] == 1            # S404
    assert checks["author_coverage"]["ratio"] == 1.0
    assert spark.table("lake.silver.dq_report").where(f"run_id = '{report['run_id']}'").count() ==         len(report["checks"]) + 1


def test_silver_to_gold(env):
    from openalex_lake.etl import gold
    summary = gold.run(["--param", "end_year=2021", "--param", "window_years=1", "--param", "min_works=1",
                         "--param", "min_author_works=1"])
    rows = {s["table"]: s["rows"] for s in summary["statements"] if "table" in s}
    assert len(rows) == 15 and all(v > 0 for v in rows.values()), rows
    spark = env["spark"]
    edges = spark.table("lake.gold.institution_collab_edges").agg({"works": "sum"}).collect()[0][0]
    assert edges == 1 + 15                                     # W1: (I1,I2); W5: C(6,2)
    flow = spark.table("lake.gold.citation_flow").collect()
    assert sum(r["citations"] for r in flow) == 4              # W1->W2, W2->W1, W5->W1, W5->W2


def test_benchmark_harness(env, tmp_path):
    from openalex_lake.bench import runner
    common = ["--tier", "test", "--out", str(tmp_path), "--hot-min", "3", "--salt", "4"]
    runner.main(["prepare", *common])
    runner.main(["run", *common, "--experiments", "E1a,E1b,E3,E4", "--repeat", "1", "--warmup", "0", "--verify"])
    with open(tmp_path / "test" / "runs.csv", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    runs = [r for r in rows if r["workload"] not in ("write_ctas",) and not r["workload"].startswith("storage")]
    assert all(r["status"] == "ok" for r in rows), [r["error"] for r in rows if r["status"] != "ok"]
    assert len(runs) == 3 + 3 + 6 + 16
    by = {(r["experiment"], r["workload"], r["variant"]): r for r in runs}
    assert "BroadcastHashJoin" in by[("E1a", "authorships_x_institutions", "bhj")]["joins"]
    assert "SortMergeJoin" in by[("E1a", "authorships_x_institutions", "smj")]["joins"]
    assert int(by[("E1b", "citations_x_works", "spj")]["exchanges"]) < \
        int(by[("E1b", "citations_x_works", "smj")]["exchanges"])
    for wl in ("inst_pairs", "author_pairs"):                  # salting must not change the answer
        sums = {by[("E3", wl, v)]["result_checksum"] for v in ("baseline", "aqe", "salted")}
        assert len(sums) == 1, (wl, sums)
    assert float(by[("E1a", "authorships_x_institutions", "smj")]["shuffle_read_bytes"]) > 0
    assert (tmp_path / "test" / "plans" / "E3.inst_pairs.salted.txt").exists()
    assert env["spark"].table("lake.bench.runs").count() == len(rows)
