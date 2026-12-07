"""Experiment catalogue E1-E4 (docs/PROJECT_PLAN_7_DAYS.md section 5.2).

A *case* = (experiment, workload, variant): one SQL query plus the Spark SQL confs that define the
variant. Placeholders in SQL: {silver} {exp} (catalog-qualified namespaces) and per-experiment
params ({year}, {domain}, {work_id}, {hot_min}, {salt}, {seed}).
E5 (fault tolerance, member A) reuses the same runner: run an E2 case and kill an executor pod
while it runs; the collector records stage retries / failed tasks and --verify the checksum.
"""

from __future__ import annotations

from dataclasses import dataclass, field

# Every conf any variant touches; the runner resets these to the session defaults before each case.
TOUCHED_CONFS = (
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor",
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes",
    "spark.sql.autoBroadcastJoinThreshold",
    "spark.sql.adaptive.autoBroadcastJoinThreshold",
    "spark.sql.sources.v2.bucketing.enabled",
    "spark.sql.sources.v2.bucketing.pushPartValues.enabled",
    "spark.sql.iceberg.planning.preserve-data-grouping",
    "spark.sql.requireAllClusterKeysForCoPartition",
)

NO_BROADCAST = {"spark.sql.autoBroadcastJoinThreshold": "-1",
                "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1"}
SPJ = {"spark.sql.sources.v2.bucketing.enabled": "true",
       "spark.sql.sources.v2.bucketing.pushPartValues.enabled": "true",
       "spark.sql.iceberg.planning.preserve-data-grouping": "true",
       "spark.sql.requireAllClusterKeysForCoPartition": "false"}
AQE_OFF = {"spark.sql.adaptive.enabled": "false"}


@dataclass(frozen=True)
class Case:
    experiment: str
    workload: str
    variant: str
    sql: str
    conf: dict = field(default_factory=dict)
    note: str = ""

    @property
    def key(self) -> str:
        return f"{self.experiment}.{self.workload}.{self.variant}"


# ------------------------------------------------------------------------------------------- E1
E1A_SQL = """
SELECT /*+ {hint}(i) */ i.country_code, i.type, COUNT(*) AS authorships
FROM {silver}.work_authorships wa
JOIN {silver}.institutions i ON wa.institution_id = i.institution_id
GROUP BY i.country_code, i.type
"""

E1B_SQL = """
SELECT /*+ {hint}(w) */ w.primary_domain_id, c.citing_year, COUNT(*) AS citations
FROM {cit} c
JOIN {works} w ON c.cited_work_id = w.work_id
GROUP BY w.primary_domain_id, c.citing_year
"""


def _e1a(hint: str) -> str:
    return E1A_SQL.replace("{hint}", hint)


def _e1b(hint: str, bucketed: bool) -> str:
    cit, works = (("{exp}.work_citations_bucketed", "{exp}.works_bucketed") if bucketed
                  else ("{silver}.work_citations", "{silver}.works"))
    return E1B_SQL.replace("{hint}", hint).replace("{cit}", cit).replace("{works}", works)


def e1_cases() -> list[Case]:
    a, b = "authorships_x_institutions", "citations_x_works"
    return [
        Case("E1a", a, "smj", _e1a("MERGE"), NO_BROADCAST, "Large x Small, forced SortMergeJoin"),
        Case("E1a", a, "shj", _e1a("SHUFFLE_HASH"), NO_BROADCAST, "ShuffledHashJoin"),
        Case("E1a", a, "bhj", _e1a("BROADCAST"), {}, "BroadcastHashJoin (institutions broadcast)"),
        Case("E1b", b, "smj", _e1b("MERGE", False), NO_BROADCAST, "Large x Large, SortMergeJoin (2 shuffles)"),
        Case("E1b", b, "shj", _e1b("SHUFFLE_HASH", False), NO_BROADCAST, "ShuffledHashJoin"),
        Case("E1b", b, "spj", _e1b("MERGE", True), {**NO_BROADCAST, **SPJ},
             "bucket(32, key) on both sides -> storage-partitioned join, no shuffle"),
    ]


# ------------------------------------------------------------------------------------------- E2
E2_WORKLOADS = {
    # 5-way join (works, work_authorships, authors, institutions, topics) + aggregation
    "join5": """
SELECT i.country_code, t.field_name, COUNT(*) AS authorships, SUM(w.cited_by_count) AS citations,
       AVG(au.h_index) AS mean_h_index
FROM {silver}.work_authorships wa
JOIN {silver}.works w        ON wa.work_id = w.work_id
JOIN {silver}.institutions i ON wa.institution_id = i.institution_id
JOIN {silver}.topics t       ON w.primary_topic_id = t.topic_id
LEFT JOIN {silver}.authors au ON wa.author_id = au.author_id
GROUP BY i.country_code, t.field_name
""",
    # institutional collaboration self-join, aggregated to country pairs
    "inst_collab": """
SELECT a.country_code AS country_a, b.country_code AS country_b, COUNT(*) AS pairs
FROM {silver}.work_institutions a
JOIN {silver}.work_institutions b ON a.work_id = b.work_id AND a.institution_id < b.institution_id
GROUP BY a.country_code, b.country_code
""",
    # citation flow: work_citations x works (citing) x works (cited)
    "cite_flow": """
SELECT w1.primary_domain_id AS citing_domain, w2.primary_domain_id AS cited_domain, COUNT(*) AS citations
FROM {silver}.work_citations c
JOIN {silver}.works w1 ON c.citing_work_id = w1.work_id
JOIN {silver}.works w2 ON c.cited_work_id  = w2.work_id
GROUP BY w1.primary_domain_id, w2.primary_domain_id
""",
}


def e2_cases() -> list[Case]:
    return [Case("E2", name, "default", sql, {}, "same workload across tiers / executor counts")
            for name, sql in E2_WORKLOADS.items()]


# ------------------------------------------------------------------------------------------- E3
# Natural skew: a mega-collaboration work with k rows yields k(k-1)/2 pairs inside ONE reduce task.
E3_PAIRS = {
    "inst_pairs": {"table": "work_institutions", "order_col": "institution_id", "hot_min": 50},
    "author_pairs": {"table": "work_authorships", "order_col": "author_seq", "hot_min": 100},
}

E3_PLAIN = """
SELECT a.country_code AS country_a, b.country_code AS country_b, COUNT(*) AS pairs
FROM {silver}.{table} a
JOIN {silver}.{table} b ON a.work_id = b.work_id AND a.{order_col} < b.{order_col}
GROUP BY a.country_code, b.country_code
"""

# Manual salting of hot keys only: left rows of a hot work get a random salt in [0, salt), right rows
# of a hot work are replicated once per salt; each pair is still produced exactly once.
E3_SALTED = """
WITH hot AS (
    SELECT work_id FROM {silver}.{table} GROUP BY work_id HAVING COUNT(*) >= {hot_min}
),
l AS (
    SELECT /*+ BROADCAST(h) */ x.work_id, x.{order_col}, x.country_code,
           CASE WHEN h.work_id IS NULL THEN 0 ELSE CAST(FLOOR(RAND({seed}) * {salt}) AS INT) END AS salt
    FROM {silver}.{table} x LEFT JOIN hot h ON x.work_id = h.work_id
),
r AS (
    SELECT /*+ BROADCAST(h) */ x.work_id, x.{order_col}, x.country_code, s.salt
    FROM {silver}.{table} x LEFT JOIN hot h ON x.work_id = h.work_id
    LATERAL VIEW EXPLODE(CASE WHEN h.work_id IS NULL THEN ARRAY(0) ELSE SEQUENCE(0, {salt} - 1) END) s AS salt
)
SELECT l.country_code AS country_a, r.country_code AS country_b, COUNT(*) AS pairs
FROM l
JOIN r ON l.work_id = r.work_id AND l.salt = r.salt AND l.{order_col} < r.{order_col}
GROUP BY l.country_code, r.country_code
"""

AQE_SKEW = {"spark.sql.adaptive.enabled": "true", "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "2",
            "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "{skew_threshold}"}


def e3_cases() -> list[Case]:
    out = []
    for name, spec in E3_PAIRS.items():
        plain = E3_PLAIN.replace("{table}", spec["table"]).replace("{order_col}", spec["order_col"])
        salted = (E3_SALTED.replace("{table}", spec["table"]).replace("{order_col}", spec["order_col"])
                  .replace("{hot_min}", "{hot_min_" + name + "}"))
        out += [
            Case("E3", name, "baseline", plain, {**AQE_OFF, **NO_BROADCAST}, "AQE off, SortMergeJoin"),
            Case("E3", name, "aqe", plain, {**AQE_SKEW, **NO_BROADCAST}, "AQE skew-join optimisation"),
            Case("E3", name, "salted", salted, {**AQE_OFF, **NO_BROADCAST}, "manual salting of hot work_ids"),
        ]
    return out


# ------------------------------------------------------------------------------------------- E4
E4_LAYOUTS = {
    "A_unpartitioned": {"works": "{exp}.works_unpartitioned", "wa": "{exp}.work_authorships_unpartitioned"},
    "B_year": {"works": "{silver}.works", "wa": "{silver}.work_authorships"},
    "C1_year_domain": {"works": "{exp}.works_by_year_domain", "wa": "{silver}.work_authorships"},
    "C2_bucket32": {"works": "{exp}.works_bucketed", "wa": "{exp}.work_authorships_bucketed"},
}

E4_QUERIES = {
    "filter_year": """
SELECT primary_domain_id, COUNT(*) AS works, SUM(cited_by_count) AS citations
FROM {works} WHERE publication_year = {year}
GROUP BY primary_domain_id
""",
    "filter_year_domain": """
SELECT primary_field_id, COUNT(*) AS works, SUM(cited_by_count) AS citations
FROM {works} WHERE publication_year BETWEEN {year} - 2 AND {year} AND primary_domain_id = '{domain}'
GROUP BY primary_field_id
""",
    "point_lookup": """
SELECT work_id, publication_year, cited_by_count FROM {works} WHERE work_id = '{work_id}'
""",
    "join_authorships": """
SELECT w.primary_domain_id, COUNT(*) AS authorships
FROM {works} w JOIN {wa} wa ON w.work_id = wa.work_id
GROUP BY w.primary_domain_id
""",
}


def e4_cases() -> list[Case]:
    out = []
    for layout, tables in E4_LAYOUTS.items():
        for q, sql in E4_QUERIES.items():
            out.append(Case("E4", q, layout, sql.replace("{works}", tables["works"]).replace("{wa}", tables["wa"]),
                            {**NO_BROADCAST, **SPJ}, "SPJ confs on so C2 joins without shuffle"))
    return out


EXPERIMENTS = {
    "E1a": "Join strategy, Large x Small: work_authorships x institutions (SMJ / SHJ / BHJ)",
    "E1b": "Join strategy, Large x Large: work_citations x works (SMJ / SHJ / bucketed SPJ)",
    "E2": "Data scale (tiers) & scale-out (executors): 5-way join, collaboration self-join, citation flow",
    "E3": "Skew: collaboration self-joins, baseline vs AQE skew join vs manual salting",
    "E4": "Partitioning layouts A/B/C1/C2: pruning, files scanned, join without shuffle",
}
NEEDS_EXP_TABLES = {"E1b", "E4"}


def all_cases() -> list[Case]:
    return e1_cases() + e2_cases() + e3_cases() + e4_cases()


def select_cases(experiments: list[str], workloads: list[str] | None = None,
                 variants: list[str] | None = None) -> list[Case]:
    cases = [c for c in all_cases() if c.experiment in experiments]
    if workloads:
        cases = [c for c in cases if c.workload in workloads]
    if variants:
        cases = [c for c in cases if c.variant in variants]
    return cases
