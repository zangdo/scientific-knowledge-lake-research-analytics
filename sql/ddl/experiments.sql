-- =============================================================================
-- Physical-layout variants for experiments E1(b) and E4 (Spark SQL, Iceberg).
-- Run AFTER lake.silver.* is loaded for the tier under test (CTAS copies the data; re-runnable).
-- Normally run through `openalex-bench prepare`, which times each CTAS for E4 (write cost).
-- Layout B (identity partition on publication_year) is the default silver layout itself.
-- =============================================================================

CREATE NAMESPACE IF NOT EXISTS lake.exp;

-- ---------------------------------------------------------------- E4: partitioning layouts
-- Layout A: unpartitioned
CREATE OR REPLACE TABLE lake.exp.works_unpartitioned
USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')
AS SELECT * FROM lake.silver.works;

CREATE OR REPLACE TABLE lake.exp.work_authorships_unpartitioned
USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')
AS SELECT * FROM lake.silver.work_authorships;

-- Layout C1: (publication_year, primary_domain_id)
CREATE OR REPLACE TABLE lake.exp.works_by_year_domain
USING iceberg
PARTITIONED BY (publication_year, primary_domain_id)
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')
AS SELECT * FROM lake.silver.works;

-- Layout C2: hash buckets on the join key (also used by E1(b))
CREATE OR REPLACE TABLE lake.exp.works_bucketed
USING iceberg
PARTITIONED BY (bucket(32, work_id))
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')
AS SELECT * FROM lake.silver.works;

CREATE OR REPLACE TABLE lake.exp.work_authorships_bucketed
USING iceberg
PARTITIONED BY (bucket(32, work_id))
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')
AS SELECT * FROM lake.silver.work_authorships;

-- ---------------------------------------------------------------- E1(b): Large x Large join
-- work_citations bucketed on the join key so `work_citations JOIN works ON cited_work_id = work_id`
-- can use a storage-partitioned join (SPJ) against lake.exp.works_bucketed without a shuffle.
-- Needs: spark.sql.sources.v2.bucketing.enabled=true,
--        spark.sql.iceberg.planning.preserve-data-grouping=true (set per variant by src/openalex_lake/bench/experiments.py).
CREATE OR REPLACE TABLE lake.exp.work_citations_bucketed
USING iceberg
PARTITIONED BY (bucket(32, cited_work_id))
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')
AS SELECT * FROM lake.silver.work_citations;
