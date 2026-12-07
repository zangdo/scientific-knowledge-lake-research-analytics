-- =============================================================================
-- Silver layer — curated Apache Iceberg tables (Spark SQL)
-- Project 4: Scientific Knowledge Lake (OpenAlex snapshot 2026-10-14)
--
-- Catalog `lake` = Iceberg REST Catalog (configured in the Spark image by member A).
-- IDs are normalised: "https://openalex.org/W123" -> "W123"; domain/field/subfield keep the
-- numeric part only ("https://openalex.org/fields/27" -> "27").
-- Column names follow the ER diagram in README.md / docs/PROJECT_PLAN_7_DAYS.md; extra columns
-- are documented in docs/DATA_MODEL.md (section 4.3, JSON path -> column mapping).
-- Default physical layout = E4 "Layout B" (identity partition on year). E1/E4 variants:
-- sql/ddl/experiments.sql.
-- =============================================================================

CREATE NAMESPACE IF NOT EXISTS lake.silver;

-- ----------------------------------------------------------------------------- facts / bridges
-- Grain: 1 row per work (publication_year in [2015, 2025] by default ETL filter).
CREATE TABLE IF NOT EXISTS lake.silver.works (
    work_id                       STRING  NOT NULL COMMENT 'W-id',
    doi                           STRING,
    title                         STRING,
    publication_year              INT     NOT NULL,
    publication_date              DATE,
    type                          STRING  COMMENT 'article, review, preprint, dataset, ...',
    language                      STRING,
    is_xpac                       BOOLEAN COMMENT 'OpenAlex "expansion pack" record (lower metadata quality)',
    is_retracted                  BOOLEAN,
    is_paratext                   BOOLEAN,
    cited_by_count                INT,
    fwci                          DOUBLE  COMMENT 'field-weighted citation impact',
    referenced_works_count        INT,
    authors_count                 INT,
    institutions_distinct_count   INT,
    countries_distinct_count      INT,
    is_oa                         BOOLEAN,
    oa_status                     STRING  COMMENT 'gold, green, hybrid, bronze, diamond, closed',
    source_id                     STRING  COMMENT 'S-id of primary_location.source',
    primary_topic_id              STRING  COMMENT 'T-id',
    primary_subfield_id           STRING,
    primary_field_id              STRING,
    primary_domain_id             STRING,
    updated_date                  DATE,
    _source_file                  STRING  COMMENT 'bronze file the row came from (lineage)'
) USING iceberg
PARTITIONED BY (publication_year)
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

-- Grain: 1 row per (work, author position, institution); an author with no institution -> 1 row,
-- institution_id NULL. author_id can be NULL (unresolved author, ~0.5% in samples).
CREATE TABLE IF NOT EXISTS lake.silver.work_authorships (
    work_id                       STRING  NOT NULL,
    author_seq                    INT     NOT NULL COMMENT '0-based order in authorships[]',
    author_id                     STRING  COMMENT 'A-id',
    author_display_name           STRING,
    author_position               STRING  COMMENT 'first, middle, last',
    is_corresponding              BOOLEAN,
    institution_id                STRING  COMMENT 'I-id',
    country_code                  STRING  COMMENT 'institution country, else authorships[].countries[0]',
    publication_year              INT     NOT NULL COMMENT 'denormalised from works for pruning'
) USING iceberg
PARTITIONED BY (publication_year)
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

-- Grain: distinct (work, institution). Input of the institutional collaboration self-join and the
-- natural-skew experiment E3 (mega-collaboration papers with hundreds of institutions).
CREATE TABLE IF NOT EXISTS lake.silver.work_institutions (
    work_id                       STRING  NOT NULL,
    institution_id                STRING  NOT NULL,
    country_code                  STRING,
    publication_year              INT     NOT NULL
) USING iceberg
PARTITIONED BY (publication_year)
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

-- Grain: 1 row per (work, topic); OpenAlex assigns up to 3 topics per work.
CREATE TABLE IF NOT EXISTS lake.silver.work_topics (
    work_id                       STRING  NOT NULL,
    topic_id                      STRING  NOT NULL,
    score                         DOUBLE,
    is_primary                    BOOLEAN,
    publication_year              INT     NOT NULL
) USING iceberg
PARTITIONED BY (publication_year)
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

-- Grain: 1 row per (citing work, cited work) from works.referenced_works.
-- cited_work_id usually points outside the subset; joins to works keep only in-subset edges.
CREATE TABLE IF NOT EXISTS lake.silver.work_citations (
    citing_work_id                STRING  NOT NULL,
    cited_work_id                 STRING  NOT NULL,
    citing_year                   INT     NOT NULL
) USING iceberg
PARTITIONED BY (citing_year)
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

-- ----------------------------------------------------------------------------- dimensions
-- Authors: full snapshot (Parquet, projected columns) semi-joined to work_authorships.author_id.
CREATE TABLE IF NOT EXISTS lake.silver.authors (
    author_id                     STRING  NOT NULL,
    orcid                         STRING,
    display_name                  STRING,
    works_count                   INT     COMMENT 'global OpenAlex count, not subset count',
    cited_by_count                INT,
    h_index                       INT,
    i10_index                     INT,
    two_yr_mean_citedness         DOUBLE,
    last_known_inst_id            STRING  COMMENT 'first element of last_known_institutions',
    last_known_country_code       STRING,
    updated_date                  DATE
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS lake.silver.institutions (
    institution_id                STRING  NOT NULL,
    ror                           STRING,
    display_name                  STRING,
    country_code                  STRING,
    type                          STRING  COMMENT 'education, company, healthcare, ...',
    city                          STRING,
    latitude                      DOUBLE,
    longitude                     DOUBLE,
    is_super_system               BOOLEAN,
    works_count                   INT,
    cited_by_count                INT,
    updated_date                  DATE
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

CREATE TABLE IF NOT EXISTS lake.silver.sources (
    source_id                     STRING  NOT NULL,
    display_name                  STRING,
    type                          STRING  COMMENT 'journal, repository, conference, ...',
    issn_l                        STRING,
    is_oa                         BOOLEAN,
    is_in_doaj                    BOOLEAN,
    is_core                       BOOLEAN,
    host_organization_id          STRING,
    host_organization_name        STRING,
    country_code                  STRING,
    works_count                   INT,
    cited_by_count                INT,
    updated_date                  DATE
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

-- Topic hierarchy flattened: topic -> subfield -> field -> domain (4,516 topics).
CREATE TABLE IF NOT EXISTS lake.silver.topics (
    topic_id                      STRING  NOT NULL,
    display_name                  STRING,
    subfield_id                   STRING,
    subfield_name                 STRING,
    field_id                      STRING,
    field_name                    STRING,
    domain_id                     STRING,
    domain_name                   STRING,
    works_count                   INT,
    cited_by_count                INT,
    updated_date                  DATE
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');

-- ----------------------------------------------------------------------------- data quality
-- Appended by the Silver ETL (src/openalex_lake/etl/quality.py): one row per check per run, plus
-- one 'run_report' row whose `details` holds the full run report (JSON).
CREATE TABLE IF NOT EXISTS lake.silver.dq_report (
    run_id                        STRING  NOT NULL,
    run_ts                        TIMESTAMP,
    tier                          STRING,
    table_name                    STRING,
    check_name                    STRING,
    value                         BIGINT,
    denominator                   BIGINT,
    ratio                         DOUBLE,
    status                        STRING  COMMENT 'ok | warn | fail | info',
    details                       STRING  COMMENT 'JSON'
) USING iceberg
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
