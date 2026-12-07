-- =============================================================================
-- Gold G4 — Open access & source (venue) trends (Spark SQL)
-- oa_status values in the snapshot: gold, green, hybrid, bronze, diamond, closed.
-- =============================================================================
CREATE NAMESPACE IF NOT EXISTS ${gold};

CREATE OR REPLACE TABLE ${gold}.oa_by_year_domain USING iceberg ${tblprops} AS
WITH c AS (
    SELECT w.publication_year,
           COALESCE(t.domain_name, 'Unclassified') AS domain_name,
           COALESCE(w.oa_status, 'unknown')        AS oa_status,
           COUNT(*)                                AS works,
           SUM(w.cited_by_count)                   AS citations
    FROM ${silver}.works w
    LEFT JOIN ${silver}.topics t ON w.primary_topic_id = t.topic_id
    GROUP BY 1, 2, 3
)
SELECT c.*,
       works / SUM(works) OVER (PARTITION BY publication_year, domain_name) AS share_in_year_domain
FROM c;

CREATE OR REPLACE TABLE ${gold}.top_sources USING iceberg ${tblprops} AS
WITH s AS (
    SELECT w.source_id,
           COUNT(*)                                   AS works,
           SUM(w.cited_by_count)                      AS citations,
           AVG(w.cited_by_count)                      AS mean_citations,
           AVG(w.fwci)                                AS mean_fwci,
           AVG(CASE WHEN w.is_oa THEN 1.0 ELSE 0.0 END) AS oa_share,
           MIN(w.publication_year)                    AS first_year,
           MAX(w.publication_year)                    AS last_year
    FROM ${silver}.works w
    WHERE w.source_id IS NOT NULL
    GROUP BY w.source_id
)
SELECT s.source_id,
       src.display_name AS source_name, src.type AS source_type, src.is_oa AS source_is_oa,
       src.is_in_doaj, src.host_organization_name, src.country_code,
       s.works, s.citations, s.mean_citations, s.mean_fwci, s.oa_share, s.first_year, s.last_year,
       RANK() OVER (ORDER BY s.works DESC)     AS rank_by_works,
       RANK() OVER (ORDER BY s.citations DESC) AS rank_by_citations
FROM s
LEFT JOIN ${silver}.sources src ON s.source_id = src.source_id;
