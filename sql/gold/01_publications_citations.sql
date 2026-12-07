-- =============================================================================
-- Gold G1 — Publications & citations (Spark SQL, run by `openalex-gold`)
-- Placeholders: ${silver} / ${gold} = catalog-qualified namespaces, ${tblprops} = Iceberg properties.
-- Field/domain = primary topic hierarchy; works without a primary topic -> 'Unclassified'.
-- =============================================================================
CREATE NAMESPACE IF NOT EXISTS ${gold};

-- Output per year x domain x field + citation quantiles (percentile_approx, default accuracy).
CREATE OR REPLACE TABLE ${gold}.pub_by_year_field USING iceberg ${tblprops} AS
SELECT w.publication_year,
       COALESCE(t.domain_id, 'NA')              AS domain_id,
       COALESCE(t.domain_name, 'Unclassified')  AS domain_name,
       COALESCE(t.field_id, 'NA')               AS field_id,
       COALESCE(t.field_name, 'Unclassified')   AS field_name,
       COUNT(*)                                 AS works,
       SUM(w.cited_by_count)                    AS citations,
       AVG(w.cited_by_count)                    AS mean_citations,
       percentile_approx(w.cited_by_count, 0.5)  AS p50_citations,
       percentile_approx(w.cited_by_count, 0.9)  AS p90_citations,
       percentile_approx(w.cited_by_count, 0.99) AS p99_citations,
       AVG(w.fwci)                              AS mean_fwci,
       AVG(CASE WHEN w.is_oa THEN 1.0 ELSE 0.0 END) AS oa_share
FROM ${silver}.works w
LEFT JOIN ${silver}.topics t ON w.primary_topic_id = t.topic_id
GROUP BY 1, 2, 3, 4, 5;

-- Long tail per publication year: quantiles, uncited share, share of citations held by the top 1%.
CREATE OR REPLACE TABLE ${gold}.citation_distribution USING iceberg ${tblprops} AS
WITH ranked AS (
    SELECT publication_year, cited_by_count,
           ROW_NUMBER() OVER (PARTITION BY publication_year ORDER BY cited_by_count DESC, work_id) AS rk,
           COUNT(*)     OVER (PARTITION BY publication_year)                                    AS n_year
    FROM ${silver}.works
)
SELECT publication_year,
       COUNT(*)                                   AS works,
       SUM(cited_by_count)                        AS citations,
       percentile_approx(cited_by_count, 0.5)     AS p50,
       percentile_approx(cited_by_count, 0.9)     AS p90,
       percentile_approx(cited_by_count, 0.99)    AS p99,
       percentile_approx(cited_by_count, 0.999)   AS p999,
       MAX(cited_by_count)                        AS max_citations,
       AVG(CASE WHEN cited_by_count = 0 THEN 1.0 ELSE 0.0 END) AS uncited_share,
       SUM(CASE WHEN rk <= GREATEST(1, CAST(n_year * 0.01 AS BIGINT)) THEN cited_by_count ELSE 0 END)
           / NULLIF(SUM(cited_by_count), 0)       AS top1pct_citation_share
FROM ranked
GROUP BY publication_year;

-- Histogram of citation counts (log-like buckets) per year, for the long-tail chart.
CREATE OR REPLACE TABLE ${gold}.citation_histogram USING iceberg ${tblprops} AS
SELECT publication_year,
       CASE WHEN c = 0 THEN 0 WHEN c < 5 THEN 1 WHEN c < 10 THEN 2 WHEN c < 25 THEN 3
            WHEN c < 50 THEN 4 WHEN c < 100 THEN 5 WHEN c < 500 THEN 6 ELSE 7 END        AS bucket_order,
       CASE WHEN c = 0 THEN '0' WHEN c < 5 THEN '1-4' WHEN c < 10 THEN '5-9' WHEN c < 25 THEN '10-24'
            WHEN c < 50 THEN '25-49' WHEN c < 100 THEN '50-99' WHEN c < 500 THEN '100-499'
            ELSE '500+' END                                                                 AS bucket,
       COUNT(*) AS works,
       SUM(c)   AS citations
FROM (SELECT publication_year, cited_by_count AS c FROM ${silver}.works) x
GROUP BY 1, 2, 3;
