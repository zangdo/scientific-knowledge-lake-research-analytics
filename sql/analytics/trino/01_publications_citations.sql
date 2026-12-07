-- =============================================================================
-- Trino — G1 Publications & citations (interactive / Superset datasets)
-- Trino catalog name must be `lake` (etc/catalog/lake.properties, connector=iceberg, REST catalog),
-- so table names match Spark: lake.silver.*, lake.gold.*.
-- One query per `-- name:` block.
-- =============================================================================

-- name: q1a_works_by_year_domain
-- chart: stacked bars, x = publication_year, series = domain_name
SELECT publication_year, domain_name,
       SUM(works)     AS works,
       SUM(citations) AS citations
FROM lake.gold.pub_by_year_field
GROUP BY publication_year, domain_name
ORDER BY publication_year, domain_name;

-- name: q1b_citation_long_tail
-- chart: lines p50 / p90 / p99 per year + uncited share
SELECT publication_year, works, p50, p90, p99, p999, max_citations,
       ROUND(uncited_share * 100, 2)          AS uncited_pct,
       ROUND(top1pct_citation_share * 100, 2) AS top1pct_citation_pct
FROM lake.gold.citation_distribution
ORDER BY publication_year;

-- name: q1c_citation_histogram
SELECT publication_year, bucket_order, bucket, works
FROM lake.gold.citation_histogram
ORDER BY publication_year, bucket_order;

-- name: q1d_field_quantiles_live
-- Trino computes the quantiles directly on Silver (distributed scan + join), for the latest 3 years.
SELECT t.field_name,
       COUNT(*)                                AS works,
       approx_percentile(w.cited_by_count, 0.5)  AS p50,
       approx_percentile(w.cited_by_count, 0.9)  AS p90,
       approx_percentile(w.cited_by_count, 0.99) AS p99,
       ROUND(AVG(w.fwci), 3)                   AS mean_fwci
FROM lake.silver.works w
JOIN lake.silver.topics t ON w.primary_topic_id = t.topic_id
WHERE w.publication_year BETWEEN 2023 AND 2025
GROUP BY t.field_name
ORDER BY works DESC;
