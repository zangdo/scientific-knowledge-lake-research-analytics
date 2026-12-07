-- =============================================================================
-- Trino — G4 Open access & sources
-- =============================================================================

-- name: q4a_oa_status_by_year
-- chart: 100% stacked area, x = publication_year, series = oa_status
SELECT publication_year, oa_status,
       SUM(works) AS works,
       ROUND(CAST(SUM(works) AS DOUBLE) / SUM(SUM(works)) OVER (PARTITION BY publication_year) * 100, 2) AS pct
FROM lake.gold.oa_by_year_domain
GROUP BY publication_year, oa_status
ORDER BY publication_year, oa_status;

-- name: q4b_oa_share_by_domain
SELECT domain_name,
       ROUND(CAST(SUM(CASE WHEN oa_status NOT IN ('closed', 'unknown') THEN works ELSE 0 END) AS DOUBLE)
             / SUM(works) * 100, 1) AS oa_pct,
       SUM(works) AS works
FROM lake.gold.oa_by_year_domain
GROUP BY domain_name
ORDER BY oa_pct DESC;

-- name: q4c_top_sources
SELECT rank_by_works, source_name, source_type, host_organization_name, is_in_doaj,
       works, citations, ROUND(mean_citations, 2) AS mean_citations, ROUND(oa_share * 100, 1) AS oa_pct
FROM lake.gold.top_sources
WHERE source_name IS NOT NULL
ORDER BY rank_by_works
LIMIT 20;
