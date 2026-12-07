-- =============================================================================
-- Trino — G2 Institutions, countries & cross-country collaboration
-- =============================================================================

-- name: q2a_top_institutions
SELECT institution_name, country_code, institution_type,
       works, ROUND(fractional_works, 1) AS fractional_works, citations,
       ROUND(mean_citations, 2) AS mean_citations, ROUND(intl_collab_share * 100, 1) AS intl_collab_pct
FROM lake.gold.institution_output
WHERE institution_name IS NOT NULL
ORDER BY works DESC
LIMIT 25;

-- name: q2b_top_countries
SELECT country_code, works, ROUND(fractional_works, 1) AS fractional_works, citations,
       ROUND(mean_citations, 2) AS mean_citations, ROUND(intl_collab_share * 100, 1) AS intl_collab_pct
FROM lake.gold.country_output
ORDER BY works DESC
LIMIT 30;

-- name: q2c_country_collaboration_matrix
-- chart: heatmap country_a x country_b (top 25 pairs). Salton index = works_ab / sqrt(works_a * works_b)
-- normalises away country size.
SELECT c.country_a, c.country_b, c.works, c.citations,
       ROUND(CAST(c.works AS DOUBLE) / SQRT(CAST(a.works AS DOUBLE) * CAST(b.works AS DOUBLE)), 4) AS salton_index
FROM lake.gold.country_collaboration c
JOIN lake.gold.country_output a ON c.country_a = a.country_code
JOIN lake.gold.country_output b ON c.country_b = b.country_code
ORDER BY c.works DESC
LIMIT 25;
