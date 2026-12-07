-- =============================================================================
-- Trino — G5 Multi-table joins & graph-like analysis
-- =============================================================================

-- name: q5a_top_institution_pairs
SELECT ia.display_name AS institution_a, ia.country_code AS country_a,
       ib.display_name AS institution_b, ib.country_code AS country_b,
       e.works, e.first_year, e.last_year
FROM lake.gold.institution_collab_edges e
JOIN lake.silver.institutions ia ON e.inst_a = ia.institution_id
JOIN lake.silver.institutions ib ON e.inst_b = ib.institution_id
ORDER BY e.works DESC
LIMIT 25;

-- name: q5b_institution_degree
SELECT rank_by_degree, institution_name, country_code, institution_type, degree, weighted_degree
FROM lake.gold.institution_degree
ORDER BY rank_by_degree
LIMIT 25;

-- name: q5c_citation_flow_domains
-- chart: heatmap / sankey citing_domain -> cited_domain
SELECT citing_domain, cited_domain, SUM(citations) AS citations
FROM lake.gold.citation_flow
GROUP BY citing_domain, cited_domain
ORDER BY citations DESC;

-- name: q5d_institution_field_impact
SELECT institution_name, country_code, field_name, works, citations,
       ROUND(mean_fwci, 3) AS mean_fwci, ROUND(mean_author_h_index, 1) AS mean_author_h_index
FROM lake.gold.institution_topic_impact
WHERE works >= 20
ORDER BY mean_fwci DESC
LIMIT 25;

-- name: q5e_five_way_join_live
-- The 5-way join executed by Trino on Silver (distributed hash joins on the Trino workers):
-- most-cited authors of one country, with institution and field.
SELECT a.display_name AS author, i.display_name AS institution, t.field_name,
       COUNT(DISTINCT w.work_id) AS works, SUM(w.cited_by_count) AS citations, MAX(a.h_index) AS h_index
FROM lake.silver.work_authorships wa
JOIN lake.silver.works w        ON wa.work_id = w.work_id
JOIN lake.silver.authors a      ON wa.author_id = a.author_id
JOIN lake.silver.institutions i ON wa.institution_id = i.institution_id
JOIN lake.silver.topics t       ON w.primary_topic_id = t.topic_id
WHERE i.country_code = 'VN'
GROUP BY a.display_name, i.display_name, t.field_name
ORDER BY citations DESC
LIMIT 25;
