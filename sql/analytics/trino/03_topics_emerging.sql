-- =============================================================================
-- Trino — G3 Topic growth & emerging topics
-- =============================================================================

-- name: q3a_top_emerging_topics
SELECT rank_by_share_growth, topic_name, field_name, domain_name, base_year, end_year,
       works_base, works_end,
       ROUND(cagr_share * 100, 1) AS cagr_share_pct,
       ROUND(cagr_works * 100, 1) AS cagr_works_pct
FROM lake.gold.emerging_topics
ORDER BY rank_by_share_growth
LIMIT 20;

-- name: q3b_emerging_topic_trends
-- chart: lines, x = publication_year, one line per top-5 emerging topic (share of the year's works)
WITH top5 AS (
    SELECT topic_id, topic_name FROM lake.gold.emerging_topics WHERE rank_by_share_growth <= 5
),
yt AS (SELECT publication_year, SUM(works) AS total FROM lake.gold.topic_year GROUP BY publication_year)
SELECT ty.publication_year, top5.topic_name, ty.works,
       ROUND(CAST(ty.works AS DOUBLE) / yt.total * 1000, 3) AS works_per_mille
FROM lake.gold.topic_year ty
JOIN top5 ON ty.topic_id = top5.topic_id
JOIN yt   ON ty.publication_year = yt.publication_year
ORDER BY top5.topic_name, ty.publication_year;
