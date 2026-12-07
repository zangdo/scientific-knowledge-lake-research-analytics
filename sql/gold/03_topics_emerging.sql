-- =============================================================================
-- Gold G3 — Topic growth & emerging topics (Spark SQL)
-- Indicator (transparent): over the window [base_year = end_year - window_years, end_year]
--   cagr_works = (works_end / works_base)^(1/window_years) - 1
--   cagr_share = same on the topic's share of all works of that year (robust to the subset having
--                more/less works in some years — our manifests pick update batches, not a random sample)
--   noise filter: works_base >= ${min_works}. Ranked by cagr_share.
-- Params: ${end_year} (default 2025), ${window_years} (3), ${min_works} (30).
-- =============================================================================
CREATE NAMESPACE IF NOT EXISTS ${gold};

CREATE OR REPLACE TABLE ${gold}.topic_year USING iceberg ${tblprops} AS
SELECT w.primary_topic_id    AS topic_id,
       w.publication_year,
       COUNT(*)              AS works,
       SUM(w.cited_by_count) AS citations,
       AVG(w.fwci)           AS mean_fwci
FROM ${silver}.works w
WHERE w.primary_topic_id IS NOT NULL
GROUP BY 1, 2;

CREATE OR REPLACE TABLE ${gold}.emerging_topics USING iceberg ${tblprops} AS
WITH yt AS (
    SELECT publication_year, SUM(works) AS total FROM ${gold}.topic_year GROUP BY publication_year
),
base AS (
    SELECT topic_id, works AS works_base FROM ${gold}.topic_year
    WHERE publication_year = ${end_year} - ${window_years}
),
fin AS (
    SELECT topic_id, works AS works_end FROM ${gold}.topic_year WHERE publication_year = ${end_year}
),
g AS (
    SELECT b.topic_id,
           b.works_base,
           COALESCE(f.works_end, 0)                             AS works_end,
           b.works_base / yb.total                              AS share_base,
           COALESCE(f.works_end, 0) / yf.total                  AS share_end
    FROM base b
    LEFT JOIN fin f ON b.topic_id = f.topic_id
    CROSS JOIN (SELECT total FROM yt WHERE publication_year = ${end_year} - ${window_years}) yb
    CROSS JOIN (SELECT total FROM yt WHERE publication_year = ${end_year}) yf
    WHERE b.works_base >= ${min_works}
)
SELECT g.topic_id,
       t.display_name                                              AS topic_name,
       t.subfield_name, t.field_name, t.domain_name,
       ${end_year} - ${window_years}                               AS base_year,
       ${end_year}                                                 AS end_year,
       g.works_base, g.works_end, g.share_base, g.share_end,
       POWER(g.works_end / g.works_base, 1.0 / ${window_years}) - 1 AS cagr_works,
       POWER(g.share_end / g.share_base, 1.0 / ${window_years}) - 1 AS cagr_share,
       RANK() OVER (ORDER BY g.share_end / g.share_base DESC)       AS rank_by_share_growth
FROM g
LEFT JOIN ${silver}.topics t ON g.topic_id = t.topic_id;
