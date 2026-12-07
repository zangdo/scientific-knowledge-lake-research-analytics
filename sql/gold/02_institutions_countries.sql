-- =============================================================================
-- Gold G2 — Institutions, countries & cross-country collaboration (Spark SQL)
-- Country of a work = countries of its institutions (work_institutions.country_code).
-- Fractional counting: a work with n institutions (countries) gives 1/n to each.
-- =============================================================================
CREATE NAMESPACE IF NOT EXISTS ${gold};

CREATE OR REPLACE TABLE ${gold}.institution_output USING iceberg ${tblprops} AS
SELECT wi.institution_id,
       i.display_name                                   AS institution_name,
       i.country_code,
       i.type                                           AS institution_type,
       COUNT(*)                                         AS works,
       SUM(1.0 / GREATEST(w.institutions_distinct_count, 1)) AS fractional_works,
       SUM(w.cited_by_count)                            AS citations,
       AVG(w.cited_by_count)                            AS mean_citations,
       AVG(w.fwci)                                      AS mean_fwci,
       AVG(CASE WHEN w.countries_distinct_count > 1 THEN 1.0 ELSE 0.0 END) AS intl_collab_share,
       MIN(w.publication_year)                          AS first_year,
       MAX(w.publication_year)                          AS last_year
FROM ${silver}.work_institutions wi
JOIN ${silver}.works w            ON wi.work_id = w.work_id
LEFT JOIN ${silver}.institutions i ON wi.institution_id = i.institution_id
GROUP BY 1, 2, 3, 4;

CREATE OR REPLACE TABLE ${gold}.country_output USING iceberg ${tblprops} AS
WITH wc AS (
    SELECT DISTINCT work_id, country_code
    FROM ${silver}.work_institutions
    WHERE country_code IS NOT NULL
),
n AS (SELECT work_id, COUNT(*) AS n_countries FROM wc GROUP BY work_id)
SELECT wc.country_code,
       COUNT(*)                                              AS works,
       SUM(1.0 / n.n_countries)                              AS fractional_works,
       SUM(w.cited_by_count)                                 AS citations,
       AVG(w.cited_by_count)                                 AS mean_citations,
       AVG(CASE WHEN n.n_countries > 1 THEN 1.0 ELSE 0.0 END) AS intl_collab_share
FROM wc
JOIN n                  ON wc.work_id = n.work_id
JOIN ${silver}.works w  ON wc.work_id = w.work_id
GROUP BY wc.country_code;

-- Co-occurrence matrix: unordered country pairs on the same work (self-join on work_id).
CREATE OR REPLACE TABLE ${gold}.country_collaboration USING iceberg ${tblprops} AS
WITH wc AS (
    SELECT DISTINCT work_id, country_code
    FROM ${silver}.work_institutions
    WHERE country_code IS NOT NULL
)
SELECT a.country_code         AS country_a,
       b.country_code         AS country_b,
       COUNT(*)               AS works,
       SUM(w.cited_by_count)  AS citations,
       MIN(w.publication_year) AS first_year,
       MAX(w.publication_year) AS last_year
FROM wc a
JOIN wc b              ON a.work_id = b.work_id AND a.country_code < b.country_code
JOIN ${silver}.works w ON a.work_id = w.work_id
GROUP BY 1, 2;
