-- =============================================================================
-- Gold G5 — Multi-table distributed joins & graph-like analysis (Spark SQL)
--   institution_topic_impact : 5-way join works ⋈ work_authorships ⋈ authors ⋈ institutions ⋈ topics
--   author_impact            : author profile inside the lake (works ⋈ authorships ⋈ authors ⋈ inst ⋈ topics)
--   institution_collab_edges : self-join work_institutions a ⋈ b ON work_id, a.inst < b.inst
--   institution_degree       : degree / weighted degree of the collaboration graph
--   citation_flow            : work_citations ⋈ works (citing) ⋈ works (cited) -> field-to-field flow
-- Params: ${min_author_works} (default 2) keeps author_impact small.
-- =============================================================================
CREATE NAMESPACE IF NOT EXISTS ${gold};

CREATE OR REPLACE TABLE ${gold}.institution_topic_impact USING iceberg ${tblprops} AS
WITH aw AS (            -- 1 row per authorship-affiliation, enriched by 4 joins
    SELECT wa.institution_id, wa.work_id, wa.author_id, au.h_index,
           w.cited_by_count, w.fwci, t.field_id, t.field_name, t.domain_name
    FROM ${silver}.work_authorships wa
    JOIN ${silver}.works w       ON wa.work_id = w.work_id
    JOIN ${silver}.topics t      ON w.primary_topic_id = t.topic_id
    LEFT JOIN ${silver}.authors au ON wa.author_id = au.author_id
    WHERE wa.institution_id IS NOT NULL
),
iw AS (                 -- de-duplicate to (institution, work) so citations are not counted per author
    SELECT institution_id, field_id, field_name, domain_name, work_id,
           MAX(cited_by_count)       AS citations,
           MAX(fwci)                 AS fwci,
           COUNT(DISTINCT author_id) AS authors,
           AVG(h_index)              AS mean_author_h_index
    FROM aw
    GROUP BY 1, 2, 3, 4, 5
)
SELECT iw.institution_id,
       i.display_name              AS institution_name,
       i.country_code,
       i.type                      AS institution_type,
       iw.field_id, iw.field_name, iw.domain_name,
       COUNT(*)                    AS works,
       SUM(iw.citations)           AS citations,
       AVG(iw.citations)           AS mean_citations,
       AVG(iw.fwci)                AS mean_fwci,
       SUM(iw.authors)             AS author_slots,
       AVG(iw.mean_author_h_index) AS mean_author_h_index
FROM iw
JOIN ${silver}.institutions i ON iw.institution_id = i.institution_id
GROUP BY 1, 2, 3, 4, 5, 6, 7;

CREATE OR REPLACE TABLE ${gold}.author_impact USING iceberg ${tblprops} AS
WITH aw AS (SELECT DISTINCT author_id, work_id FROM ${silver}.work_authorships WHERE author_id IS NOT NULL),
x AS (
    SELECT aw.author_id, w.work_id, w.cited_by_count, w.fwci, w.publication_year,
           COALESCE(t.field_name, 'Unclassified') AS field_name
    FROM aw
    JOIN ${silver}.works w       ON aw.work_id = w.work_id
    LEFT JOIN ${silver}.topics t ON w.primary_topic_id = t.topic_id
)
SELECT x.author_id,
       au.display_name,
       au.orcid,
       au.h_index                      AS h_index_global,
       au.works_count                  AS works_count_global,
       i.display_name                  AS last_known_institution,
       au.last_known_country_code,
       COUNT(*)                        AS works,
       SUM(x.cited_by_count)           AS citations,
       AVG(x.fwci)                     AS mean_fwci,
       MAX_BY(x.field_name, x.cited_by_count) AS field_of_most_cited_work,
       MIN(x.publication_year)         AS first_year,
       MAX(x.publication_year)         AS last_year
FROM x
LEFT JOIN ${silver}.authors au      ON x.author_id = au.author_id
LEFT JOIN ${silver}.institutions i  ON au.last_known_inst_id = i.institution_id
GROUP BY 1, 2, 3, 4, 5, 6, 7
HAVING COUNT(*) >= ${min_author_works};

-- Institutional collaboration graph. Mega-collaboration works (hundreds of institutions) explode
-- quadratically here: this is the natural-skew workload of experiment E3.
CREATE OR REPLACE TABLE ${gold}.institution_collab_edges USING iceberg ${tblprops} AS
SELECT a.institution_id       AS inst_a,
       b.institution_id       AS inst_b,
       COUNT(*)               AS works,
       MIN(a.publication_year) AS first_year,
       MAX(a.publication_year) AS last_year
FROM ${silver}.work_institutions a
JOIN ${silver}.work_institutions b ON a.work_id = b.work_id AND a.institution_id < b.institution_id
GROUP BY 1, 2;

CREATE OR REPLACE TABLE ${gold}.institution_degree USING iceberg ${tblprops} AS
WITH e AS (
    SELECT inst_a AS institution_id, works FROM ${gold}.institution_collab_edges
    UNION ALL
    SELECT inst_b AS institution_id, works FROM ${gold}.institution_collab_edges
)
SELECT e.institution_id,
       i.display_name     AS institution_name,
       i.country_code,
       i.type             AS institution_type,
       COUNT(*)           AS degree,
       SUM(e.works)       AS weighted_degree,
       RANK() OVER (ORDER BY COUNT(*) DESC) AS rank_by_degree
FROM e
LEFT JOIN ${silver}.institutions i ON e.institution_id = i.institution_id
GROUP BY 1, 2, 3, 4;

-- Citation flow between fields. Only citations whose cited work is inside the lake can be labelled
-- (see dq_report check cited_in_subset for the coverage).
CREATE OR REPLACE TABLE ${gold}.citation_flow USING iceberg ${tblprops} AS
SELECT COALESCE(t1.domain_name, 'Unclassified') AS citing_domain,
       COALESCE(t1.field_name, 'Unclassified')  AS citing_field,
       COALESCE(t2.domain_name, 'Unclassified') AS cited_domain,
       COALESCE(t2.field_name, 'Unclassified')  AS cited_field,
       COUNT(*)                                 AS citations,
       COUNT(DISTINCT c.citing_work_id)         AS citing_works
FROM ${silver}.work_citations c
JOIN ${silver}.works w1      ON c.citing_work_id = w1.work_id
JOIN ${silver}.works w2      ON c.cited_work_id  = w2.work_id
LEFT JOIN ${silver}.topics t1 ON w1.primary_topic_id = t1.topic_id
LEFT JOIN ${silver}.topics t2 ON w2.primary_topic_id = t2.topic_id
GROUP BY 1, 2, 3, 4;
