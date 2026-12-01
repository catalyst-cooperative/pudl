-- Generic test: expect_ferc1_eia_utility_match_ratio
--
-- Tripwire test for the FERC1-EIA utility crosswalk. Fails when the fraction of FERC1
-- utilities that are matched to an EIA utility (i.e. share a ``utility_id_pudl`` with
-- an EIA utility) falls outside a narrow band.
--
-- Parameters:
-- - model: the FERC1 utility association table (core_pudl__assn_ferc1_pudl_utilities)
-- - min_ratio: minimum allowed matched fraction
-- - max_ratio: maximum allowed matched fraction

{% test expect_ferc1_eia_utility_match_ratio(model, min_ratio, max_ratio) %}

WITH ferc_utilities AS (
    SELECT
        utility_id_ferc1,
        utility_id_pudl,
        CASE
            WHEN utility_id_pudl IN (
                SELECT utility_id_pudl
                FROM {{ source('pudl', 'core_pudl__assn_eia_pudl_utilities') }}
            )
            THEN 1
            ELSE 0
        END AS is_matched
    FROM {{ model }}
),

stats AS (
    SELECT
        COUNT(*) AS total_ferc1_utilities,
        SUM(is_matched) AS matched_ferc1_utilities,
        CAST(SUM(is_matched) AS DOUBLE) / COUNT(*) AS match_ratio
    FROM ferc_utilities
)

SELECT
    total_ferc1_utilities,
    matched_ferc1_utilities,
    match_ratio,
    {{ min_ratio }} AS min_ratio,
    {{ max_ratio }} AS max_ratio,
    'matched ' || matched_ferc1_utilities || ' of ' || total_ferc1_utilities ||
    ' FERC1 utilities (' || ROUND(match_ratio * 100, 3) || '%) is outside [' ||
    {{ min_ratio }} || ', ' || {{ max_ratio }} || ']' AS failure_reason
FROM stats
WHERE match_ratio < {{ min_ratio }} OR match_ratio > {{ max_ratio }}

{% endtest %}
