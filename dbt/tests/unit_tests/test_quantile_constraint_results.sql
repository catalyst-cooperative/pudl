{{ config(tags = ['unit','weighted_quantile']) }}

{% set constraints = [
    {'quantile': 0.0, 'min_value': 0},
    {'quantile': 0.0, 'min_value': 2},
    {'quantile': 0.5, 'min_value': 2, 'max_value': 2},
    {'quantile': 0.5, 'max_value': 1.9},
    {'quantile': 1.0, 'max_value': 4},
    {'quantile': 1.0, 'max_value': 3},
] %}

WITH test_data AS (
    SELECT * FROM (VALUES
        ('a', 1, 1),
        ('a', 2, 1),
        ('a', 3, 1),
        ('a', 4, 1)
    ) AS t(selector, column_name, weight_col)
),

-- Each entry is the expected result of the corresponding constraint above.
expected AS (
    SELECT * FROM (VALUES
        (0.0, 0,    NULL, TRUE),
        (0.0, 2,    NULL, FALSE),
        (0.5, 2,    2,    TRUE),
        (0.5, NULL, 1.9,  FALSE),
        (1.0, NULL, 4,    TRUE),
        (1.0, NULL, 3,    FALSE)
    ) AS t(quantile, min_value, max_value, expected_passes)
),

-- If there's no data to check, then every constraint should fail.
expected_cases AS (
    SELECT
        test_case,
        quantile,
        min_value,
        max_value,
        (expected_passes AND test_case != 'no_data') AS expected_passes
    FROM expected
    CROSS JOIN (VALUES ('weighted'), ('unweighted'), ('no_data')) AS cases(test_case)
),

actual AS (
    SELECT 'weighted' AS test_case, *
    FROM ({{ quantile_constraint_results("test_data", "column_name", constraints, "weight_col", "selector = 'a'") }})
    UNION ALL
    SELECT 'unweighted' AS test_case, *
    FROM ({{ quantile_constraint_results("test_data", "column_name", constraints) }})
    UNION ALL
    SELECT 'no_data' AS test_case, *
    FROM ({{ quantile_constraint_results("test_data", "column_name", constraints, "weight_col", "selector = 'missing'") }})
)

SELECT *
FROM expected_cases AS e
FULL OUTER JOIN actual AS a
    ON e.test_case = a.test_case
    AND e.quantile = a.quantile
    AND e.min_value IS NOT DISTINCT FROM a.min_value
    AND e.max_value IS NOT DISTINCT FROM a.max_value
WHERE e.expected_passes IS DISTINCT FROM a.passes
