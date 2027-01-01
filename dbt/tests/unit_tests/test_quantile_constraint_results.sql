{{ config(tags = ['unit','quantile_constraints']) }}

{% set passing = [
    {'quantile': 0.0, 'min_value': 0},
    {'quantile': 0.5, 'min_value': 2, 'max_value': 2},
    {'quantile': 1.0, 'max_value': 4},
] %}
{% set failing = [
    {'quantile': 0.0, 'min_value': 2},
    {'quantile': 0.5, 'max_value': 1.9},
    {'quantile': 1.0, 'max_value': 3},
] %}

WITH test_data AS (
    SELECT * FROM (VALUES
        ('a', 1, 1),
        ('a', 2, 1),
        ('a', 3, 1),
        ('a', 4, 1),
        ('b''s', 1, 1),
        ('b''s', 2, 1),
        ('b''s', 3, 1),
        ('b''s', 4, 1),
        -- Isn't listed in any of the constraints, so it should be ignored.
        ('unlisted', 100, 100),
        -- Isn't finite, so it should be ignored, even if a row_condition selects it.
        ('a', 'inf'::DOUBLE, 1)
    ) AS t(category_col, column_name, weight_col)
),

expected AS (
    SELECT * FROM (VALUES
        ('passing',    NULL,      3, TRUE),
        ('failing',    NULL,      3, FALSE),
        ('unweighted', NULL,      3, TRUE),
        -- If there's no data to check, then every constraint should fail.
        ('no_data',    NULL,      3, FALSE),
        -- Each category is compared to its own constraints.
        ('categories', 'a',       3, TRUE),
        ('categories', 'b''s',    3, FALSE),
        ('categories', 'missing', 1, FALSE),
        -- The row_condition applies in addition to the category, even if it has an OR.
        ('filtered',   'a',       1, TRUE)
    ) AS t(test_case, category, n_constraints, passes)
),

actual AS (
    SELECT 'passing' AS test_case, *
    FROM ({{ quantile_constraint_results("test_data", "column_name", passing, "weight_col", "category_col = 'a'") }})
    UNION ALL
    SELECT 'failing' AS test_case, *
    FROM ({{ quantile_constraint_results("test_data", "column_name", failing, "weight_col", "category_col = 'a'") }})
    UNION ALL
    SELECT 'unweighted' AS test_case, *
    FROM ({{ quantile_constraint_results("test_data", "column_name", passing, row_condition="category_col = 'a'") }})
    UNION ALL
    SELECT 'no_data' AS test_case, *
    FROM ({{ quantile_constraint_results("test_data", "column_name", passing, "weight_col", "category_col = 'missing'") }})
    UNION ALL
    SELECT 'categories' AS test_case, *
    FROM ({{ quantile_constraint_results(
        "test_data",
        "column_name",
        {
            "a": {"description": "Ignored", "quantiles": passing},
            "b's": failing,
            "missing": [{"quantile": 0.5, "min_value": 2}],
        },
        "weight_col",
        group_by="category_col"
    ) }})
    UNION ALL
    SELECT 'filtered' AS test_case, *
    FROM ({{ quantile_constraint_results(
        "test_data",
        "column_name",
        {"a": [{"quantile": 1.0, "min_value": 3, "max_value": 3}]},
        "weight_col",
        row_condition="column_name = 3 OR column_name > 4",
        group_by="category_col"
    ) }})
),

actual_counts AS (
    SELECT test_case, category, passes, COUNT(*) AS n_constraints
    FROM actual
    GROUP BY test_case, category, passes
)

SELECT *
FROM expected AS e
FULL OUTER JOIN actual_counts AS a
    ON e.test_case = a.test_case
    AND e.category IS NOT DISTINCT FROM a.category
    AND e.passes = a.passes
    AND e.n_constraints = a.n_constraints
WHERE e.test_case IS NULL OR a.test_case IS NULL
