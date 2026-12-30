{{ config(tags = ['unit','quantile_constraints']) }}

-- Check the values of the quantiles, by requiring that they equal the expected ones.
{% set expected = {
    'basic':   [[0.00, 10], [0.05, 10], [0.11, 20], [0.50, 30], [0.51, 40], [1.00, 40]],
    'ties':    [[0.05, 1], [0.15, 5], [0.50, 5], [0.85, 5], [0.95, 9]],
    'low_tie': [[0.00, 5], [0.05, 5], [0.95, 5], [1.00, 6]],
    'single':  [[0.00, 7], [0.50, 7], [1.00, 7]],
} %}
{% set constraints = {} %}
{% for category, quantiles in expected.items() %}
    {% do constraints.update({category: []}) %}
    {% for quantile, value in quantiles %}
        {% do constraints[category].append({'quantile': quantile, 'min_value': value, 'max_value': value}) %}
    {% endfor %}
{% endfor %}

WITH test_data AS (
    SELECT * FROM (VALUES
        -- Unusable records, which should all be ignored:
        ('basic',   200.0,         NULL),
        ('basic',   NULL,          200.0),
        ('basic',   'inf'::DOUBLE, 100.0),
        ('basic',   -5.0,          0.0),
        ('basic',   -5.0,          -10.0),
        -- Cumulative share of weight: 0.1, 0.25, 0.5, 1.0
        ('basic',   10.0,          2.0),
        ('basic',   20.0,          3.0),
        ('basic',   30.0,          5.0),
        ('basic',   40.0,          10.0),
        -- One value has 80% of the weight, spread across several records.
        ('ties',    1.0,           1.0),
        ('ties',    5.0,           2.0),
        ('ties',    5.0,           5.0),
        ('ties',    5.0,           1.0),
        ('ties',    9.0,           1.0),
        -- The tied value is also the smallest value.
        ('low_tie', 5.0,           48.0),
        ('low_tie', 5.0,           48.0),
        ('low_tie', 6.0,           4.0),
        ('single',  7.0,           3.0)
    ) AS t(category_col, column_name, weight_col)
),

results AS (
    {{ quantile_constraint_results("test_data", "column_name", constraints, "weight_col", group_by="category_col") }}
)

SELECT category, quantile, quantile_value, min_value AS expected_value
FROM results
WHERE NOT passes
UNION ALL
SELECT 'wrong number of results', NULL, COUNT(*), 18
FROM results
HAVING COUNT(*) != 18
