{{ config(tags = ['unit','weighted_quantile']) }}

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
    ) AS t(selector, column_name, weight_col)
),

expected AS (
    SELECT * FROM (VALUES
        ('basic',   0.00, 10.0),
        ('basic',   0.05, 10.0),
        ('basic',   0.11, 20.0),
        ('basic',   0.50, 30.0),
        ('basic',   0.51, 40.0),
        ('basic',   1.00, 40.0),
        ('ties',    0.05, 1.0),
        ('ties',    0.15, 5.0),
        ('ties',    0.50, 5.0),
        ('ties',    0.85, 5.0),
        ('ties',    0.95, 9.0),
        ('low_tie', 0.00, 5.0),
        ('low_tie', 0.05, 5.0),
        ('low_tie', 0.95, 5.0),
        ('low_tie', 1.00, 6.0),
        ('single',  0.00, 7.0),
        ('single',  0.50, 7.0),
        ('single',  1.00, 7.0),
        ('no_data', 0.50, NULL)
    ) AS t(selector, quantile, expected_value)
),

actual AS (
    {% for selector in ['basic', 'ties', 'low_tie', 'single', 'no_data'] %}
    SELECT
        e.selector,
        e.quantile,
        ({{ weighted_quantile("test_data", "column_name", "weight_col", "e.quantile", "selector = '" ~ selector ~ "'") }}) AS computed_value,
        e.expected_value
    FROM expected AS e
    WHERE e.selector = '{{ selector }}'
    {% if not loop.last %}UNION ALL{% endif %}
    {% endfor %}
)

-- Use IS DISTINCT FROM so that an unexpected NULL counts as a failure.
SELECT *
FROM actual
WHERE computed_value IS DISTINCT FROM expected_value
