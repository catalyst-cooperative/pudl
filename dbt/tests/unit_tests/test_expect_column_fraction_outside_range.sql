-- Tests of expect_column_fraction_outside_range with one and two bounds. Each case
-- should (or should not) return a failure row. The final SELECT reports any case that
-- disagrees with its expectation, so it returns no rows if the test works.
WITH value_table AS (
    SELECT * FROM (VALUES (-5), (1), (2), (3), (50), (NULL)) AS t(x)
),
cases AS (
    -- Two bounds: 1 of the 5 non-null values is below and 1 is above.
    SELECT 'both_bounds_fail' AS case_name, 1 AS expected_rows, COUNT(*) AS n_rows
    FROM ({{ test_expect_column_fraction_outside_range(
        'value_table', 'x', min_value=0, max_value=10) }})
    UNION ALL
    SELECT 'both_bounds_pass', 0, COUNT(*)
    FROM ({{ test_expect_column_fraction_outside_range(
        'value_table', 'x', min_value=0, max_value=10,
        max_fraction_below=0.2, max_fraction_above=0.2) }})
    UNION ALL
    -- With only a lower bound, the large value doesn't count.
    SELECT 'min_only_fail', 1, COUNT(*)
    FROM ({{ test_expect_column_fraction_outside_range(
        'value_table', 'x', min_value=0) }})
    UNION ALL
    SELECT 'min_only_pass', 0, COUNT(*)
    FROM ({{ test_expect_column_fraction_outside_range(
        'value_table', 'x', min_value=-10) }})
    UNION ALL
    -- With only an upper bound, the negative value doesn't count.
    SELECT 'max_only_fail', 1, COUNT(*)
    FROM ({{ test_expect_column_fraction_outside_range(
        'value_table', 'x', max_value=10) }})
    UNION ALL
    SELECT 'max_only_pass', 0, COUNT(*)
    FROM ({{ test_expect_column_fraction_outside_range(
        'value_table', 'x', max_value=100) }})
)

SELECT * FROM cases WHERE n_rows != expected_rows
