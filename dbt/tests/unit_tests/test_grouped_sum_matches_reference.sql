{{ config(tags = ['unit', 'expect_grouped_sum_matches_reference']) }}

-- Mock data: a "by decade" table and a "by material" table that should agree on the
-- total miles of each report.
WITH by_decade AS (
    SELECT * FROM (VALUES
        -- r1: 60 + 40 = 100, reference 100 -> pass
        (1, 'CO', '1990s', 60.0),
        (1, 'CO', '2000s', 40.0),
        -- r2: 100.5 vs 100 -> |diff| 0.5 <= atol 1 -> pass
        (2, 'CO', '1990s', 100.5),
        -- r3: 5050 vs 5000 -> diff 50 <= 1% of 5050 -> pass
        (3, 'CO', '1990s', 5050.0),
        -- r4: 300 vs 100 -> fail (sums_differ)
        (4, 'CO', '1990s', 300.0),
        -- r5: NULL state on both sides, 10 vs 10 -> pass (NULL keys match)
        (5, NULL, '1990s', 10.0),
        -- r6: no reference group -> fails only with require_reference_match
        (6, 'NM', '1990s', 25.0)
    ) AS t(report_id, operating_state, install_decade, mains_miles)
),

by_material AS (
    SELECT * FROM (VALUES
        (1, 'CO', 'total', 100.0),
        (1, 'CO', 'plastic', 100.0),
        (2, 'CO', 'total', 100.0),
        (3, 'CO', 'total', 5000.0),
        (4, 'CO', 'total', 100.0),
        (5, NULL, 'total', 10.0)
    ) AS t(report_id, operating_state, material, mains_miles)
),

expected AS (
    SELECT * FROM (VALUES
        ('default', 1),
        ('require_reference_match', 2),
        ('tight_tolerance', 3)
    ) AS t(check_name, num_failures)
),

observed AS (
    SELECT
        'default' AS check_name,
        (SELECT COUNT(*) FROM ({{ test_expect_grouped_sum_matches_reference(
            'by_decade',
            join_columns=['report_id', 'operating_state'],
            value_column='mains_miles',
            reference_table_name='by_material',
            reference_row_condition="material = 'total'"
        ) }})) AS num_failures

    UNION ALL

    SELECT
        'require_reference_match' AS check_name,
        (SELECT COUNT(*) FROM ({{ test_expect_grouped_sum_matches_reference(
            'by_decade',
            join_columns=['report_id', 'operating_state'],
            value_column='mains_miles',
            reference_table_name='by_material',
            reference_row_condition="material = 'total'",
            require_reference_match=true
        ) }})) AS num_failures

    UNION ALL

    -- With atol 0.1 and rtol 0.001, r2 and r3 fail too.
    SELECT
        'tight_tolerance' AS check_name,
        (SELECT COUNT(*) FROM ({{ test_expect_grouped_sum_matches_reference(
            'by_decade',
            join_columns=['report_id', 'operating_state'],
            value_column='mains_miles',
            reference_table_name='by_material',
            reference_row_condition="material = 'total'",
            atol=0.1,
            rtol=0.001
        ) }})) AS num_failures
)

SELECT
    expected.check_name,
    observed.num_failures AS observed_failures,
    expected.num_failures AS expected_failures
FROM expected
JOIN observed USING (check_name)
WHERE observed.num_failures != expected.num_failures
