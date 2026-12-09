{{ config(tags = ['unit', 'expect_category_value_not_exceeding']) }}

WITH leaks AS (
    SELECT * FROM (VALUES
        -- r1 corrosion: hazardous 5 <= all 10 -> pass
        (1, 'corrosion', 'all_leaks', 10),
        (1, 'corrosion', 'hazardous_leaks', 5),
        -- r1 excavation: hazardous 12 > all 10 -> fail
        (1, 'excavation', 'all_leaks', 10),
        (1, 'excavation', 'hazardous_leaks', 12),
        -- r2 other: hazardous equals all -> pass
        (2, 'other', 'all_leaks', 7),
        (2, 'other', 'hazardous_leaks', 7),
        -- r2 equipment: no all_leaks record -> not checked
        (2, 'equipment', 'hazardous_leaks', 3),
        -- r3 corrosion: NULL total -> not checked
        (3, 'corrosion', 'all_leaks', NULL),
        (3, 'corrosion', 'hazardous_leaks', 4),
        -- r4 corrosion: hazardous 9 > all 1 -> fail, unless filtered out
        (4, 'corrosion', 'all_leaks', 1),
        (4, 'corrosion', 'hazardous_leaks', 9)
    ) AS t(report_id, leak_source, leak_severity, mains)
),

expected AS (
    SELECT * FROM (VALUES
        ('all_rows', 2),
        ('with_row_condition', 1)
    ) AS t(check_name, num_failures)
),

observed AS (
    SELECT
        'all_rows' AS check_name,
        (SELECT COUNT(*) FROM ({{ test_expect_category_value_not_exceeding(
            'leaks',
            group_by_columns=['report_id', 'leak_source'],
            category_column='leak_severity',
            subset_label='hazardous_leaks',
            superset_label='all_leaks',
            value_column='mains'
        ) }})) AS num_failures

    UNION ALL

    SELECT
        'with_row_condition' AS check_name,
        (SELECT COUNT(*) FROM ({{ test_expect_category_value_not_exceeding(
            'leaks',
            group_by_columns=['report_id', 'leak_source'],
            category_column='leak_severity',
            subset_label='hazardous_leaks',
            superset_label='all_leaks',
            value_column='mains',
            row_condition='report_id < 4'
        ) }})) AS num_failures
)

SELECT
    expected.check_name,
    observed.num_failures AS observed_failures,
    expected.num_failures AS expected_failures
FROM expected
JOIN observed USING (check_name)
WHERE observed.num_failures != expected.num_failures
