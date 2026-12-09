{{ config(tags = ['unit', 'expect_no_duplicate_value_records']) }}

WITH reports AS (
    SELECT * FROM (VALUES
        -- operator 1, GA, 2004: initial and supplemental with identical values -> dup
        (101, 1, 'GA', 2004, 34.0, 1164),
        (102, 1, 'GA', 2004, 34.0, 1164),
        -- operator 2, FL, 2004: two different systems in the same state -> not a dup
        (201, 2, 'FL', 2004, 514.0, 12496),
        (202, 2, 'FL', 2004, 18.0, 431),
        -- operator 3: same values but different years -> not a dup
        (301, 3, 'KS', 2004, 3.0, 136),
        (302, 3, 'KS', 2005, 3.0, 136),
        -- operator 4: three reports with identical values, NULL state -> one dup group
        (401, 4, NULL, 1980, 5733.0, 293002),
        (402, 4, NULL, 1980, 5733.0, 293002),
        (403, 4, NULL, 1980, 5733.0, 293002),
        -- operator 5: two empty reports -> excluded by row_condition
        (501, 5, 'AK', 2004, 0.0, 0),
        (502, 5, 'AK', 2004, 0.0, 0),
        -- operator 6: the same report_id twice is not a duplicate report
        (601, 6, 'TX', 2004, 9.0, 10),
        (601, 6, 'TX', 2004, 9.0, 10)
    ) AS t(report_id, operator_id, state, report_year, mains_miles, services)
),

expected AS (
    SELECT * FROM (VALUES
        ('with_row_condition', 2, 5),
        ('without_row_condition', 3, 7)
    ) AS t(check_name, num_groups, num_ids)
),

observed AS (
    SELECT
        'with_row_condition' AS check_name,
        COUNT(*) AS num_groups,
        SUM(num_ids_with_same_values) AS num_ids
    FROM ({{ test_expect_no_duplicate_value_records(
        'reports',
        group_by_columns=['operator_id', 'state', 'report_year'],
        value_columns=['mains_miles', 'services'],
        id_column='report_id',
        row_condition='mains_miles > 0'
    ) }})

    UNION ALL

    SELECT
        'without_row_condition' AS check_name,
        COUNT(*) AS num_groups,
        SUM(num_ids_with_same_values) AS num_ids
    FROM ({{ test_expect_no_duplicate_value_records(
        'reports',
        group_by_columns=['operator_id', 'state', 'report_year'],
        value_columns=['mains_miles', 'services'],
        id_column='report_id'
    ) }})
)

SELECT
    expected.check_name,
    observed.num_groups AS observed_groups,
    expected.num_groups AS expected_groups,
    observed.num_ids AS observed_ids,
    expected.num_ids AS expected_ids
FROM expected
JOIN observed USING (check_name)
WHERE observed.num_groups != expected.num_groups
    OR observed.num_ids != expected.num_ids
