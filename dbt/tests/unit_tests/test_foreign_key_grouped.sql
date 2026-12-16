-- Tests of foreign_key's group_by mode. Each case should (or should not) return failure
-- rows. The final SELECT reports any case that disagrees with its expectation, so it
-- returns no rows if the test works.
--
-- The "big" group has 10,000 good rows and 3 rows whose unit isn't allowed (a failure
-- rate of 0.0003), and the "small" group has 8 good rows and 2 bad ones (0.2). Pooled
-- over both, 5 of 10,010 rows fail (about 0.0005).
WITH parent_table AS (
    SELECT * FROM (VALUES
        ('big', 'u1'),
        ('big', 'u2'),
        ('small', 's1')
    ) AS t(parent_group, parent_unit)
),
permissive_parent_table AS (
    SELECT * FROM parent_table
    UNION ALL SELECT * FROM (VALUES ('big', 'u9'), ('small', 's9')) AS t(parent_group, parent_unit)
),
child_table AS (
    SELECT 'big' AS grp, 'u1' AS unit, i AS row_id FROM RANGE(10000) AS t(i)
    UNION ALL SELECT 'big', 'u9', 20000 + i FROM RANGE(3) AS t(i)
    UNION ALL SELECT 'small', 's1', 30000 + i FROM RANGE(8) AS t(i)
    UNION ALL SELECT 'small', 's9', 40000 + i FROM RANGE(2) AS t(i)
    -- Rows with a NULL key are skipped, as in the ungrouped mode.
    UNION ALL SELECT 'small', NULL, 50000
),
cases AS (
    -- The small group's rate (0.2) is over the tolerance and the big group's (0.0003)
    -- isn't. Its failing combination has 2 rows, so there are 2 examples.
    SELECT 'small_group_fails' AS case_name, 2 AS expected_rows, COUNT(*) AS n_rows
    FROM ({{ test_foreign_key(
        'child_table', ['grp', 'unit'],
        'parent_table', ['parent_group', 'parent_unit'],
        max_failing_fraction=0.001, group_by=['grp']
    ) }})
    UNION ALL
    -- The pooled rate (about 0.0005) is under the same tolerance, so without group_by
    -- the small group's failures go unnoticed.
    SELECT 'pooled_mode_hides_it', 0, COUNT(*)
    FROM ({{ test_foreign_key(
        'child_table', ['grp', 'unit'],
        'parent_table', ['parent_group', 'parent_unit'],
        max_failing_fraction=0.001
    ) }})
    UNION ALL
    -- Strict by default: both groups fail, with 3 examples for big and 2 for small.
    SELECT 'strict_default', 5, COUNT(*)
    FROM ({{ test_foreign_key(
        'child_table', ['grp', 'unit'],
        'parent_table', ['parent_group', 'parent_unit'],
        group_by=['grp']
    ) }})
    UNION ALL
    -- A per-group tolerance of 0.25 makes the small group pass.
    SELECT 'group_override_passes', 0, COUNT(*)
    FROM ({{ test_foreign_key(
        'child_table', ['grp', 'unit'],
        'parent_table', ['parent_group', 'parent_unit'],
        max_failing_fraction=0.001, group_by=['grp'], max_failing_fraction_by_group={'small': 0.25}
    ) }})
    UNION ALL
    -- A per-group tolerance of 0 makes the big group fail as well.
    SELECT 'group_override_fails', 5, COUNT(*)
    FROM ({{ test_foreign_key(
        'child_table', ['grp', 'unit'],
        'parent_table', ['parent_group', 'parent_unit'],
        max_failing_fraction=0.001, group_by=['grp'], max_failing_fraction_by_group={'big': 0.0}
    ) }})
    UNION ALL
    -- max_rows_reported caps the rows returned in all.
    SELECT 'max_rows_reported_caps_rows', 3, COUNT(*)
    FROM ({{ test_foreign_key(
        'child_table', ['grp', 'unit'],
        'parent_table', ['parent_group', 'parent_unit'],
        group_by=['grp'], max_rows_reported=3
    ) }})
    UNION ALL
    -- Nothing fails if every combination is allowed.
    SELECT 'all_allowed_passes', 0, COUNT(*)
    FROM ({{ test_foreign_key(
        'child_table', ['grp', 'unit'],
        'permissive_parent_table', ['parent_group', 'parent_unit'],
        group_by=['grp']
    ) }})
    UNION ALL
    -- A row_condition that selects no rows passes.
    SELECT 'no_rows_pass', 0, COUNT(*)
    FROM ({{ test_foreign_key(
        'child_table', ['grp', 'unit'],
        'parent_table', ['parent_group', 'parent_unit'],
        group_by=['grp'], row_condition="grp = 'nowhere'"
    ) }})
),
-- The counts describe the whole group, not just the examples, and don't count NULL keys.
count_check AS (
    SELECT 'reports_group_counts' AS case_name, 2 AS expected_rows,
        COUNT(*) FILTER (
            WHERE grp = 'small' AND unit = 's9' AND n_combination_failures = 2
            AND n_group_failures = 2 AND n_group_checked = 10
            AND group_failure_rate = 0.2 AND max_failing_fraction = 0.001
        ) AS n_rows
    FROM ({{ test_foreign_key(
        'child_table', ['grp', 'unit'],
        'parent_table', ['parent_group', 'parent_unit'],
        max_failing_fraction=0.001, group_by=['grp']
    ) }})
),
-- With max_rows_reported=3 the rows are one example of each combination, then a second
-- example of the larger combination.
order_check AS (
    SELECT 'one_example_of_each_first' AS case_name, 2 AS expected_rows,
        COUNT(*) FILTER (WHERE example_number = 1) AS n_rows
    FROM ({{ test_foreign_key(
        'child_table', ['grp', 'unit'],
        'parent_table', ['parent_group', 'parent_unit'],
        group_by=['grp'], max_rows_reported=3
    ) }})
),
-- The examples are the same each time the test runs.
first_run AS (
    {{ test_foreign_key(
        'child_table', ['grp', 'unit'],
        'parent_table', ['parent_group', 'parent_unit'],
        group_by=['grp'], max_rows_reported=3
    ) }}
),
second_run AS (
    {{ test_foreign_key(
        'child_table', ['grp', 'unit'],
        'parent_table', ['parent_group', 'parent_unit'],
        group_by=['grp'], max_rows_reported=3
    ) }}
),
determinism_check AS (
    SELECT 'examples_are_reproducible' AS case_name, 0 AS expected_rows, COUNT(*) AS n_rows
    FROM (
        (SELECT * FROM first_run EXCEPT SELECT * FROM second_run)
        UNION ALL
        (SELECT * FROM second_run EXCEPT SELECT * FROM first_run)
    )
)

SELECT * FROM cases WHERE n_rows != expected_rows
UNION ALL
SELECT * FROM count_check WHERE n_rows != expected_rows
UNION ALL
SELECT * FROM order_check WHERE n_rows != expected_rows
UNION ALL
SELECT * FROM determinism_check WHERE n_rows != expected_rows
