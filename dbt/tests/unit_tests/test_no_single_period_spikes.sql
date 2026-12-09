{{ config(tags = ['unit', 'expect_no_single_period_spikes']) }}

WITH series AS (
    SELECT * FROM (VALUES
        -- A: spike up for one year and back -> fail at 2012
        ('A', 2011, 31.5), ('A', 2012, 268.2), ('A', 2013, 31.5),
        -- B: dip to zero for one year and back -> fail at 2007
        ('B', 2006, 465.0), ('B', 2007, 0.0), ('B', 2008, 245.0),
        -- C: permanent step change (acquisition) -> pass
        ('C', 2010, 100.0), ('C', 2011, 900.0), ('C', 2012, 950.0),
        -- D: gap in the series: 2015 has no neighbour in 2014 -> not checked
        ('D', 2013, 50.0), ('D', 2015, 900.0), ('D', 2016, 50.0),
        -- E: small spike below min_magnitude -> pass
        ('E', 2010, 1.0), ('E', 2011, 20.0), ('E', 2012, 1.0),
        -- F: spike split over two records in the same year (summed) -> fail at 2011
        ('F', 2010, 200.0), ('F', 2011, 1000.0), ('F', 2011, 1000.0), ('F', 2012, 210.0),
        -- G: neighbours disagree by more than max_ratio -> pass (not a clean spike)
        ('G', 2010, 10.0), ('G', 2011, 1000.0), ('G', 2012, 120.0)
    ) AS t(entity_id, report_year, mains_miles)
),

expected AS (
    SELECT * FROM (VALUES
        ('A', 2012),
        ('B', 2007),
        ('F', 2011)
    ) AS t(entity_id, period)
),

observed AS (
    SELECT entity_id, period
    FROM ({{ test_expect_no_single_period_spikes(
        'series',
        entity_columns=['entity_id'],
        period_expr='report_year',
        value_column='mains_miles',
        max_ratio=5,
        min_magnitude=100
    ) }})
),

missing AS (
    SELECT 'missing' AS problem, * FROM expected
    EXCEPT ALL
    SELECT 'missing' AS problem, * FROM observed
),

unexpected AS (
    SELECT 'unexpected' AS problem, * FROM observed
    EXCEPT ALL
    SELECT 'unexpected' AS problem, * FROM expected
)

SELECT * FROM missing
UNION ALL
SELECT * FROM unexpected
