-- A successful test returns zero rows.
with raw_series as (
    select timestamp '2022-01-01' + to_hours(i::integer) as t,
        (i * i % 17)::double as mw
    from range(48) as r(i)
), aligned_data as (
    select t, 0.9 * mw as mwh from raw_series
), delayed_data as (
    select t + interval 1 hour as t, mwh from aligned_data
), no_data as (
    select * from aligned_data where false
), outcomes as (
    select 'aligned' as scenario, 0 as expected, count(*) as observed
    from ({{ compare_hourly_generation('raw_series', 'aligned_data', 40) }})
    union all
    select 'late', 1, count(*)
    from ({{ compare_hourly_generation('raw_series', 'delayed_data', 40) }})
    union all
    select 'empty', 1, count(*)
    from ({{ compare_hourly_generation('raw_series', 'no_data', 40) }})
)
select * from outcomes where expected <> observed
