{% macro compare_hourly_generation(cems, eia, min_hours) %}
-- Compare temporal alignment, not absolute levels (gross vs. net generation).
-- Require complete clock hours on both sides. A row-based lag can bridge a gap.
with paired as (
    select c.mw, prev.mwh as earlier, same_hour.mwh as current_mwh, nxt.mwh as later
    from {{ cems }} c
    join {{ eia }} prev on prev.t = c.t - interval 1 hour
    join {{ eia }} same_hour on same_hour.t = c.t
    join {{ eia }} nxt on nxt.t = c.t + interval 1 hour
    where c.mw is not null and prev.mwh is not null
        and same_hour.mwh is not null and nxt.mwh is not null
), scores as (
    select count(*) as paired_hours, corr(mw, earlier) as prior_r,
        corr(mw, current_mwh) as aligned_r, corr(mw, later) as next_r
    from paired
)
select * from scores
where paired_hours < {{ min_hours }}
    or not coalesce(isfinite(prior_r) and isfinite(aligned_r) and isfinite(next_r), false)
    or aligned_r <= greatest(prior_r, next_r)
    or aligned_r <= 0
{% endmacro %}
