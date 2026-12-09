-- Generic test: expect_no_single_period_spikes
--
-- Finds one-period spikes or dips in an entity's time series: a value that differs from
-- BOTH the previous and the next period by more than max_ratio, in the same direction,
-- while the previous and next periods agree with each other to within max_ratio.
--
-- Use case: physical stocks such as miles of pipeline main change slowly, so a value
-- that jumps by an order of magnitude for a single year and then returns is almost
-- always a typo, a unit error or a report filed against the wrong entity. A plain
-- year-over-year change test also flags real step changes (acquisitions, divestitures,
-- systems split into several reports), which this test deliberately ignores.
--
-- value_column is summed within each entity and period first, so several records per
-- entity and period (e.g. one per commodity) are combined. Only periods whose previous
-- and next periods are both present (period - 1 and period + 1) are checked. The ratio
-- of two values is larger / smaller; a zero next to a positive value counts as an
-- infinite ratio. Values are assumed to be non-negative. Spikes in which none of the
-- three values reaches min_magnitude are ignored, to skip noise in very small series.
--
-- Returns one row per spike with the three values and the ratios between them.

{% macro spike_ratio(a, b) -%}
    CASE
        WHEN GREATEST({{ a }}, {{ b }}) <= 0 THEN 1.0
        WHEN LEAST({{ a }}, {{ b }}) <= 0 THEN 'Infinity'::DOUBLE
        ELSE GREATEST({{ a }}, {{ b }}) / LEAST({{ a }}, {{ b }})
    END
{%- endmacro %}

{% test expect_no_single_period_spikes(
    model,
    entity_columns,
    period_expr,
    value_column,
    max_ratio=5.0,
    min_magnitude=0.0,
    row_condition=None
) %}

WITH series AS (
    SELECT
        {{ entity_columns | join(', ') }},
        {{ period_expr }} AS period,
        SUM({{ value_column }}) AS value
    FROM {{ model }}
    WHERE {{ value_column }} IS NOT NULL
    {% if row_condition %}
        AND ({{ row_condition }})
    {% endif %}
    GROUP BY ALL
),

neighbours AS (
    SELECT
        *,
        LAG(period) OVER entity_series AS prev_period,
        LAG(value) OVER entity_series AS prev_value,
        LEAD(period) OVER entity_series AS next_period,
        LEAD(value) OVER entity_series AS next_value
    FROM series
    WINDOW entity_series AS (
        PARTITION BY {{ entity_columns | join(', ') }}
        ORDER BY period
    )
),

ratios AS (
    SELECT
        *,
        {{ spike_ratio('value', 'prev_value') }} AS ratio_to_prev,
        {{ spike_ratio('value', 'next_value') }} AS ratio_to_next,
        {{ spike_ratio('prev_value', 'next_value') }} AS ratio_prev_to_next
    FROM neighbours
    WHERE prev_period = period - 1
        AND next_period = period + 1
)

SELECT *
FROM ratios
WHERE ratio_to_prev > {{ max_ratio }}
    AND ratio_to_next > {{ max_ratio }}
    AND ratio_prev_to_next <= {{ max_ratio }}
    -- both neighbours on the same side: a spike up or a dip down, not a staircase
    AND (value - prev_value) * (value - next_value) > 0
    AND GREATEST(value, prev_value, next_value) >= {{ min_magnitude }}

{% endtest %}
