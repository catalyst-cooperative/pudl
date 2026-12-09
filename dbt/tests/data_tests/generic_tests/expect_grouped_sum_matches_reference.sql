-- Generic test: expect_grouped_sum_matches_reference
--
-- Checks that two tables which describe the same quantity agree with each other.
-- The model's value column is summed within each group of join_columns, and so is the
-- reference table's value column; the sums are then compared group by group.
--
-- Use case: the same total is reported in more than one part of a form and lands in
-- different PUDL tables (e.g. PHMSA gas distribution miles of main, reported once by
-- material in Part B1 and again by decade of installation in Part B4). Each table can
-- be internally consistent while disagreeing with the other.
--
-- A group fails when the absolute difference between the two sums is greater than
-- BOTH atol and rtol times the larger of the two sums, so small rounding differences on
-- small systems and proportionally small differences on large systems both pass.
-- With require_reference_match, a model group with no matching reference group also
-- fails. Join columns are compared with IS NOT DISTINCT FROM, so NULL keys match NULL.
--
-- Returns one row per failing group, with both sums, their difference and why it failed.

{% test expect_grouped_sum_matches_reference(
    model,
    join_columns,
    value_column,
    reference_table_name,
    reference_value_column=None,
    row_condition=None,
    reference_row_condition=None,
    atol=1.0,
    rtol=0.01,
    require_reference_match=False
) %}

{%- set reference_value = reference_value_column if reference_value_column else value_column -%}

WITH model_sums AS (
    SELECT
        {{ join_columns | join(', ') }},
        SUM({{ value_column }}) AS model_value
    FROM {{ model }}
    {% if row_condition %}
    WHERE {{ row_condition }}
    {% endif %}
    GROUP BY {{ join_columns | join(', ') }}
),

reference_sums AS (
    SELECT
        {{ join_columns | join(', ') }},
        SUM({{ reference_value }}) AS reference_value,
        TRUE AS has_reference
    FROM {{ reference_table_name }}
    {% if reference_row_condition %}
    WHERE {{ reference_row_condition }}
    {% endif %}
    GROUP BY {{ join_columns | join(', ') }}
),

compared AS (
    SELECT
        model_sums.*,
        reference_sums.reference_value,
        COALESCE(reference_sums.has_reference, FALSE) AS has_reference,
        model_sums.model_value - reference_sums.reference_value AS difference,
        GREATEST(
            {{ atol }},
            {{ rtol }} * GREATEST(
                ABS(model_sums.model_value), ABS(reference_sums.reference_value)
            )
        ) AS tolerance
    FROM model_sums
    LEFT JOIN reference_sums ON
        {% for col in join_columns -%}
        model_sums.{{ col }} IS NOT DISTINCT FROM reference_sums.{{ col }}
        {%- if not loop.last %} AND {% endif %}
        {% endfor %}
)

SELECT
    *,
    CASE
        WHEN NOT has_reference THEN 'missing_reference_group'
        ELSE 'sums_differ'
    END AS failure_type
FROM compared
WHERE
    ABS(difference) > tolerance
    {% if require_reference_match %}
    OR NOT has_reference
    {% endif %}

{% endtest %}
