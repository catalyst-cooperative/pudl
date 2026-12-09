-- Generic test: expect_category_value_not_exceeding
--
-- In a long (tidy) table where a categorical column labels what each record counts,
-- checks that the value for a subset category never exceeds the value for the
-- category that contains it, within each group.
--
-- Use case: PHMSA gas distribution leaks are reported as all leaks and as hazardous
-- leaks, by cause. Hazardous leaks are a subset of all leaks, so for any report and
-- cause the hazardous count cannot be larger than the total count.
--
-- value_column is summed within each group and category. Groups where either category
-- is missing or NULL are not checked.
--
-- Returns one row per failing group, with both values and the excess.

{% test expect_category_value_not_exceeding(
    model,
    group_by_columns,
    category_column,
    subset_label,
    superset_label,
    value_column,
    row_condition=None
) %}

WITH pivoted AS (
    SELECT
        {{ group_by_columns | join(', ') }},
        SUM({{ value_column }}) FILTER (
            WHERE {{ category_column }} = '{{ subset_label }}'
        ) AS subset_value,
        SUM({{ value_column }}) FILTER (
            WHERE {{ category_column }} = '{{ superset_label }}'
        ) AS superset_value
    FROM {{ model }}
    WHERE {{ category_column }} IN ('{{ subset_label }}', '{{ superset_label }}')
    {% if row_condition %}
        AND ({{ row_condition }})
    {% endif %}
    GROUP BY {{ group_by_columns | join(', ') }}
)

SELECT
    *,
    subset_value - superset_value AS excess
FROM pivoted
WHERE subset_value > superset_value

{% endtest %}
