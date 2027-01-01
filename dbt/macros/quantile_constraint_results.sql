{# Compare weighted quantiles of a column to the limits in an expect_quantile_constraints
   test. See "Quantile constraints" in docs/dev/data_validation_reference.rst for how the
   constraints are written, and an example of how this works.

   Returns one row per constraint, with the observed value of its quantile, its limits,
   and whether it passes.

   A weighted quantile is the smallest value for which at least that fraction of the
   total weight is at or below it. pudl.validate.distributions.distribution_quantile()
   uses the same definition in Python, and a unit test checks that their results agree.

   This doesn't check that the constraints make sense. Our Python unit tests do that.
#}
{% macro quantile_constraint_results(model, column_name, constraints, weight_column=None, row_condition=None, group_by=None) %}
{% set weight = weight_column or 1 %}
{% set constraint_rows = [] %}
{% for category, limits in (constraints if group_by else {none: constraints}).items() %}
    {# A category can have metadata, which is only there for people to read. #}
    {% set limits = limits.quantiles if limits is mapping else limits %}
    {% set category_sql = dbt.string_literal(dbt.escape_single_quotes(category | string)) if group_by else "NULL" %}
    {% for limit in limits %}
        {% set min_sql = limit.min_value if limit.min_value is number else "NULL" %}
        {% set max_sql = limit.max_value if limit.max_value is number else "NULL" %}
        {% do constraint_rows.append("(" ~ [category_sql, limit.quantile, min_sql, max_sql] | join(", ") ~ ")") %}
    {% endfor %}
{% endfor %}
WITH constraints AS (
    -- One row per constraint, copied from the definition of the test.
    SELECT * FROM (VALUES
        {{ constraint_rows | join(",\n        ") }}
    ) AS t(category, quantile, min_value, max_value)
),

records AS (
    -- The records that we can use: finite values with positive weights.
    SELECT
        {{ "CAST(" ~ group_by ~ " AS VARCHAR)" if group_by else "NULL" }} AS category,
        {{ column_name }} AS value,
        {{ weight }} AS weight
    FROM {{ model }}
    WHERE ISFINITE(CAST({{ column_name }} AS DOUBLE))
        AND ISFINITE(CAST({{ weight }} AS DOUBLE))
        AND {{ weight }} > 0
        AND ({{ row_condition or "TRUE" }})
),

cumulative_weights AS (
    -- For each record, add up the weight of all records in its category that have the
    -- same value or a smaller one.
    SELECT
        category,
        value,
        SUM(weight) OVER (PARTITION BY category ORDER BY value) AS cumulative_weight,
        SUM(weight) OVER (PARTITION BY category) AS total_weight
    FROM records
),

observed AS (
    -- Find the smallest value whose cumulative weight is a big enough fraction of the
    -- total. For quantile 1, rounding errors can mean that there isn't one, so use the
    -- largest value. If a category has no records, this is NULL.
    SELECT
        c.category,
        c.quantile,
        COALESCE(
            MIN(w.value) FILTER (WHERE w.cumulative_weight >= c.quantile * w.total_weight),
            MAX(w.value)
        ) AS quantile_value,
        c.min_value,
        c.max_value
    FROM constraints AS c
    -- Without a group_by, both categories are NULL, and those have to match.
    LEFT JOIN cumulative_weights AS w ON c.category IS NOT DISTINCT FROM w.category
    GROUP BY c.category, c.quantile, c.min_value, c.max_value
)

SELECT
    CAST(category AS VARCHAR) AS category,
    quantile,
    quantile_value,
    min_value,
    max_value,
    -- If there's no data to check, this fails. A limit that's missing always passes.
    quantile_value IS NOT NULL
    AND quantile_value >= COALESCE(min_value, quantile_value)
    AND quantile_value <= COALESCE(max_value, quantile_value) AS passes
FROM observed
{% endmacro %}
