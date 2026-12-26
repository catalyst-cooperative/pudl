{# Evaluate every constraint in an expect_quantile_constraints test.

   Returns one row per constraint, with the observed value of the quantile, its bounds,
   and whether it `passes`. A quantile that can't be calculated because no records are
   available does not pass, since otherwise the test would succeed without having checked
   anything. If there's no weight_column, all records are weighted equally.
#}
{% macro quantile_constraint_results(model, column_name, constraints, weight_column=None, row_condition=None) %}
SELECT
    quantile,
    quantile_value,
    min_value,
    max_value,
    COALESCE(
        quantile_value >= COALESCE(min_value, quantile_value)
        AND quantile_value <= COALESCE(max_value, quantile_value),
        FALSE
    ) AS passes
FROM (
    {% for constraint in constraints %}
    {% if constraint.min_value is not defined and constraint.max_value is not defined %}
    {{ exceptions.raise_compiler_error(
        "Quantile constraints need a min_value, a max_value, or both. Got: " ~ constraint
    ) }}
    {% endif %}
    SELECT
        CAST({{ constraint.quantile }} AS DOUBLE) AS quantile,
        CAST((
            {{ weighted_quantile(model, column_name, weight_column or "1", constraint.quantile, row_condition) }}
        ) AS DOUBLE) AS quantile_value,
        CAST({{ constraint.min_value | default("NULL") }} AS DOUBLE) AS min_value,
        CAST({{ constraint.max_value | default("NULL") }} AS DOUBLE) AS max_value
    {% if not loop.last %}UNION ALL{% endif %}
    {% endfor %}
) AS quantile_values
{% endmacro %}
