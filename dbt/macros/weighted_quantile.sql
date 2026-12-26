{# Calculate a weighted quantile: the smallest observed value for which at least a
   fraction `quantile` of the total weight is at or below that value.

   This always returns a value that appears in the data, and returns NULL only if there
   are no records with a finite value and a positive weight. It needs to stay consistent
   with the Python implementation in pudl.validate.quality.weighted_quantile()

   Tied values are pooled, because the default window frame for SUM() OVER (ORDER BY x)
   includes all records with equal x. The COALESCE guards against floating point error
   leaving the cumulative weight just short of the total weight when quantile = 1.
#}
{% macro weighted_quantile(model, column_name, weight_col, quantile, row_condition=None) %}
SELECT
    COALESCE(
        MIN(quantile_value) FILTER (WHERE cumulative_weight >= {{ quantile }} * total_weight),
        MAX(quantile_value)
    ) AS quantile_value
FROM (
    SELECT
        {{ column_name }} AS quantile_value,
        SUM({{ weight_col }}) OVER (ORDER BY {{ column_name }}) AS cumulative_weight,
        SUM({{ weight_col }}) OVER () AS total_weight
    FROM {{ model }}
    WHERE ISFINITE(CAST({{ column_name }} AS DOUBLE))
        AND ISFINITE(CAST({{ weight_col }} AS DOUBLE))
        AND {{ weight_col }} > 0
        {% if row_condition %}AND ({{ row_condition }}){% endif %}
) AS cumulative_weights
{% endmacro %}
