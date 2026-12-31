{% test expect_quantile_constraints(model, column_name,
                                           constraints,
                                           weight_column=None,
                                           row_condition=None,
                                           group_by=None
                                           ) %}

-- Expectations are based on the full history of the data. The fast ETL only includes a
-- few years, whose distributions (especially of prices) can be legitimately different.
{{ config(
  enabled=(target.name == 'etl-full')
) }}

-- The logic is in a macro so that we can unit test it, and use it to debug failures.
SELECT category, quantile, quantile_value, min_value, max_value
FROM ({{ quantile_constraint_results(model, column_name, constraints, weight_column, row_condition, group_by) }}) AS results
WHERE NOT passes

{% endtest %}
