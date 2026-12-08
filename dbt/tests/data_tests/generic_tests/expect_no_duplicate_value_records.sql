-- Generic test: expect_no_duplicate_value_records
--
-- Finds records that are probably the same report entered twice: within a group
-- (e.g. one operator, state and year), two or more distinct record ids (e.g. report_id)
-- carry exactly the same values in every one of value_columns.
--
-- Use case: a primary key test cannot catch this kind of duplicate, because the two
-- records have different ids. In PHMSA gas distribution data, an initial filing and a
-- supplemental filing for the same operator, state and year are sometimes both kept,
-- which double-counts the system when the table is summed.
--
-- NULLs in group_by_columns and value_columns are treated as equal to each other, as in
-- GROUP BY. Use row_condition to leave out records whose values are trivially equal,
-- such as all zeros.
--
-- Returns one row per duplicated group of values, with the number of distinct ids and
-- the list of ids that share those values.

{% test expect_no_duplicate_value_records(
    model,
    group_by_columns,
    value_columns,
    id_column,
    row_condition=None
) %}

SELECT
    {{ group_by_columns | join(', ') }},
    {{ value_columns | join(', ') }},
    COUNT(DISTINCT {{ id_column }}) AS num_ids_with_same_values,
    LIST(DISTINCT {{ id_column }} ORDER BY {{ id_column }}) AS ids_with_same_values
FROM {{ model }}
{% if row_condition %}
WHERE {{ row_condition }}
{% endif %}
GROUP BY {{ group_by_columns | join(', ') }}, {{ value_columns | join(', ') }}
HAVING COUNT(DISTINCT {{ id_column }}) > 1

{% endtest %}
