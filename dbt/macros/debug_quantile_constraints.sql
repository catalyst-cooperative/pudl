{% macro debug_quantile_constraints(table, test, source_name="pudl") %}

{# Get the fully-qualified path to the table: #}
{% if table.startswith("validate") %}
{% set fq_table = "model." ~ project_name ~ "." ~ table %}
{% else %}
{% set fq_table = "source." ~ project_name ~ "." ~ source_name ~ "." ~ table %}
{% endif %}

{# Walk the dbt graph and find the nodes that are:
    - tests
    - that depend on our table
    - with the name of the test that failed
   Then grab some useful attributes we'll need later.
#}
{% for node in graph.nodes.values()
    if node.resource_type == "test"
    and fq_table in node.depends_on.nodes
    and (node.name == test or (node.test_metadata is defined and node.test_metadata.name == test)) %}
{% set kwargs = node.test_metadata.kwargs %}
{% if table.startswith("validate") %}
        {# these expressions are actually stored as jinja strings in test_metadata.model
        but jinja doesn't have an eval() function so we have to use this if statement
        instead #}
    {% set model = ref(table) %}
    {% else %}
    {% set model = get_where_subquery(source(source_name, table)) %}
{% endif %}
{% set column_name = kwargs.column_name %}
{% set weight_column = kwargs.weight_column %}
{% set row_condition = kwargs.row_condition %}
{% set category_column = kwargs.category_column %}

{# Construct a SQL query (but do not run it yet) to fetch:
    - for each constraint,
        - the category (from the test yaml, if there's a category_column)
        - the quantile (from the test yaml)
        - the computed quantile value (based on the data)
        - the lower bound (from the test yaml)
        - the upper bound (from the test yaml)
        - whether the constraint passes
#}
{% set expression %}
SELECT category, quantile, quantile_value, min_value, max_value, passes
FROM ({{ quantile_constraint_results(model, column_name, kwargs.constraints, weight_column, row_condition, category_column) }})
{% endset %}

{# Print out some convenience info to:
    - help you find the test yaml, should you need to edit it (table/column/row_condition)
    - tell you if this test was already flagged as being suspicious (description)
#}
{% do log("table: " ~ fq_table, info=True) %}
{% do log("test: " ~ node.test_metadata.name, info=True) %}
{% do log("column: " ~ column_name, info=True) %}
{% do log("row_condition: " ~ row_condition, info=True) %}
{% if category_column %}{% do log("category column: " ~ category_column, info=True) %}{% endif %}
{% do log("weight column: " ~ weight_column, info=True) %}
{% do log("description: " ~ node.description, info=True) %}

{# Run the SQL query and collect the results #}
{% set results = run_query(expression) %}

{# For each constraint, starting with the ones that fail, print out:
    - FAIL, if it fails
    - the category (from the test yaml, if there's a category_column)
    - the quantile (from the test yaml)
    - the computed quantile value (based on the data)
    - the lower bound "min" (from the test yaml)
    - the upper bound "max" (from the test yaml)
#}
{% do log("     | " ~ ("    category | " if category_column else "") ~ " quantile |     value |       min |       max", info=True) %}
{% for passes in [false, true] %}
{% for row in results.rows if row[5] == passes %}
    {# we use %s here because it knows how to handle nulls, but that means any value more
    than 1e9 will get silently truncated. this will be obvious as soon as you look at the
    test yaml though, and hopefully you will find this comment and increase these field
    widths accordingly. #}
{% set category = "%12.12s | " % row[0] if category_column else "" %}
{% do log(("     | " if passes else "FAIL | ") ~ category ~ "%9.9s | %9.9s | %9.9s | %9.9s" % (row[1], row[2], row[3], row[4]), info=True) %}
{% endfor %}
{% endfor %}

{% endfor %}

{% endmacro %}
