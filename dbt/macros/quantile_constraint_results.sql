{# Evaluate every constraint in an expect_quantile_constraints test.

   Each constraint has a quantile and a min_value, a max_value, or both. It can also have
   a description, which is only there for people to read:

       [{"quantile": 0.05, "min_value": 17.5}, {"quantile": 0.95, "max_value": 29.0}]

   If there's a category_column, there's one such list for each category to be checked:

       {"BIT": [{"quantile": 0.05, "min_value": 17.5}], "SUB": [...]}

   Returns one row per constraint, with the observed value of the quantile, its bounds,
   and whether it `passes`. A quantile that can't be calculated because no records are
   available does not pass, since otherwise the test would succeed without having checked
   anything. If there's no weight_column, all records are weighted equally.
#}
{% macro quantile_constraint_results(model, column_name, constraints, weight_column=None, row_condition=None, category_column=None) %}
{% if category_column and constraints is not mapping %}
    {{ exceptions.raise_compiler_error(
        "Quantile constraints for " ~ column_name ~ " must map each category to a list of "
        ~ "constraints, because there's a category_column. Got: " ~ constraints
    ) }}
{% endif %}
{% set queries = [] %}
{% for category, category_constraints in (constraints if category_column else {none: constraints}).items() %}
    {% if category_constraints is mapping or category_constraints is string
        or category_constraints is not iterable or not category_constraints %}
        {{ exceptions.raise_compiler_error(
            "Quantile constraints for " ~ column_name ~ " must be a list, or one list per "
            ~ "category if there's a category_column. Got: " ~ category_constraints
        ) }}
    {% endif %}
    {% set conditions = [] %}
    {% if category_column %}
        {% set category_sql = "'" ~ (category | string | replace("'", "''")) ~ "'" %}
        {% do conditions.append(category_column ~ " = " ~ category_sql) %}
    {% else %}
        {% set category_sql = "NULL" %}
    {% endif %}
    {% if row_condition %}{% do conditions.append("(" ~ row_condition ~ ")") %}{% endif %}

    {% for constraint in category_constraints %}
        {% if constraint is not mapping
            or constraint.keys() | reject("in", ["quantile", "min_value", "max_value", "description"]) | list
            or not [constraint.min_value, constraint.max_value] | select("number") | list
            or [constraint.min_value, constraint.max_value] | select("string") | list %}
            {{ exceptions.raise_compiler_error(
                "Quantile constraints need a quantile, and a min_value, a max_value, or both. "
                ~ "Got: " ~ constraint ~ " for " ~ column_name
            ) }}
        {% endif %}
        {% if constraint.quantile is not number or not 0 <= constraint.quantile <= 1 %}
            {{ exceptions.raise_compiler_error(
                "Quantiles must be between 0 and 1. Got: " ~ constraint ~ " for " ~ column_name
            ) }}
        {% endif %}
        {% set query %}
    SELECT
        CAST({{ category_sql }} AS VARCHAR) AS category,
        CAST({{ constraint.quantile }} AS DOUBLE) AS quantile,
        CAST((
            {{ weighted_quantile(model, column_name, weight_column or "1", constraint.quantile, conditions | join(" AND ")) }}
        ) AS DOUBLE) AS quantile_value,
        CAST({{ constraint.min_value if constraint.min_value is number else "NULL" }} AS DOUBLE) AS min_value,
        CAST({{ constraint.max_value if constraint.max_value is number else "NULL" }} AS DOUBLE) AS max_value
        {% endset %}
        {% do queries.append(query) %}
    {% endfor %}
{% endfor %}
SELECT
    category,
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
    {{ queries | join("\n    UNION ALL\n") }}
) AS quantile_values
{% endmacro %}
