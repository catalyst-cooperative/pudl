-- As of 2026-04 we couldn't find a library that provided composite key foreign key checks.
--
-- So we're rolling our own.
--
-- SQLite ignores FKs if any of the key values in the child row are NULL, so we copy that behavior here.
-- If NULL keys are themselves a problem, test for them separately (e.g. with
-- dbt_utils.not_null_proportion) so they don't hide or inflate the FK failure rate.
--
-- By default the test is strict: any child row whose key is missing from the parent
-- fails. Set max_failing_fraction to tolerate a share of failing rows, for relationships that
-- hold for almost all rows but not all.
--
-- row_condition restricts which child rows are checked, and parent_row_condition
-- restricts which parent rows count as present. Both are SQL boolean expressions over
-- that table's own columns.
--
-- There are two modes, with different output.
--
-- Without group_by, the failure rate is pooled over all the checked child rows. The
-- output is a sample of the failing child rows (at most max_rows_reported of them, so a badly
-- broken FK doesn't return millions of rows) along with the number of failures and the
-- failure rate. This suits keys with many distinct values (plant IDs and the like).
--
-- With group_by, the child rows are first counted by the distinct combinations of the
-- group_by and key columns, and only those combinations are compared with the parent.
-- This suits keys that have few distinct values (for example, a product name and the
-- units it is priced in, checked against the pairs that are allowed). It is fast even on
-- billions of rows, and gives two things the pooled mode can't:
--
-- * The failure rate is evaluated separately within each group (say, each product), so
--   a small group can't hide among a large one. A group fails if its failure rate is
--   over its tolerance: max_failing_fraction_by_group[<group value>] if the group is listed
--   there, else max_failing_fraction. (max_failing_fraction_by_group needs exactly one group_by column.)
-- * The output is one row per failing example, so the test report shows which
--   combinations are wrong, how many rows have each, and what the failing rows look
--   like. Each failing combination gets up to max_rows_reported randomly chosen but
--   reproducible examples (the ones with the smallest hash), and the output is limited
--   to max_rows_reported rows in all, with one example of each combination before any
--   combination gets a second. The rows are only fetched if some group fails.
{% test foreign_key(
    model,
    fk_column_names,
    pk_table_name,
    pk_column_names,
    max_failing_fraction=0.0,
    row_condition=None,
    parent_row_condition=None,
    max_rows_reported=20,
    group_by=None,
    max_failing_fraction_by_group=None
) %}

-- NOTE 2026-04-30: If we don't do this check, zip() will happily let us try to match one child column to two parent columns.
{% if fk_column_names | length != pk_column_names | length %}
    {{ exceptions.raise_compiler_error(
        "foreign_key requires same number of child and parent key columns. "
        ~ "child ("
        ~ (fk_column_names | length)
        ~ "): ["
        ~ (fk_column_names | join(", "))
        ~ "]; parent ("
        ~ (pk_column_names | length)
        ~ "): ["
        ~ (pk_column_names | join(", "))
        ~ "]"
    ) }}
{% endif %}
{% if max_failing_fraction < 0.0 or max_failing_fraction > 1.0 %}
    {{ exceptions.raise_compiler_error("max_failing_fraction must be between 0.0 and 1.0, got: " ~ max_failing_fraction) }}
{% endif %}
{% if max_rows_reported is not number or max_rows_reported < 1 or max_rows_reported != max_rows_reported | int %}
    {{ exceptions.raise_compiler_error("max_rows_reported must be a positive integer, got: " ~ max_rows_reported) }}
{% endif %}
{% if group_by is string %}
    {{ exceptions.raise_compiler_error("group_by must be a list of column names, got a string: " ~ group_by) }}
{% endif %}
{% if max_failing_fraction_by_group and not group_by %}
    {{ exceptions.raise_compiler_error("max_failing_fraction_by_group requires group_by") }}
{% endif %}
{% if max_failing_fraction_by_group and group_by | length != 1 %}
    {{ exceptions.raise_compiler_error(
        "max_failing_fraction_by_group requires exactly one group_by column, got: " ~ (group_by | join(", "))
    ) }}
{% endif %}
{% for group_value, tolerance in (max_failing_fraction_by_group or {}).items() %}
    {% if tolerance | float < 0.0 or tolerance | float > 1.0 %}
        {{ exceptions.raise_compiler_error(
            "max_failing_fraction_by_group values must be between 0.0 and 1.0, got "
            ~ tolerance ~ " for " ~ group_value
        ) }}
    {% endif %}
{% endfor %}

-- In group_by mode child_rows is used twice (to count the combinations and to fetch
-- examples). DuckDB would materialize a CTE used twice, i.e. copy the whole child table
-- out to temporary storage, so say not to.
WITH child_rows AS {% if group_by %}NOT MATERIALIZED {% endif %}(
    SELECT *
    FROM {{ model }}
    WHERE
        (
            {% for column_name in fk_column_names %}
            {{ column_name }} IS NOT NULL
            {% if not loop.last %} AND {% endif %}
            {% endfor %}
        )
        {% if row_condition %}
        AND ({{ row_condition }})
        {% endif %}
),
parent_rows AS (
    SELECT *
    FROM {{ pk_table_name }}
    {% if parent_row_condition %}
    WHERE {{ parent_row_condition }}
    {% endif %}
)

{% if group_by %}

{# The group_by columns, then any key columns that aren't among them. Together they
identify a combination. #}
{% set combination_columns = [] %}
{% for column_name in group_by %}
    {% do combination_columns.append(column_name) %}
{% endfor %}
{% for column_name in fk_column_names %}
    {% if column_name not in combination_columns %}
        {% do combination_columns.append(column_name) %}
    {% endif %}
{% endfor %}

, combinations AS (
    SELECT
        {% for column_name in combination_columns %}
        {{ column_name }},
        {% endfor %}
        COUNT(*) AS n_combination_rows
    FROM child_rows
    GROUP BY
        {% for column_name in combination_columns %}
        {{ column_name }}{% if not loop.last %}, {% endif %}
        {% endfor %}
),
-- Compare the key columns as text, for the reasons given in the ungrouped mode below.
parent_keys AS (
    SELECT DISTINCT
        {% for pk_column_name in pk_column_names %}
        CAST({{ pk_column_name }} AS VARCHAR) AS parent_key_{{ loop.index }}{% if not loop.last %}, {% endif %}
        {% endfor %}
    FROM parent_rows
),
combination_status AS (
    SELECT
        combinations.*,
        parent_keys.parent_key_1 IS NULL AS is_missing
    FROM combinations
    LEFT JOIN parent_keys
    ON
        {% for fk_column_name in fk_column_names %}
        CAST(combinations.{{ fk_column_name }} AS VARCHAR) = parent_keys.parent_key_{{ loop.index }}
        {% if not loop.last %} AND {% endif %}
        {% endfor %}
),
group_stats AS (
    SELECT
        {% for column_name in group_by %}
        {{ column_name }},
        {% endfor %}
        -- SUM() is a HUGEINT, which pandas shows as a float like 5.67587e+06.
        CAST(SUM(n_combination_rows) AS BIGINT) AS n_group_checked,
        CAST(SUM(n_combination_rows) FILTER (WHERE is_missing) AS BIGINT) AS n_group_failures
    FROM combination_status
    GROUP BY
        {% for column_name in group_by %}
        {{ column_name }}{% if not loop.last %}, {% endif %}
        {% endfor %}
),
failing_groups AS (
    SELECT *
    FROM (
        SELECT
            *,
            n_group_failures::DOUBLE / n_group_checked AS group_failure_rate,
            {% if max_failing_fraction_by_group %}
            CASE CAST({{ group_by[0] }} AS VARCHAR)
                {% for group_value, tolerance in max_failing_fraction_by_group.items() %}
                WHEN '{{ group_value | string | replace("'", "''") }}' THEN {{ tolerance | float }}
                {% endfor %}
                ELSE {{ max_failing_fraction }}
            END
            {% else %}
            {{ max_failing_fraction }}
            {% endif %}
            AS group_max_failing_fraction
        FROM group_stats
        WHERE n_group_failures > 0
    )
    WHERE group_failure_rate > group_max_failing_fraction
),
failing_combinations AS (
    SELECT
        combination_status.*
            EXCLUDE (is_missing),
        failing_groups.n_group_checked,
        failing_groups.n_group_failures,
        failing_groups.group_failure_rate,
        failing_groups.group_max_failing_fraction
    FROM combination_status
    INNER JOIN failing_groups
    ON
        {% for column_name in group_by %}
        combination_status.{{ column_name }} IS NOT DISTINCT FROM failing_groups.{{ column_name }}
        {% if not loop.last %} AND {% endif %}
        {% endfor %}
    WHERE combination_status.is_missing
),
-- Only these combinations' child rows are read, and not at all if there are none.
-- Choosing the rows with the smallest hash makes the examples random-looking, but the
-- same on every run.
examples AS (
    SELECT
        {% for column_name in combination_columns %}
        child_rows.{{ column_name }},
        {% endfor %}
        ARG_MIN(child_rows, HASH(child_rows), {{ max_rows_reported }}) AS example_rows
    FROM child_rows
    SEMI JOIN failing_combinations
    ON
        {% for column_name in combination_columns %}
        child_rows.{{ column_name }} IS NOT DISTINCT FROM failing_combinations.{{ column_name }}
        {% if not loop.last %} AND {% endif %}
        {% endfor %}
    GROUP BY
        {% for column_name in combination_columns %}
        child_rows.{{ column_name }}{% if not loop.last %}, {% endif %}
        {% endfor %}
),
unnested_examples AS (
    SELECT
        {% for column_name in combination_columns %}
        {{ column_name }},
        {% endfor %}
        UNNEST(example_rows) AS example_row,
        UNNEST(RANGE(1, LEN(example_rows) + 1)) AS example_number
    FROM examples
)

SELECT
    {% for column_name in combination_columns %}
    failing_combinations.{{ column_name }},
    {% endfor %}
    'missing_parent_key' AS failure_type,
    failing_combinations.n_combination_rows AS n_combination_failures,
    failing_combinations.n_group_failures,
    failing_combinations.n_group_checked,
    failing_combinations.group_failure_rate,
    failing_combinations.group_max_failing_fraction AS max_failing_fraction,
    unnested_examples.example_number,
    example_row.* EXCLUDE (
        {% for column_name in combination_columns %}
        {{ column_name }}{% if not loop.last %}, {% endif %}
        {% endfor %}
    )
FROM failing_combinations
INNER JOIN unnested_examples
ON
    {% for column_name in combination_columns %}
    failing_combinations.{{ column_name }} IS NOT DISTINCT FROM unnested_examples.{{ column_name }}
    {% if not loop.last %} AND {% endif %}
    {% endfor %}
ORDER BY
    unnested_examples.example_number,
    failing_combinations.n_combination_rows DESC,
    {% for column_name in combination_columns %}
    failing_combinations.{{ column_name }}{% if not loop.last %}, {% endif %}
    {% endfor %}
LIMIT {{ max_rows_reported }}

{% else %}

-- We grab the *whole* child row so we can see it in the failure.
, failing_rows AS (
    SELECT child_rows.*
    FROM child_rows
    ANTI JOIN parent_rows
    -- Always compare the key columns as text. A comparison between mismatched types
    -- (e.g. integer child key vs. string parent key) throws a conversion error, and
    -- then the test can't report anything at all. This resulted in a handful of
    -- FK checks being silently skipped historically. Whether the FK column types
    -- agree is a schema question that belongs with the PUDL metadata, not in this
    -- data test. See https://github.com/catalyst-cooperative/pudl/pull/5554
    ON
        {% for fk_column_name, pk_column_name in zip(fk_column_names, pk_column_names) %}
        CAST(child_rows.{{ fk_column_name }} AS VARCHAR) = CAST(parent_rows.{{ pk_column_name }} AS VARCHAR)
        {% if not loop.last %} AND {% endif %}
        {% endfor %}
),
counts AS (
    SELECT
        (SELECT COUNT(*) FROM child_rows) AS n_checked,
        (SELECT COUNT(*) FROM failing_rows) AS n_failures
)

SELECT
    {% for column_name in fk_column_names %}
    failing_rows.{{ column_name }},
    {% endfor %}
    'missing_parent_key' AS failure_type,
    failing_rows.* EXCLUDE (
        {% for column_name in fk_column_names %}
        {{ column_name }}{% if not loop.last %}, {% endif %}
        {% endfor %}
    ),
    counts.n_failures,
    counts.n_checked,
    counts.n_failures::DOUBLE / counts.n_checked AS failure_rate,
    {{ max_failing_fraction }} AS max_failing_fraction
FROM failing_rows
CROSS JOIN counts
WHERE counts.n_failures::DOUBLE / counts.n_checked > {{ max_failing_fraction }}
LIMIT {{ max_rows_reported }}

{% endif %}

{% endtest %}
