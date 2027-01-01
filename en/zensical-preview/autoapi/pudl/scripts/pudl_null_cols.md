# `pudl.scripts.pudl_null_cols`

A CLI tool for generating expect\_column\_not\_all\_null dbt test conditions.

## `ALL_TABLES = [r.name for r in all_resources()]`

## `logger = get_logger(__name__)`

## `compact_row_condition(null_years, available_years, date_column)`

Generate a compact SQL condition that excludes entirely null years.

This function generates conditions that are compatible with the expect\_columns\_not\_all\_null test, which automatically excludes recent years when ignore\_eia860m\_nulls=true. Any column that's entirely null across all available years will result in an error -- such columns need to be debugged, or explicitly excluded from the data test. They may also be a sign that you've run the script against incomplete output (e.g. the Fast ETL, not the Full ETL).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `null_years` | `list[int]` | List of years where the column is entirely null | *required* |
| `available_years` | `list[int]` | List of all years present in the dataset | *required* |
| `date_column` | `str` | The date column to use for year extraction. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `str` | A compact SQL condition string that works with the dbt test's automatic year exclusion |

## `date_column_to_year_expr(date_column)`

Convert a date column to a year extraction expression.

## `get_available_years(table_name, date_column, max_year=None)`

Generate a list of all years present in the named table.

## `get_null_years(table_name, column, date_column, max_year=None)`

Find years where a specific column is entirely null.

## `infer_row_conditions(table_name, date_column, max_year=None)`

Analyze a single table for null columns and generate conditions.

## `main(table_name, ignore_eia860m, date_column, max_year)`

Generate row\_conditions for use with the expect\_columns\_not\_all\_null dbt test.

While these row conditions will work out of the box in many cases, they need to be reviewed and potentially adjusted to ensure they are appropriate for the specific table and its data.

## `max_eia860_year()`

Get the maximum year available in the EIA-860 dataset.
