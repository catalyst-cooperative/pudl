# `pudl.validate.quality`

Bespoke data quality checking utilities for PUDL data.

This module contains Python-implemented data quality checks that are either too complex to express in SQL for dbt, or that need to be called from outside the Dagster context. Add validation functions here when they are meant to be reused across multiple asset checks, or when they don't cleanly apply to an individual asset.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `ExcessiveNullRowsError`

Bases: `ValueError`

Exception raised when rows have excessive null values.

### `null_rows = null_rows`

## `no_null_rows(df, cols='all', df_name='', max_null_fraction=0.9)`

Check for rows with excessive missing values, usually due to a merge gone wrong.

Sum up the number of NA values in each row and the columns specified by `cols`. If the NA values make up more than `max_null_fraction` of the columns overall, the row is considered Null and the check fails.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Table to check for null rows. | *required* |
| `cols` | `list[str] \| str` | Columns to check for excessive null value. If "all" check all columns. | `'all'` |
| `df_name` | `str` | Name of the dataframe, to aid in debugging/logging. | `''` |
| `max_null_fraction` | `float` | The maximum fraction of NA values allowed in any row. | `0.9` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The input DataFrame, for use with DataFrame.pipe(). |

Raises:

| Type | Description |
| --- | --- |
| `ExcessiveNullRowsError` | If the fraction of NA values in any row is greater than `max_null_fraction`. |

## `weighted_quantile(data, weights, quantile)`

Calculate the weighted quantile of a Series or DataFrame column.

This function allows us to take two columns from a [`pandas.DataFrame`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame>) one of which contains an observed value (data) like heat content per unit of fuel, and the other of which (weights) contains a quantity like quantity of fuel delivered which should be used to scale the importance of the observed value in an overall distribution, and calculate the values that the scaled distribution will have at various quantiles.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `data` | `Series` | A series containing numeric data. | *required* |
| `weights` | `Series` | Weights to use in scaling the data. Must have the same length as data. | *required* |
| `quantile` | `float` | A number between 0 and 1, representing the quantile at which we want to find the value of the weighted data. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `float` | The value in the weighted data corresponding to the given quantile. If there are no values in the data, return [`numpy.nan`](<https://numpy.org/doc/stable/reference/constants.html#numpy.nan>). |
