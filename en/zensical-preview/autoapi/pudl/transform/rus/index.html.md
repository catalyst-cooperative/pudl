# `pudl.transform.rus`

Code for transforming RUS data that pertains to more than one RUS Form.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `convert_units(df, old_unit, new_unit, converter)`

Convert units within a column and rename column with new units.

This function assumes that the old units are suffixes in the snake-cased column names, separated by an underscore.

Ex: if you want to convert from kWh's to MWh's the df must have column names like `electric_sales_kwh` or `purchased_kwh`, the old unit would be `kwh`, the new unit would be `mwh` and the converter would be `0.001`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | data table with units you'd like to convert. | *required* |
| `old_unit` | `str` | the unit in the df. This must be the suffix of the column names you'd like to convert. | *required* |
| `new_unit` | `str \| None` | the new unit label you want as the new suffix of the resulting dataframe. If you want no new unit added, this value can be None or an empty string ()""). | *required* |
| `converter` | `float \| int` | the float or integer you need to multiply the old values by to convert the units. | *required* |

## `early_check_pk(df, pk_early=['report_date', 'borrower_id_rus'], raise_fail=True)`

Check the expected primary key of the table.

By default the expected primary key is \["report\_date", "borrower\_id\_rus"\].

## `early_transform(raw_df, boolean_columns_to_fix=[], string_cols_to_simplify=[])`

Standard transforms for raw RUS data.

## `finished_rus_asset_factory(table_name, _core_table_name, io_manager_key=None)`

An asset factory for finished RUS tables.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `table_name` | `str` | the name of the core table. | *required* |
| `_core_table_name` | `str` | the name of the unharvested input table | *required* |
| `io_manager_key` | `str \| None` | the name of the IO Manager of the final asset. | `None` |

Returns:

| Type | Description |
| --- | --- |
| `AssetsDefinition` | A RUS asset. |
