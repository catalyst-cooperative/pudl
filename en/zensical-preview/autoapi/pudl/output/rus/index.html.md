# `pudl.output.rus`

Create output tables for RUS-7 and RUS-12.

## `out_rus12_assets = [out_rus_asset_factory(core_table_name=core_table_name, borrower_table_name='core_rus12__entity_borrowers', io_manager_key='parquet_io_manager') for core_table_name in HARVESTED_CORE_TABLES_RUS12]`

## `out_rus7_assets = [out_rus_asset_factory(core_table_name=core_table_name, borrower_table_name='core_rus7__entity_borrowers', io_manager_key='parquet_io_manager') for core_table_name in HARVESTED_CORE_TABLES_RUS7]`

## `out_rus_asset_factory(core_table_name, borrower_table_name, io_manager_key=None)`

An asset factory for finished RUS output tables.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `core_table_name` | `str` | the name of the core table. | *required* |
| `borrower_table_name` | `str` | the name of the borrower table which we want to merge onto the core table. | *required* |
| `io_manager_key` | `str \| None` | the name of the IO Manager of the final asset. | `None` |

Returns:

| Type | Description |
| --- | --- |
| `AssetsDefinition` | A RUS output asset. |
