# `pudl.dagster.assets.raw.ferc_to_sqlite`

Dagster asset definitions for granular FERC-to-SQLite extraction.

This module defines the prerequisite assets that build the FERC DBF and XBRL derived SQLite databases used elsewhere in the PUDL pipeline. It should contain asset factories, resource requirements, and materialization metadata specific to those prerequisite databases, rather than the downstream transforms that consume them.

## `NETWORK_ERRORS = (TimeoutError, ConnectionError, ConnectTimeoutError, EndpointConnectionError, ReadTimeoutError)`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `raw_ferc1_dbf__sqlite = ferc_to_sqlite_asset_factory(dataset=FercForm.FORM1, data_format='dbf', extract_function=lambda context: Ferc1DbfExtractor(datastore=context.resources.datastore, data_config=context.resources.global_data_config.ferc_to_sqlite, output_path=context.resources.pudl_paths.pudl_output).execute(), op_tags={'dagster/priority': 10})`

## `raw_ferc1_xbrl__sqlite = ferc_to_sqlite_asset_factory(dataset=FercForm.FORM1, data_format='xbrl', extract_function=lambda context: convert_form(ferc_to_sqlite=context.resources.global_data_config.ferc_to_sqlite, form=FercForm.FORM1, datastore=FercXbrlDatastore(context.resources.datastore), pudl_paths=context.resources.pudl_paths, batch_size=context.resources.runtime_settings.xbrl_batch_size, workers=context.resources.runtime_settings.xbrl_num_workers, loglevel=context.resources.runtime_settings.xbrl_loglevel), op_tags={'dagster/priority': 10})`

## `raw_ferc2_dbf__sqlite = ferc_to_sqlite_asset_factory(dataset=FercForm.FORM2, data_format='dbf', extract_function=lambda context: Ferc2DbfExtractor(datastore=context.resources.datastore, data_config=context.resources.global_data_config.ferc_to_sqlite, output_path=context.resources.pudl_paths.pudl_output).execute(), op_tags={'dagster/priority': 10})`

## `raw_ferc2_xbrl__sqlite = ferc_to_sqlite_asset_factory(dataset=FercForm.FORM2, data_format='xbrl', extract_function=lambda context: convert_form(ferc_to_sqlite=context.resources.global_data_config.ferc_to_sqlite, form=FercForm.FORM2, datastore=FercXbrlDatastore(context.resources.datastore), pudl_paths=context.resources.pudl_paths, batch_size=context.resources.runtime_settings.xbrl_batch_size, workers=context.resources.runtime_settings.xbrl_num_workers, loglevel=context.resources.runtime_settings.xbrl_loglevel), op_tags={'dagster/priority': 10})`

## `raw_ferc60_dbf__sqlite = ferc_to_sqlite_asset_factory(dataset=FercForm.FORM60, data_format='dbf', extract_function=lambda context: Ferc60DbfExtractor(datastore=context.resources.datastore, data_config=context.resources.global_data_config.ferc_to_sqlite, output_path=context.resources.pudl_paths.pudl_output).execute(), op_tags={'dagster/priority': 10})`

## `raw_ferc60_xbrl__sqlite = ferc_to_sqlite_asset_factory(dataset=FercForm.FORM60, data_format='xbrl', extract_function=lambda context: convert_form(ferc_to_sqlite=context.resources.global_data_config.ferc_to_sqlite, form=FercForm.FORM60, datastore=FercXbrlDatastore(context.resources.datastore), pudl_paths=context.resources.pudl_paths, batch_size=context.resources.runtime_settings.xbrl_batch_size, workers=context.resources.runtime_settings.xbrl_num_workers, loglevel=context.resources.runtime_settings.xbrl_loglevel), op_tags={'dagster/priority': 10})`

## `raw_ferc6_dbf__sqlite = ferc_to_sqlite_asset_factory(dataset=FercForm.FORM6, data_format='dbf', extract_function=lambda context: Ferc6DbfExtractor(datastore=context.resources.datastore, data_config=context.resources.global_data_config.ferc_to_sqlite, output_path=context.resources.pudl_paths.pudl_output).execute(), op_tags={'dagster/priority': 10})`

## `raw_ferc6_xbrl__sqlite = ferc_to_sqlite_asset_factory(dataset=FercForm.FORM6, data_format='xbrl', extract_function=lambda context: convert_form(ferc_to_sqlite=context.resources.global_data_config.ferc_to_sqlite, form=FercForm.FORM6, datastore=FercXbrlDatastore(context.resources.datastore), pudl_paths=context.resources.pudl_paths, batch_size=context.resources.runtime_settings.xbrl_batch_size, workers=context.resources.runtime_settings.xbrl_num_workers, loglevel=context.resources.runtime_settings.xbrl_loglevel), op_tags={'dagster/priority': 10})`

## `raw_ferc714_xbrl__sqlite = ferc_to_sqlite_asset_factory(dataset=FercForm.FORM714, data_format='xbrl', extract_function=lambda context: convert_form(ferc_to_sqlite=context.resources.global_data_config.ferc_to_sqlite, form=FercForm.FORM714, datastore=FercXbrlDatastore(context.resources.datastore), pudl_paths=context.resources.pudl_paths, batch_size=context.resources.runtime_settings.xbrl_batch_size, workers=context.resources.runtime_settings.xbrl_num_workers, loglevel=context.resources.runtime_settings.xbrl_loglevel), op_tags={'dagster/priority': 10})`

## `FercPaths`

Helper class to get paths to various FERC paths both local and remote.

### `data_format`

### `local_datapackage_path`

### `local_duckdb_path = None`

### `local_parquet_path = None`

### `local_sqlite_path`

### `local_taxonomy_json_path = None`

### `nightly_datapackage_path`

### `nightly_duckdb_path = None`

### `nightly_parquet_path = None`

### `nightly_sqlite_path`

### `nightly_taxonomy_json_path = None`

### `delete_local_outputs()`

Helper function to delete local outputs before starting extraction.

### `from_dataset_format(dataset, data_format, paths)`

Initialize class based on `dataset` and `data_format`.

## `_check_for_cached_db_w_compatible_provenance(dataset, data_format, zenodo_doi, paths, ferc_to_sqlite)`

Check to see if there is a compatible outputs either locally, or in nightly builds.

This function will first check the local datapackage for the specified `dataset` and `data_format` to see if it contains a `FercSqliteProvenanceRecord` that is compatible with the requirements of the current run. If the local datapckage doesn't exist or contains an incompatible record, it will then download the datapackage produced by the most recent nightly build and perform the same check. If the nightly outputs are found to be compatible with the current run, then it will download all associated outputs from that run. For DBF outputs, this includes the SQLite file and the datapackage JSON file, while XBRL outputs also include a duckdb file, parquet files, and a taxonomy JSON file.

If the environment variable, `PUDL_FORCE_FERC_TO_SQLITE`, is set to `true`, then this function will immediately return `None`, triggering the normal extraction.

Returns:

| Type | Description |
| --- | --- |
| `FercSqliteProvenanceRecord \| None` | Compatible `FercSqliteProvenanceRecord` if one is found, otherwise `None`. |

## `_download_nightly_outputs(data_format, paths)`

Download `ferc_to_sqlite` outputs from s3.

This will download all outputs produced by the `ferc_to_sqlite` process for the provided `dataset` and `data_format`. For the 'DBF' format, this includes the SQLite db and a datapackage JSON file, while 'XBRL' will include both of these plus a DuckDB file, parquet files, and the taxonomy JSON file.

## `_download_zipped_outputs(paths, output_format)`

Download nightly zipfile containing sqlite or parquet outputs and extract to local cache.

## `ferc_to_sqlite_asset_factory(*, dataset, data_format, extract_function, op_tags=None)`

Create a FERC-to-SQLite prerequisite asset for a specific FERC dataset.
