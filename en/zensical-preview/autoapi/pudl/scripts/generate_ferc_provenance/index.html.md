# `pudl.scripts.generate_ferc_provenance`

CLI for generating FERC SQLite provenance requirements for caching.

This tool generates a JSON representation of the inputs that affect the materialization of FERC SQLite assets. This representation can be hashed in CI to detect when the cached SQLite databases need to be rebuilt.

## `get_provenance(dataset, data_format)`

Return the current provenance requirements for a FERC SQLite asset.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `dataset` | `str` | The name of the dataset (e.g. 'ferc1', 'ferc714'). | *required* |
| `data_format` | `str` | The data format ('dbf' or 'xbrl'). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `dict` | A dictionary containing the provenance requirements. |

## `main(dataset, data_format)`

Generate a JSON representation of the provenance for a FERC SQLite asset.

This output can be hashed to detect changes in raw data versions (DOIs), data configurations (years), or extractor versions.
