# `pudl.dagster.provenance`

Helpers for recording asset provenance and checking compatibility.

This module builds and interprets Dagster materialization metadata for assets so downstream consumers can verify that the data they are using was created with compatible inputs. Put provenance fingerprints, metadata builders, and compatibility checks here when they describe the identity of a materialized asset, rather than the extraction logic that produces the asset itself.

For the closest Dagster concept, see [https://docs.dagster.io/guides/build/assets/metadata-and-tags](<https://docs.dagster.io/guides/build/assets/metadata-and-tags>)

## `FERC_TO_SQLITE_METADATA_KEY = 'ferc_to_sqlite'`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `FercSqliteProvenance`

The provenance requirements derived from the current run's data config.

Computed from `data_config` and `zenodo_dois` to describe what a compatible FERC SQLite prerequisite must contain. Used by [`ferc_sqlite_provenance_is_compatible`](<#pudl.dagster.provenance.ferc_sqlite_provenance_is_compatible>) to compare against the stored [`FercSqliteProvenanceRecord`](<#pudl.dagster.provenance.FercSqliteProvenanceRecord>) that was written when the DB was built.

### `asset_key`

The AssetKey corresponding to the extracted SQLite database.

### `data_format`

### `dataset`

### `ferc_xbrl_extractor_version`

### `years`

### `zenodo_doi`

## `FercSqliteProvenanceRecord`

Bases: `BaseModel`

Stored provenance + extra debugging fields from materialization time.

### `data_config = None`

### `data_format`

### `dataset`

### `ferc_xbrl_extractor_version = None`

### `source`

### `status`

### `years = None`

### `zenodo_doi = None`

### `from_dagster_instance(instance, dataset, data_format)`

Return FercSqliteProvenanceRecord from dagster metadata if available.

Raises:

| Type | Description |
| --- | --- |
| `RuntimeError` | if no Dagster provenance metadata is available. |

### `from_datapackage(datapackage_path, source)`

Read SQLite provenance metadata from datapackage JSON file.

Note that this method accepts `datapackage_path` as a `UPath` as we read provenance metadata directly from nightly builds (or a local `Path`), but `to_datapackage` only accepts a regular `Path`, as we should never try to write directly to s3.

### `to_datapackage(datapackage_path)`

Write Provenance data to datapackage JSON file.

## `_get_ferc_to_sqlite_asset_key(dataset, data_format)`

Return the asset key corresponding to a ferc\_to\_sqlite asset from dataset/format.

## `ferc_sqlite_provenance_is_compatible(*, observed_provenance, required_provenance)`

Ensure a persisted FERC SQLite prerequisite is compatible with this run.

Compatibility requires three conditions to hold:

1. The Zenodo DOI recorded when the FERC SQLite DB was built must match the current [`ZenodoDoiSettings`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/workspace/datastore.html#pudl.workspace.datastore.ZenodoDoiSettings>). A mismatch means the raw archive has changed version and the DB must be rebuilt.
2. The years stored in the FERC SQLite DB must be a *superset* of the years needed by the current downstream data config. This allows a "full" FERC SQLite DB to serve a "fast" downstream run without an expensive rebuild.
3. The version of `ferc_xbrl_extractor` is the same for XBRL derived data.

## `get_xbrl_extractor_version()`

Return the installed version of `catalystcoop.ferc_xbrl_extractor`.
