# `pudl.metadata.ferc`

Compile FERC charts of accounts and schedule-to-table indexes.

Each FERC form that PUDL covers has a chart of accounts defined in 18 C.F.R. and a list of schedules in its blank form. The modules here derive compact JSON records for both and relate each schedule to the raw XBRL and DBF tables, PUDL tables, and accounts that can be traced to a source. The compiled files live in `src/pudl/package_data/fercN/` and are published with the nightly build outputs.

## `ACCOUNT_FORMS = ('1', '2', '6', '60')`

FERC forms with a compiled chart of accounts. Form 714 has none.

## `FERC_FORMS = ('1', '2', '6', '60', '714')`

FERC forms with a compiled schedule index.

## `FORMAT_VERSION = 1`

Version of the compiled files' structure. Increase it when a change breaks readers.

[`pudl.metadata.ferc.models`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/ferc/models.html#pudl.metadata.ferc.models>) defines the structure and repeats this number.

## `load_compiled_metadata(source, kind)`

Load a compiled `accounts` or `schedules` file for a FERC data source.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `source` | `str` | The data source name, e.g. `ferc1`. | *required* |
| `kind` | `str` | Either `accounts` or `schedules`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `list[dict]` | The records in the compiled file, or an empty list if the source has no such file (for example, Form 714 has no chart of accounts). |

## `published_metadata_files()`

Map the published name of each compiled file to its path in `package_data`.

The names (`ferc1_accounts.json`, `ferc1_schedules.json`, ...) are the ones used alongside the other build outputs, such as `ferc1_xbrl_datapackage.json`.
