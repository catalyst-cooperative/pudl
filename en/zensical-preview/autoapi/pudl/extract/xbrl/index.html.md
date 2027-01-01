# `pudl.extract.xbrl`

Generic extractor for all FERC XBRL data.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `FercXbrlDatastore`

Simple datastore wrapper for accessing ferc1 xbrl resources.

### `datastore = datastore`

### `get_filings(year, form)`

Return the corresponding archive full of XBRL filings.

### `get_taxonomy(form)`

Returns the path to the taxonomy entry point within the an archive.

## `_FilteringStream`

Pass-through text stream that drops matching noisy lines.

### `_drop_patterns = drop_patterns`

### `_dropped_previous_line = False`

### `_wrapped = wrapped`

### `flush()`

### `write(text)`

## `_suppress_arelle_message_spam()`

Filter known Arelle console spam without suppressing normal logs.

## `convert_form(ferc_to_sqlite, form, datastore, pudl_paths, batch_size=None, workers=None, loglevel='INFO')`

Clone a single FERC XBRL form to SQLite.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `ferc_to_sqlite` | `FercToSqliteDataConfig` | Validated data configuration for converting FERC data to SQLite. | *required* |
| `form` | `FercForm` | FERC form number. | *required* |
| `datastore` | `FercXbrlDatastore` | Instance of a FERC XBRL datastore for retrieving data. | *required* |
| `pudl_paths` | `PudlPaths` | `PudlPaths` resource. | *required* |
| `batch_size` | `int \| None` | Number of XBRL filings to process in a single CPU process. | `None` |
| `workers` | `int \| None` | Number of CPU processes to create for processing XBRL filings. | `None` |
| `loglevel` | `str` | Log level to pass to `ferc_xbrl_extractor`. | `'INFO'` |
