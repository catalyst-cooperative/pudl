# `pudl.glue.ferc714`

Extract and transform glue tables between FERC Form 714's CSV and XBRL raw sources.

## `RESP_ID_FERC_MAP_CSV = PUDL_PACKAGE_DATA_PATH / 'glue' / 'respondent_id_ferc714.csv'`

Path to the PUDL ID mapping sheet with the plant map.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `get_respondent_map_ferc714()`

Read in the manual CSV to XBRL FERC714 respondent mapping data.

## `glue()`

Make the FERC 714 glue tables out of stored CSVs of association tables.

This function was mirrored off of ferc1\_eia.glue, but is much more paired down.
