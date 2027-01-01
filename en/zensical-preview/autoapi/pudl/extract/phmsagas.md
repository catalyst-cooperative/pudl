# `pudl.extract.phmsagas`

Retrieves data from PHMSA natural gas spreadsheets for analysis.

This modules pulls data from PHMSA's published Excel spreadsheets.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `raw_phmsagas__all_dfs = raw_df_factory(Extractor, name='phmsagas')`

## `Extractor`

Bases: `ExcelExtractor`

Extractor for the excel dataset PHMSA.

### `load_source(page, **partition)`

Run same load\_source and then replace all periods w/ n's.

There are a ton of identical column names in the raw dataset for 1984. Typically these get processed in load\_source via pd.read\_excel which adds a period and then an auto-incremented number as a suffix. Then this data gets run through [`pudl.helpers.simplify_columns`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.simplify_columns>) which converts all non-alphanumeric (aka periods) into spaces and then condenses any multiple spaces into one space. This would all be fine and good except for the fact that there are 22 column names that are identical expect for trailing spaces in the raw source. These trailing spaces effectively get removed in [`pudl.helpers.simplify_columns`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.simplify_columns>) and then we have duplicate column names. This method runs the parent adds \_n\#'s to these trailing space column names.

### `process_renamed(df, page, **partition)`

Drop columns that get mapped to other assets and columns with unstructured data.

Old-ish years (1990-2009) of PHMSA data have one Excel tab in the raw data, while newer data has multiple tabs. To extract data into tables that follow the newer data format without duplicating the older data, we need to split older pages into multiple tables by column. To prevent each table from containing all columns from these older years, filter by the list of columns specified for the page, with a warning.

The oldest years (before 1990) contain multiple years in one tab. The records contain a report\_year column but some of them are reported at a two digit year (ex: 87 for 1987). We convert these into four digit years.

## `extract_phmsagas(context, raw_phmsagas__all_dfs)`

Extract raw PHMSA gas data from excel sheets into dataframes.
