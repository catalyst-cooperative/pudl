# `pudl.extract.excel`

Load excel metadata CSV files form a python data package.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `ExcelExtractor`

Bases: `GenericExtractor[ExcelMetadata]`

Logic for extracting [`pd.DataFrame`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame>) from Excel spreadsheets.

This class implements the generic dataset agnostic logic to load data from excel spreadsheet simply by using excel Metadata for given dataset.

It is expected that individual datasets will subclass this code and add custom business logic by overriding necessary methods.

When implementing custom business logic, the following should be modified:

1. DATASET class attribute controls which excel metadata should be loaded.
2. BLACKLISTED\_PAGES class attribute specifies which pages should not be loaded from the underlying excel files even if the metadata is available. This can be used for experimental/new code that should not be run yet.
3. dtypes() should return dict with {column\_name: pandas\_datatype} if you need to specify which datatypes should be uded upon loading.
4. If data cleanup is necessary, you can apply custom logic by overriding one of the following functions (they all return the modified dataframe):
5. process\_raw() is applied right after loading the excel DataFrame from the disk.
6. process\_renamed() is applied after input columns were renamed to standardized pudl columns.
7. process\_final\_page() is applied when data from all available years is merged into single DataFrame for a given page.
8. get\_datapackage\_resources() if partition is anything other than a year, this method should be overwritten in the dataset-specific extractor.

### `_file_cache = {}`

### `add_data_maturity(df, page, **partition)`

Add data\_maturity column to indicate the maturity of partition data.

The three options enumerated here are `final`, `provisional` or `monthly_update` (`incremental_ytd` is not currently implemented). We determine if a df should be labeled as `provisional` by using the file names because EIA seems to always include `Early_Release` in the file names. We determine if a df should be labeled as `monthly_update` by checking if the `self.dataset_name` is `eia860m`.

This method adds a column and thus adds `data_maturity` to `self.cols_added`.

### `get_dtypes(page, **partition)`

Provide custom dtypes for given page and partition.

May return either a mapping of column name to dtype, or a single dtype to apply to every column, matching the `dtype` argument of [`pandas.read_excel`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.read_excel.html#pandas.read_excel>).

### `load_source(page, **partition)`

Produce the ExcelFile object for the given (partition, page).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `page` | `str` | pudl name for the dataset contents, eg "boiler\_generator\_assn" or "coal\_stocks", | *required* |
| `partition` | `PartitionSelection` | partition to load. Examples: `{'year': 2009}` `{'year_month': '2020-08'}` | `{}` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | pd.DataFrame instance with the parsed Excel spreadsheet frame |

### `process_raw(df, page, **partition)`

Transforms raw dataframe and rename columns.

### `source_filename(page, **partition)`

Produce the xlsx document file name as it will appear in the archive.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `page` | `str` | pudl name for the dataset contents, eg "boiler\_generator\_assn" or "coal\_stocks" | *required* |
| `partition` | `PartitionSelection` | partition to load. Examples: `{'year': 2009}` `{'year_month': '2020-08'}` | `{}` |

Returns:

| Type | Description |
| --- | --- |
| `str` | string name of the xlsx file |

### `zipfile_resource_partitions(page, **partition)`

Specify the partitions used for returning a zipfile from the datastore.

By default, this method appends any page to partition mapping in [`ExcelMetadata.get_page_partitions`](<#pudl.extract.excel.ExcelMetadata.get_page_partitions>). Most datasets do not have page to part maps and just return the same partition that is passed in. If you have dataset-specific partition mappings that are needed to return a zipfile from the datastore, override this method to return the desired partitions.

## `ExcelMetadata`

Bases: `GenericMetadata`

Load Excel metadata from files under src/pudl/package\_data.

Excel sheet files may contain many different tables. When we load those into dataframes, metadata tells us how to do this. Metadata generally informs us about the position of a given page in the file (which sheet and which row) and it informs us how to translate excel column names into standardized column names.

When metadata object is instantiated, it is given a ${dataset} name and it will attempt to load csv files from src/pudl/package\_data/${dataset}.

It expects the following kinds of files:

- skiprows.csv tells us how many initial rows should be skipped when loading data for given (partition, page).
- skipfooter.csv tells us how many bottom rows should be skipped when loading data for given partition (partition, page).
- page\_map.csv tells us what is the excel sheet name that should be read when loading data for given (partition, page)
- column\_map/${page}.csv currently informs us how to translate input column names to standardized pudl names for given (partition, input\_col\_name). Relevant page is encoded in the filename.

Optional file:

- page\_part\_map.csv tells us what secondary partition (e.g. "form") needs to be specified to correctly identify the file housing the desired page. This is only required when a file can only be uniquely located using a combination of partitions (e.g. form and year).

### `_page_map = self._load_change_log_csv(self._path, 'page_map.csv')`

### `_page_part_map = self._load_csv(self._path, 'page_part_map.csv')`

### `_skipfooter = self._load_change_log_csv(self._path, 'skipfooter.csv')`

### `_skiprows = self._load_change_log_csv(self._path, 'skiprows.csv')`

### `get_form(page)`

Returns the form name for a given page.

### `get_page_partitions(page)`

Return the secondary partitions needed to locate the file for a page.

These come from `page_part_map.csv`, which most datasets do not have, so they have no secondary partitions.

### `get_sheet_name(page, **partition)`

Return name of Excel sheet containing data for given partition and page.

### `get_skipfooter(page, **partition)`

Return number of footer rows to skip when loading a partition and page.

### `get_skiprows(page, **partition)`

Return number of header rows to skip when loading a partition and page.
