# `pudl.extract.extractor`

Generic functionality for extractors.

## `PartitionSelection = list[StrInt] | tuple[StrInt] | StrInt`

## `StrInt = str | int`

## `TIME_PARTITION_KEYS = ('years', 'half_years', 'year_quarters', 'year_months')`

Keys of the working partitions of a data source that are points in time.

## `dagster_dict_str_strint = DagsterType(name='dict[str, str | int]', type_check_fn=_is_dict_str_strint)`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `GenericExtractor`

Bases: `ABC`

Generic extractor base class.

Extractors are generic over the type of the metadata that they use, so that extractors for datasets with more specialized metadata, such as Excel files, can use its methods with type checking.

`MetadataT` is the conventional name for a type variable (the `T` stands for "Type"): a placeholder, limited here to [`GenericMetadata`](<#pudl.extract.extractor.GenericMetadata>), that each subclass fills in, e.g. `GenericExtractor[ExcelMetadata]`.

### `BLACKLISTED_PAGES = []`

List of supported pages that should not be extracted.

### `_dataset_name = self._metadata.get_dataset_name()`

### `_metadata = metadata`

### `cols_added = []`

### `ds = ds`

### `combine(dfs, page)`

Concatenate dataframes into one, take any special steps for processing final page.

### `extract(**partitions)`

Extracts dataframes.

Returns dict where keys are page names and values are DataFrames containing data across given years.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `partitions` | `PartitionSelection` | keyword argument dictionary specifying how the source is partitioned and which particular partitions to extract. Examples: `{'years': [2009, 2010]}` `{'year_month': '2020-08'}` `{'form': 'gas_distribution', 'year'='2020'}` | `{}` |

### `get_page_cols(page, partition_selection)`

Get the columns for a particular page and partition key.

### `load_source(page, **partition)`

Produce the source data for the given page and partition(s).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `page` | `str` | pudl name for the dataset contents, eg "boiler\_generator\_assn" or "coal\_stocks" | *required* |
| `partition` | `PartitionSelection` | partition to load. Examples: `{'year': 2009}` `{'year_month': '2020-08'}` | `{}` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | pd.DataFrame instance with the source data |

### `process_final_page(df, page)`

Final processing stage applied to a page DataFrame.

### `process_raw(df, page, **partition)`

Takes any special steps for processing raw data and renaming columns.

### `process_renamed(df, page, **partition)`

Takes any special steps for processing data after columns are renamed.

### `source_filename(page, **partition)`

Produce the source file name as it will appear in the archive.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `page` | `str` | pudl name for the dataset contents, eg "boiler\_generator\_assn" or "coal\_stocks" | *required* |
| `partition` | `PartitionSelection` | partition to load. Examples: `{'year': 2009}` `{'year_month': '2020-08'}` | `{}` |

Returns:

| Type | Description |
| --- | --- |
| `str` | string name of the source file |

### `validate(df, page, **partition)`

Check if there are any missing or extra columns.

## `GenericMetadata`

Load generic metadata from files under src/pudl/package\_data.

When metadata object is instantiated, it is given a ${dataset} name and it will attempt to load csv files from src/pudl/package\_data/${dataset}.

It expects the following kinds of files:

- column\_map/${page}.csv currently informs us how to translate input column names to standardized pudl names for given (partition, input\_col\_name). Relevant page is encoded in the filename.

The files that describe the structure of a dataset, such as the column maps, only need a row for the partitions in which that structure is different from the partition before it, like a change log. When they are loaded, each row is carried forward to the later working partitions of the data source that do not have a row (see [`expand_partitions`](<#pudl.extract.extractor.expand_partitions>)). Only working partitions are filled in, and only from rows of working partitions: nothing extracts the others, so nothing would check what they were filled in with.

`file_map.csv` is never filled in. It needs a row for every partition that has been mapped, including any that are not working partitions, and is the authoritative record of what has been mapped.

### `_column_map = self._load_column_maps(column_map_path)`

### `_dataset_name = dataset_name`

### `_file_map = self._load_file_map() if (self._path / 'file_map.csv').exists() else None`

### `_path = PUDL_PACKAGE_DATA_PATH / dataset_name`

### `_working_partitions = working_time_partitions(dataset_name)`

### `_get_partition_selection(partition)`

Grab the partition key.

### `_load_change_log_csv(package_path, filename)`

Load a metadata file that only has rows for the partitions that changed.

The rows are carried forward to the working partitions that do not have one.

### `_load_column_maps(column_map_path)`

Create a dictionary of all column mapping CSVs to use in get\_column\_map().

### `_load_csv(package_path, filename, dtype=None)`

Load metadata from a filename that is found in a package directory.

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | If any cell is empty. |

### `_load_file_map()`

Load the map from partitions (rows) and pages (columns) to source file names.

Every cell must be a string: either the name of the source file, or `-1` if there is no file for that page and partition. This file is never filled in.

### `get_all_columns(page)`

Returns list of all pudl columns for a given page across all partitions.

### `get_all_pages()`

Returns list of all known pages.

### `get_column_map(page, **partition)`

Return dictionary of original columns to renamed columns for renaming in a given partition and page.

Columns that don't exist in this partition/page will show up as pd.nan, so we need to filter those out.

### `get_dataset_name()`

Returns the name of the dataset described by this metadata.

### `get_file_name(page, **partition)`

Returns file name of given partition and page.

Raises:

| Type | Description |
| --- | --- |
| `FileNotFoundError` | If the dataset has no `file_map.csv`. |

## `_is_dict_str_strint(_context, x)`

## `concat_pages(paged_dfs)`

Concatenate similar pages of data from different years into single dataframes.

Transform a list of dictionaries of dataframes into a single dictionary of dataframes, where each dataframe is the concatenation of dataframes with identical keys from the input list.

For the relatively large EIA930 dataset this is a very memory-intensive operation, so the op is tagged with a high memory-use tag. For all the other datasets which use this op, the time spent concatenating pages is very brief, so this tag should not impact the overall concurrency of the DAG much.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `paged_dfs` | `list[dict[str, DataFrame]]` | A list of dictionaries whose keys are page names, and values are extracted DataFrames. Each element of the list corresponds to a single year of the dataset being extracted. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `dict[str, DataFrame]` | A dictionary of DataFrames keyed by page name, where the DataFrame contains that page's data from all extracted years concatenated together. |

## `expand_partitions(df, partitions)`

Expand a change log of partitions into a record of every partition.

The rows of `df` are indexed by partition, and only need to include the partitions in which the description of the data differs from the one in the partition before it. Data is forward filled for the entire row to fill the gaps between mapped partitions.

Nothing is backfilled, so partitions before the first row are not described. A frame with a row for every partition is returned unchanged. Partitions are compared as strings, so their labels must sort chronologically.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | The rows of the partitions that have a different description than the partition before them, in ascending order of partition. | *required* |
| `partitions` | `Iterable[str]` | Every partition to describe, including those without a row. The partitions in the index of `df` are always described. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | If the partitions in the index are not unique and in ascending order, as the partition that a row is carried forward from is the closest one before. |

## `partition_extractor_factory(extractor_cls, name)`

Construct a Dagster op that extracts one partition of data, given an extractor.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `extractor_cls` | `Callable[[Datastore], GenericExtractor]` | Extractor class, or other callable that makes an extractor from a datastore, used to extract the data. | *required* |
| `name` | `str` | Name of an Excel based dataset (e.g. "eia860"). | *required* |

## `partitions_from_data_config_factory(name)`

Construct a Dagster op to get target partitions from data config in Dagster context.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `name` | `str` | Name of an Excel based dataset (e.g. "eia860"). | *required* |

## `raw_df_factory(extractor_cls, name)`

Return a dagster graph asset to extract raw DataFrames from CSV or Excel files.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `extractor_cls` | `Callable[[Datastore], GenericExtractor]` | The dataset-specific CSV or Excel extractor used to extract the data. Must correspond to the dataset identified by `name`. | *required* |
| `name` | `str` | Name of a CSV or Excel based dataset (e.g. "eia860" or "eia930"). | *required* |

## `working_time_partitions(dataset_name)`

Return the sorted time partitions that a data source is processed for.

These are the values of the time-like keys (see [`TIME_PARTITION_KEYS`](<#pudl.extract.extractor.TIME_PARTITION_KEYS>)) of the `working_partitions` of the data source in [`pudl.metadata.sources.SOURCES`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/sources.html#pudl.metadata.sources.SOURCES>). Datasets that are not data sources, such as the test datasets, have none.

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | If the data source has working partitions of more than one temporal resolution (e.g. both `years` and `year_months`), since the partitions of different resolutions can't be meaningfully ordered or carried forward together. |
