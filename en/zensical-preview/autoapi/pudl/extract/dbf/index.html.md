# `pudl.extract.dbf`

Generalized DBF extractor for FERC data.

## `DBF_TYPES = {'C': sa.String, 'D': sa.Date, 'F': sa.Float, 'I': sa.Integer, 'L': sa.Boolean, 'M': sa.Text, 'N': sa.Float, 'T': sa.DateTime, '0': sa.Integer}`

Dict: A mapping of DBF field types to SQLAlchemy Column types.

This dictionary maps the strings which are used to denote field types in the DBF objects to the corresponding generic SQLAlchemy Column types: These definitions come from a combination of the dbfread example program dbf2sqlite and this DBF file format documentation page: [http://www.dbase.com/KnowledgeBase/int/db7\_file\_fmt.htm](<http://www.dbase.com/KnowledgeBase/int/db7_file_fmt.htm>)

Field types that are not mapped are in [`UNSUPPORTED_DBF_TYPES`](<#pudl.extract.dbf.UNSUPPORTED_DBF_TYPES>).

## `UNSUPPORTED_DBF_TYPES = {'B': '.DBT block number, binary string', '@': 'Timestamp... Date = Julian Day, Time is in milliseconds?', '+': 'Autoincrement (e.g. for IDs)', 'O': 'Double, 8 bytes', 'G': 'OLE 10 digit/byte number of a .DBT block, stored as string'}`

Dict: DBF field types that are not mapped to SQLAlchemy types, with descriptions.

A [`NotImplementedError`](<https://docs.python.org/3/builtins/exceptions.html#NotImplementedError>) is raised if a field of one of these types is encountered.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `AbstractFercDbfReader`

Bases: `Protocol`

This is the interface definition for dealing with fox-pro datastores.

### `get_archive(**filters)`

Returns single archive matching specific filters.

### `get_dataset()`

Returns name of the dataset that this datastore provides access to.

### `get_table_names()`

Returns list of all available table names.

### `load_table_dfs(table_name, partitions)`

Returns the dataframes that contain data for a given table by partition.

## `DbcFileMissingError`

Bases: `Exception`

This is raised when the DBC index file is missing.

## `DbfTableSchema`

Simple data-wrapper for the fox-pro table schema.

### `_column_types = {}`

### `_columns = []`

### `_short_name_map = {}`

### `name = table_name`

### `add_column(col_name, col_type, short_name=None)`

Adds a new column to this table schema.

### `create_sa_table(sa_meta)`

Creates SQLAlchemy table described by this instance.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `sa_meta` | `MetaData` | new table will be written to this MetaData object. | *required* |

### `get_column_names()`

Returns set of long column names.

### `get_column_rename_map()`

Returns dictionary that maps from short to long column names.

### `get_columns()`

Iterates over the (column\_name, column\_type) pairs.

## `FercDbfArchive`

Represents API for accessing files within a single DBF archive.

Typically, archive contains data for a single year and single FERC form dataset (e.g. FERC Form 1 or FERC Form 2).

### `_table_file_map = table_file_map`

### `_table_schemas = {}`

### `dbc_path = dbc_path`

### `field_parser = field_parser`

### `partition = dict(partition)`

### `root_path = dbc_path.parent`

### `zipfile = zipfile`

### `get_db_schema()`

Returns dict with table names as keys, and list of column names as values.

### `get_file(filename)`

Opens the file within this archive.

### `get_table_dbf(table_name)`

Opens the DBF for a given table.

### `get_table_schema(table_name)`

Returns TableSchema for a given table and a given year.

### `load_table(table_name)`

Returns dataframe that holds data for a table contained within this archive.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `table_name` | `str` | name of the table. | *required* |

## `FercDbfExtractor`

Generalized class for loading data from foxpro databases into SQLAlchemy and parquet.

When subclassing from this generic extractor, one should implement dataset specific logic in the following manner:

1. set DATABASE\_NAME class attribute. This controls what filename is used for the output sqlite database.
2. Implement get\_dbf\_reader() method to return the right kind of dataset specific AbstractDbfReader instance.

Dataset specific logic and transformations can be injected by overriding:

1. finalize\_schema() in order to modify sqlite schema. This is called just before the schema is written into the sqlite database. This is good place for adding primary and/or foreign key constraints to tables.
2. aggregate\_table\_frames() is responsible for concatenating individual data frames (one par input partition) into single one. This is where deduplication can take place.
3. transform\_table(table\_name, df) will be invoked after dataframe is loaded from the foxpro database and before it's written to sqlite. This is good place for table-specific preprocessing and/or cleanup.
4. postprocess() is called after data is written to sqlite. This can be used for database level final cleanup and transformations (e.g. injecting missing respondent\_ids).

The extraction logic is invoked by calling execute() method of this class.

### `DATABASE_NAME`

### `DATASET`

### `data_config = self.get_data_config(data_config)`

### `datapackage_path`

Returns the path to the datapackage for this resource.

### `datastore = datastore`

### `dbf_reader = self.get_dbf_reader(datastore)`

### `output_path = output_path`

### `sqlite_engine = sa.create_engine(self.get_db_uri())`

### `sqlite_meta = sa.MetaData()`

### `_clean_frictionless_types(type_)`

Normalize types from SQLite to frictionless.

### `aggregate_table_frames(table_name, dfs)`

Function to aggregate partitioned data frames into a single one.

By default, this simply concatenates the frames, but custom dataset specific behaviors can be implemented.

### `create_sqlite_tables()`

Creates database schema based on the input tables.

### `execute()`

Runs the extraction of the data from dbf to sqlite and parquet.

### `finalize_schema(meta)`

This method is called just before the schema is written to sqlite.

You can use this method to apply dataset specific alterations to the schema, such as adding primary and foreign key constraints.

### `get_dagster_op()`

Returns dagstger op that runs this extractor.

### `get_data_config(ferc_to_sqlite_data_config)`

Returns dataset relevant data configuration from ferc\_to\_sqlite\_data\_config.

### `get_db_path()`

Returns the path to the sqlite database.

### `get_db_uri()`

Returns the connection string for the sqlite database.

### `get_dbf_reader(datastore)`

Returns appropriate instance of AbstractFercDbfReader to access the data.

### `initialize_database()`

Create sqlalchemy engine and metadata.

### `is_valid_partition(fl)`

Returns True if the partition filter should be considered for processing.

### `load_table_data()`

Loads all tables from fox pro database and writes them to sqlite.

### `postprocess()`

This method is called after all the data is loaded into sqlite.

### `to_frictionless()`

Create a frictionless DataPackage describing the DBF DB and write to a JSON file.

### `to_parquet()`

Write parquet files for this resource.

### `transform_table(table_name, in_df)`

Transforms the content of a single table.

This method can be used to modify contents of the dataframe after it has been loaded from fox pro database and before it's written to sqlite database.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `table_name` | `str` | name of the table that the dataframe is associated with | *required* |
| `in_df` | `DataFrame` | dataframe that holds all records. | *required* |

## `FercDbfReader`

Wrapper to provide standardized access to FERC DBF databases.

### `_archives = {}`

### `_dbc_path = {}`

### `_table_file_map = {}`

### `dataset = dataset`

### `datastore = datastore`

### `field_parser = field_parser`

### `_normalize(filters)`

Casts partition values to lowercase strings.

### `_open_csv_resource(base_filename)`

Open the given resource file as [`csv.DictReader`](<https://docs.python.org/3/library/csv.html#csv.DictReader>).

### `get_archive(**filters)`

Returns single dbf archive matching given filters.

Archives are cached per reader instance, by their filters. The cache is a plain dict rather than [`functools.lru_cache`](<https://docs.python.org/3/library/functools.html#functools.lru_cache>) so that this stays an ordinary method, as [`AbstractFercDbfReader`](<#pudl.extract.dbf.AbstractFercDbfReader>) declares it.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `filters` |  | The partition of the archive. It must include `year`, which selects the DBC file that describes the archive's schema. | `{}` |

### `get_dataset()`

Return the name of the dataset this datastore works with.

### `get_table_names()`

Returns list of tables that this datastore provides access to.

### `load_table_dfs(table_name, partitions)`

Returns all data for a given table.

Merges data for a given table across all partitions.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `table_name` | `str` | name of the table to load. | *required* |
| `partitions` | `list[dict[str, Any]]` | list of partition filters to use | *required* |

### `valid_partition_filter(fl)`

Returns True if a given filter fl is considered to be valid.

This can be used to eliminate partitions that are not suitable for processing, e.g. for early years of FERC Form 2, databases marked with part=1 or part=2 are not suitable.

## `FercFieldParser`

Bases: `FieldParser`

A custom DBF parser to deal with bad FERC data types.

### `parseN(field, data)`

Augments the Numeric DBF parser to account for bad FERC data.

There are a small number of bad entries in the backlog of FERC Form 1 data. They take the form of leading/trailing zeroes or null characters in supposedly numeric fields, and occasionally a naked '.'

Accordingly, this custom parser strips leading and trailing zeros and null characters, and replaces a bare '.' character with zero, allowing all these fields to be cast to numeric values.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `field` |  | The DBF field being parsed. | *required* |
| `data` | `bytes` | Binary data (bytes) read from the DBF file. | *required* |

## `PartitionedDataFrame`

This class bundles [`pandas.DataFrame`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame>) with partition information.

### `df = df`

### `partition = partition`

## `add_key_constraints(meta, pk_table, column, pk_column=None)`

Adds primary and foreign key to tables present in meta.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `meta` | `MetaData` | constraints will be applied to this metadata instance | *required* |
| `pk_table` | `str` | name of the table that contains primary-key | *required* |
| `column` | `str` | foreign key column name. Tables that contain this column will have foreign-key constraint added. | *required* |
| `pk_column` | `str \| None` | (optional) if specified, this is the primary key column name in the table. If not specified, it is assumed that this is the same as pk\_column. | `None` |

## `convert_and_validate_datapackage_sqlite_to_parquet(datapackage_path)`

Convert the SQLite datapackage into one that points at Parquet files.

- instead of `path` pointing at monolithic SQLite db, point at individual Parquet files instead
- update format/metadata fields

Maintainer note: this function was adapted from ferc-xbrl-extractor; changes here should be considered for sync there and vice-versa.

## `convert_db_into_parquet(db_path, parquet_dir)`

Convert the database into a directory of parquet files using duckdb.

We do this using COPY. We tried using EXPORT DATABASE, but it unfortunately sanitizes the table names, which removes the schedule numbers in the table names so we can't use it.

Maintainer note: this function was adapted from ferc-xbrl-extractor; changes here should be considered for sync there and vice-versa.

## `deduplicate_by_year(dfs, pk_column)`

Deduplicate records by year, keeping the most recent version of each record.

It will use pk\_column as the primary key column. report\_yr column is expected to either be present, or it will be derived from partition\["year"\].

## `write_datapackage(datapackage, output_dir)`

Write a datapackage to `<output_dir>/datapackage.json`.

output\_dir must exist.

Maintainer note: this function was adapted from ferc-xbrl-extractor; changes here should be considered for sync there and vice-versa.
