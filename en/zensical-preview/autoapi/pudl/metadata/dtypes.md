# `pudl.metadata.dtypes`

Canonical PUDL dtype mappings and dtype-application helpers.

This module serves two related purposes:

1. Define the canonical mapping from PUDL's simplified field types (`string`, `integer`, `geometry`, etc.) to the concrete dtype objects used by supported tabular backends like pandas, Polars, SQLite, DuckDB, and PyArrow.
2. Expose helper functions that resolve those backend dtypes for either the global field metadata or a concrete PUDL resource schema, and apply them to pandas or Polars dataframes.

When a concrete `resource` is provided to [`get_pudl_dtypes`](<#pudl.metadata.dtypes.get_pudl_dtypes>), the resource schema is authoritative. That means resource-specific field typing and enum/category information already encoded in the registered datapackages will be used directly where possible.

Not every backend supports every canonical PUDL field type. In particular, some backends do not yet support PUDL's `geometry` fields. In those cases the dtype helpers intentionally omit unsupported fields rather than returning an incompatible dtype mapping.

This module intentionally keeps the import of the datapackage registry local to the helper functions that need it, so the metadata class graph does not introduce a module import cycle.

## `CONSTRAINT_DTYPES = {'boolean': bool, 'date': dt.date, 'datetime': dt.datetime, 'geometry': geopandas.array.GeometryDtype, 'integer': int, 'number': float, 'string': str, 'year': int}`

Python types for field constraints by simplified PUDL field type.

## `FIELD_DTYPES_DUCKDB = {'boolean': duckdb.sqltypes.BOOLEAN, 'date': duckdb.sqltypes.DATE, 'datetime': duckdb.sqltypes.TIMESTAMP, 'integer': duckdb.sqltypes.BIGINT, 'number': duckdb.sqltypes.DOUBLE, 'string': duckdb.sqltypes.VARCHAR, 'year': duckdb.sqltypes.TIMESTAMP}`

DuckDB data type by simplified PUDL field type.

## `FIELD_DTYPES_PANDAS = {'boolean': pd.BooleanDtype(), 'date': 'datetime64[us]', 'datetime': 'datetime64[us]', 'geometry': 'geometry', 'integer': pd.Int64Dtype(), 'number': 'float64', 'string': pd.StringDtype(), 'year': 'datetime64[us]'}`

Pandas data type by simplified PUDL field type.

## `FIELD_DTYPES_POLARS = {'boolean': polars_datatypes.Boolean(), 'date': polars_datatypes.Date(), 'datetime': polars_datatypes.Datetime(time_unit='us'), 'integer': polars_datatypes.Int64(), 'number': polars_datatypes.Float64(), 'string': polars_datatypes.String(), 'year': polars_datatypes.Datetime(time_unit='us')}`

Polars data type by simplified PUDL field type.

## `FIELD_DTYPES_PYARROW = {'boolean': pa.bool_(), 'date': pa.date32(), 'datetime': pa.timestamp('us'), 'geometry': geoarrow.wkb(), 'integer': pa.int64(), 'number': pa.float64(), 'string': pa.string(), 'year': pa.int64()}`

Pyarrow data type by simplified PUDL field type.

## `FIELD_DTYPES_SQLALCHEMY = {'boolean': sa.Boolean, 'date': sa.Date, 'datetime': sa.DateTime, 'integer': sa.BigInteger, 'number': sa.Double, 'string': sa.Text, 'year': sa.BigInteger}`

Generic SQLAlchemy column types by simplified PUDL field type.

For use with any dialect where SQLAlchemy itself compiles the DDL from these generic types via `metadata.create_all()` -- currently DuckDB, via [`pudl.metadata.classes.Field._to_sql_duckdb`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.Field._to_sql_duckdb>). Not used for SQLite; see [`FIELD_DTYPES_SQLITE`](<#pudl.metadata.dtypes.FIELD_DTYPES_SQLITE>) for that.

`BigInteger`/`Double` are used here (rather than `Integer`/`Float`) so that a dialect enforcing the declared column width -- unlike SQLite, which stores every "INTEGER" affinity value as a dynamically-sized up-to-8-byte integer and every "REAL" affinity value as an 8-byte IEEE double regardless of the declared type name -- still gets the right physical size.

## `FIELD_DTYPES_SQLITE = FIELD_DTYPES_SQLALCHEMY | {'datetime': SQLITE_DATETIME()}`

SQLAlchemy column types for the SQLite dialect specifically.

Identical to [`FIELD_DTYPES_SQLALCHEMY`](<#pudl.metadata.dtypes.FIELD_DTYPES_SQLALCHEMY>) except for `datetime`: SQLite has no native timestamp storage type, so datetimes are stored as text, and `SQLITE_DATETIME` is a custom decorator (see `to_sqlite_dtype()`) needed to get microsecond precision out of that text column. DuckDB has a native `TIMESTAMP` type that already stores microseconds, so `FIELD_DTYPES_SQLALCHEMY`'s plain `sa.DateTime` is correct for it as-is.

## `PERIODS = {'year': lambda x: pd.Series(x.to_numpy().astype('datetime64[Y]')), 'quarter': lambda x: x.apply(pd.tseries.offsets.QuarterBegin(startingMonth=1).rollback), 'month': lambda x: pd.Series(x.to_numpy().astype('datetime64[M]')), 'date': lambda x: pd.Series(x.to_numpy().astype('datetime64[D]'))}`

Functions converting datetimes to period start times, by time period.

## `PandasDtype = str | pd.api.extensions.ExtensionDtype`

A pandas dtype as given to [`pandas.Series.astype`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.Series.astype.html#pandas.Series.astype>): a dtype name or object.

PUDL uses dtype names (e.g. `"Int64"`) for most fields and [`pandas.CategoricalDtype`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.CategoricalDtype.html#pandas.CategoricalDtype>) instances (an `ExtensionDtype`) for enum fields.

## `PudlDtypeBackend = Literal['duckdb', 'pandas', 'polars', 'pyarrow', 'sqlalchemy', 'sqlite']`

## `_DTYPE_MAPS_BY_BACKEND = {'duckdb': FIELD_DTYPES_DUCKDB, 'pandas': FIELD_DTYPES_PANDAS, 'polars': FIELD_DTYPES_POLARS, 'pyarrow': FIELD_DTYPES_PYARROW, 'sqlalchemy': FIELD_DTYPES_SQLALCHEMY, 'sqlite': FIELD_DTYPES_SQLITE}`

## `_get_applicable_dtypes(columns, field_namespace, resource, dtype_backend, strict)`

Return the subset of resolved dtypes needed to cast the given columns.

## `_get_pudl_namespace_dtypes(field_namespace=None, dtype_backend='pandas')`

Compile a dictionary of field dtypes based on the namespace-level field metadata.

If no field\_namespace is provided, the global PUDL field metadata is used.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `field_namespace` | `str \| None` | The field namespace (e.g. ferc1, eia) whose schema should define the field types. If None, no namespace overrides are applied. | `None` |
| `dtype_backend` | `PudlDtypeBackend` | Named dtype backend to compile. Supported values are `"pandas"`, `"polars"`, `"sqlite"`, `"duckdb"`, and `"pyarrow"`. | `'pandas'` |

Returns:

| Type | Description |
| --- | --- |
| `dict[str, Any]` | A mapping of PUDL field names to their associated data types. |

## `_get_resource_dtypes(resource, dtype_backend='pandas')`

Compile a dictionary of field dtypes for a specific PUDL resource.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `resource` | `str` | The resource (table) name whose schema should define the field types. If provided, resource field types are authoritative. | *required* |
| `dtype_backend` | `PudlDtypeBackend` | Named dtype backend to compile. Supported values are `"pandas"`, `"polars"`, `"sqlite"`, `"duckdb"`, and `"pyarrow"`. | `'pandas'` |

Returns:

| Type | Description |
| --- | --- |
| `dict[str, Any]` | A mapping of PUDL field names to their associated data types. |

## `apply_pudl_dtypes(df, field_namespace=None, resource=None, strict=False)`

Apply dtypes to those columns in a dataframe that have PUDL types defined.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame \| GeoDataFrame` | The dataframe to apply types to. Not all columns need to have types defined in the PUDL metadata unless you pass `strict=True`. | *required* |
| `field_namespace` | `str \| None` | The field namespace to use for overrides, if any. | `None` |
| `resource` | `str \| None` | The resource (table) name whose schema should define the field types. If provided, resource field types are authoritative. | `None` |
| `strict` | `bool` | whether or not all columns need a corresponding field. | `False` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame \| GeoDataFrame` | The input dataframe, but with standard PUDL types applied. |

## `apply_pudl_dtypes_polars(lf, field_namespace=None, resource=None, strict=False)`

Apply dtypes to those columns in a dataframe that have PUDL types defined.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | The LazyFrame to apply types to. Not all columns need to have types defined in the PUDL metadata unless you pass `strict=True`. | *required* |
| `field_namespace` | `str \| None` | The field namespace to use for overrides, if any. | `None` |
| `resource` | `str \| None` | The resource (table) name whose schema should define the field types. If provided, resource field types are authoritative. | `None` |
| `strict` | `bool` | whether or not all columns need a corresponding field. | `False` |

Returns:

| Type | Description |
| --- | --- |
| `LazyFrame` | The input LazyFrame, but with standard PUDL types applied. |

## `get_pudl_dtypes(field_namespace=None, resource=None, dtype_backend='pandas')`

Compile a dictionary of field dtypes.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `field_namespace` | `str \| None` | The field namespace (e.g. ferc1, eia) to use for overriding the default field types. If None, no namespace overrides are applied. | `None` |
| `resource` | `str \| None` | The resource (table) name whose schema should define the field types. If provided, resource field types are authoritative. | `None` |
| `dtype_backend` | `PudlDtypeBackend` | Named dtype backend to compile. Supported values are `"pandas"`, `"polars"`, `"sqlite"`, `"duckdb"`, and `"pyarrow"`. | `'pandas'` |

Returns:

| Type | Description |
| --- | --- |
| `dict[str, Any]` | A mapping of PUDL field names to their associated data types. |
