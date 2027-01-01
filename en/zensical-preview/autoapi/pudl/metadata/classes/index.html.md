# `pudl.metadata.classes`

Metadata data classes.

## `DATAPACKAGES = {PUDL_PACKAGE.name: PUDL_PACKAGE, FERCEQR_PACKAGE.name: FERCEQR_PACKAGE}`

Registry of every datapackage PUDL distributes, keyed by package name.

This is the single source of truth for which packages exist. Code that needs to see all of the tables, rather than the tables of one particular package, should go through this registry (or [`all_resources`](<#pudl.metadata.classes.all_resources>) / [`find_resource`](<#pudl.metadata.classes.find_resource>)) instead of naming individual packages, so that adding a package cannot leave a consumer behind.

A resource may appear in more than one package. Nothing here assumes the packages are disjoint: lookups return the first match in registry order, and listings are deduplicated by resource name. A resource's definition comes from `RESOURCE_METADATA` and does not depend on the package that contains it.

## `ETL_GROUPS = get_args(EtlGroup)`

All valid PUDL ETL group identifiers.

## `EtlGroup = Literal['censusdp1tract', 'eia176', 'eia191', 'eia860', 'eia861', 'eia861_disabled', 'eia923', 'eia930', 'eiaaeo', 'entity_eia', 'epacems', 'epamats', 'entity_ferc', 'ferc1', 'ferc1_disabled', 'ferc714', 'ferceqr', 'glue', 'gridpathratoolkit', 'outputs', 'static_ferc1', 'static_eia', 'static_eia_disabled', 'eiaapi', 'state_demand', 'static_pudl', 'service_territories', 'nrelatb', 'vcerare', 'phmsagas', 'sec10k', 'rus7', 'static_rus', 'rus12']`

Canonical ETL group identifiers used by PUDL resources.

## `FERCEQR_PACKAGE = Package.from_resource_ids(name='ferceqr', title='The Public Utility Data Liberation Project (PUDL) FERC EQR Data', version=_get_version('catalystcoop.pudl'), description='PUDL is a data processing pipeline created by Catalyst Cooperative that cleans, integrates, and standardizes some of the most widely used public energy datasets in the US. The data serve researchers, activists, journalists, and policy makers that might not have the technical expertise to access it in its raw form, the time to clean and prepare the data for bulk analysis, or the means to purchase it from existing commercial providers. FERC EQR data is included in PUDL, but handled and distributed separately due to its scale.', included_etl_groups=('ferceqr',))`

## `FIELD_NAMESPACES = get_args(FieldNamespace)`

All valid PUDL field namespace identifiers.

## `FieldNamespace = Literal['censusdp1tract', 'eia', 'eiaaeo', 'eiaapi', 'epacems', 'epamats', 'ferc', 'ferc1', 'ferc714', 'ferceqr', 'glue', 'gridpathratoolkit', 'ppe', 'pudl', 'nrelatb', 'vcerare', 'phmsagas', 'sec', 'rus']`

Canonical field namespace identifiers used by PUDL resources.

## `PUDL_PACKAGE = Package.from_resource_ids(title='The Public Utility Data Liberation Project (PUDL)', version=_get_version('catalystcoop.pudl'), description='PUDL is a data processing pipeline created by Catalyst Cooperative that cleans, integrates, and standardizes some of the most widely used public energy datasets in the US. The data serve researchers, activists, journalists, and policy makers that might not have the technical expertise to access it in its raw form, the time to clean and prepare the data for bulk analysis, or the means to purchase it from existing commercial providers.', excluded_etl_groups=('ferceqr',), extra_source_ids=PUDL_SOURCES_WITHOUT_TABLES)`

Define a global PUDL package object for use across the entire codebase.

This needs to happen after the definition of the Package class above, and it is used in some of the class definitions below, but having it defined in the middle of this module is kind of obscure, so it is imported in the `__init__.py` for this subpackage and then imported in other modules from that more prominent location.

## `PUDL_SOURCES_WITHOUT_TABLES = ('eia757a', 'epacampdfacility', 'ferc2', 'ferc6', 'ferc60')`

Data sources that are part of PUDL but have no tables in the PUDL package (yet).

They are listed explicitly in the package level `sources` so that downstream consumers of the metadata still learn about them. `ferceqr` is deliberately absent: it is distributed as its own package.

## `PositiveFloat = Annotated[float, pydantic.Field(ge=0, strict=True)]`

Positive [`float`](<https://docs.python.org/3/builtins/functions.html#float>).

## `PositiveInt = Annotated[int, pydantic.Field(ge=0, strict=True)]`

Positive [`int`](<https://docs.python.org/3/builtins/functions.html#int>).

## `SnakeCase = Annotated[str, StringConstraints(min_length=1, strict=True, pattern='^[a-z_][a-z0-9_]*(_[a-z0-9]+)*$')]`

Snake-case variable name [`str`](<https://docs.python.org/3/builtins/stdtypes.html#str>) (e.g. 'pudl', 'entity\_eia860').

## `StrictList = Annotated[list[T], pydantic.Field(min_length=1)]`

Non-empty [`list`](<https://docs.python.org/3/builtins/stdtypes.html#list>).

Allows [`list`](<https://docs.python.org/3/builtins/stdtypes.html#list>), [`tuple`](<https://docs.python.org/3/builtins/stdtypes.html#tuple>), [`set`](<https://docs.python.org/3/builtins/stdtypes.html#set>), [`frozenset`](<https://docs.python.org/3/builtins/stdtypes.html#frozenset>), [`collections.deque`](<https://docs.python.org/3/library/collections.html#collections.deque>), or generators and casts to a [`list`](<https://docs.python.org/3/builtins/stdtypes.html#list>).

## `String = Annotated[str, StringConstraints(min_length=1, strict=True, pattern='^\\S+(\\s+\\S+)*$')]`

Non-empty [`str`](<https://docs.python.org/3/builtins/stdtypes.html#str>) with no trailing or leading whitespace.

## `T = TypeVar('T')`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `Contributor`

Bases: `PudlMeta`

Data contributor (`package.contributors[...]`).

See [https://specs.frictionlessdata.io/data-package/\#contributors](<https://specs.frictionlessdata.io/data-package/#contributors>).

### `email = None`

### `name = None`

### `orcid = None`

### `organization = None`

### `path = None`

### `roles = ['contributor']`

### `title`

### `zenodo_role = 'project member'`

### `dict_from_id(x)`

Construct dictionary from PUDL identifier.

### `from_id(x)`

Construct from PUDL identifier.

## `DataSource`

Bases: `PudlMeta`

A data source that has been integrated into PUDL.

This metadata is used for:

- Generating PUDL documentation.
- Annotating long-term archives of the raw input data on Zenodo.
- Defining what data partitions can be processed using PUDL.

It can also be used to populate the "source" fields of frictionless data packages and data resources (`package|resource.sources[...]`).

See [https://specs.frictionlessdata.io/data-package/\#sources](<https://specs.frictionlessdata.io/data-package/#sources>).

### `concept_doi = None`

### `contributors = pydantic.Field(min_length=1)`

### `description`

### `email = None`

### `keywords = []`

### `license_pudl`

### `license_raw`

### `name`

### `path`

### `source_file_dict = {}`

### `title`

### `working_partitions = {}`

### `add_datastore_metadata(datastore=None)`

Get source file metadata from the datastore.

Sources without a Zenodo archive of raw inputs (e.g. `pudl`) are skipped.

### `dict_from_id(x, sources)`

Look up the source by source name in the metadata.

### `from_id(x, sources=SOURCES)`

Construct Source by source name in the metadata.

### `get_resource_ids()`

Compile list of resource IDs associated with this data source.

### `get_temporal_coverage(partitions=None)`

Return a string describing the time span covered by the data source.

### `get_temporal_partitions()`

Return a list of temporal partitions encoding the time span covered by the data source.

### `to_frictionless()`

Serialize to a frictionless data source descriptor.

The frictionless spec defines `title`, `path`, and `email` as standard source fields. PUDL-specific fields (`name`, `description`, `keywords`, `concept_doi`, `license_raw`, `license_pudl`, `contributors`) are included as extensions and are preserved by the frictionless library.

## `Encoder`

Bases: `PudlMeta`

A class that allows us to standardize reported categorical codes.

Often the original data we are integrating uses short codes to indicate a categorical value, like `ST` in place of "steam turbine" or `LIG` in place of "lignite coal". Many of these coded fields contain non-standard codes due to data-entry errors. The codes have also evolved over the years.

In order to allow easy comparison of records across all years and tables, we define a standard set of codes, a mapping from non-standard codes to standard codes (where possible), and a set of known but unfixable codes which will be ignored and replaced with NA values. These definitions can be found in [`pudl.metadata.codes`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/codes.html#pudl.metadata.codes>) and we refer to these as coding tables.

In our metadata structures, each coding table is defined just like any other DB table, with the addition of an associated `Encoder` object defining the standard, fixable, and ignored codes.

In addition, a [`Package`](<#pudl.metadata.classes.Package>) class that has been instantiated using the [`Package.from_resource_ids`](<#pudl.metadata.classes.Package.from_resource_ids>) method will associate an `Encoder` object with any column that has a foreign key constraint referring to a coding table (This column-level encoder is same as the encoder associated with the referenced table). This `Encoder` can be used to standardize the codes found within the column.

[`Field`](<#pudl.metadata.classes.Field>) and [`Resource`](<#pudl.metadata.classes.Resource>) objects have `encode()` methods that will use the column-level encoders to recode the original values, either for a single column or for all coded columns within a Resource, given either a corresponding [`pandas.Series`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.Series.html#pandas.Series>) or [`pandas.DataFrame`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame>) containing actual values.

If any unrecognized values are encountered, an exception will be raised, alerting us that a new code has been identified, and needs to be classified as fixable or to be ignored.

### `code_fixes = {}`

A dictionary mapping non-standard codes to canonical, standardized codes.

The intended meanings of some non-standard codes are clear, and therefore they can be mapped to the standardized, canonical codes with confidence. Sometimes these are the result of data entry errors or changes in the standard codes over time.

### `code_map`

A mapping of all known codes to their standardized values, or NA.

### `df`

A table associating short codes with long descriptions and other information.

Each coding table contains at least a `code` column containing the standard codes and a `description` column with a human readable explanation of what the code stands for. Additional metadata pertaining to the codes and their categories may also appear in this dataframe, which will be loaded into the PUDL DB as a static table. The `code` column is a natural primary key and must contain no duplicate values.

### `ignored_codes = []`

A list of non-standard codes which appear in the data, and will be set to NA.

These codes may be the result of data entry errors, and we are unable to map them to the appropriate canonical code. They are discarded from the raw input data.

### `model_config = ConfigDict(arbitrary_types_allowed=True)`

### `name = None`

The name of the code.

### `_check_fixed_codes_are_good_codes(code_fixes, info)`

Check that every fixed code is also one of the good codes.

### `_df_is_encoding_table(df)`

Verify that the coding table provides both codes and descriptions.

### `_fixable_and_ignored_codes_are_disjoint(code_fixes, info)`

Check that there's no overlap between the ignored and fixable codes.

### `_good_and_fixable_codes_are_disjoint(code_fixes, info)`

Check that there's no overlap between the good and fixable codes.

### `_good_and_ignored_codes_are_disjoint(ignored_codes, info)`

Check that there's no overlap between good and ignored codes.

### `dict_from_id(x)`

Look up the encoder by coding table name in the metadata.

### `encode(col, dtype=None)`

Apply the stored code mapping to an input Series.

### `from_code_id(x)`

Construct an Encoder by looking up name of coding table in codes metadata.

### `from_id(x)`

Construct an Encoder based on `Resource.name` of a coding table.

### `generate_encodable_data(size=10)`

Produce a series of data which can be encoded by this encoder.

Selects values randomly from valid, ignored, and fixable codes.

## `Field`

Bases: `PudlMeta`

Field (`resource.schema.fields[...]`).

See [https://specs.frictionlessdata.io/table-schema/\#field-descriptors](<https://specs.frictionlessdata.io/table-schema/#field-descriptors>).

Examples:

```pycon
>>> field = Field(name='x', type='string', description='X', constraints={'enum': ['x', 'y']})
>>> field.to_pandas_dtype()
CategoricalDtype(categories=['x', 'y'], ordered=False, categories_dtype=str)
>>> field.to_sql()
Column('x', Enum('x', 'y'), CheckConstraint(...), table=None, comment='X')
>>> field = Field.from_id('utility_id_eia')
>>> field.name
'utility_id_eia'
```

### `constraints = FieldConstraints()`

### `description`

### `encoder = None`

### `format_ = pydantic.Field(alias='format', default='default')`

### `harvest = FieldHarvest()`

### `name`

### `title = None`

### `type`

### `unit = None`

### `_check_constraints(value, info)`

### `_check_encoder(value, info)`

### `_to_sql_duckdb(check_values=True)`

Return equivalent SQL column for the DuckDB dialect.

Unlike [`_to_sql_sqlite`](<#pudl.metadata.classes.Field._to_sql_sqlite>), there is no `check_types` block here at all: DuckDB is statically typed, so a column declared e.g. `BIGINT` structurally can't hold a string value. The `TYPEOF`/`DATETIME`/`GLOB` checks built for SQLite exist specifically to compensate for SQLite's dynamic typing, and have no analog under DuckDB's native column types.

### `_to_sql_sqlite(check_types=True, check_values=True)`

Return equivalent SQL column for the SQLite dialect.

### `dict_from_id(x)`

Construct dictionary from PUDL identifier (`Field.name`).

### `encode(col, dtype=None)`

Recode the Field if it has an associated encoder.

### `from_id(x)`

Construct from PUDL identifier (`Field.name`).

### `to_duckdb_dtype(conn)`

Return duckdb data type.

### `to_frictionless()`

Convert to a Frictionless Field.

Builds a typed frictionless Field via `Field.from_descriptor()` so that the `type` (and any non-default constraints) appear in the serialised descriptor. PUDL's `geometry` type has no frictionless equivalent and falls back to `"string"` with a custom `"geometry_format": "wkt"` annotation.

### `to_pandas_dtype()`

Return Pandas data type.

### `to_pandera_column(use_pandas_backend)`

Encode this field def as a Pandera column.

### `to_polars_dtype()`

Return polars data type.

Enum-constrained string fields are stored as unconstrained `pl.Categorical` rather than `pl.Enum`. Polars embeds a fixed, ordered category list from an `Enum` column directly in the Parquet field metadata, which permanently pins the physical dtype: any later attempt to scan that file with a different schema or even slightly different `Enum` fails instead of being coerced. `Categorical` round-trips through Parquet fine.

### `to_pyarrow()`

Return a PyArrow Field appropriate to the field.

### `to_pyarrow_dtype()`

Return PyArrow data type.

### `to_sql(dialect='sqlite', check_types=True, check_values=True)`

Return equivalent SQL column for the given dialect.

### `to_sqlite_dtype()`

Return SQLAlchemy data type.

## `FieldConstraints`

Bases: `PudlMeta`

Field constraints (`resource.schema.fields[...].constraints`).

See [https://specs.frictionlessdata.io/table-schema/\#constraints](<https://specs.frictionlessdata.io/table-schema/#constraints>).

### `enum = None`

### `max_length = None`

### `maximum = None`

### `min_length = None`

### `minimum = None`

### `pattern = None`

### `required = False`

### `unique = False`

### `_check_max(value, info)`

### `_check_max_length(value, info)`

### `requires_content_validation()`

Whether checking these constraints requires reading actual field values.

Every constraint field is assumed to require a content read (true of all constraint types to date), so this checks all of `model_fields` rather than a hand-maintained list — a newly added constraint field is covered automatically instead of being silently skipped.

### `to_pandera_checks(use_pandas_backend)`

Convert these constraints to pandera Column checks.

## `FieldHarvest`

Bases: `PudlMeta`

Field harvest parameters (`resource.schema.fields[...].harvest`).

### `aggregate = pydantic.Field(default=lambda x: most_and_more_frequent(x, min_frequency=0.7))`

Computes a single value from all field values in a group.

### `tolerance = 0.0`

Fraction of invalid groups above which result is considered invalid.

## `ForeignKey`

Bases: `PudlMeta`

Foreign key (`resource.schema.foreign_keys[...]`).

See [https://specs.frictionlessdata.io/table-schema/\#foreign-keys](<https://specs.frictionlessdata.io/table-schema/#foreign-keys>).

### `fields`

### `reference`

### `_check_fields_equal_length(value, info)`

### `is_simple()`

Indicate whether the FK relationship contains a single column.

### `to_frictionless()`

Convert to a frictionless foreign key descriptor dict.

### `to_sql()`

Return equivalent SQL Foreign Key.

## `ForeignKeyReference`

Bases: `PudlMeta`

Foreign key reference (`resource.schema.foreign_keys[...].reference`).

See [https://specs.frictionlessdata.io/table-schema/\#foreign-keys](<https://specs.frictionlessdata.io/table-schema/#foreign-keys>).

### `fields`

### `resource`

## `License`

Bases: `PudlMeta`

Data license (`package|resource.licenses[...]`).

See [https://specs.frictionlessdata.io/data-package/\#licenses](<https://specs.frictionlessdata.io/data-package/#licenses>).

### `name`

### `path`

### `title`

### `dict_from_id(x)`

Construct dictionary from PUDL identifier.

### `from_id(x)`

Construct from PUDL identifier.

## `Package`

Bases: `PudlMeta`

Tabular data package.

See [https://specs.frictionlessdata.io/data-package](<https://specs.frictionlessdata.io/data-package>).

Examples:

Foreign keys between resources are checked for completeness and consistency.

```pycon
>>> fields = [{'name': 'x', 'type': 'year', 'description': 'X'}, {'name': 'y', 'type': 'string', 'description': 'Y'}]
>>> fkey = {'fields': ['x', 'y'], 'reference': {'resource': 'b', 'fields': ['x', 'y']}}
>>> schema = {'fields': fields, 'primary_key': ['x'], 'foreign_keys': [fkey]}
>>> a = Resource(name='a', schema=schema, description='A')
>>> b = Resource(name='b', schema=Schema(fields=fields, primary_key=['x']), description='B')
>>> Package(name='ab', resources=[a, b])
Traceback (most recent call last):
ValidationError: ...
>>> b.schema.primary_key = ['x', 'y']
>>> package = Package(name='ab', resources=[a, b])
```

SQL Alchemy can sort tables, based on foreign keys, in the order in which they need to be loaded into a database.

```pycon
>>> metadata = package.to_sql()
>>> [table.name for table in metadata.sorted_tables]
['b', 'a']
```

### `contributors = []`

### `created = dt.datetime.now(dt.UTC)`

### `description = None`

### `encoders`

Compile a mapping of field names to their encoders, if they exist.

This dictionary will be used many times, so it makes sense to build it once when the Package is instantiated so it can be reused.

### `homepage = AnyHttpUrl('https://docs.catalyst.coop/pudl')`

### `keywords = []`

### `licenses = []`

### `model_config = ConfigDict(validate_assignment=False)`

### `name`

### `resources`

### `sources = []`

### `title = None`

### `version = None`

### `_check_foreign_keys(resources)`

### `_compile_from_resources(resources)`

Compile deduplicated contributors, licenses, keywords, and sources from resources.

Returns a dict with keys `contributors`, `licenses`, `keywords`, and `sources`, each containing a deduplicated list of values drawn from `resources` in order of first appearance.

### `_extra_source_dicts(source_ids)`

Look up explicitly requested data sources, rejecting unknown IDs.

### `_populate_from_resources()`

Populate Package attributes from similar deduplicated Resource attributes.

Resources and Packages share some descriptive attributes. When building a Package out of a collection of Resources, we want the Package to reflect the union of all the analogous values found in the Resources, but we don't want any duplicates. We may also get values directly from the Package inputs.

### `encode(df)`

Clean up all coded columns in a dataframe based on PUDL coding tables.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | DataFrame whose code columns are being cleaned up. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A dataframe with clean code columns. |

### `from_resource_ids(resource_ids=tuple(sorted(RESOURCE_METADATA)), resolve_foreign_keys=False, excluded_etl_groups=(), included_etl_groups=(), title=None, description=None, version=None, name='pudl', extra_source_ids=())`

Construct a collection of Resources from PUDL identifiers (`resource.name`).

Identify any fields that have foreign key relationships referencing the coding tables defined in [`pudl.metadata.codes`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/codes.html#pudl.metadata.codes>) and if so, associate the coding table's encoder with those columns for later use cleaning them up.

The result is cached, since we so often need to generate the metadata for the full collection of PUDL tables.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `resource_ids` | `tuple[str, ...]` | Resource PUDL identifiers (`resource.name`). Needs to be a Tuple so that the set of identifiers is hashable, allowing return value caching through lru\_cache. | `tuple(sorted(RESOURCE_METADATA))` |
| `resolve_foreign_keys` | `bool` | Whether to add resources as needed based on foreign keys. | `False` |
| `excluded_etl_groups` | `tuple[str, ...]` | Collection of ETL groups used to filter resources out of Package. | `()` |
| `included_etl_groups` | `tuple[str, ...]` | Collection of ETL groups used to filter resources in Package. | `()` |
| `title` | `str \| None` | Human-readable title for the package. | `None` |
| `description` | `str \| None` | Human-readable description of the package. | `None` |
| `version` | `str \| None` | Version string for the package. | `None` |
| `name` | `str` | Name of the datapackage. | `'pudl'` |
| `extra_source_ids` | `tuple[str, ...]` | Data source IDs (keys of [`pudl.metadata.sources.SOURCES`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/sources.html#pudl.metadata.sources.SOURCES>)) to list in the package level `sources` in addition to those compiled from the resources, e.g. sources that are part of PUDL but have no tables yet. Needs to be a tuple so that it is hashable for `lru_cache`. | `()` |

### `get_etl_group_tables(etl_group)`

Get a sorted tuple of table names for an etl\_group.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `etl_group` | `str` | the etl\_group key. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `tuple[str]` | A sorted tuple of table names for the etl\_group. |

### `get_resource(name)`

Return the resource with the given name if it is in the Package.

### `get_sorted_resources()`

Get a list of sorted Resources.

Currently Resources are listed in reverse alphabetical order based on their name which results in the following order to promote output tables to users and push intermediate tables to the bottom of the docs: output, core, intermediate. In the future we might want to have more fine grain control over how Resources are sorted.

Returns:

| Type | Description |
| --- | --- |
| `StrictList[Resource]` | A sorted list of resources. |

### `to_frictionless()`

Convert to a Frictionless Datapackage.

The datapackage describes every resource in this package. Its contributors, licenses and keywords are compiled from just those resources, so a package like `ferceqr`, which is distributed separately from the rest of PUDL, gets an independent descriptor that lists only what it uses. Its sources are [`sources`](<#pudl.metadata.classes.Package.sources>): those compiled from the resources plus any listed explicitly when the package was built (see `extra_source_ids` in [`from_resource_ids`](<#pudl.metadata.classes.Package.from_resource_ids>)).

### `to_sql(dialect='sqlite', check_types=True, check_values=True, include_foreign_keys=True)`

Return equivalent SQL MetaData.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `dialect` | `Literal['sqlite', 'duckdb']` | passed through to each resource's [`Resource.to_sql`](<#pudl.metadata.classes.Resource.to_sql>). | `'sqlite'` |
| `check_types` | `bool` | passed through to each resource's [`Resource.to_sql`](<#pudl.metadata.classes.Resource.to_sql>). | `True` |
| `check_values` | `bool` | passed through to each resource's [`Resource.to_sql`](<#pudl.metadata.classes.Resource.to_sql>). | `True` |
| `include_foreign_keys` | `bool` | passed through to each resource's [`Resource.to_sql`](<#pudl.metadata.classes.Resource.to_sql>). | `True` |

## `PudlMeta`

Bases: `BaseModel`

A base model that configures some options for PUDL metadata classes.

### `model_config = ConfigDict(extra='forbid', validate_default=True, validate_assignment=True)`

## `PudlResourceDescriptor`

Bases: `PudlMeta`

The form we expect the RESOURCE\_METADATA elements to take.

This differs from [`Resource`](<#pudl.metadata.classes.Resource>) and [`Schema`](<#pudl.metadata.classes.Schema>), etc., in that we represent many complex types ([`Field`](<#pudl.metadata.classes.Field>), [`DataSource`](<#pudl.metadata.classes.DataSource>), etc.) with string IDs that we then turn into instances of those types with lookups. We also use `foreign_key_rules` to generate the actual `foreign_key` relationships that are represented in a [`Schema`](<#pudl.metadata.classes.Schema>).

This is all very useful in that we can describe the resources more concisely!

TODO: In the future, we could convert from a [`PudlResourceDescriptor`](<#pudl.metadata.classes.PudlResourceDescriptor>) to various standard formats, such as a Frictionless resource or a `pandera` schema. This would require some of the logic currently in [`Resource`](<#pudl.metadata.classes.Resource>) to move into this class.

### `create_database_schema = True`

### `dbt_source = 'pudl'`

### `description`

### `encoder = None`

### `etl_group_id = pydantic.Field(alias='etl_group')`

### `extrapaths = None`

### `field_namespace_id = pydantic.Field(alias='field_namespace')`

### `path = None`

### `schema_ = pydantic.Field(alias='schema')`

### `source_ids = pydantic.Field(alias='sources')`

### `title = None`

### `PudlCodeMetadata`

Bases: `PudlMeta`

Describes a bunch of codes.

#### `code_fixes = {}`

#### `df = pd.DataFrame({'code': [], 'label': [], 'description': []})`

#### `ignored_codes = []`

#### `model_config = ConfigDict(arbitrary_types_allowed=True)`

#### `CodeDataFrame`

Bases: `DataFrameModel`

The DataFrame we use to represent code/label/description associations.

##### `code`

##### `description`

##### `label`

##### `operational_status`

#### `serialize_df(df, _info)`

Return DataFrame to avoid warnings from default serializer.

### `PudlDescriptionComponents`

Bases: `PudlMeta`

Container to hold description configuration information.

All of these parameters have reasonable defaults for most resources if left unset. You must specify [`PudlResourceDescriptor.description`](<#pudl.metadata.classes.PudlResourceDescriptor.description>) as a dictionary, but you do not have to put anything in it so long as the resource id follows the standard pattern.

#### `additional_details_text = None`

All other information about this resource's construction and intended use, including guidelines and recommendations for best results. If None or otherwise left unset, will be left blank; hides the Additional Details section entirely.

Q3 2025 Migration Mode variance: if [`PudlResourceDescriptor.description`](<#pudl.metadata.classes.PudlResourceDescriptor.description>) is a string, it gets moved here so you can see the old description content in the Additional Details section of the preview.

May also include more-detailed explanations of listed usage warnings.

#### `additional_layer_text = None`

Unusual details about this resource's level of processing that don't fall into the normal definition of raw/core/\_core/out/etc. If None or otherwise left unset, will be left blank. This should only be set in truly obscure situations. If set, should be a complete sentence.

#### `additional_primary_key_text = None`

For resources with no primary key, a brief summary of what each row contains, and perhaps why a primary key doesn't make sense for this table. If None or otherwise left unset, will be left blank. If set, should be a complete sentence or two.

This is generally not set when there is a primary key for the table. If a primary key is available, [`additional_primary_key_text`](<#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_primary_key_text>) will appear after the comma-delimited list of primary key columns.

#### `additional_source_text = None`

A brief refinement on the source data for this table, such as indicating the Schedule or other section number. If None or otherwise left unset, will be left blank. If set, should make sense when displayed directly after the title of a datasource (see `source_descriptions`); parentheticals work best here.

#### `additional_summary_text = None`

A brief (\~one-line) description of the contents of this resource. If None or otherwise left unset, will be left blank.

If filled, should support whichever of the following scenarios is most appropriate for this resource:

- the [`table_type_code`](<#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.table_type_code>) is set or can be automatically detected: this value should complete the sentence corresponding to `table_type_fragments` for this resource's [`table_type_code`](<#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.table_type_code>)
- the [`table_type_code`](<#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.table_type_code>) is None/unset *and* the resource is not named according to a standard table type listed in `table_type_fragments`: this value should be a complete sentence summarizing the contents of this resource at a similar level of detail.

#### `availability_offset = 0`

Partition offset of most recent data available from that claimed by the data source.

Only permitted when `availability_text` is None or otherwise unset. Useful in cases where a particular resource both has no natural date column for row count partitioning, and is updated on a slower cadence than its source. For example, EIA 923 has yearly partitions, but while the monthly output tables receive data from the new year as soon as it is added to the source, the annual output tables aren't updated until the following year.

#### `availability_text = None`

Most recent data available. If None or otherwise left unset, will be filled in with the most recent partition listed in the row counts file for this resource. If this is None/unset **and** the row counts partition is null, then will be filled in with the most recent partition listed for the data source, optionally offset by `availability_offset` partitions.

Generally only set when a discontinued table does not use temporal partitioning in the row counts file, but we still know when its freshest data was from.

#### `layer_code = None`

Indicates the degree of processing applied to the data in this resource. If None or otherwise left unset, will be filled in with a default layer parsed from the resource id string.

#### `source_code = None`

Indicates the source we wish to display for this resource; distinct from [`PudlResourceDescriptor.source_ids`](<#pudl.metadata.classes.PudlResourceDescriptor.source_ids>) because here we want the majority source (or grouped source if truly mixed) and not a complete list of all sources used for this resource. If set, should be a known data source shortcode like "eia923" or one of the grouped shortcodes from `source_descriptions`. If None or otherwise left unset, will be filled in with a default source parsed from the resource id string.

#### `table_type_code = None`

Indicates the type of asset stored in this resource.

If None or otherwise left unset, will be filled in with a default type parsed from the resource id string.

#### `timeseries_resolution_code = None`

If this resource has [`table_type_code`](<#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.table_type_code>) timeseries, indicates the temporal resolution, otherwise None. If [`table_type_code`](<#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.table_type_code>) is timeseries and this value is None or otherwise left unset, will be filled in with a default resolution parsed from the resource id string.

#### `usage_warnings = None`

List of string keys (for common warnings; see [`warnings`](<https://docs.python.org/3/library/warnings.html#module-warnings>)) and dicts (for custom warnings) stating necessary precautions for using this resource.

Usage Warnings are a way for us to quickly and skim-ably tell users about analysis hazards when using a particular table. It has two goals:

1. help users quickly reach a point of success in their use of our data, and
2. reduce the incidence of repeated questions and bug-like reports due to these inescapable hazards.

Reserve this field for severe and/or frequent problems an unfamiliar user may encounter, and list lighter or edge-case problems in [`additional_details_text`](<#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_details_text>).

The list can contain two kinds of entries:

- a string, which should match one of the keys in [`USAGE_WARNINGS`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/warnings.html#pudl.metadata.warnings.USAGE_WARNINGS>)
- a dict, which should contain two keys:

  - "type" - a short code for the warning, which doesn't need to be unique and will only appear in preview & debugging tooling, not to users
  - "description" - the one-to-two-sentence summary of a warning used only on this particular resource

The system will automatically detect and include the following warnings based on the resource id string and schema information (see `_assemble_usage_warnings`):

- multiple\_inputs
- ferc\_is\_hard

Any items provided here will be listed before the automatically detected warnings.

If None or otherwise left unset, will be filled in with auto warnings only. If no auto warnings apply, hides the Usage Warnings section entirely.

### `PudlSchemaDescriptor`

Bases: `PudlMeta`

Container to hold the schema shape.

#### `field_ids = pydantic.Field(alias='fields', default=[])`

#### `foreign_key_rules = PudlForeignKeyRules()`

#### `pk_check_chunk_field = None`

#### `primary_key_ids = pydantic.Field(alias='primary_key', default=[])`

#### `PudlForeignKeyRules`

Bases: `PudlMeta`

Container to describe what foreign key rules look like.

##### `exclude_ids = pydantic.Field(alias='exclude', default=[])`

##### `field_id_lists = pydantic.Field(alias='fields', default=[])`

## `Resource`

Bases: `PudlMeta`

Tabular data resource (`package.resources[...]`).

See [https://specs.frictionlessdata.io/tabular-data-resource](<https://specs.frictionlessdata.io/tabular-data-resource>).

Examples:

A simple example illustrates the conversion to SQLAlchemy objects.

```pycon
>>> fields = [{'name': 'x', 'type': 'year', 'description': 'X'}, {'name': 'y', 'type': 'string', 'description': 'Y'}]
>>> fkeys = [{'fields': ['x', 'y'], 'reference': {'resource': 'b', 'fields': ['x', 'y']}}]
>>> schema = {'fields': fields, 'primary_key': ['x'], 'foreign_keys': fkeys}
>>> resource = Resource(name='a', schema=schema, description='A')
>>> table = resource.to_sql()
>>> table.columns.x
Column('x', BigInteger(), ForeignKey('b.x'), CheckConstraint(...), table=<a>, primary_key=True, nullable=False, comment='X')
>>> table.columns.y
Column('y', Text(), ForeignKey('b.y'), CheckConstraint(...), table=<a>, comment='Y')
```

To illustrate harvesting operations, say we have a resource with two fields - a primary key (`id`) and a data field - which we want to harvest from two different dataframes.

```pycon
>>> from pudl.metadata.helpers import unique, as_dict
>>> fields = [
...     {'name': 'id', 'type': 'integer', 'description': 'ID'},
...     {'name': 'x', 'type': 'integer', 'harvest': {'aggregate': unique, 'tolerance': 0.25}, 'description': 'X'}
... ]
>>> resource = Resource(**{
...     'name': 'a',
...     'harvest': {'harvest': True},
...     'schema': {'fields': fields, 'primary_key': ['id']},
...     'description': 'A',
... })
>>> dfs = {
...     'a': pd.DataFrame({'id': [1, 1, 2, 2], 'x': [1, 1, 2, 2]}),
...     'b': pd.DataFrame({'id': [2, 3, 3], 'x': [3, 4, 4]})
... }
```

Skip aggregation to access all the rows concatenated from the input dataframes. The names of the input dataframes are used as the index.

```pycon
>>> df, _ = resource.harvest_dfs(dfs, aggregate=False)
>>> df
    id  x
df
a    1  1
a    1  1
a    2  2
a    2  2
b    2  3
b    3  4
b    3  4
```

Field names and data types are enforced.

```pycon
>>> resource.to_pandas_dtypes() == df.dtypes.apply(str).to_dict()
True
```

Alternatively, aggregate by primary key (the default when [`harvest`](<#pudl.metadata.classes.Resource.harvest>). `harvest=True`) and report aggregation errors.

```pycon
>>> df, report = resource.harvest_dfs(dfs)
>>> df
       x
id
1      1
2   <NA>
3      4
>>> report['stats']
{'all': 2, 'invalid': 1, 'tolerance': 0.0, 'actual': 0.5}
>>> report['fields']['x']['stats']
{'all': 3, 'invalid': 1, 'tolerance': 0.25, 'actual': 0.33...}
>>> report['fields']['x']['errors']
id
2    Not unique.
Name: x, dtype: object
```

Customize the error values in the error report.

```pycon
>>> error = lambda x, e: as_dict(x)
>>> df, report = resource.harvest_dfs(
...    dfs, aggregate_kwargs={'raised': False, 'error': error}
... )
>>> report['fields']['x']['errors']
id
2    {'a': [2, 2], 'b': [3]}
Name: x, dtype: object
```

Limit harvesting to the input dataframe of the same name by setting [`harvest`](<#pudl.metadata.classes.Resource.harvest>). `harvest=False`.

```pycon
>>> resource.harvest.harvest = False
>>> df, _ = resource.harvest_dfs(dfs, aggregate_kwargs={'raised': False})
>>> df
    id  x
df
a    1  1
a    1  1
a    2  2
a    2  2
```

Harvesting can also handle conversion to longer time periods. Period harvesting requires primary key fields with a `datetime` data type, except for `year` fields which can be integer.

```pycon
>>> fields = [{'name': 'report_year', 'type': 'year', 'description': 'Report year'}]
>>> resource = Resource(**{
...     'name': 'table', 'harvest': {'harvest': True},
...     'schema': {'fields': fields, 'primary_key': ['report_year']},
...     'description': 'Table',
... })
>>> df = pd.DataFrame({'report_date': ['2000-02-02', '2000-03-03']})
>>> resource.format_df(df)
  report_year
0  2000-01-01
1  2000-01-01
>>> df = pd.DataFrame({'report_year': [2000, 2000]})
>>> resource.format_df(df)
  report_year
0  2000-01-01
1  2000-01-01
```

### `_check_unique = field_validator('contributors', 'keywords', 'licenses', 'sources')(_check_unique)`

### `contributors = []`

### `create_database_schema = True`

### `dbt_source = 'pudl'`

### `description`

### `dialect = None`

### `encoder = None`

### `etl_group = None`

### `extrapaths = None`

### `field_namespace = None`

### `format_ = pydantic.Field(alias='format', default=None)`

### `harvest = ResourceHarvest()`

### `keywords = []`

### `licenses = []`

### `mediatype = None`

### `name`

### `path = pydantic.Field(default_factory=lambda data: f"{data['name']}.parquet")`

### `schema`

### `sources = []`

### `title = None`

### `_build_aggregation_report(df, errors)`

Build report from aggregation errors.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Harvested dataframe (see [`harvest_dfs`](<#pudl.metadata.classes.Resource.harvest_dfs>)). | *required* |
| `errors` | `dict` | Aggregation errors (see [`groupby_aggregate`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/helpers.html#pudl.metadata.helpers.groupby_aggregate>)). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `dict` | Aggregation report, as described in [`aggregate_df`](<#pudl.metadata.classes.Resource.aggregate_df>). |

### `_check_harvest_primary_key(value, info)`

### `_check_primary_key_pandas(df)`

Check a pandas DataFrame for primary key uniqueness and non-nullness.

Does not do any chunking, since pandas DataFrames are already fully loaded into memory.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame \| GeoDataFrame` | DataFrame to check. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `list[SchemaError]` | List of [`pandera.errors.SchemaError`](<https://pandera.readthedocs.io/en/stable/reference/generated/pandera.errors.SchemaError.html#pandera.errors.SchemaError>) for each primary key violation found (empty if none). |

### `_check_primary_key_polars(lf)`

Validate LazyFrame primary-key is unique and non-null.

Uses a single group-by/count/filter reduction, run with `engine="streaming"`, to minimize memory usage. For tables large enough that checking uniqueness in a single pass is impractical, the check is chunked by `self.schema.pk_check_chunk_field` when set -- by calendar year if it's a date/datetime column, by exact distinct value otherwise.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | LazyFrame to check. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `list[SchemaError]` | List of [`pandera.errors.SchemaError`](<https://pandera.readthedocs.io/en/stable/reference/generated/pandera.errors.SchemaError.html#pandera.errors.SchemaError>) for each primary key violation found (empty if none). |

### `_chunk_filters(lf, pk_check_chunk_field)`

Build filter expressions that partition `lf` by `pk_check_chunk_field`.

Every filter is a literal comparison directly against `pk_check_chunk_field`'s own stored values -- always a one-calendar-year range for date/datetime columns (chunking is annual only; no other granularity is supported), an equality comparison against each distinct value otherwise -- never a derived expression. This matters for two reasons:

1. Correctness: since `pk_check_chunk_field` is required to be part of the primary key, two rows sharing a composite key necessarily share the same value of it, so a boundary drawn directly on that column's own value can never split a duplicate pair across chunks. Deriving the boundary from some other, only approximately-correlated column would not have this guarantee -- e.g. EPACEMS' separately stored `year` field reflects reporting period, not the UTC timestamp, and disagrees with `operating_datetime_utc.dt.year()` for hundreds of rows a year near timezone-shifted boundaries.
2. Efficiency: a literal comparison against a stored column stays eligible for Parquet row-group pruning, since Polars can compare it directly to each row group's min/max statistics without decoding any data. A filter on a *derived* expression (e.g. `.dt.year() == y`) cannot be pushed down the same way, so Polars must read and decode every row group on every chunk iteration regardless of whether that chunk's rows are actually present. Measured on our billion-row table: \~0.02s to select one year's rows via a literal range filter, vs \~0.56s via a `.dt.year()` filter for the same result.

PUDL's long time-series tables are written and physically stored in temporal (or, for `core_ferceqr__transactions`, filer) order, so this pruning is not theoretical: EPACEMS' row groups are each confined to a single calendar year, and most of `core_ferceqr__transactions`' row groups are confined to a single seller.

### `_duplicate_primary_key_error(duplicates)`

Build a SchemaError describing duplicate primary-key combinations.

### `_find_duplicate_primary_keys(lf, primary_key)`

Return the primary-key combinations that appear more than once in `lf`.

Uses a single group-by/count/filter reduction, run with `engine="streaming"` to minimize memory usage. For comparison, on the largest quarter of EQR transaction data (228M rows) this method uses \~33GB of memory and takes \~3.4s, versus \~109GB and 152s for pandera's built-in check on the same data.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lf` | `LazyFrame` | LazyFrame to check. | *required* |
| `primary_key` | `list[str]` | List of column names to check for uniqueness. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | DataFrame of primary-key combinations that appear more than once in `lf`. |

### `_find_null_primary_keys(lf, primary_key)`

Return rows where any primary-key column is null.

### `_null_primary_key_error(nulls)`

Build a SchemaError describing null primary-key values.

### `_resolve_references_from_resource_descriptor(resource_id, descriptor)`

Partially constructs a Resource-shaped dict from a PudlResourceDescriptor.

- `schema.fields`

  - Field names are expanded ([`Field.from_id`](<#pudl.metadata.classes.Field.from_id>)).
  - Field attributes are replaced with any specific to the `resource.group` and `field.name`.
- `sources`: Source ids are expanded (`Source.from_id`).
- `licenses`: License ids are expanded ([`License.from_id`](<#pudl.metadata.classes.License.from_id>)).
- `contributors`: Contributor ids are fetched by source ids, then expanded ([`Contributor.from_id`](<#pudl.metadata.classes.Contributor.from_id>)).
- `keywords`: Keywords are fetched by source ids.
- `schema.foreign_keys`: Foreign keys are fetched by resource name.

**Does not compute** resource description text and field encoders.

### `aggregate_df(df, raised=False, error=None)`

Aggregate dataframe by primary key.

The dataframe is grouped by primary key fields and aggregated with the aggregate function of each field ([`schema_`](<#pudl.metadata.classes.PudlResourceDescriptor.schema_>). `fields[*].harvest.aggregate`).

The report is formatted as follows:

- `valid` (bool): Whether resource is valid.
- `stats` (dict): Error statistics for resource fields.
- `fields` (dict):

  - `<field_name>` (str)
  - `valid` (bool): Whether field is valid.
  - `stats` (dict): Error statistics for field groups.
  - `errors` ([`pandas.Series`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.Series.html#pandas.Series>)): Error values indexed by primary key.
- ...

Each `stats` (dict) contains the following:

- `all` (int): Number of entities (field or field group).
- `invalid` (int): Invalid number of entities.
- `tolerance` (float): Fraction of invalid entities below which parent entity is considered valid.
- `actual` (float): Actual fraction of invalid entities.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | Dataframe to aggregate. It is assumed to have column names and data types matching the resource fields. | *required* |
| `raised` | `bool` | Whether aggregation errors are raised or replaced with `np.nan` and returned in an error report. | `False` |
| `error` | `Callable \| None` | A function with signature `f(x, e) -> Any`, where `x` are the original field values as a [`pandas.Series`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.Series.html#pandas.Series>) and `e` is the original error. If provided, the returned value is reported instead of `e`. | `None` |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | A primary key is required for aggregating. |

Returns:

| Type | Description |
| --- | --- |
| `tuple[DataFrame, dict]` | The aggregated dataframe indexed by primary key fields, and an aggregation report (descripted above) that includes all aggregation errors and whether the result meets the resource's and fields' tolerance. |

### `check_primary_key(data)`

Validate this resource's primary key for uniqueness and non-nullness.

Primary keys are validated to be unique and non-null. Returns every violation found as a list of [`pandera.errors.SchemaError`](<https://pandera.readthedocs.io/en/stable/reference/generated/pandera.errors.SchemaError.html#pandera.errors.SchemaError>) (empty list if none). Callers that want a hard failure (e.g. [`enforce_schema`](<#pudl.metadata.classes.Resource.enforce_schema>) and [`pudl.helpers.get_parquet_table`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.get_parquet_table>)) should check the returned list and raise themselves; a Dagster asset check instead combines it with other schema/content errors into one report rather than stopping at whichever is found first.

For tables large enough that checking uniqueness in a single pass is impractical, the check is chunked by `self.schema.pk_check_chunk_field` when set -- by calendar year if it's a date/datetime column, by exact distinct value otherwise (see `_chunk_filters`). Only meaningful for a Polars `LazyFrame`; ignored for pandas/geopandas, which are already fully loaded into memory.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `data` | `DataFrame \| GeoDataFrame \| LazyFrame` | DataFrame, GeoDataFrame, or LazyFrame to check against the primary key defined in this resource's schema. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `list[SchemaError]` | List of [`pandera.errors.SchemaError`](<https://pandera.readthedocs.io/en/stable/reference/generated/pandera.errors.SchemaError.html#pandera.errors.SchemaError>) for each primary key violation found (empty if none). |

### `dict_from_id(resource_id)`

Construct dictionary from PUDL identifier (`resource.name`).

### `dict_from_resource_descriptor(resource_id, descriptor)`

Get a Resource-shaped dict from a PudlResourceDescriptor.

- `schema.fields`

  - Field names are expanded ([`Field.from_id`](<#pudl.metadata.classes.Field.from_id>)).
  - Field attributes are replaced with any specific to the `resource.group` and `field.name`.
- `sources`: Source ids are expanded (`Source.from_id`).
- `licenses`: License ids are expanded ([`License.from_id`](<#pudl.metadata.classes.License.from_id>)).
- `contributors`: Contributor ids are fetched by source ids, then expanded ([`Contributor.from_id`](<#pudl.metadata.classes.Contributor.from_id>)).
- `keywords`: Keywords are fetched by source ids.
- `schema.foreign_keys`: Foreign keys are fetched by resource name.
- `description`: Full description text block is rendered from its component parts.

### `encode(df)`

Standardize coded columns using the foreign column they refer to.

### `enforce_schema(df)`

Drop columns not in the DB schema and enforce specified types.

### `format_df(df=None)`

Format a dataframe according to the resources's table schema.

- DataFrame columns not in the schema are dropped.
- Any columns missing from the DataFrame are added with the right dtype, but will be empty.
- All columns are cast to their specified pandas dtypes.
- Primary key columns must be present and non-null.
- Periodic primary key fields are snapped to the start of the desired period.
- If the primary key fields could not be matched to columns in `df` ([`match_primary_key`](<#pudl.metadata.classes.Resource.match_primary_key>)) or if `df=None`, an empty dataframe is returned.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame \| GeoDataFrame \| None` | Dataframe to format. | `None` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame \| GeoDataFrame` | Dataframe with column names and data types matching the resource fields. |

### `from_id(x)`

Construct from PUDL identifier (`resource.name`).

### `get_field(name)`

Return field with the given name if it's part of the Resources.

### `get_field_names()`

Return a list of all the field names in the resource schema.

### `harvest_dfs(dfs, aggregate=None, aggregate_kwargs={}, format_kwargs={})`

Harvest from named dataframes.

For standard resources ([`harvest`](<#pudl.metadata.classes.Resource.harvest>). `harvest=False`), the columns matching all primary key fields and any data fields are extracted from the input dataframe of the same name.

For harvested resources ([`harvest`](<#pudl.metadata.classes.Resource.harvest>). `harvest=True`), the columns matching all primary key fields and any data fields are extracted from each compatible input dataframe, and concatenated into a single dataframe. Periodic key fields (e.g. 'report\_month') are matched to any column of the same name with an equal or smaller period (e.g. 'report\_day') and snapped to the start of the desired period.

If `aggregate=False`, rows are indexed by the name of the input dataframe. If `aggregate=True`, rows are indexed by primary key fields.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `dfs` | `dict[str, DataFrame]` | Dataframes to harvest. | *required* |
| `aggregate` | `bool \| None` | Whether to aggregate the harvested rows by their primary key. By default, this is `True` if `self.harvest.harvest=True` and `False` otherwise. | `None` |
| `aggregate_kwargs` | `dict[str, Any]` | Optional arguments to [`aggregate_df`](<#pudl.metadata.classes.Resource.aggregate_df>). | `{}` |
| `format_kwargs` | `dict[str, Any]` | Optional arguments to [`format_df`](<#pudl.metadata.classes.Resource.format_df>). | `{}` |

Returns:

| Type | Description |
| --- | --- |
| `tuple[DataFrame, dict]` | A dataframe harvested from the dataframes, with column names and data types matching the resource fields, alongside an aggregation report. |

### `match_primary_key(names)`

Match primary key fields to input field names.

An exact match is required unless [`harvest`](<#pudl.metadata.classes.Resource.harvest>) .`harvest=True`, in which case periodic names may also match a basename with a smaller period.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `names` | `Iterable[str]` | Field names. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | Field names are not unique. |
| `ValueError` | Multiple field names match primary key field. |

Returns:

| Type | Description |
| --- | --- |
| `dict[str, str] \| None` | The name matching each primary key field (if any) as a [`dict`](<https://docs.python.org/3/builtins/stdtypes.html#dict>), or `None` if not all primary key fields have a match. |

Examples:

```pycon
>>> fields = [{'name': 'x_year', 'type': 'year', 'description': 'Year'}]
>>> schema = {'fields': fields, 'primary_key': ['x_year']}
>>> resource = Resource(name='r', schema=schema, description='R')
```

By default, when [`harvest`](<#pudl.metadata.classes.Resource.harvest>) .`harvest=False`, exact matches are required.

```pycon
>>> resource.harvest.harvest
False
>>> resource.match_primary_key(['x_month']) is None
True
>>> resource.match_primary_key(['x_year', 'x_month'])
{'x_year': 'x_year'}
```

When [`harvest`](<#pudl.metadata.classes.Resource.harvest>) .`harvest=True`, in the absence of an exact match, periodic names may also match a basename with a smaller period.

```pycon
>>> resource.harvest.harvest = True
>>> resource.match_primary_key(['x_year', 'x_month'])
{'x_year': 'x_year'}
>>> resource.match_primary_key(['x_month'])
{'x_month': 'x_year'}
>>> resource.match_primary_key(['x_month', 'x_date'])
Traceback (most recent call last):
ValueError: ... {'x_month', 'x_date'} match primary key field 'x_year'
```

### `to_duckdb_dtypes(conn)`

Return Polars data type of each field by field name.

### `to_frictionless()`

Convert to a Frictionless Resource.

Each of the resource's `sources` has the short `name` of the data source (`ferc1`) and its `title`. The `name` is the same field the package-level `sources` use, so it is the key to join on; the full provenance record is written once, at the package level.

A table with no primary key or foreign keys omits those properties from its schema rather than writing them as empty lists. Frictionless serializes either property whenever it is passed, even if empty, but the Table Schema standard requires a non-empty list if the property is present.

### `to_pandas_dtypes()`

Return Pandas data type of each field by field name.

### `to_polars_dtypes()`

Return Polars data type of each field by field name.

### `to_pyarrow()`

Construct a PyArrow schema for the resource.

### `to_sql(metadata=None, dialect='sqlite', check_types=True, check_values=True, include_foreign_keys=True)`

Return equivalent SQL Table.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `metadata` | `MetaData \| None` | SQLAlchemy metadata to attach the table to. | `None` |
| `dialect` | `Literal['sqlite', 'duckdb']` | passed through to each field's [`Field.to_sql`](<#pudl.metadata.classes.Field.to_sql>). | `'sqlite'` |
| `check_types` | `bool` | passed through to each field's [`Field.to_sql`](<#pudl.metadata.classes.Field.to_sql>). Ignored under the `duckdb` dialect (see [`Field._to_sql_duckdb`](<#pudl.metadata.classes.Field._to_sql_duckdb>)). | `True` |
| `check_values` | `bool` | passed through to each field's [`Field.to_sql`](<#pudl.metadata.classes.Field.to_sql>). | `True` |
| `include_foreign_keys` | `bool` | if False, omit foreign key constraints entirely. DuckDB enforces these at insert time by validating against the referenced table while SQLite does not. | `True` |

The table itself gets a `comment` of [`description`](<#pudl.metadata.classes.Resource.description>), mirroring the per-column comments each field already gets from [`Field.to_sql`](<#pudl.metadata.classes.Field.to_sql>). SQLite's dialect has no table (or column) comment support at all (`supports_comments` is False), so `create_all()` silently drops it there -- same as it already does for column comments. DuckDB does support table comments, so they're written for real and visible via `duckdb_tables()`/`information_schema`.

## `ResourceHarvest`

Bases: `PudlMeta`

Resource harvest parameters (`resource.harvest`).

### `harvest = False`

Whether to harvest from dataframes based on field names.

If `False`, the dataframe with the same name is used and the process is limited to dropping unwanted fields.

### `tolerance = 0.0`

Fraction of invalid fields above which result is considered invalid.

## `Schema`

Bases: `PudlMeta`

Table schema (`resource.schema`).

See [https://specs.frictionlessdata.io/table-schema](<https://specs.frictionlessdata.io/table-schema>).

### `_check_unique = field_validator('missing_values', 'primary_key', 'foreign_keys')(_check_unique)`

### `fields`

### `foreign_keys = []`

### `missing_values = ['']`

### `pk_check_chunk_field = None`

Primary-key column to chunk primary-key uniqueness checks by, if any.

A date/datetime column is always chunked by calendar year; any other column is chunked by exact distinct value. See `Resource._chunk_filters`.

### `primary_key = []`

### `_check_field_names_unique(fields)`

### `_check_foreign_key_in_fields()`

Verify that all foreign key elements also appear in the schema fields.

### `_check_pk_check_chunk_field_in_primary_key(pk_check_chunk_field, info)`

Verify that pk\_check\_chunk\_field, if set, is part of the primary key.

### `_check_primary_key_in_fields(pk, info)`

Verify that all primary key elements also appear in the schema fields.

### `to_pandera()`

Turn PUDL Schema into Pandera schema, so dagster can understand it.

## `_check_unique(value=None)`

Check that input list has unique values.

## `_format_for_sql(x, identifier=False)`

Format value for use in raw SQL(ite).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `x` | `Any` | Value to format. | *required* |
| `identifier` | `bool` | Whether `x` represents an identifier (e.g. table, column) name. | `False` |

Examples:

```pycon
>>> _format_for_sql('table_name', identifier=True)
'"table_name"'
>>> _format_for_sql('any string')
"'any string'"
>>> _format_for_sql("Single's quote")
"'Single''s quote'"
>>> _format_for_sql(None)
'null'
>>> _format_for_sql(1)
'1'
>>> _format_for_sql(True)
'True'
>>> _format_for_sql(False)
'False'
>>> _format_for_sql(re.compile("^[^']*$"))
"'^[^'']*$'"
>>> _format_for_sql(dt.date(2020, 1, 2))
"'2020-01-02'"
>>> _format_for_sql(dt.datetime(2020, 1, 2, 3, 4, 5, 6))
"'2020-01-02 03:04:05'"
```

## `_get_jinja_environment()`

Return a Jinja environment for the templates packaged with this module.

These are the templates, in `pudl/metadata/templates`, used to assemble table descriptions. The documentation templates live in `docs/templates` and are loaded by [`pudl.docs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/docs/index.html#pudl.docs>).

## `_sort_deterministically(value=None)`

Sort an enum constraint's values into a deterministic order.

## `_unique(*args)`

Return a list of all unique values, in order of first appearance.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `args` | `Iterable` | Iterables of values. | `()` |

Examples:

```pycon
>>> _unique([0, 2], (2, 1))
[0, 2, 1]
>>> _unique([{'x': 0, 'y': 1}, {'y': 1, 'x': 0}], [{'z': 2}])
[{'x': 0, 'y': 1}, {'z': 2}]
```

## `all_resources()`

Return every resource in any registered datapackage, unique by name.

Resources are listed in registry order, then in package order. A resource that appears in several packages is listed once, using its first occurrence.

## `find_resource(name)`

Return the named resource from the first registered package containing it.

Use this when you have a resource name but don't know which package it belongs to. Code that is specific to one package, like building the PUDL SQLite database, should keep using that package directly.

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | if no registered datapackage contains the resource. |
