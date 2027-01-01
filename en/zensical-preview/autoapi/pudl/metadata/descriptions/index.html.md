# `pudl.metadata.descriptions`

Mechanisms and constants for setting standard resource descriptions.

## `LAYER_DESCRIPTIONS = {'raw': 'Data has been extracted from original format, columns have been renamed for consistency, and multiple reporting periods have been concatenated, but no transformations or cleaning have been applied.', '_core': 'Data has been cleaned but not tidied/normalized. Published only temporarily and may be removed without notice.', 'core': 'Data has been cleaned and organized into well-modeled tables that serve as building blocks for downstream wide tables and analyses.', 'out': 'Data has been expanded into a wide/denormalized format, with IDs and codes accompanied by human-readable names and descriptions.', 'out_narrow': 'Data is ready for use in analyses, but for practical reasons has not been denormalized and remains in narrow format.', 'test': 'Only used in unit and integration testing; not intended for public consumption.'}`

Standard descriptive text to appear in the Processing section of resource descriptions.

## `NONE_TABLETYPE_FRAGMENTS = TableTypeFragments(None, None)`

## `PARTITION_OFFSETS = {'years': lambda partition, offset: str(pd.Period(pd.Timestamp(partition) + pd.DateOffset(years=offset), freq='Y')).lower(), 'year_quarters': lambda partition, offset: str(pd.Period(pd.Timestamp(partition) + pd.DateOffset(months=offset * 3), freq='Q')).lower(), 'half_years': half_year_offset, 'year_months': lambda partition, offset: str(pd.Period(pd.Timestamp(partition) + pd.DateOffset(months=offset), freq='M')).lower()}`

Lookup table for computing offsets of temporal partitions.

Maps each partition key to a function that, given a partition (2026, 2026q3, 2026half1, 2026-07) and an integer offset, returns the partition `offset` partition-units away from the input partition.

## `SOURCE_DESCRIPTIONS = {source_name: SOURCES[source_name]['title'] for source_name in SOURCES} | {'eia': 'EIA -- Mix of multiple EIA Forms', 'epa': 'EPA -- Mix of multiple EPA sources', 'ferc': 'FERC -- Mix of multiple FERC Forms', 'ferc1_xbrl': 'FERC 1 XBRL -- Post-2021 years of Annual Report of Major Electric Utilities', 'ferc1_dbf': 'FERC 1 DBF -- Pre-2021 years of Annual Report of Major Electric Utilities', 'rus': 'RUS -- Mix of multiple RUS forms'}`

Standard descriptive text to appear in the Source section of resource descriptions.

## `TABLE_TYPE_FRAGMENTS = {'assn': TableTypeFragments('Association table', 'providing connections between'), 'changelog': TableTypeFragments('Changelog table', 'tracking changes in'), 'codes': TableTypeFragments('Code table containing descriptions of categorical codes', 'for'), 'entity': TableTypeFragments('Entity table containing static information', 'about'), 'scd': TableTypeFragments('Slowly changing dimension (SCD) table', 'describing attributes of'), 'timeseries': TableTypeFragments('time series', 'of'), 'forensics': TableTypeFragments('Forensic table', 'of')}`

Standard descriptive text to appear in the Summary (first line) of resource descriptions.

These are split into fragments to permit some resources to do without any additional descriptive text beyond the basic table type. Such resources should not provide [`additional_summary_text`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_summary_text>), and the system will apply only the first fragment here. If a resource provides [`additional_summary_text`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_summary_text>), the system will apply both fragments from the corresponding `table_type_fragments` entry, so that the summary starts with standardized text but finishes with more specific information.

Examples:

- Rendered summary: "Association table"

  - resource name: `[layer]_[source]__assn_[slug]`
  - [`additional_summary_text`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_summary_text>): not specified
- Rendered summary: "Association table providing connections between cats and Catalysters."

  - resource name: `[layer]_[source]__assn_[slug]`
  - [`additional_summary_text`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_summary_text>): "cats and Catalysters."

## `TIMESERIES_RESOLUTION_FRAGMENTS = {'quarterly': 'Quarterly', 'yearly': 'Annual', 'monthly': 'Monthly', 'hourly': 'Hourly'}`

More standard descriptive text to appear in the Summary (first line) of resource descriptions, for timeseries resources.

## `TableTypeFragments = namedtuple('TableTypeFragments', 'subject conjunction')`

## `DescriptionMeta`

Bases: `BaseModel`

A base model that configures some options for PUDL description classes.

### `model_config = ConfigDict(extra='forbid', validate_default=True, validate_assignment=True)`

## `ResolvedResourceDescription`

The fully-resolved components of a resource description.

This class stores the different components of a resource description, as computed by [`ResourceDescriptionBuilder`](<#pudl.metadata.descriptions.ResourceDescriptionBuilder>).

There are seven description components:

- summary
- availability
- layer
- source
- primary\_key
- details
- usage\_warnings

Each takes the form of a [`ResourceTrait`](<#pudl.metadata.descriptions.ResourceTrait>) (or list of [`ResourceTrait`](<#pudl.metadata.descriptions.ResourceTrait>), in the case of usage\_warnings), which include the description text along with any types/categories extracted along the way.

This object serves as the input to the resource\_description template, which assembles the components into a static text block appropriate for including in a data dictionary, datapackage export, or sqlachemy operation.

### `availability`

### `details`

### `layer`

### `primary_key`

### `resource_id`

### `source`

### `summary`

### `usage_warnings`

### `jinja_render(jinja_environment)`

Render all description components into the full static description text block using the resource\_description template.

### `summarize()`

Show all computed description components, including type/category information.

This is suitable for low-overhead previews and debugging.

## `ResourceDescriptionBuilder`

Generate the static text of a resource description from its decomposed parts.

Information for deciding what descriptive text to display in a resource description comes from several places:

- The resource metadata dictionary, containing manually-specified description codes and text in the "description" section
- [`ResourceNameComponents`](<#pudl.metadata.descriptions.ResourceNameComponents>), which automatically extracts appropriate description codes from the resource id
- The \*\_descriptions and \*\_fragments dictionaries in this file, which set standardized text for each code
- Some limited logic in this class which detects automatic usage warnings and primary key information

In order to keep manually-specified and -maintained components to a minimum, most keys in the resource metadata dictionary's description section are optional. Keys which have not been manually specified are filled in using [`ResourceNameComponents`](<#pudl.metadata.descriptions.ResourceNameComponents>) or left blank. See [`PudlDescriptionComponents`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents>) for complete documentation on manually-specifiable keys.

This class computes "final" description components from all available inputs, and outputs a [`ResolvedResourceDescription`](<#pudl.metadata.descriptions.ResolvedResourceDescription>) which may be rendered in one or more ways.

### `components = [name for name in dir(self) if getattr(getattr(self, name), '__is_component', False)]`

### `defaults = ResourceNameComponents(name=resource_id)`

### `resource_id = resource_id`

### `settings = settings`

### `_generic_component(attr, lookup, settings, defaults)`

Compute a generic component of the resource description.

This function applies to any component whose computation is a straightforward cascade:

1. Use the manually-specified category code
2. If that's not available, use the auto-extracted category code
3. Fetch the standard text for the computed category code
4. Follow up with any additional manually-specified description text

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `attr` | `str` | name of the key (exclude the \_code suffix) for the category code for this component (shared with [`ResourceNameComponents`](<#pudl.metadata.descriptions.ResourceNameComponents>)) | *required* |
| `lookup` | `dict[str, str]` | dictionary containing the mapping from the category code to the corresponding display text | *required* |
| `settings` | `dict` | a dictionary of resource metadata, lightly-processed by the constructor to make description keys easier to access | *required* |
| `defaults` | `ResourceNameComponents` | a [`ResourceNameComponents`](<#pudl.metadata.descriptions.ResourceNameComponents>) instance for this resource, containing the default category codes as extracted from the resource id | *required* |

### `availability(settings, defaults)`

Compute the availability component of the resource description.

If [`availability_text`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.availability_text>) was set manually, use that.

If the table has temporal partitions in the dbt row counts file, use the most recent row counts partition.

If the table has exactly one source, and that source has temporal partitions, use the most recent source partition, optionally offset by [`availability_offset`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.availability_offset>).

Otherwise, use "Unknown" and set [`ResourceTrait.type`](<#pudl.metadata.descriptions.ResourceTrait.type>)=`False` to permit display logics to hide this component.

### `build()`

Compute and store all description components from manually-specified settings and automatic sources.

### `compute_rowcounts_availability(resource_id)`

Compute an availability date from the most recent available partition for a resource, according to the row counts file.

### `details(settings, defaults)`

Compute the details component of the resource description.

There is no standardized text for this component, and manually specifying it is optional.

### `layer(settings, defaults)`

Compute the processing layer component of the resource description.

### `offset_source_availability(source, offset)`

Compute an availability date from the most recent available partition for a DataSource, offset by some number of partition-length units.

### `primary_key(settings, defaults)`

Compute the primary key component of the resource description.

If a primary key is available in the resource schema, include a list of the primary key columns.

If a primary key is not available, include standardized text and any manually-specified description text from [`additional_primary_key_text`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_primary_key_text>) for what each row contains and perhaps why a primary key is not appropriate for the resource.

If the primary key is available, *and* [`additional_primary_key_text`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_primary_key_text>) is specified, the manually-specified text will be placed after the primary key listing.

### `source(settings, defaults)`

Compute the data source component of the resource description.

### `summary(settings, defaults)`

Compute the summary component (first line) of the resource description.

The summary is standardized based on table type, and if the table type is timeseries, the timeseries resolution. Any [`additional_summary_text`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_summary_text>), if present, is included after the standard text for the timeseries resolution and table type. If the timeseries resolution and table type aren't set manually and can't be auto detected, fall back to the [`additional_summary_text`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_summary_text>) key and use it as a complete sentence instead of just a predicate fragment.

### `usage_warnings(settings, defaults)`

Combine manually-provided warnings and automatically-detected warnings for the requested resource.

We automatically detect and include the following usage warnings:

- multiple\_inputs - for all resources that specify more than one source\_id as part of their toplevel metadata (not description.source, that's meant to be more summative)
- ferc\_is\_hard - for all resources that include the string "ferc" in the resource id

## `ResourceNameComponents`

Bases: `DescriptionMeta`

Extract basic information from the name of a resource.

### `_match = None`

### `layer_code`

Layer extracted from resource name.

### `layer_options = '|'.join(LAYER_DESCRIPTIONS.keys())`

### `match`

Return the regex match for the resource name.

### `name`

Resource name (aka table name).

### `resource_name_pattern = f'^(?P<layer>{layer_options})_(?P<source>{source_options})__(?P<timeseries_resolution>{timeseries_resolution_options}|)(?:_|)(?P<table_type>{table_type_options}|)(?:_|)(?:_|)(?P<slug>.*)$'`

### `slug_text`

Slug extracted from resource name.

Possible use case: extract what is being associated from an assn table.

### `source_code`

Source extracted from resource name.

### `source_options = '|'.join(SOURCE_DESCRIPTIONS.keys())`

### `table_type_code`

Table type extracted from resource name.

### `table_type_options = '|'.join(TABLE_TYPE_FRAGMENTS.keys())`

### `timeseries_resolution_code`

Timeseries resolution extracted from resource name.

### `timeseries_resolution_options = '|'.join(TIMESERIES_RESOLUTION_FRAGMENTS.keys())`

### `table_name_check()`

Check the expected pattern of the resource name.

## `ResourceTrait`

Bases: `DescriptionMeta`

Keeps the categorical information for one facet of a resource together with its prose description.

- type - the category code; one of the keys from the dictionaries above
- description - the text which will be included in the resource description block. This could be one of the values from the dictionaries above, or a more complex string composed of multiple pieces of standardized and manually-provided text.

### `description`

Text to be included in the rendered resource description.

### `type`

Category code for this aspect of the resource.

Primarily used for debugging descriptions; not shown to users.

## `component(fn)`

Decorator for functions which resolve a description component.

## `first_non_none(*args)`

Return the first argument which is not None.

Useful when you have multiple candidates for a value, some of which are preferred but rarely available. Call with candidates in order of descending preference, and you'll get the most-preferred value available.

Returns None only if no such argument is found.

## `half_year_offset(partition, offset)`

Offset a half\_year partition by the specified number of half\_years.
