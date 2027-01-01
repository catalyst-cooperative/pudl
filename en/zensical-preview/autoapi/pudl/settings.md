# `pudl.settings`

Module for validating pudl ETL data configurations.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `CensusPepDataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate Census PEP data configuration.

### `data_source = DataSource.from_id('censuspep')`

### `years = data_source.working_partitions['years']`

The list of years to validate.

## `Eia176DataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate EIA 176 data configuration.

### `data_source = DataSource.from_id('eia176')`

### `years = data_source.working_partitions['years']`

The list of years to validate.

## `Eia191DataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate EIA 191 data configuration.

### `data_source = DataSource.from_id('eia191')`

### `years = data_source.working_partitions['years']`

The list of years to validate.

## `Eia757aDataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate EIA 757a data configuration.

### `data_source = DataSource.from_id('eia757a')`

### `years = data_source.working_partitions['years']`

The list of years to validate.

## `Eia860DataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate EIA 860 data configuration.

This model also checks 860m data configuration.

### `all_eia860m_year_months = DataSource.from_id('eia860m').working_partitions['year_months']`

The list of all EIA-860m year-months.

### `data_source = DataSource.from_id('eia860')`

### `eia860m = True`

Whether or not to incorporate an EIA-860m month.

### `eia860m_year_months = Field(validate_default=True, default=[])`

The 860m year-months to incorporate.

### `years = data_source.working_partitions['years']`

The list of years to validate.

### `add_other_860m_years(v, info)`

Find extra years from EIA860m if applicable.

There's a gap in reporting (after the new year but before the EIA 860 early release data in June) when we rely on two years worth of EIA860m data instead of just one. This function adds the last available month\_year values for each year of 860m data that is not yet available in 860.

### `no_repeat_years(v, info)`

Make sure there are no duplicate 860m year values.

### `only_years_not_in_eia860(v, info)`

Ensure no EIA860m values are from years already in EIA860.

### `validate_eia860m_params(v, info)`

Check that the year\_month values for eia860m\_year\_months are valid.

## `Eia860mDataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate EIA 860m data configuration.

### `data_source = DataSource.from_id('eia860m')`

### `year_months = data_source.working_partitions['year_months']`

The 860m year to date.

### `allow_all_keyword_year_months(year_months)`

Allow users to specify \['all'\] to get all quarters.

## `Eia861DataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate EIA 861 data configuration.

### `data_source = DataSource.from_id('eia861')`

### `years = data_source.working_partitions['years']`

The list of years to validate.

## `Eia923DataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate EIA 923 data configuration.

### `data_source = DataSource.from_id('eia923')`

### `years = data_source.working_partitions['years']`

The list of years to validate.

## `Eia930DataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate EIA 930 data configuration.

### `data_source = DataSource.from_id('eia930')`

### `half_years = data_source.working_partitions['half_years']`

The list of half years to validate.

### `allow_all_keyword_half_years(half_years)`

Allow users to specify \['all'\] to get all half-years.

## `EiaAeoDataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate EIA AEO data configuration.

### `data_source = DataSource.from_id('eiaaeo')`

### `years = data_source.working_partitions['years']`

The list of years to validate.

## `EiaDataConfig`

Bases: `FrozenBaseModel`

An immutable pydantic model to validate EIA datasets data configuration.

### `eia176 = None`

### `eia191 = None`

### `eia757a = None`

### `eia860 = None`

### `eia860m = None`

### `eia861 = None`

### `eia923 = None`

### `eia930 = None`

### `eiaaeo = None`

### `check_eia_dependencies(data)`

Make sure the dependencies between the eia datasets are satisfied.

Dependencies:

- eia923 requires eia860 for harvesting purposes.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `data` | `dict[str, Any]` | dataset data configuration. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `dict[str, Any]` | The updated dataset data configuration. |

### `default_load_all(data)`

If no datasets are specified default to all.

### `validate_eia860m_consistency()`

After-construction validation: ensure eia860/eia860m are consistent.

Note: this only validates and raises; it does not attempt to inject a missing eia860m config (after-mode validators run after models are constructed).

## `EpaCemsDataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate EPA CEMS data configuration.

### `data_source = DataSource.from_id('epacems')`

### `year_quarters = data_source.working_partitions['year_quarters']`

The list of years-quarters to validate.

### `allow_all_keyword_year_quarters(year_quarters)`

Allow users to specify \['all'\] to get all quarters.

## `EpaMatsDataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate EPA MATS data configuration.

### `data_source = DataSource.from_id('epamats')`

### `year_quarters = data_source.working_partitions['year_quarters']`

The list of years-quarters to validate.

### `allow_all_keyword_year_quarters(year_quarters)`

Allow users to specify \['all'\] to get all quarters.

## `Ferc1DataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate Ferc1DataConfig.

### `data_source = DataSource.from_id('ferc1')`

### `dbf_years`

Return validated years for which DBF data is available.

### `xbrl_years`

Return validated years for which XBRL data is available.

### `years = data_source.working_partitions['years']`

The list of years to validate.

## `Ferc1DbfToSqliteDataConfig`

Bases: `FercDbfToSqliteDataConfig`

An immutable Pydantic model to validate FERC 1 to SQLite data config.

### `data_source = DataSource.from_id('ferc1')`

### `refyear = max(years)`

The reference year for the dataset.

### `years = [year for year in data_source.working_partitions['years'] if year <= 2020]`

The list of years to validate.

## `Ferc1XbrlToSqliteDataConfig`

Bases: `FercGenericXbrlToSqliteDataConfig`

An immutable pydantic model to validate Ferc1 to SQLite data config.

### `data_source = DataSource.from_id('ferc1')`

### `years = [year for year in data_source.working_partitions['years'] if year >= 2021]`

The list of years to validate.

## `Ferc2DbfToSqliteDataConfig`

Bases: `FercDbfToSqliteDataConfig`

An immutable Pydantic model to validate FERC 2 to SQLite data config.

### `data_source = DataSource.from_id('ferc2')`

### `refyear = max(years)`

The reference year for the dataset.

### `years = [year for year in data_source.working_partitions['years'] if year <= 2020]`

The list of years to validate.

## `Ferc2XbrlToSqliteDataConfig`

Bases: `FercGenericXbrlToSqliteDataConfig`

An immutable pydantic model to validate FERC from 2 XBRL to SQLite data config.

### `data_source = DataSource.from_id('ferc2')`

### `years = [year for year in data_source.working_partitions['years'] if year >= 2021]`

The list of years to validate.

## `Ferc60DbfToSqliteDataConfig`

Bases: `FercDbfToSqliteDataConfig`

An immutable Pydantic model to validate FERC 60 to SQLite data config.

### `data_source = DataSource.from_id('ferc60')`

### `refyear = max(years)`

The reference year for the dataset.

### `years = [year for year in data_source.working_partitions['years'] if year <= 2020]`

The list of years to validate.

## `Ferc60XbrlToSqliteDataConfig`

Bases: `FercGenericXbrlToSqliteDataConfig`

An immutable pydantic model to validate FERC from 60 XBRL to SQLite data config.

### `data_source = DataSource.from_id('ferc60')`

### `years = [year for year in data_source.working_partitions['years'] if year >= 2021]`

The list of years to validate.

## `Ferc6DbfToSqliteDataConfig`

Bases: `FercDbfToSqliteDataConfig`

An immutable Pydantic model to validate FERC 6 to SQLite data config.

### `data_source = DataSource.from_id('ferc6')`

### `refyear = max(years)`

The reference year for the dataset.

### `years = [year for year in data_source.working_partitions['years'] if year <= 2020]`

The list of years to validate.

## `Ferc6XbrlToSqliteDataConfig`

Bases: `FercGenericXbrlToSqliteDataConfig`

An immutable pydantic model to validate FERC from 6 XBRL to SQLite data config.

### `data_source = DataSource.from_id('ferc6')`

### `years = [year for year in data_source.working_partitions['years'] if year >= 2021]`

The list of years to validate.

## `Ferc714DataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate Ferc714DataConfig.

### `csv_years`

Return validated years for which CSV data is available.

### `data_source = DataSource.from_id('ferc714')`

### `xbrl_years`

Return validated years for which XBRL data is available.

### `years = data_source.working_partitions['years']`

The list of years to validate.

## `Ferc714XbrlToSqliteDataConfig`

Bases: `FercGenericXbrlToSqliteDataConfig`

An immutable pydantic model to validate FERC from 714 XBRL to SQLite data config.

### `data_source = DataSource.from_id('ferc714')`

### `years = [year for year in data_source.working_partitions['years'] if year >= 2021]`

The list of years to validate.

## `FercDbfToSqliteDataConfig`

Bases: `GenericDataConfig`

Base class for all FERC DBF-to-SQLite data config models.

Declares the `years` and `refyear` attributes shared by every FERC DBF form so that [`FercDbfExtractor`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/extract/dbf.html#pudl.extract.dbf.FercDbfExtractor>) can be typed against this base rather than the looser [`GenericDataConfig`](<#pudl.settings.GenericDataConfig>).

### `refyear`

Reference year used to build the destination schema; provided by each subclass.

### `years = []`

Years of DBF data to extract.

## `FercForm`

Bases: `Enum`

Contains full list of supported FERC forms.

### `FORM1 = 1`

### `FORM2 = 2`

### `FORM6 = 6`

### `FORM60 = 60`

### `FORM714 = 714`

## `FercGenericXbrlToSqliteDataConfig`

Bases: `BaseSettings`

An immutable pydantic model to validate Ferc1 to SQLite data config.

### `years`

The list of years to validate.

## `FercToSqliteDataConfig`

Bases: `BaseSettings`

An immutable pydantic model to validate FERC XBRL to SQLite data config.

### `ferc1_dbf = None`

### `ferc1_xbrl = None`

### `ferc2_dbf = None`

### `ferc2_xbrl = None`

### `ferc60_dbf = None`

### `ferc60_xbrl = None`

### `ferc6_dbf = None`

### `ferc6_xbrl = None`

### `ferc714_xbrl = None`

### `default_load_all(data)`

If no datasets are specified default to all.

### `get_data_config(dataset, data_format)`

Look up extraction settings by dataset (`fercX`) and data format (`dbf` or `xbrl`).

Returns `None` if the dataset/format combination is not configured.

### `get_dataset_years(dataset, data_format)`

Look up extraction *years* by dataset (`fercX`) and data format (`dbf` or `xbrl`).

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | if the dataset/format combination is not configured. |

## `FrozenBaseModel`

Bases: `BaseModel`

BaseModel with global configuration.

### `model_config = ConfigDict(frozen=True, extra='forbid')`

## `GenericDataConfig`

Bases: `FrozenBaseModel`

An abstract pydantic model for generic datasets.

Each dataset must specify working partitions. A dataset can have an arbitrary number of partitions.

### `data_source`

The DataSource metadata object for this dataset.

### `partitions`

Return list of dictionaries representing individual partitions.

Convert a list of partitions into a list of dictionaries of partitions. This is intended to be used to store partitions in a format that is easy to use with [`pandas.json_normalize`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.json_normalize.html#pandas.json_normalize>).

### `validate_partitions()`

Ensure that partitions and their values are valid.

Checks that:

- all partitions specified by the data source exist,
- partitions are not None
- only known to be working partition values are specified
- no duplicate partition values are specified

## `GlobalDataConfig`

Bases: `BaseSettings`

Main settings validation class.

### `description = None`

### `ferc_to_sqlite = None`

### `name = None`

### `pudl = None`

### `pudl_data_config`

Return validated PUDL data config or raise if it is unavailable.

### `title = None`

### `version = None`

### `from_yaml(path)`

Create validated GlobalDataConfig from a local YAML file path.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `path` | `str \| Path` | Path to a YAML file. Relative paths are resolved against the current working directory and `~` is expanded. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `GlobalDataConfig` | A GlobalDataConfig object. |

### `validate_xbrl_years()`

Ensure the XBRL years in PudlDataConfig align with FercToSqliteDataConfig.

For each of the FERC forms that we are processing in PUDL, check to ensure that the years we are trying to process in the PUDL ETL are included in the XBRL to SQLite data config.

## `GlueDataConfig`

Bases: `FrozenBaseModel`

An immutable pydantic model to validate Glue data configuration.

### `eia = True`

Include eia in glue data configuration.

### `ferc1 = True`

Include ferc1 in glue data configuration.

## `GridPathRaToolkitDataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate GridPath RA Toolkit data configuration.

Note that the default values for technology\_types, processing\_levels, and daily\_weather are such that by default, all working partitions will be included.

### `daily_weather = True`

### `data_source = DataSource.from_id('gridpathratoolkit')`

### `parts`

Construct parts from selected technologies, processing levels, and daily weather.

### `processing_levels = ['extended']`

### `technology_types = ['wind', 'solar']`

### `allowed_processing_levels(v)`

Ensure that processing levels are valid.

### `allowed_technology_types(v)`

Ensure that technology types are valid.

### `deduplicate_list(v)`

Deduplicate technology type and processing level values.

## `GridPathRaToolkitProcLevel`

Bases: `StrEnum`

Enum to constraint GridPath RA Toolkit processing levels.

### `EXTENDED = auto()`

## `GridPathRaToolkitTechType`

Bases: `StrEnum`

Enum to constrain GridPath RA Toolkit technology types.

### `SOLAR = auto()`

### `WIND = auto()`

## `NrelAtbDataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate NREL ATB data configuration.

### `data_source = DataSource.from_id('nrelatb')`

### `years = data_source.working_partitions['years']`

The list of years to validate.

## `PhmsaGasDataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate PHMSA data configuration.

### `data_source = DataSource.from_id('phmsagas')`

### `extraction_years`

The list of years to extract.

These are different from the standard [`years`](<#pudl.settings.PhmsaGasDataConfig.years>) because the oldest years (1970 - 1989) are published with multiple years in each tab. Instead of running the extraction step on each year and filtering on the year from each tab, we extract the whole tab all at once using the first year in the tab as the partition.

### `years = data_source.working_partitions['years']`

The list of years to validate.

## `PudlDataConfig`

Bases: `FrozenBaseModel`

An immutable pydantic model to validate PUDL Dataset data configuration.

### `censuspep = None`

### `eia = None`

### `epacems = None`

### `epamats = None`

### `ferc1 = None`

### `ferc714 = None`

### `glue = None`

### `gridpathratoolkit = None`

### `nrelatb = None`

### `phmsagas = None`

### `rus12 = None`

### `rus7 = None`

### `sec10k = None`

### `vcerare = None`

### `add_glue_data_config(data)`

Add glue data configuration if ferc1 and eia data are both requested.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `data` | `dict[str, Any]` | PUDL data configuration. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `dict[str, Any]` | The updated PUDL data configuration. |

### `default_load_all(data)`

If no datasets are specified default to all.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `data` | `dict[str, Any]` | PUDL data configuration. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `dict[str, Any]` | Validated PUDL data configuration. |

### `get_datasets()`

Gets dictionary of PUDL data configuration.

### `make_datasources_table(data_store)`

Compile a table of dataset information.

There are three places we can look for information about a dataset:

- the datastore (for DOIs, working partitions, etc)
- the PUDL data configuration (for partitions that are used in the ETL)
- the DataSource info (which is stored within the PUDL data configuration)

The PUDL data configuration and the datastore have different levels of nesting - and therefore names for datasets. The nesting happens particularly with the EIA data.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `data_store` | `Datastore` | An initialized PUDL Datastore from which the DOI's for each raw input dataset can be obtained. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | a dataframe describing the partitions and DOI's of each of the datasets in this PUDL data config object. |

## `Rus12DataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate RUS Form 12 data configuration.

### `data_source = DataSource.from_id('rus12')`

### `years = data_source.working_partitions['years']`

The list of years to validate.

## `Rus7DataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate RUS-7 datasets data configuration.

### `data_source = DataSource.from_id('rus7')`

### `years = data_source.working_partitions['years']`

The list of years to validate.

## `Sec10kDataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate SEC 10-K data configuration.

### `data_source = DataSource.from_id('sec10k')`

### `tables = data_source.working_partitions['tables']`

### `years = data_source.working_partitions['years']`

The list of valid years for which SEC 10-K data is available.

## `VceRareDataConfig`

Bases: `GenericDataConfig`

An immutable pydantic model to validate VCE RARE data configuration.

### `data_source = DataSource.from_id('vcerare')`

### `fips = True`

Include FIPS codes in VCE RARE Power Dataset.

### `years = data_source.working_partitions['years']`

The list of years to validate.

## `_zenodo_doi_to_url(doi)`

Create a DOI URL out o a Zenodo DOI.
