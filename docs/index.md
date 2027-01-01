# The Public Utility Data Liberation Project

PUDL (pronounced puddle) is a data processing pipeline created by [Catalyst
Cooperative](https://catalyst.coop/) that cleans, integrates, and standardizes some of
the most widely used public energy datasets in the US. The data serve researchers,
activists, journalists, and policy makers that might not have the technical expertise to
access it in its raw form, the time to clean and prepare the data for bulk analysis, or
the means to purchase it from existing commercial providers.

For more information on how to use PUDL data, see [Data Access](data_access.md).

## Available Data

We focus primarily on poorly curated data published by the US government in
semi-structured but machine readable formats. For details on exactly what data is
available from these data sources and what state it is in, see the individual pages for
each source:

- [Census DP1 – Profile of General Demographic Characteristics](data_sources/censusdp1tract.md)
- [Population Estimates Program's (PEP) Federal Information Processing Series (FIPS) Codes](data_sources/censuspep.md)
- [EIA Form 176 – Annual Report of Natural and Supplemental Gas Supply and Disposition](data_sources/eia176.md)
- [EIA Form 191 – Monthly Underground Natural Gas Storage Report](data_sources/eia191.md)
- [EIA Form 860 – Annual Electric Generator Report](data_sources/eia860.md)
- [EIA Form 861 – Annual Electric Power Industry Report](data_sources/eia861.md)
- [EIA Form 923 – Power Plant Operations Report](data_sources/eia923.md)
- [EIA Form 930 – Hourly and Daily Balancing Authority Operations Report](data_sources/eia930.md)
- [EIA Bulk API Data](data_sources/eiaapi.md)
- [EIA Annual Energy Outlook (AEO)](data_sources/eiaaeo.md)
- [EPA CAMD to EIA Power Sector Data Crosswalk](data_sources/epacamd_eia.md)
- [EPA Hourly Continuous Emission Monitoring System (CEMS)](data_sources/epacems.md)
- [EPA MATS – Mercury and Air Toxics Standards](data_sources/epamats.md)
- [FERC Form 1 – Annual Report of Major Electric Utilities](data_sources/ferc1.md)
- [FERC Form 2 – Annual Report of Major Natural Gas Companies](data_sources/ferc2.md)
- [FERC Form 6 – Annual Report of Oil Pipeline Companies](data_sources/ferc6.md)
- [FERC Form 60 – Annual Report of Centralized Service Companies](data_sources/ferc60.md)
- [FERC Form 714 – Annual Electric Balancing Authority Area and Planning Area Report](data_sources/ferc714.md)
- [FERC Form 920 – Electric Quarterly Report (EQR)](data_sources/ferceqr.md)
- [FERC CID - Company Identifier Listing](data_sources/ferccid.md)
- [GridPath Resource Adequacy Toolkit Data](data_sources/gridpathratoolkit.md)
- [NREL Annual Technology Baseline (ATB) for Electricity](data_sources/nrelatb.md)
- [Pipelines and Hazardous Materials Safety Administration (PHMSA) Annual Natural Gas Report](data_sources/phmsagas.md)
- [The Public Utility Data Liberation (PUDL) Project](data_sources/pudl.md)
- [USDA RUS Form 12 – Financial and Operating Report: Electric Power Supply](data_sources/rus12.md)
- [USDA RUS Form 7 – Financial and Operating Report: Electric Distribution](data_sources/rus7.md)
- [U.S. Securities and Exchange Commission (SEC) Form 10-K](data_sources/sec10k.md)
- [Vibrant Clean Energy Resource Adequacy Renewable Energy (RARE) Power Dataset](data_sources/vcerare.md)

PUDL's processed versions of these data sources are distributed primarily as Parquet
files. To get started using PUDL data, visit our [Data Access](data_access.md) page, or
continue reading to learn more about the PUDL data processing pipeline.

We also publish relatively pristine versions of our more difficult to parse inputs,
especially the old Visual FoxPro (DBF, pre-2021) and new XBRL data (2021+) from FERC
Forms 1, 2, 6, 60 and 714. See
[Raw FERC data and metadata](data_access.md#access-raw-ferc) for the formats and
downloads.

<a id="raw-data-archive"></a>

## Raw Data Archives

PUDL depends on "raw" data inputs from sources that are known to occasionally update
their data or alter the published format. These changes may be incompatible with the way
the data are read and interpreted by PUDL, so, to ensure the integrity of our data
processing, we periodically create archives of [the raw inputs on
Zenodo](https://zenodo.org/communities/catalyst-cooperative). Each of the data inputs
may have several different versions archived, and all are assigned a unique DOI and made
available through the REST API. Each release of the PUDL Python package is embedded with
a set of DOIs to indicate which version of the raw inputs it is meant to process. This
process helps ensure that our outputs are replicable.

To enable programmatic access to individual partitions of the data (by year, state,
etc.), we archive the raw inputs as [Frictionless Data
Packages](https://specs.frictionlessdata.io/data-package/). The data packages contain
both the raw data in their originally published format (CSVs, Excel spreadsheets, and
Visual FoxPro database (DBF) files) and metadata that describes how each dataset is
partitioned.

The PUDL software will download a copy of the appropriate raw inputs automatically as
needed and organize them in a local [datastore](dev/datastore.md).

!!! info "See also"

    The software that creates and archives the raw inputs can be found in our [PUDL
    Archiver](https://github.com/catalyst-cooperative/pudl-archiver) repository on
    GitHub.

<a id="etl-process"></a>

## The ETL Process

PUDL's ETL produces a data warehouse that can be used for analytics. The processing
happens within Dagster assets that are persisted to storage, typically pickle or Parquet
files. The fully processed data is also packaged into `pudl.duckdb` and `pudl.sqlite`
databases. The raw data moves through three layers of processing.

### Raw Layer

Assets in the Raw layer read the raw data from the original heterogeneous formats into a
collection of [`pandas.DataFrame`][] with uniform column names across all years so that
it can be easily processed in bulk. Data distributed as binary database files, such as
the DBF files from FERC Form 1, may be converted into a unified SQLite database before
individual dataframes are created. Raw data assets are not written to Parquet. They are
persisted to pickle files locally and are not distributed to users.

!!! info "See also"

    Module documentation within the [`pudl.extract`][] subpackage.

### Core Layer

The Core layer contains well-modeled assets that serve as building blocks for downstream
wide tables and analyses. Well-modeled means tables in the database have logical primary
keys, foreign keys, datatypes and generally follow
[Tidy Data standards](dev/data_guidelines.md#tidy-data). The assets are written to
Parquet files. Many are also packaged into the `pudl.duckdb` and `pudl.sqlite`
databases, with the largest (typically hourly) tables only distributed as Parquet files.

These outputs can be accessed via Python, R, and many other tools. See the
[PUDL Data Dictionary](data_dictionaries/pudl_db.md) page for a list of the normalized
database tables and their contents.

Data processing in the Core layer is generally broken down into two phases. Phase one
focuses on cleaning and organizing data within individual tables, while phase two
focuses on the integration and deduplication of data between tables. These tasks can be
tedious [data wrangling toil](https://sre.google/sre-book/eliminating-toil/) that impose
a huge amount of overhead on anyone trying to do analysis based on the publicly
available data. PUDL implements common data cleaning operations in the hopes that we can
all work on more interesting problems most of the time. These operations include:

- Standardization of units (e.g. dollars, not thousands of dollars)
- Standardization of N/A values
- Standardization of freeform names and IDs
- Use of controlled vocabularies for categorical values like fuel type
- Use of more readable codes and column names
- Imposition of well-defined, rich data types for each column
- Converting local timestamps to UTC
- Reshaping of data into well normalized tables which minimize data duplication
- Inferring Plant IDs which link records across many years of FERC Form 1 data
- Inferring linkages between FERC and EIA Plants and Utilities.
- Inferring more complete associations between EIA boilers and generators

!!! info "See also"

    The module and per-table transform functions in the [`pudl.transform`][] sub-package
    have more details on the specific transformations applied to each table.

Many of the original datasets contain large amounts of duplicated data. For instance,
the EIA reports the name of each power plant in every table that refers to otherwise
unique plant-related data. Similarly, many attributes, like plant latitude and
longitude, are reported separately every year. Often, these reported values are not
self-consistent. There may be several different spellings of a plant's name, or an
incorrectly reported latitude in one year.

Assets in the Core layer attempt to eliminate this kind of inconsistent and duplicate
information when normalizing the tables by choosing only the most consistently reported
value for inclusion in the final database. If a value which should be static is not
consistently reported, it may also be set to N/A. For details on how this works for EIA
entities (plants, utilities, boilers, and generators), see
[Entity Resolution](methodology/entity_resolution.md).

### Output Layer

Assets in the Core layer normalize the data to make storage more efficient and avoid
data integrity issues, but you may want to combine information from more than one of the
tables to make the data more readable and readily interpretable. For example, PUDL
stores the name that EIA uses to refer to a power plant in the
[`core_eia__entity_plants`][] table in association with the plant's unique numeric ID.
If you are working with data from the [`core_eia923__fuel_receipts_costs`][] table,
which records monthly per-plant fuel deliveries, you may want to have the name of the
plant alongside the fuel delivery information since it's more recognizable than the
plant ID.

Rather than requiring everyone to write their own SQL `SELECT` and `JOIN` statements or
do a bunch of [`pandas.merge`][] operations to bring together data, PUDL provides a
variety of output tables that contain all of the useful information in one place. In
some cases, like with EIA, the output tables are composed to closely resemble the raw
spreadsheet tables you're familiar with.

The Output layer also contains tables produced by analytical routines for calculating
derived values like the heat rate by generation unit, the capacity factor by generator,
or hourly electricity demand with missing and outlying values imputed.

!!! info "See also"

    - [The PUDL Examples
        repository](https://github.com/catalyst-cooperative/pudl-examples) provides
        examples of working with PUDL data using Python in Jupyter notebooks.
    - For larger tables, including those with hourly resolution, you may want to use
        tools designed for data that's larger than your computer's available memory.
        [Polars dataframes](https://docs.pola.rs/user-guide/getting-started/) and
        [DuckDB](https://duckdb.org/docs/) are great options.

<a id="test-and-validate"></a>

## Data Validation

We have a growing collection of data validation test cases that we run after every
nightly build to avoid publishing data with known issues. Most of these validations are
run using [dbt](https://www.getdbt.com/) and [DuckDB](https://duckdb.org/docs/) and are
defined in the per-table schema files under `dbt/models/` in the PUDL GitHub repository.
They check things like:

- Foreign key relationships between tables are valid.
- The expected number of records are found within each table.
- There are no entirely NULL columns.
- Totals reported in tables are consistent with the sum of their parts.
- The heat content of various fuel types is within expected bounds.
- Coal ash, moisture, mercury, sulfur, etc. content are within expected bounds
- Generator heat rates and capacity factors are realistic for the type of prime mover
    being reported.

See our [Data validation quickstart](dev/data_validation_quickstart.md) and
[Data validation reference](dev/data_validation_reference.md) pages for more
information.

## Organizations using PUDL

--8<-- "README.md:orgs"

## PUDL Sustainers

--8<-- "README.md:sustainers"

## Major Grant Funders

--8<-- "README.md:grants"
