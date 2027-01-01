# Metadata editing guide

## Dataset-level metadata

In PUDL, a dataset is called a source. For each source we archive, we record information about the title, a description, who contributed to archiving the source, the segments into which the data files are partitioned, its license and keywords. This information is used downstream in several ways:

- Generating PUDL documentation for each source.
- Annotating long-term archives of the raw input data on Zenodo.
- Defining what data partitions can be processed using PUDL.

### Defining metadata for a new dataset

Metadata for each data source is stored in [`pudl.metadata.sources.SOURCES`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/sources.html#pudl.metadata.sources.SOURCES>). For each new source, add the following fields to the dictionary:

- **A short code**: Throughout the code, the source you choose will be referred to by a shorthand code - e.g., `eia860` or `nrelatb`. The standard format we use for naming sources is agency name + source name. E.g., Form 860 from EIA becomes `eia860`. When the source is not a single agency form with a distinct name (e.g., MSHA's mine sources), we aim to choose a name that is as indicative as possible - in this case, `mshamines`. If you're unsure which name to choose, ask early in the development process as this will get encoded in many locations. This short code will be the key to the entry containing the relevant metadata.
- `title`: The title of your source should clearly contain the agency publishing the data and a non-abbreviated title (e.g., EIA Form 860 -- Annual Electric Generator Report, not EIA 860).
- `path`: The link to the source's "homepage", where information about the source and the path to download it can be found.
- `description`: A short 1-3 sentence description of the source.
- `working_partitions`: A dictionary where the key is the name of the partition (e.g., month, year, form), and the values are the actual available partitions that we currently process in PUDL (e.g., 2002-2020). This should correspond to the partitions in the datapackage of the source's raw archive.
- `keywords`: Words that someone might use to search for this source. There are collections of common keywords by theme (e.g., electricity, finance) in the `pudl.metadata.sources.KEYWORDS` dictionary.
- `license_raw`: We only archive data with an open source license (e.g., US Government Works or a Creative Commons License), so make sure any data you're archiving is licensed for re-distribution. See the `pudl.metadata.sources.LICENSES` dictionary for licenses that should cover most use cases.
- `license_pudl`: What license we're releasing the data under. This should always be `LICENSES["cc-by-4.0"]`.
- `contributors`: Who archived and processed this source? Typically this is `CONTRIBUTORS["catalyst-cooperative"]`, but you can add additional contributors to the `pudl.metadata.sources.CONTRIBUTORS` dictionary.

Additional fields relating to the source data are tracked under a nested `source_file_dict` key:

- `respondents`: If the source is a form with required respondents, who fills out this form?
- `source_format`: What is the file format of the original data? (e.g., JSON, CSV)?

> [!NOTE]
>
> If you are adding **metadata** for a new source, you may also wish to add **documentation** for the new source, so that it appears in the [Data Sources](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/index.html#data-sources>) list on our documentation site. To keep track of all the tasks involved in adding new source documentation, see the [New Data Source Issue Template](<https://github.com/catalyst-cooperative/pudl/blob/main/.github/ISSUE_TEMPLATE/data_source_page.md>).

If your source will be integrated directly into PUDL, you'll need to follow three steps to allow the archiving repository to find the metadata:

- Add your dataset's metadata as an entry into [`pudl.metadata.sources.SOURCES`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/sources.html#pudl.metadata.sources.SOURCES>).
- Until the data is integrated into PUDL, add your metadata as an entry into the [`pudl.metadata.classes.PUDL_SOURCES_WITHOUT_TABLES`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.PUDL_SOURCES_WITHOUT_TABLES>) listing.
- Re-generate the `pudl_datapackage` asset and inspect it to confirm that the source is present with the expected metadata. The nightly `pudl_parquet_datapackage.json` is generated from PUDL's main branch, so a source added in code *will not be available to downstream consumers such as the pudl-archiver repository until any changes are merged and there is a successful nightly build.*

### Updating metadata for an existing dataset

Most updates to metadata at the source level occur when we update the `working_partitions` field to capture a new partition (e.g., year, month) of data. This process is described in the [Existing Data Updates](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/existing_data_updates.html>) documentation. Other fields are rarely updated.

## Table-level metadata

In PUDL, a table is called a resource. For each resource we publish, we record information about the content, the schema, the resource's data sources, and usage warnings. This information feeds several processes:

- Generating PUDL documentation for each resource (including descriptions, caveats about the input data and our processing methods, and tips for users about which table best suits their use case)
- Defining primary and foreign key relationships
- Defining the resource schema to be enforced by Pandera

### Defining metadata for a new table

Metadata for each resource is stored in separate files for each source, with a few additional files for association tables and imputed assets. If the table doesn't already have a source file, make a new file that mirrors the format of an existing source. Otherwise, find the file representing the primary source of the resource (e.g., [`pudl.metadata.resources.eia860`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/resources/eia860.html#pudl.metadata.resources.eia860>)) and add a new entry into the `RESOURCE_METADATA` dictionary.

Each resource entry should contain the following elements:

- `description`: A dictionary containing elements that will be compiled into a resource description. See [Description metadata](<#resource-description>) for more detail.
- `schema`: A dictionary defining the structure of this dataset. This should contain the following:

  - `fields`: A list of all field names in the order you want them to appear in the file on disk. These fields should each have their own metadata defined - see [Field metadata](<#field-description>)
  - `primary_key`: The fields that together define a unique primary key for the resource. These fields are required to be non-null, and will be tested for uniqueness on writing to disk.
  - `foreign_key_rules` (optional): Any fields for which a foreign key rule should be created for all other resources containing these fields. For every field(s) defined, an error will be raised if other resources contain values not included in this table. See [`pudl.metadata.helpers.build_foreign_keys`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/helpers.html#pudl.metadata.helpers.build_foreign_keys>).
- `field_namespace`: Used to override the field-level definitions for a given group. This is typically `eia` for EIA-860, 860M, 861 and 923 data, and the same as the source short-code for all other resources.
- `sources`: A list containing the short codes of all sources that feed into this table (e.g., for a harvested table combining EIA 860 and 923 data, this would be `["eia860", "eia923"]`.)
- `etl_group`: A legacy field indicating what ETL 'group' the resource belongs to. By default, this should be the same as the source shortcode.

### Updating metadata for an existing table

As we update data, we might typically modify resource-level metadata under one of the following circumstances:

- Schema changes: adding, removing, or renaming columns
- Description changes: adding a new usage warning, additional context, or details about a new transformation or change.
- Foreign key changes: adding a foreign key relationship, or excluding additional tables as needed.

### Description metadata

To make sense of hundreds of resources, structured resource-level metadata is critical. The following fields should be filled out for each new resource. You may wish to use [one of the preview methods](<#preview-methods>) to guide your edits.

All the `_text` fields below take Markdown formatting -- use whitespace accordingly. Put the names of other tables in backticks, and the documentation will link to them.

- `additional_summary_text`: A \~1 line brief description of the table's contents. Based on the table type, this should be a fragment that completes the corresponding phrase:

  - assn - Association table providing connections between \_
  - changelog - Changelog table tracking changes in \_
  - codes - Code table containing descriptions of categorical codes for \_
  - entity - Entity table containing static information about \_
  - scd - Slowly changing dimension (SCD) table describing attributes of \_
  - timeseries - Time series of \_
- `additional_source_text`: Use as needed. A few word refinement on the source data for this table, such as specifying what part of the form it refers to; usually as a parenthetical (e.g., "(Schedule 8A)").
- `usage_warnings`: Use as needed. A list of keys (for common warnings) or dicts (for unique warnings) stating necessary precautions for using this table. Reserve this field for severe and/or frequent problems an unfamiliar user may encounter, and list lighter or edge-case problems in `additional_details_text`.

  - A list of pre-defined usage warnings can be found in [`pudl.metadata.warnings.USAGE_WARNINGS`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/warnings.html#pudl.metadata.warnings.USAGE_WARNINGS>). The [PUDL Usage Warnings](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/usage_warnings.html>) page is generated from the same list, so to change a warning's text edit it there. Give a new warning a `title` to have it listed on that page, with any longer explanation in `details`.
  - Custom-defined usage warnings should be formatted as a dictionary with two keys: `type`: a short code for the warning, which will only be used for internal reference, and `description`: a 1-2 sentence summary of the warning. E.g., (`{"type": ">50states", "description": "State column contains entries from both Mexico and the US."}`)
- `additional_details_text`: All other information about the table's construction and intended use, including guidelines and recommendations for best results. May also include more-detailed explanations of listed usage warnings.

The following fields are uncommon, but may be used for tables that require additional clarification:

- `additional_layer_text`: Usually not set. Use this to record unusual details about this table's level of processing that doesn't fall into the normal definition of raw/core/core/out/out, etc. This will be appended to the stock text for this layer.
- `additional_primary_key_text`: Only set if this table has no natural primary key. In that case, this should be used to describe what each row contains and why a primary key doesn't make sense for this table.
- `availability_text`: An optional field to override the default availability of a source table. Only set for discontinued tables which do not have a temporal partition in the row counts file. In such cases, this field is optional for tables discontinued at the same time as their source, or which come from a monolithic source (having no source partitions). This field **must** be set for tables discontinued before their source, since otherwise they will be listed with the most recent source partition, and that will not match the availability of the table. For a table without temporal row counts partitions that lags its source but continues to integrate new data each (year, quarter, month, etc), consider [`availability_offset`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.availability_offset>) instead.

For a full reference on all available description fields, including fields that override automatic table classifications, see [`PudlDescriptionComponents`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents>).

For details on how structured description fields and fragments become a fully rendered description, see `ResourceDescriptionBuilder`

Because the description is not wholly legible in its structured state, we have developed a few tools to help editors see what they are doing.

### Bare-bones preview at the command line

For small edits, `resource_description -n <table_name>` is usually sufficient. It does not render the description jinja template, but it will fully resolve each section and print out the results.

Example:

```text
$ resource_description -n core_ferc714__hourly_planning_area_demand
Table found:

core_ferc714__hourly_planning_area_demand
     Summary [timeseries[hourly]]: Hourly time series of electricity demand by planning area.
Availability [True]: 2024
       Layer [core]: Data has been cleaned and organized into well-modeled tables that serve as building blocks for downstream wide tables and analyses.
      Source [ferc714]: FERC Form 714 -- Annual Electric Balancing Authority Area and Planning Area Report (Part III, Schedule 2a)
          PK [True]: respondent_id_ferc714, datetime_utc
    Warnings [2]:
 custom - The datetime_utc timestamps have been cleaned due to inconsistent datetime reporting. See below for additional details.
 ferc_is_hard - FERC data is notoriously difficult to extract cleanly, and often contains free-form strings, non-labeled total rows and lack of IDs. See `Notable Irregularities <https://docs.catalyst.coop/pudl/en/latest/data_sources/ferc1.html#notable-irregularities>`_ for details.
     Details [True]:
This table includes data from the pre-2021 CSV raw source as well as the
newer 2021 through present XBRL raw source.

This table includes three respondent ID columns: one from the CSV raw source,
one from the XBRL raw source and another that is PUDL-derived that links
those two source ID's together. This table has filled in source IDs for all
records so you can select the full timeseries for a given respondent from any
of these three IDs.

An important caveat to note is that there was some cleaning done to the
datetime_utc timestamps. The Form 714 includes sparse documentation for
respondents for how to interpret timestamps - the form asks respondents to
provide 24 instances of hourly demand for each day. The form is labeled with
hour 1-24. There is no indication if hour 1 begins at midnight.

The XBRL data contained several formats of timestamps. Most records
corresponding to hour 1 of the Form have a timestamp with hour 1 as T1. About
two thirds of the records in the hour 24 location of the form have a
timestamp with an hour reported as T24 while the remaining third report this
as T00 of the next day. T24 is not a valid format for the hour of a datetime,
so we convert these T24 hours into T00 of the next day. A smaller subset of
the respondents reports the 24th hour as the last second of the day - we also
convert these records to the T00 of the next day.
```

### Detailed preview using the wizard

For significant edits, or writing a new description from scratch, it is better to use the [PUDL Metadata Wizard](<https://github.com/catalyst-cooperative/pudl-metadata-wizard#>). The wizard is a small webserver that looks at your source code and displays the structured metadata for the table you're working on, the resolved description sections, and the fully-rendered table description as it appears in our data dictionaries.

What makes the wizard better for more extensive edits is that while the initial setup is annoying, refreshing the page is significantly faster than re-running the command line tool. If you're checking a single edit, use the command line, but if you need to iterate at all, use the wizard.

Instructions for using the wizard can be found [in the wizard repo README](<https://github.com/catalyst-cooperative/pudl-metadata-wizard/blob/main/README.md>).

## Field metadata

Metadata for each field is primarily stored in [`pudl.metadata.fields.FIELD_METADATA`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/fields.html#pudl.metadata.fields.FIELD_METADATA>). This lets us ensure that fields with the same name share the same general definition, no matter where you find them.

Field names should:

- Be written as snake case (e.g., `report_date`.)
- Include an intelligible units string as a suffix if applicable (e.g., `volume_mcf`)
- Follow our established [Naming Conventions](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/naming_conventions.html>).

To define metadata for a new field:

- First, search to make sure it doesn't already exist. Often there's an almost identical field from a different table. We don't want a proliferation of semantically identical but textually slightly different fields.
- To define a new field, add an entry to the dictionary with the following keys:

  - `type`: The data type - integer, string, number, or boolean.
  - `description`: No more than a few sentences describing what the field contains.
  - `unit`: The unit of the column (when applicable). Unit strings must be parseable by [`pudl.metadata.units.PUDL_UNIT_REGISTRY`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/units.html#pudl.metadata.units.PUDL_UNIT_REGISTRY>) — a `pint.UnitRegistry` that extends Pint's defaults with esoteric US energy-industry units (`MMBtu`, `Mcf`, `MMcf`, `MVAr`, etc.). See below for more on Pint.
  - `constraints`: Categorical columns should largely be encoded by coding tables, but you can use this field to constrain a field to a short list of items using the `enum` key, or a regex pattern using the `pattern` key.

There are times when a table or source needs a more specific field definition than the one already existing in fields.py. In those cases, we can override the field description for just one resource by adding the resource and the field definition into [`pudl.metadata.fields.FIELD_METADATA_BY_RESOURCE`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/fields.html#pudl.metadata.fields.FIELD_METADATA_BY_RESOURCE>).

## Machine-readable units with pint

The [Pint package](<https://pint.readthedocs.io/>) provides a syntax for parsing units and defining new units. We use it to ensure that the `unit` annotations on our fields are valid and parsable so that quantities with different units can be programmatically converted for comparison and analysis, and to help guard against inappropriate combinations, for example, summing values that are a mix of MWh (energy) and MW (power).

Some guidelines:

- When defining compound units in field metadata, use slash-with-spaces — e.g. `MMBtu / MWh`, `USD / MWh`, `gallon / minute`.
- Use Pint's built-in `count` unit for fields that enumerate discrete items (customers, employees, meters, generators, etc.).
- Do **not** conflate "percent" with fractional values. In most cases data reported as a percentage (value between 0 and 100) it should be converted to a fraction (value between 0 and 1) when it is processed in PUDL. If a column truly is a percentage, give it the unit `percent`

If you want to see the full repertoire of defined base unit strings Pint understands, you can do something like:

```python
from pudl.metadata.units import PUDL_UNIT_REGISTRY as pudl_units

[unit for unit in dir(pudl_units) if not str(unit).startswith("_")]
```

## FERC charts of accounts and schedule indexes

Each FERC form PUDL covers has a chart of accounts defined in 18 C.F.R. and a list of schedules in its blank form. We compile two JSON files per form from those sources, in `src/pudl/package_data/ferc{N}/`:

- `accounts.json` (Forms 1, 2, 6, 60): one record per account, compiled from the eCFR text of Part 101, 201, 352 or 367 by `compile_ferc_accounts`.
- `schedules.json` (Forms 1, 2, 6, 60, 714): one record per schedule, relating it to the raw XBRL and DBF tables, PUDL tables, and accounts that can be traced to a source, compiled by `compile_ferc_schedules`.

Each file is an object with the records under `accounts` or `schedules`, and a `metadata` object that says what they were compiled from: the CFR part and eCFR date, or the blank forms and the Zenodo DOIs of the raw data. It has no compile time, so that recompiling from the same sources changes nothing. `accounts.json` is only rewritten if an account has changed, so its date can be older than the last time we checked. `format_version` increases when a change to the structure would break code that reads the files.

[`pudl.metadata.ferc.models`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/ferc/models.html#pudl.metadata.ferc.models>) defines the structure of the files and describes every field. The compilers validate their output against those Pydantic models, and `schedule_text.json` when they read it. The release process generates a JSON Schema from the models for each kind of file, `ferc_accounts.schema.json` and `ferc_schedules.schema.json`, and publishes them with the data.

An account the CFR defines but doesn't list in a chart takes its place in the chart from a related account, and has `placement_inferred` set.

FERC's regulations prescribe the forms but don't define their schedules, so the blank forms are the authority on what each schedule is called. Each record has both:

- `schedule`: the form's own name for the schedule. Form 60 uses roman numerals (`II`) and Form 714 uses parts (`Part II - Schedule 1`). Forms 1, 2 and 6 have only page numbers, so `schedule` and `page` are the same (`204`).
- `page`: the page number printed on the form where the schedule starts.

A schedule that FERC has dropped has a `final_report_year`, which is null for the schedules on the current form. FERC reuses page numbers: Form 1's page 429 was Electric Distribution Meters and Line Transformers through 2001, and later became Transactions with Associated (Affiliated) Companies. A few respondents reported dropped schedules for a year longer.

`pudl_tables` holds the `core` and `out` tables with one schedule's data, and `derived_pudl_tables` the tables that combine it with other schedules.

Two further files hold the hand-maintained inputs and review state. `schedule_text.json` has the titles and descriptions the blank forms don't provide, the tables whose names don't say which schedule they belong to (`extra_dbf_tables`, `extra_xbrl_tables` and `extra_pudl_tables`), `derived_pudl_tables`, and the `extra_accounts`, `exclude_accounts` and `other_form_accounts` corrections. It is keyed by page, or for Form 714 by the number in the XBRL table names (`02_1`). A dropped schedule's key ends in `_retired`.

`unconfirmed_accounts.json` is written by the compiler and lists the account references that no chart confirms, so that a person can decide whether the form or the CFR is the odd one out.

The release process publishes `accounts.json` and `schedules.json` next to the raw FERC datapackages as `ferc{N}_accounts.json` and `ferc{N}_schedules.json`.

To recompile after a change in the eCFR text, a new blank form, or new tables, compile the charts first and then the schedules:

```bash
pixi run compile_ferc_accounts 1 2 6 60
pixi run compile_ferc_schedules 1 2 6 60 714
```

`compile_ferc_accounts` needs network access to `www.ecfr.gov`. `compile_ferc_schedules` reads the blank forms in `docs/data_sources/`, and the `datapackage.json` in each directory of raw FERC Parquet files, such as `$PUDL_OUTPUT/ferc6_dbf/`. PUDL only writes those descriptors when it extracts the raw data, and not when it reuses a nightly build. The output depends only on those sources and `schedule_text.json`, never on the previously compiled files, so edit `schedule_text.json` and not `schedules.json`. Review the diff before committing. The compiler stops if a raw table is on no schedule, unless it is a DBF table in `UNSCHEDULED_DBF_TABLES`.

The blank forms include the quarterly ones: Form 3-Q for Forms 1 and 2, and Form 6-Q for Form 6. Schedules that only the quarterly form has, such as Form 1's 208 and 324, are added to the index, and accounts are read from both forms.

The latest edition of each form says what schedules there are. A schedule's accounts are cumulative, because older data uses accounts that FERC has since dropped: the compiler adds the ones that older HTML editions cite, and `extra_accounts` has the few that only FERC's row labels in the DBF data show. The compiler warns if a schedule is on the form's list but its page has no text.

The metadata is updated about once a year. The workflow is defined by the `compile-ferc-metadata` skill in `skills/`, which is written for both maintainers and agents. Its `references` directory has a table of the sources, with when each was last checked, and a log of every update.

The titles and descriptions in `schedule_text.json` are written by people and LLMs, so they are only edited when something they describe has changed. After recompiling, `pixi run ferc_schedule_worklist` lists the schedules whose blank form text, raw tables or accounts are different from `main`. On a branch that is stacked on another, compare with that one instead, using `--base`. When the edits are done, `pixi run ferc_schedule_worklist --check` fails if any other description was edited. To read the CFR text of one account, now or on an earlier date, use the `fetch_ferc_account.py` script in the [pudl skill](<https://github.com/catalyst-cooperative/agent-skills>).

The offline checks are in `tests/unit/metadata/ferc_accounts_test.py` and `tests/unit/metadata/ferc_schedules_test.py`. They also trace every Form 1 and 714 table in PUDL through the asset graph to the schedules its data comes from, and fail if `pudl_tables` or `derived_pudl_tables` is out of date.

`tests/pipeline/metadata/ferc_schedules_test.py` checks the raw XBRL and DBF table names against the ETL outputs: all of the forms in the nightly builds, and only Forms 1 and 714 in the merge queue, whose fast ETL omits the others. A raw table that is on no schedule fails the test for Forms 1 and 714, and is a warning for the other forms.
