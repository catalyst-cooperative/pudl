# Raw FERC Data

FERC collects annual financial and operating reports from the entities it regulates. PUDL archives the raw filings for several of these forms, converts them to formats that are easy to work with, and publishes them with every nightly build, whether or not we have integrated the data into the main PUDL database. This page describes what the raw FERC data looks like and what to watch out for. The pages for the individual forms describe what is specific to each.

| Form | Reported by | DBF era | XBRL era | Integrated into PUDL |
| --- | --- | --- | --- | --- |
| [FERC Form 1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc1.html>) | Major electric utilities and licensees | 1994-2020 | 2021-present | A subset of the tables |
| [FERC Form 2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc2.html>) | Major interstate natural gas pipeline companies | 1996-2020 | 2021-present | No |
| [FERC Form 6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc6.html>) | Interstate oil pipeline carriers | 2000-2020 | 2021-present | No |
| [FERC Form 60](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc60.html>) | Centralized service companies in holding company systems | 2006-2020 | 2021-present | No |
| [FERC Form 714](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc714.html>) | Electric balancing authorities and planning areas | 2006-2020 (CSV) | 2021-present | Demand and respondent tables |

## Two reporting eras

FERC has used two formats for its electronic filings, and the data in each is structured differently.

### DBF reporting era (2020 and earlier)

Until 2020 respondents filed using FERC-supplied software, and FERC published the results as a collection of Visual FoxPro databases, one per reporting year, that share a similar structure. Visual FoxPro was discontinued in 2007 and its extended support ended in 2015, so the format is a significant barrier to access, so we convert it to other formats. The DBF files are no longer updated by FERC. When revisions to older filings are submitted, they appear in the raw XBRL data instead. DBF tables are named for the form and the schedule ("page") of the blank form they report, for example `f2_508_comp_stations` for page 508 of Form 2.

### XBRL reporting era (2021-present)

FERC moved Forms 1, 1-F, 2, 2-A, 3-Q, 6, 6-Q, 60 and 714 to XBRL in a single cutover: all submissions made after September 30, 2021 had to be made in FERC's XBRL-based eForms system (Docket RM19-12). New filings are published to an RSS feed as they are received. We periodically capture a snapshot of all the available filings and archive it on Zenodo, alongside the DBF databases, under the concept DOI listed on each form's page.

The structure of the XBRL filings is defined by an XBRL taxonomy, which FERC updates annually but which typically changes slowly. The taxonomies can be browsed in FERC's taxonomy viewer (see the links on each form's page), and [FERC's annual taxonomy update page](<https://www.ferc.gov/annual-taxonomy-update>) describes each release. We archive the taxonomies alongside the filings and use them to define the structure of the raw database we build from the XBRL. XBRL tables are named for the schedule they report, ending in the schedule number and `_duration` or `_instant` depending on whether the reported facts cover a period of time or a point in time, for example `compressor_stations_508_duration`. The XBRL databases have more tables than the DBF databases.

## Getting the data

Every nightly build publishes the raw data for each form as Apache Parquet files, and the XBRL data as a DuckDB database. SQLite databases are also published while they are being deprecated. Each comes with a [Frictionless Data Package](<https://datapackage.org/>) descriptor, and the XBRL data comes with the taxonomy metadata as JSON. See [Data Access](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html>) for the formats and download links. The unprocessed filings are archived on Zenodo under the concept DOIs on the form pages.

## Finding your way around

Most of the forms have hundreds of raw tables. We have compiled each form's chart of accounts, and an index relating every schedule of the form to the raw tables that hold it. They are published as JSON files with the other outputs (see [FERC charts of accounts and schedule indexes](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html#access-ferc-metadata>)), and listed in the schedule and account data dictionaries for [Form 1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html>), [Form 2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html>), [Form 6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html>), [Form 60](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc60_schedules_accounts.html>) and [Form 714](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc714_schedules_accounts.html>).

## Things to watch out for

- **Different identifiers in the two eras.** Respondents are identified by a `respondent_id` in the DBF data and by an `entity_id` in the XBRL data. PUDL has mapped them for Forms 1 and 714, but not yet for Forms 2, 6 and 60, where linking a respondent across eras requires matching names.
- **Revised and resubmitted filings.** The raw XBRL tables keep every version of every filing that FERC published, including revisions and resubmissions, so a naive aggregate can count the same facts more than once. Don't just keep the newest row for each period, since a later filing can leave out values that an earlier one reported. Instead take the most recent non-null value of each column, within each combination of the table's primary key columns other than `filing_name` and `publication_time`. This is how we deduplicate the data we integrate into PUDL. See [`pudl.transform.ferc.filter_for_freshest_data_xbrl`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/ferc.html#pudl.transform.ferc.filter_for_freshest_data_xbrl>).
- **The DBF and XBRL tables aren't the same shape.** The two eras divide the forms into different numbers of tables, with different names and columns. The schedule index maps both onto the form's schedules.
- **The raw data is not quality controlled.** Respondents make errors, tables can have duplicate or unstructured rows, and some tables mix totals with the items they sum. We haven't reviewed the data quality of the forms that aren't integrated into PUDL.
- **Schedule references don't always match the chart of accounts.** A schedule on the blank form can cite an account number that the regulations don't define. The schedule index leaves these references out.
- **Coverage and format of older years varies by form.** The form pages give the first year of each era and note any years we haven't processed.

If there's raw FERC data you need in bulk, you can [hire us](<https://catalyst.coop/hire-catalyst/>) to liberate it, or we're happy to accept open source contributions.
