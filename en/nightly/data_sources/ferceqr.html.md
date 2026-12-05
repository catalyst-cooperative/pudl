# FERC Form 920 – Electric Quarterly Report (EQR)

| Source URL                      | [https://www.ferc.gov/industries-data/electric/power-sales-and-markets/electric-quarterly-reports-eqr](https://www.ferc.gov/industries-data/electric/power-sales-and-markets/electric-quarterly-reports-eqr)                                                                                                                                                                                                                          |
|---------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Source Description              | The Electric Quarterly Report (EQR) is submitted by sellers participating in bilateral electricity market transactions. The reports summarize the contractual terms and conditions in agreements for all jurisdictional services, including cost-based sales, market-based rate sales, and transmission service, as well as transaction information for short-term and long-term market-based power sales and cost-based power sales. |
| Download Size                   | 124868 MB                                                                                                                                                                                                                                                                                                                                                                                                                             |
| Temporal Coverage               | 2013q3-2026q3                                                                                                                                                                                                                                                                                                                                                                                                                         |
| PUDL Code                       | `ferceqr`                                                                                                                                                                                                                                                                                                                                                                                                                             |
| Unprocessed Source Data Archive | [10.5281/zenodo.18251901](https://doi.org/10.5281/zenodo.18251901)                                                                                                                                                                                                                                                                                                                                                                    |
| Issues                          | [Open FERC Form 920 – Electric Quarterly Report (EQR) issues](https://github.com/catalyst-cooperative/pudl/issues?utf8=%E2%9C%93&q=is%3Aissue+is%3Aopen+label%3Aferceqr)                                                                                                                                                                                                                                                              |

## PUDL Database Tables

We’ve segmented the processed data into the following normalized data tables.
Clicking on the links will show you a description of the table as well as
the names and descriptions of each of its fields.

| Data Dictionary                                                                                                    | Browse Online                                                                                                                                           |
|--------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------|
| [core_ferceqr_\_contracts](../data_dictionaries/pudl_db.html.md#core-ferceqr-contracts)                     | [https://data.catalyst.coop/preview/pudl/core_ferceqr_\_contracts](https://data.catalyst.coop/preview/pudl/core_ferceqr__contracts)                     |
| [core_ferceqr_\_quarterly_identity](../data_dictionaries/pudl_db.html.md#core-ferceqr-quarterly-identity)   | [https://data.catalyst.coop/preview/pudl/core_ferceqr_\_quarterly_identity](https://data.catalyst.coop/preview/pudl/core_ferceqr__quarterly_identity)   |
| [core_ferceqr_\_quarterly_index_pub](../data_dictionaries/pudl_db.html.md#core-ferceqr-quarterly-index-pub) | [https://data.catalyst.coop/preview/pudl/core_ferceqr_\_quarterly_index_pub](https://data.catalyst.coop/preview/pudl/core_ferceqr__quarterly_index_pub) |
| [core_ferceqr_\_transactions](../data_dictionaries/pudl_db.html.md#core-ferceqr-transactions)               | [https://data.catalyst.coop/preview/pudl/core_ferceqr_\_transactions](https://data.catalyst.coop/preview/pudl/core_ferceqr__transactions)               |

## Background

FERC’s Electric Quarterly Reports (EQR) record US electricity wholesale market activity
in great detail - sellers report transactions and their contractual terms on timescales
ranging from 5-minutes in real-time spot markets, up to multi-year PPAs. It’s a very
large dataset, and the raw data is hard to access in its published form of quarterly
nested zip files.

Due to its size and inconvenient format, the EQR has typically been underutilized as a
data source. PUDL makes the EQR accessible and applies a minimal set of transformations
to enable use of EQR in analysis of renewable energy financing at scale. This provides a
view into otherwise opaque terms of the contracts and transactions that make up energy
markets. It is particularly valuable in regions like the intermountain west and
southeastern US with vertically integrated regulated monopoly utilities that lack
organized wholesale markets.

### Download additional documentation

> * [`Ferceqr Data Dictionary V30 2014-03-10`](_downloads/db13fc3953f677cac1995f2d3674014f/ferceqr_data_dictionary_v30_2014-03-10.pdf)
> * [`Ferceqr Data Dictionary V34 2017-01-12`](_downloads/c903304c9702fbd58a807b22e8b8748f/ferceqr_data_dictionary_v34_2017-01-12.pdf)
> * [`Ferceqr Data Dictionary V35 2020-11-23`](_downloads/9aeea8d4e53377dae719d40559c31490/ferceqr_data_dictionary_v35_2020-11-23.pdf)
> * [`Ferceqr Data Dictionary V40 2026-03-19`](_downloads/f73d163ada7105c0b855a5e9813d3824/ferceqr_data_dictionary_v40_2026-03-19.pdf)
> * [`Ferceqr Filing Requirements 2023-11-08`](_downloads/23d48956b7b5ab74ad7ebeb26eb5422c/ferceqr_filing_requirements_2023-11-08.pdf)

### Data available through PUDL

* The processed outputs cover the period from 2013Q3 through the present. Typically the
  most recent data available is from the prior quarter.
* Past filings may be revised, sometimes even years after their initial submission.
* Older raw FERC EQR data from 2002-2013Q2 has been
  [archived on Zenodo](https://zenodo.org/records/10086109) but is not currently
  being processed, as it is from a different reporting epoch, is far less detailed, and
  uses a different file format.
* We are currently updating the processed FERC EQR outputs once a quarter, based on fresh
  snapshots of the original data.
* Because the raw dataset is ~100 GB, we cannot archive it on Zenodo as we do with
  most of our other inputs, and cannot currently store multiple historical versions of
  the raw inputs. Instead, every new snapshot we take overwrites the previous one. These
  snapshots are saved directly to cloud storage.
* To handle the large scale of the data all of the FERC EQR tables are partitioned into
  files that each contain a single quarter of data. This is unlike any of the other data
  in PUDL.
* The [core_ferceqr_\_transactions](../data_dictionaries/pudl_db.html.md#core-ferceqr-transactions) table is by far the largest of the FERC EQR
  tables, with the compressed Parquet outputs taking up ~80 GB on disk. Take care when
  querying it or you can easily run out of memory. The other tables are small enough
  that they can be loaded into memory in their entirety.

### Who submits this data?

The FERC EQR is filed by electricity sellers. As outlined by the [EQR Filing Requirements
Guide](https://cms.ferc.gov/media/eqr-filing-requirements-guide-0), respondents are
broken down into the following categories:

* Public utilities: Public utilities as defined in section 201(e) of the Federal Power Act,
  16 U.S.C. 824 (e) must file the EQR. If the utility has a Commission-jurisdictional
  contract, tariff or rate schedule, it must file the EQR.
* Non-public utilities: Non-public utilities must file the EQR if they make wholesale sales
  above the de minimis market presence threshold. However, certain sales made by non-public
  utilities above this threshold are not required to be reported in the EQR.
* Qualifying facilities: Qualifying Facilities (QF) that are required to file rates under FPA
  section 205 must file EQRs, unless their sales are exempted from FPA sections 205 and 206.
* Exempt Wholesale Generators: The term ‘exempt wholesale generator’ means any person
  engaged directly, or indirectly through one or more affiliates as defined in this subchapter,
  and exclusively in the business of owning or operating, or both owning and operating,
  all or part of one or more eligible facilities and selling electric energy at wholesale.
* Electric Cooperatives: Electric cooperatives that sell 4,000,000 MWh or more of annual
  wholesale sales must file EQRs.

Notable exemptions are utilities located entirely in Alaska and Hawaii and utilities
making sales within ERCOT boundaries, as these markets are not subject to FERC’s
jurisdiction. See [18 CFR 35.10b Electric Quarterly Reports](https://www.ecfr.gov/current/title-18/chapter-I/subchapter-B/part-35/subpart-A/section-35.10b).

* The original data is published as a collection of nested zipfiles containing CSVs.
* Each outer zipfile contains one full quarter of reporting, across all tables and
  respondents.
* Each inner zipfile contains a single respondent’s filing for a given quarter, with one
  CSV file for each of the 4 tables.
* FERC provides an online [EQR Report Viewer](https://eqrreportviewer.ferc.gov/)
  which allows users to download a single filing, and also provides download links for
  the bulk data. This is where we obtain the raw inputs.
* The same data is also available as XML documents. We rely on the CSVs as they are much
  easier to parse and turn into tables for analytical use.
* FERC has been engaged in a process to revise how the EQR data is collected and
  distributed, as part of their wider shift to using XBRL. If or when that change
  happens, we will need to revisit our FERC EQR archiving and processing, and may need
  to secure additional funding for the project. See these links for background:
  * [XBRL-US presentation to FERC](https://www.ferc.gov/sites/default/files/2020-09/EQR_and_XBRL-CSV_Presentation.pdf) (2020-09-23).
  * [FERC Docket RM23-9-000](https://www.ferc.gov/media/e-2-rm23-9-000) (2023-10-19)
  * [XBRL-US letter to FERC](https://cache.xbrl.us/wp-content/uploads/2023/10/XBRL-US-RE-Docket-No.RM23-9-000.pdf) (2023-12-21)
  * [XBRL-US comments on FERC proposed rule revising FERC EQR](https://xbrl.us/news/xbrlus-comment-ferc-eqr/) (2023-12-22)

## Notable Irregularities

* A small percentage of the individual filing zip archives included in the quarterly
  FERC EQR bulk data are corrupted, and cannot be extracted. We assume this is due to
  errors in the filing process, and that these filings are likely revised and corrected
  later.
* There are a handful of cases in which reported categorical values do not match the
  allowed values defined in any version of the FERC EQR data dictionaries. See issue
  [#4853](https://github.com/catalyst-cooperative/pudl/issues/4853) for details.
* Roughly 0.6% of all EQR records contain CSV formatting or quoting errors that prevent
  the data from being extracted. These ~29 million rows are currently dropped. See
  [#4928](https://github.com/catalyst-cooperative/pudl/issues/4928).
* Roughly 0.02% of all EQR records suffer from character encoding errors, and cannot
  currently be extracted. These 922,000 rows are currently dropped. See [#4927](https://github.com/catalyst-cooperative/pudl/issues/4927).
* The [core_ferceqr_\_quarterly_identity](../data_dictionaries/pudl_db.html.md#core-ferceqr-quarterly-identity) table contains a few hundred records that
  are either perfect duplicates, or that differ only in the formatting of values like
  addresses or phone numbers. For now, this prevents the table from having a natural
  primary key. See [#4863](https://github.com/catalyst-cooperative/pudl/issues/4863).
* The FERC EQR data dictionaries published by FERC have evolved slightly since 2013,
  primarily in that the the allowable categorical values have changed over time. PUDL
  treats all values that have ever been allowed in any version of the EQR data
  dictionaries as acceptable.
* See individual table metadata for notes about primary key constraints.
* FERC’s assigned company IDs (CIDs) are intended to be permanent. However, the
  attributes (such as company name) associated with a given CID can change over time.

## PUDL Data Transformations

To see the transformations applied to the data in each table, you can read the
docstrings for [`pudl.transform.ferceqr`](../autoapi/pudl/transform/ferceqr/index.html.md#module-pudl.transform.ferceqr) created for each table’s
respective transform function.

Our initial version of the FERC EQR dataset applies minimal transformations required
to prepare it for programmatic usage. This includes:

* Extracting the zipped, per-filing CSV files and concatenating them into Parquet files,
  each of which contains all data for a given table and quarter.
* Adding the FERC Company ID associated with the filer to every record, to avoid
  ambiguities that result from relying on the name as an identifier.
* Adding a column indicating what year and quarter each record was filed for.
* Standardizing the case used in string fields that have a fixed set of expected values
  to eliminate meaningless variation.
* Converting string values into appropriate rich data types (boolean, datetime, etc.)
  and standardizing null values.
* Renaming a handful of columns to ensure they are uniform across all tables, and
  compatible with column naming conventions throughout the rest of PUDL. E.g. renaming
  `company_id` to `seller_company_id_ferc` to make it explicit which company in the
  transaction the ID refers to, and to differentiate it from the many other company IDs
  that appear elsewhere in PUDL.

## Unit Validation

Contracts report the `units` a product’s quantity is measured in and the
`rate_units` it is priced in, while transactions report only `rate_units`. Version
3.5 of the
[`FERC EQR Data Dictionary`](_downloads/9aeea8d4e53377dae719d40559c31490/ferceqr_data_dictionary_v35_2020-11-23.pdf)
lists the allowed values of each, but not which of them make sense for which product, so
a capacity charge filed in dollars per megawatt-hour uses an allowed value that makes no
sense. Each unit column is constrained to the allowed values in our table schemas, and
our data validation tests also check that each unit has a plausible *dimension* for its
product.

The rules are two small tables in the `dbt/seeds` directory of the PUDL repository:

* `ferceqr_unit_classes.csv` assigns each unit a class. For example, `$/MWH` is
  `energy`, `$/MW` is `power`, `$/KW-MO` is `power-period`, and `$/KVR` is
  `reactive`. The other classes are `apparent`, `voltage`, `cents` (with no
  quantity) and `flat` (a flat rate).
* `ferceqr_product_unit_classes.csv` lists the classes each product may use in each
  unit column, and the reason.

Broadly, the rules are:

| Products                                                                                                                   | Allowed `rate_units`                | Allowed `units`                     |
|----------------------------------------------------------------------------------------------------------------------------|-------------------------------------|-------------------------------------|
| Energy products, e.g. energy, energy imbalance, exchange, fuel charge and<br/>booked out power                             | energy, flat                        | energy, power, power-period, flat   |
| Ancillary, settlement and bundled products, e.g. reserves, regulation, uplift,<br/>requirements service and tolling energy | energy, power, power-period, flat   | energy, power, power-period, flat   |
| Capacity                                                                                                                   | power, power-period, apparent, flat | power, power-period, apparent, flat |
| Negotiated-rate transmission                                                                                               | power, power-period, flat           | power, power-period, flat           |
| Reactive supply and voltage control, other, and products which only appear in<br/>contracts                                | any                                 | any                                 |

The allowed (product, unit) pairs from these tables are checked by our `foreign_key`
data test. Filers don’t follow these rules perfectly, so the test tolerates a small
share of unexpected units, set separately for each product from what we observe in the
data. A test fails when that share grows substantially, or when a product with no
history of unexpected units gains one.

Keep in mind when using the data:

* These rules are our judgment, based on the product definitions and the reported data,
  and not FERC requirements.
* We don’t currently correct or remove rows with unexpected units.
* Only dimensions are currently checked, not magnitudes: a price in plausible units may
  still be wrong by a factor of a thousand.
* Rows with no unit aren’t checked. Many contracts leave `units` or `rate_units`
  empty.
