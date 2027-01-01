# FERC CID - Company Identifier Listing

|  |  |
| --- | --- |
| **Source URL** | [https://data.ferc.gov/company-registration/ferc-company-identifier-listing/](<https://data.ferc.gov/company-registration/ferc-company-identifier-listing/>) |
| **Source Description** | FERC's regulations require regulated or jurisdictional entities and some non-regulated or non-jurisdictional entities to obtain Company Identifier (CID) numbers in order to make required filings with the Commission including tariff filings and various required forms. Each regulatory program requires a unique CID number. These CID numbers show up in various FERC filings, such as Forms 1, 2, 6, 60, 714, and EQR. |
| **Download Size** | 1 MB |
| **Temporal Coverage** |  |
| **PUDL Code** | `ferccid` |
| **Unprocessed Source Data Archive** | [10.5281/zenodo.18176680](<https://doi.org/10.5281/zenodo.18176680>) |
| **Issues** | [Open FERC CID - Company Identifier Listing issues](<https://github.com/catalyst-cooperative/pudl/issues?utf8=✓&q=is%3Aissue+is%3Aopen+label%3Aferccid>) |

## PUDL Database Tables

We've segmented the processed data into the following normalized data tables. Clicking on the links will show you a description of the table as well as the names and descriptions of each of its fields.

All tables that list this data source as an input are included, so a table that combines several sources appears on the page for each of them.

Tables are grouped by processing stage. `core_` tables are cleaned and normalized data, and `out_` tables are denormalized outputs built from them. `_core_` tables are works in progress: they have defined schemas and dtypes and some cleaning and standardization, but haven't yet been normalized or had the entities they describe reconciled. Some, like the `forensics` tables, mainly support analysis of the raw data.

> [!NOTE]
>
> **Core tables (1)**
>
> | Data Dictionary | Browse Online |
> | --- | --- |
> | [`core_ferc__entity_companies`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc-entity-companies>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_ferc__entity_companies>) |

## Background

FERC assigns a Company Identifier (CID) to each entity that files with the Commission. The same CID appears in many FERC filings, including Forms 1, 2, 6, 60 and 714 and the Electric Quarterly Reports ([FERC Form 920 – Electric Quarterly Report (EQR)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferceqr.html>)), so the CID listing is a common key for linking those datasets to the companies that filed them.
