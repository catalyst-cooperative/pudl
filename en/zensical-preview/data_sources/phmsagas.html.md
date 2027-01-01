# Pipelines and Hazardous Materials Safety Administration (PHMSA) Annual Natural Gas Report

|  |  |
| --- | --- |
| **Source URL** | [https://www.phmsa.dot.gov/data-and-statistics/pipeline/gas-distribution-gas-gathering-gas-transmission-hazardous-liquids](<https://www.phmsa.dot.gov/data-and-statistics/pipeline/gas-distribution-gas-gathering-gas-transmission-hazardous-liquids>) |
| **Source Description** | Annual reports submitted to PHMSA from gas distribution, gas gathering, gas transmission, liquefied natural gas, and underground gas storage system operators. Annual reports include information such as total pipeline mileage, facilities, commodities transported, miles by material, and installation dates. |
| **Download Size** | 234 MB |
| **Temporal Coverage** | 1970-2025 |
| **PUDL Code** | `phmsagas` |
| **Unprocessed Source Data Archive** | [10.5281/zenodo.7683351](<https://doi.org/10.5281/zenodo.7683351>) |
| **Issues** | [Open Pipelines and Hazardous Materials Safety Administration (PHMSA) Annual Natural Gas Report issues](<https://github.com/catalyst-cooperative/pudl/issues?utf8=✓&q=is%3Aissue+is%3Aopen+label%3Aphmsagas>) |

## PUDL Database Tables

We've segmented the processed data into the following normalized data tables. Clicking on the links will show you a description of the table as well as the names and descriptions of each of its fields.

All tables that list this data source as an input are included, so a table that combines several sources appears on the page for each of them.

Tables are grouped by processing stage. `core_` tables are cleaned and normalized data, and `out_` tables are denormalized outputs built from them. `_core_` tables are works in progress: they have defined schemas and dtypes and some cleaning and standardization, but haven't yet been normalized or had the entities they describe reconciled. Some, like the `forensics` tables, mainly support analysis of the raw data.

> [!NOTE]
>
> **Core tables (2)**
>
> | Data Dictionary | Browse Online |
> | --- | --- |
> | [`core_phmsagas__yearly_distribution_by_install_decade`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-phmsagas-yearly-distribution-by-install-decade>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_phmsagas__yearly_distribution_by_install_decade>) |
> | [`core_phmsagas__yearly_distribution_operators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-phmsagas-yearly-distribution-operators>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_phmsagas__yearly_distribution_operators>) |

> [!NOTE]
>
> **Pre-core tables (6)**
>
> | Data Dictionary | Browse Online |
> | --- | --- |
> | [`_core_phmsagas__yearly_distribution_by_material`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-phmsagas-yearly-distribution-by-material>) | [Preview](<https://data.catalyst.coop/preview/pudl/_core_phmsagas__yearly_distribution_by_material>) |
> | [`_core_phmsagas__yearly_distribution_by_material_and_size`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-phmsagas-yearly-distribution-by-material-and-size>) | [Preview](<https://data.catalyst.coop/preview/pudl/_core_phmsagas__yearly_distribution_by_material_and_size>) |
> | [`_core_phmsagas__yearly_distribution_excavation_damages`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-phmsagas-yearly-distribution-excavation-damages>) | [Preview](<https://data.catalyst.coop/preview/pudl/_core_phmsagas__yearly_distribution_excavation_damages>) |
> | [`_core_phmsagas__yearly_distribution_filings`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-phmsagas-yearly-distribution-filings>) | [Preview](<https://data.catalyst.coop/preview/pudl/_core_phmsagas__yearly_distribution_filings>) |
> | [`_core_phmsagas__yearly_distribution_leaks`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-phmsagas-yearly-distribution-leaks>) | [Preview](<https://data.catalyst.coop/preview/pudl/_core_phmsagas__yearly_distribution_leaks>) |
> | [`_core_phmsagas__yearly_distribution_misc`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-phmsagas-yearly-distribution-misc>) | [Preview](<https://data.catalyst.coop/preview/pudl/_core_phmsagas__yearly_distribution_misc>) |

## Background

The PHMSA Natural Gas Annual Report, published by the Pipeline and Hazardous Materials Safety Administration (part of the US Dept. of Transportation), collects data about natural gas gathering and transmission and distribution systems (including their age, length, diameter, materials, and carrying capacity). PHMSA also has information about natural gas storage facilities and liquefied natural gas shipping facilities.

There are six different forms used by PHMSA. To begin, PUDL will focus on integrating the transmission and distribution data, which is available from 1970 to the present. For more details, see the [official PHMSA data page](<https://www.phmsa.dot.gov/data-and-statistics/pipeline/gas-distribution-gas-gathering-gas-transmission-hazardous-liquids>).

### Download additional documentation

Documentation for the gas distribution form:

- [Gas Distribution Annual Form - Phmsa F7100.1-1 (2005) - Data Fields (PDF/TXT)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/phmsagas/Gas Distribution Annual Form - PHMSA F7100.1-1 %282005%29 - Data Fields.pdf>)
- [Gas Distribution Annual Form - Phmsa F7100.1-1 (2021) - Data Fields (PDF/TXT)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/phmsagas/Gas Distribution Annual Form - PHMSA F7100.1-1 %282021%29 - Data fields.pdf>)
- [Gas Distribution Annual Form - Rspa F7100.1-1 (1985) - Data Fields (PDF/TXT)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/phmsagas/Gas Distribution Annual Form - RSPA F7100.1-1 %281985%29 - Data fields.txt>)

Documentation for the gas transmission and gathering form:

- [Gas Transmission And Gathering Pipeline Annual Form - Phmsa F7100.2-1 (2005) - Data Fields (PDF/TXT)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/phmsagas/Gas Transmission and Gathering Pipeline Annual Form - PHMSA F7100.2-1 %282005%29 - Data Fields.pdf>)
- [Gas Transmission And Gathering Pipeline Annual Form - Phmsa F7100.2-1 (2005) - Data Fields Not On The Form (PDF/TXT)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/phmsagas/Gas Transmission and Gathering Pipeline Annual Form - PHMSA F7100.2-1 %282005%29 - Data fields not on the form.txt>)
- [Gas Transmission And Gathering Pipeline Annual Form - Phmsa F7100.2-1 (2014) - Data Fields (PDF/TXT)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/phmsagas/Gas Transmission and Gathering Pipeline Annual Form - PHMSA F7100.2-1 %282014%29 - Data Fields.pdf>)
- [Gas Transmission And Gathering Pipeline Annual Form - Phmsa F7100.2-1 (2022) - Data Fields (PDF/TXT)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/phmsagas/Gas Transmission and Gathering Pipeline Annual Form - PHMSA F7100.2-1 %282022%29 - Data Fields.pdf>)
- [Gas Transmission And Gathering Pipeline Annual Form - Rspa F7100.2-1 (1985) - Data Fields (PDF/TXT)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/phmsagas/Gas Transmission and Gathering Pipeline Annual Form - RSPA F7100.2-1 %281985%29 - Data fields.txt>)

### Data available through PUDL

PHMSA data goes back to 1970 and is formatted as Microsoft Excel spreadsheets. To begin, PUDL will focus on integrating tables from the distribution and transmission forms, from 1990-present. Data prior to 1989 and from other tables will be integrated as funding allows.

### Who submits this data?

The Code of Federal Regulations (49 CFR Parts 191, 195) requires operators of gas distribution, gas gathering, gas transmission, hazardous liquid, LNG, and UNGS to submit annual reports to PHMSA. For further details, see the PHMSA's [pipeline safety regulations](<https://www.ecfr.gov/current/title-49/subtitle-B/chapter-I/subchapter-D>).

### What does the original data look like?

PHMSA typically publishes both CSV and Excel spreadsheets for each form once a year. The content of the spreadsheets varies from year to year as the questions in the form are updated, with new questions and parts of the form added over time. For some sections of the form, respondents must respond to each question one time per commodity and/or state of operation, meaning that different form sections have different primary keys. Older data maybe be revised after publication through the filing of a supplementary report. To ensure reproducible analyses, we archive [versioned snapshots of the PHSMA data on Zenodo](<https://doi.org/10.5281/zenodo.7683351>). These archives are periodically refreshed with new data from the [PHMSA website](<https://www.phmsa.dot.gov/data-and-statistics/pipeline/gas-distribution-gas-gathering-gas-transmission-hazardous-liquids>).

To understand the details of how the form and data have evolved over time, we recommend reading the Form Instructions from different years, linked above.

## Notable Irregularities

At this moment, we are still in the early stages of cleaning and integrating PHMSA data into PUDL. This section will be updated as we learn more about the particularities of this dataset.

## PUDL Data Transformations

To see the transformations applied to the data in each table, you can read the docstrings for [`pudl.transform.phmsagas`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/phmsagas.html#pudl.transform.phmsagas>) created for each table's respective transform function.
