# The Public Utility Data Liberation (PUDL) Project

|  |  |
| --- | --- |
| **Source URL** | [https://github.com/catalyst-cooperative/pudl](<https://github.com/catalyst-cooperative/pudl>) |
| **Source Description** | PUDL is a data processing pipeline created by Catalyst Cooperative that cleans, integrates, and standardizes some of the most widely used public energy datasets in the US. The data serve researchers, activists, journalists, and policy makers that might not have the technical expertise to access it in its raw form, the time to clean and prepare the data for bulk analysis, or the means to purchase it from existing commercial providers. |
| **Temporal Coverage** |  |
| **PUDL Code** | `pudl` |
| **PUDL Repository Archive** | [10.5281/zenodo.3404014](<https://doi.org/10.5281/zenodo.3404014>) (Zenodo archives of the PUDL GitHub repository, including the data we compile by hand, which is checked in under `src/pudl/package_data`) |
| **Issues** | [Open PUDL issues](<https://github.com/catalyst-cooperative/pudl/issues>) |

## PUDL Database Tables

We've segmented the processed data into the following normalized data tables. Clicking on the links will show you a description of the table as well as the names and descriptions of each of its fields.

All tables that list this data source as an input are included, so a table that combines several sources appears on the page for each of them.

Tables are grouped by processing stage. `core_` tables are cleaned and normalized data, and `out_` tables are denormalized outputs built from them. `_core_` tables are works in progress: they have defined schemas and dtypes and some cleaning and standardization, but haven't yet been normalized or had the entities they describe reconciled. Some, like the `forensics` tables, mainly support analysis of the raw data.

> [!NOTE]
>
> **Core tables (9)**
>
> | Data Dictionary | Browse Online |
> | --- | --- |
> | [`core_pudl__assn_ferc714_csv_pudl_respondents`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-pudl-assn-ferc714-csv-pudl-respondents>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_pudl__assn_ferc714_csv_pudl_respondents>) |
> | [`core_pudl__assn_ferc714_pudl_respondents`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-pudl-assn-ferc714-pudl-respondents>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_pudl__assn_ferc714_pudl_respondents>) |
> | [`core_pudl__assn_ferc714_xbrl_pudl_respondents`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-pudl-assn-ferc714-xbrl-pudl-respondents>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_pudl__assn_ferc714_xbrl_pudl_respondents>) |
> | [`core_pudl__assn_utilities_plants`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-pudl-assn-utilities-plants>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_pudl__assn_utilities_plants>) |
> | [`core_pudl__codes_datasources`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-pudl-codes-datasources>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_pudl__codes_datasources>) |
> | [`core_pudl__codes_imputation_reasons`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-pudl-codes-imputation-reasons>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_pudl__codes_imputation_reasons>) |
> | [`core_pudl__codes_subdivisions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-pudl-codes-subdivisions>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_pudl__codes_subdivisions>) |
> | [`core_pudl__entity_plants_pudl`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-pudl-entity-plants-pudl>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_pudl__entity_plants_pudl>) |
> | [`core_pudl__entity_utilities_pudl`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-pudl-entity-utilities-pudl>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_pudl__entity_utilities_pudl>) |

## Background

Most of PUDL's tables are processed versions of public data published by someone else. The tables on this page are different: they contain information that Catalyst assembled itself, usually by hand, in order to connect and standardize those sources.

## What we compile

****Identifiers****

PUDL assigns its own plant and utility IDs, since the same entity is often reported under different IDs, or none at all, in different datasets. Each year, when new FERC and EIA reporting is integrated, newly identified plants and utilities are assigned IDs and the associations between them are updated. The FERC-714 respondent ID tables work the same way.

****Code and label tables****

Controlled vocabularies that we define, such as the sub-national political subdivisions, the data sources PUDL integrates, and the reasons a value may be flagged as imputed.

Tables that connect other data sources are also listed on the pages for the sources they connect, for example [FERC Form 714 – Annual Electric Balancing Authority Area and Planning Area Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc714.html>) for its respondent ID tables.
