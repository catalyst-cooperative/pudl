# USDA RUS Form 12 -- Financial and Operating Report: Electric Power Supply

|  |  |
| --- | --- |
| **Source URL** | [https://www.rd.usda.gov/resources/forms/rus-forms](<https://www.rd.usda.gov/resources/forms/rus-forms>) |
| **Source Description** | The United States Department of Agriculture (USDA) Financial and Operating Report for Electric Power Supply (formerly known as Form 12) is an annual report submitted by rural electric utilities that receive funding from the USDA Rural Utilities Service (RUS) for power supply (generation). This data was obtained through multiple Freedom of Information Access (FOIA) requests. |
| **Respondents** | Rural electric utilities borrowing from USDA RUS. |
| **Source Format** | Comma Separated Value (.csv) |
| **Download Size** | 13 MB |
| **Temporal Coverage** | 2006-2021 |
| **PUDL Code** | `rus12` |
| **Unprocessed Source Data Archive** | [10.5281/zenodo.18315222](<https://doi.org/10.5281/zenodo.18315222>) |
| **Issues** | [Open USDA RUS Form 12 -- Financial and Operating Report: Electric Power Supply issues](<https://github.com/catalyst-cooperative/pudl/issues?utf8=✓&q=is%3Aissue+is%3Aopen+label%3Arus12>) |

## PUDL Database Tables

All tables that list this data source as an input are included, so a table that combines several sources appears on the page for each of them.

Tables are grouped by processing stage. `core_` tables are cleaned and normalized data, and `out_` tables are denormalized outputs built from them. `_core_` tables are works in progress: they have defined schemas and dtypes and some cleaning and standardization, but haven't yet been normalized or had the entities they describe reconciled. Some, like the `forensics` tables, mainly support analysis of the raw data.

> [!NOTE]
>
> **Core tables (26)**
>
> | Data Dictionary | Browse Online |
> | --- | --- |
> | [`core_rus12__entity_borrowers`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-entity-borrowers>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__entity_borrowers>) |
> | [`core_rus12__monthly_demand_and_energy_at_delivery_points`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-monthly-demand-and-energy-at-delivery-points>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__monthly_demand_and_energy_at_delivery_points>) |
> | [`core_rus12__monthly_demand_and_energy_at_power_sources`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-monthly-demand-and-energy-at-power-sources>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__monthly_demand_and_energy_at_power_sources>) |
> | [`core_rus12__yearly_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-balance-sheet-assets>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_balance_sheet_assets>) |
> | [`core_rus12__yearly_balance_sheet_liabilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-balance-sheet-liabilities>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_balance_sheet_liabilities>) |
> | [`core_rus12__yearly_depreciation_changes`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-depreciation-changes>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_depreciation_changes>) |
> | [`core_rus12__yearly_depreciation_misc`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-depreciation-misc>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_depreciation_misc>) |
> | [`core_rus12__yearly_external_financial_risk_ratio`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-external-financial-risk-ratio>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_external_financial_risk_ratio>) |
> | [`core_rus12__yearly_investments`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-investments>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_investments>) |
> | [`core_rus12__yearly_lines_stations_labor_materials_cost`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-lines-stations-labor-materials-cost>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_lines_stations_labor_materials_cost>) |
> | [`core_rus12__yearly_loans`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-loans>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_loans>) |
> | [`core_rus12__yearly_long_term_debt`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-long-term-debt>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_long_term_debt>) |
> | [`core_rus12__yearly_meeting_and_board`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-meeting-and-board>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_meeting_and_board>) |
> | [`core_rus12__yearly_non_utility_plant_changes`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-non-utility-plant-changes>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_non_utility_plant_changes>) |
> | [`core_rus12__yearly_plant_costs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-plant-costs>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_plant_costs>) |
> | [`core_rus12__yearly_plant_factors_and_maximum_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-plant-factors-and-maximum-demand>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_plant_factors_and_maximum_demand>) |
> | [`core_rus12__yearly_plant_labor`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-plant-labor>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_plant_labor>) |
> | [`core_rus12__yearly_plant_operations_by_borrower`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-plant-operations-by-borrower>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_plant_operations_by_borrower>) |
> | [`core_rus12__yearly_plant_operations_by_plant`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-plant-operations-by-plant>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_plant_operations_by_plant>) |
> | [`core_rus12__yearly_renewable_plants`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-renewable-plants>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_renewable_plants>) |
> | [`core_rus12__yearly_sources_and_distribution`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-sources-and-distribution>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_sources_and_distribution>) |
> | [`core_rus12__yearly_sources_and_distribution_by_plant_type`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-sources-and-distribution-by-plant-type>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_sources_and_distribution_by_plant_type>) |
> | [`core_rus12__yearly_statement_of_operations`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-statement-of-operations>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_statement_of_operations>) |
> | [`core_rus12__yearly_utility_plant_changes`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-utility-plant-changes>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus12__yearly_utility_plant_changes>) |
> | [`core_rus__codes_fuel_types`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus-codes-fuel-types>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus__codes_fuel_types>) |
> | [`core_rus__codes_investment_types`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus-codes-investment-types>) | [Preview](<https://data.catalyst.coop/preview/pudl/core_rus__codes_investment_types>) |

> [!NOTE]
>
> **Output tables (23)**
>
> | Data Dictionary | Browse Online |
> | --- | --- |
> | [`out_rus12__monthly_demand_and_energy_at_delivery_points`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-monthly-demand-and-energy-at-delivery-points>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__monthly_demand_and_energy_at_delivery_points>) |
> | [`out_rus12__monthly_demand_and_energy_at_power_sources`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-monthly-demand-and-energy-at-power-sources>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__monthly_demand_and_energy_at_power_sources>) |
> | [`out_rus12__yearly_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-balance-sheet-assets>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_balance_sheet_assets>) |
> | [`out_rus12__yearly_balance_sheet_liabilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-balance-sheet-liabilities>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_balance_sheet_liabilities>) |
> | [`out_rus12__yearly_depreciation_changes`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-depreciation-changes>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_depreciation_changes>) |
> | [`out_rus12__yearly_depreciation_misc`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-depreciation-misc>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_depreciation_misc>) |
> | [`out_rus12__yearly_external_financial_risk_ratio`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-external-financial-risk-ratio>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_external_financial_risk_ratio>) |
> | [`out_rus12__yearly_investments`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-investments>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_investments>) |
> | [`out_rus12__yearly_lines_stations_labor_materials_cost`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-lines-stations-labor-materials-cost>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_lines_stations_labor_materials_cost>) |
> | [`out_rus12__yearly_loans`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-loans>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_loans>) |
> | [`out_rus12__yearly_long_term_debt`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-long-term-debt>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_long_term_debt>) |
> | [`out_rus12__yearly_meeting_and_board`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-meeting-and-board>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_meeting_and_board>) |
> | [`out_rus12__yearly_non_utility_plant_changes`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-non-utility-plant-changes>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_non_utility_plant_changes>) |
> | [`out_rus12__yearly_plant_costs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-plant-costs>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_plant_costs>) |
> | [`out_rus12__yearly_plant_factors_and_maximum_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-plant-factors-and-maximum-demand>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_plant_factors_and_maximum_demand>) |
> | [`out_rus12__yearly_plant_labor`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-plant-labor>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_plant_labor>) |
> | [`out_rus12__yearly_plant_operations_by_borrower`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-plant-operations-by-borrower>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_plant_operations_by_borrower>) |
> | [`out_rus12__yearly_plant_operations_by_plant`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-plant-operations-by-plant>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_plant_operations_by_plant>) |
> | [`out_rus12__yearly_renewable_plants`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-renewable-plants>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_renewable_plants>) |
> | [`out_rus12__yearly_sources_and_distribution`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-sources-and-distribution>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_sources_and_distribution>) |
> | [`out_rus12__yearly_sources_and_distribution_by_plant_type`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-sources-and-distribution-by-plant-type>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_sources_and_distribution_by_plant_type>) |
> | [`out_rus12__yearly_statement_of_operations`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-statement-of-operations>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_statement_of_operations>) |
> | [`out_rus12__yearly_utility_plant_changes`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-utility-plant-changes>) | [Preview](<https://data.catalyst.coop/preview/pudl/out_rus12__yearly_utility_plant_changes>) |

> [!NOTE]
>
> **Pre-core tables (1)**
>
> | Data Dictionary | Browse Online |
> | --- | --- |
> | [`_core_rus12__forensics_entity_resolution_borrowers`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-rus12-forensics-entity-resolution-borrowers>) | [Preview](<https://data.catalyst.coop/preview/pudl/_core_rus12__forensics_entity_resolution_borrowers>) |

## Background

The United States Department of Agriculture (USDA) Rural Utilities Service (RUS) [Form 12](<https://www.rd.usda.gov/resources/forms/rus-forms>), now known as the **Financial and Operating Report - Power Supply**, collects detailed annual financial and operational data about rural electric distribution utilities. The form was created to provide financial oversight to loan officers lending money to rural cooperatives. RUS does not publish the responses to these forms it collects - this data was obtained by submitting annual FOIA requests. The resulting data provides financial and operational insight into utilities that are otherwise excluded from the FERC Form 1 filings due to their limited service territory, lack of wholesale power sales subject to federal jurisdiction, and classification as non-public utilities.

### Download additional documentation

- [Rus12 Blank 2010 (PDF)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/rus12/rus12_blank_2010.pdf>)
- [Rus12 Blank 2013 (PDF)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/rus12/rus12_blank_2013.pdf>)
- [Uep Bulletin 1717B-3 2006-05-17 (PDF)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/rus12/uep_bulletin_1717B-3_2006-05-17.pdf>)

### What data is available through PUDL?

We've integrated all RUS-12 tables with the exception of eight totals tables containing aggregated versions of values present in other tables. RUS data is only available through 2021 because this is the last year a FOIA request was submitted. Future updates of this data will require additional FOIA requests. If you are interesting in supporting this please contact [pudl@catalyst.coop](<mailto:pudl@catalyst.coop>).

### Who is required to fill out the form?

RUS-12 is completed by rural electric cooperatives that generate or purchase power for distribution and receive loans or financial support from the USDA Rural Utilities Service (RUS) program.

### What does the original data look like?

The raw data are accessed via FOIA request and are formatted as a collection of annualized CSVs. Each file in the collection corresponds to a different part of the original form.

## PUDL Data Transformations

To see the transformations applied to the data in each table, you can read the docstrings for [`pudl.transform.rus12`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/rus12.html#pudl.transform.rus12>) created for each table's respective transform function.
