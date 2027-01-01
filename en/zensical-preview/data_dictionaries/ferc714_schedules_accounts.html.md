# FERC Form 714 Schedules and Accounts

This page lists the schedules of FERC Form 714, and where the data for each is found in the raw data. It is generated from the compiled `ferc714_schedules.json` files when the documentation is built. See [FERC charts of accounts and schedule indexes](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html#access-ferc-metadata>) to download them, and [FERC Form 714 -- Annual Electric Balancing Authority Area and Planning Area Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc714.html>) for more about the form.

Every schedule has its own link target, so it can be linked to directly. The anchors are `#ferc714-schedule-<page>`, with any dots or underscores in the number written as hyphens.

## Schedules

The form names its schedules by part and number. The form has 10 schedules.

### List of Schedules

The list of schedules for FERC Form 714, the Annual Electric Balancing Authority Area and Planning Area Report, as carried in the XBRL filing. Balancing authority area respondents complete the identification (Part I), balancing authority area schedules (Part II), and Part IV; planning area respondents complete Parts I, III, and IV. Carries no operating data.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`list_of_schedules_01_0_duration`](<https://data.catalyst.coop/preview/ferc714_xbrl/list_of_schedules_01_0_duration>)

### Part I - Schedule 1: Identification and Certification

Part I of Form 714: respondent identification (utility code, legal name, company and legal entity identifiers, mailing address), the respondent type (balancing authority area, planning area, or both, with the area names, and whether unit dispatch is not based on economic dispatch of thermal units), the report year or period, the contact person (name, title, e-mail, telephone), the certifying official and date, and whether the filing is original or revised, with an explanation for revisions. This is the source of respondent and planning area identity for the other Form 714 data in PUDL.

**Page:** 1

**PUDL tables:** [`core_ferc714__respondent_id`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-respondent-id>)

**PUDL tables combining other schedules:** [`out_ferc714__georeferenced_respondents`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-georeferenced-respondents>), [`out_ferc714__hourly_estimated_state_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-hourly-estimated-state-demand>), [`out_ferc714__respondents_with_fips`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-respondents-with-fips>), [`out_ferc714__summarized_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-summarized-demand>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`identification_and_certification_01_1_duration`](<https://data.catalyst.coop/preview/ferc714_xbrl/identification_and_certification_01_1_duration>)

### Part II - Schedule 1: Generating Plants Included in Reporting Balancing Authority Area

Part II, Schedule 1: every generating plant within the respondent's balancing authority area that the area's operators control, meter, or otherwise have data for, plus dynamically scheduled plants or units outside the area (identified as such). For each plant, reports the electric utility name, plant name, available capacity at the hour of the annual peak demand on net energy for load (MW), and the integrated net load on the plant at that hour (MW), with column totals. Only plants with generators in operating or standby status are reported, and the totals reconcile to Schedules 2 and 3.

**Page:** 2

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`generating_plants_included_in_reporting_balancing_authority_area_02_1_duration`](<https://data.catalyst.coop/preview/ferc714_xbrl/generating_plants_included_in_reporting_balancing_authority_area_02_1_duration>), [`generating_plants_included_in_reporting_balancing_authority_area_totals_02_1_duration`](<https://data.catalyst.coop/preview/ferc714_xbrl/generating_plants_included_in_reporting_balancing_authority_area_totals_02_1_duration>)

### Part II - Schedule 2: Balancing Authority Area Monthly Capabilities at Time of Monthly Peak Demand

Part II, Schedule 2: for each month, the net capability of the balancing authority area at the time of the monthly peak demand, based on net energy for load. Reports available capability from plants (MW), unavailable capability due to planned, unplanned, and other outages and deratings, the resulting net capability from plants reported on Schedule 1, and net unit or firm capability external to the area (available and not available), with the total capability. The value for the month of the annual peak must agree with Schedule 1.

**Page:** 3

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`balancing_authority_area_monthly_capabilities_at_time_of_monthly_peak_demand_02_2_duration`](<https://data.catalyst.coop/preview/ferc714_xbrl/balancing_authority_area_monthly_capabilities_at_time_of_monthly_peak_demand_02_2_duration>)

### Part II - Schedule 3: Balancing Authority Area Net Energy for Load and Peak Demand Sources by Month

Part II, Schedule 3: for each month and the year, the balancing authority area's net energy for load (the energy the area requires internally including losses) as net generation plus net actual interchange (MWh), with monthly minimum demand and the sources of load at the time of the monthly peak demand: output of generating plants, unit or firm purchases and sales, net non-firm and inadvertent interchange, and the resulting monthly peak demand (MW). Totals reconcile to Schedules 1 and 5.

**Page:** 4

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`balancing_authority_area_net_energy_for_load_and_peak_demand_sources_by_month_02_3_duration`](<https://data.catalyst.coop/preview/ferc714_xbrl/balancing_authority_area_net_energy_for_load_and_peak_demand_sources_by_month_02_3_duration>)

### Part II - Schedule 4: Adjacent Balancing Authority Area Interconnections

Part II, Schedule 4: each balancing authority area adjacent to the respondent's area with which there is actual or scheduled interchange, with the names of the interconnection lines or buses and the line or bus voltage (kV). Identifies the physical interconnections underlying the interchange totals on Schedule 5.

**Page:** 5

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`adjacent_balancing_authority_area_interconnections_02_4_duration`](<https://data.catalyst.coop/preview/ferc714_xbrl/adjacent_balancing_authority_area_interconnections_02_4_duration>)

### Part II - Schedule 5: Balancing Authority Area Scheduled and Actual Interchange

Part II, Schedule 5: annual interchange of energy with each adjacent balancing authority area, in MWh: scheduled interchange received and delivered, and actual interchange received and delivered, with totals. The difference between total actual received and delivered must equal net interchange in Schedule 3, with any difference explained in a footnote.

**Page:** 6

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`balancing_authority_area_scheduled_and_actual_interchange_02_5_duration`](<https://data.catalyst.coop/preview/ferc714_xbrl/balancing_authority_area_scheduled_and_actual_interchange_02_5_duration>), [`balancing_authority_area_scheduled_and_actual_interchange_totals_02_5_duration`](<https://data.catalyst.coop/preview/ferc714_xbrl/balancing_authority_area_scheduled_and_actual_interchange_totals_02_5_duration>)

### Part II - Schedule 6: Balancing Authority Area System Lambda Data and Description of Economic Dispatch

Part II, Schedule 6: for areas where demand following is mainly done by thermal units, the hourly system lambda (the single incremental cost of energy from the economic dispatch function of automatic generation control) for every hour of the year, with the time zone and the days daylight saving time was observed, plus a narrative description of the economic dispatch method. Unavailable hours are footnoted. Areas that do not dispatch thermal units economically indicate so on the identification page.

**Page:** 7a

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`balancing_authority_area_system_lambda_data_and_description_of_economic_dispatch_02_6_duration`](<https://data.catalyst.coop/preview/ferc714_xbrl/balancing_authority_area_system_lambda_data_and_description_of_economic_dispatch_02_6_duration>), [`balancing_authority_area_system_lambda_data_and_description_of_economic_dispatch_02_6_instant`](<https://data.catalyst.coop/preview/ferc714_xbrl/balancing_authority_area_system_lambda_data_and_description_of_economic_dispatch_02_6_instant>)

### Part III - Schedule 1: Electric Utilities That Compose the Planning Area

Part III, Schedule 1: each electric utility, including the respondent, that makes up the planning area, with its coincident summer and winter peak demand in megawatts. Defines the membership of the planning area whose hourly demand is reported on Schedule 2.

**Page:** 8

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`electric_utilities_that_compose_the_planning_area_03_1_duration`](<https://data.catalyst.coop/preview/ferc714_xbrl/electric_utilities_that_compose_the_planning_area_03_1_duration>)

### Part III - Schedule 2: Planning Area Hourly Demand and Forecast Summer and Winter Peak Demand and Annual Net Energy for Load

Part III, Schedule 2: the planning area's actual hourly demand in megawatts for every hour of the year (365 or 366 rows by 24 hourly columns, with the time zone and the days daylight saving time was observed, and zeros with footnotes for unavailable hours), and a ten-year forecast of summer and winter peak demand (MW) and annual net energy for load (MWh). The hourly data populate the PUDL planning area hourly demand tables and the forecast populates the yearly forecast table.

**Page:** 9a

**PUDL tables:** [`core_ferc714__hourly_planning_area_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-hourly-planning-area-demand>), [`core_ferc714__yearly_planning_area_demand_forecast`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-yearly-planning-area-demand-forecast>), [`out_ferc714__hourly_planning_area_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-hourly-planning-area-demand>)

**PUDL tables combining other schedules:** [`out_ferc714__georeferenced_respondents`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-georeferenced-respondents>), [`out_ferc714__hourly_estimated_state_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-hourly-estimated-state-demand>), [`out_ferc714__summarized_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-summarized-demand>)

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`planning_area_hourly_demand_and_forecast_summer_and_winter_peak_demand_and_annual_net_energy_for_load_03_2_duration`](<https://data.catalyst.coop/preview/ferc714_xbrl/planning_area_hourly_demand_and_forecast_summer_and_winter_peak_demand_and_annual_net_energy_for_load_03_2_duration>), [`planning_area_hourly_demand_and_forecast_summer_and_winter_peak_demand_and_annual_net_energy_for_load_03_2_instant`](<https://data.catalyst.coop/preview/ferc714_xbrl/planning_area_hourly_demand_and_forecast_summer_and_winter_peak_demand_and_annual_net_energy_for_load_03_2_instant>), [`planning_area_hourly_demand_and_forecast_summer_and_winter_peak_demand_and_annual_net_energy_for_load_table_03_2_duration`](<https://data.catalyst.coop/preview/ferc714_xbrl/planning_area_hourly_demand_and_forecast_summer_and_winter_peak_demand_and_annual_net_energy_for_load_table_03_2_duration>)
