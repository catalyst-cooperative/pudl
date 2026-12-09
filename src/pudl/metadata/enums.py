"""Enumerations of valid field values."""

from pudl.metadata.dfs import IMPUTATION_REASON_CODES, POLITICAL_SUBDIVISIONS

IMPUTATION_CODES: set[str] = set(IMPUTATION_REASON_CODES.code)
COUNTRY_CODES_ISO3166: set[str] = set(POLITICAL_SUBDIVISIONS.country_code)

SUBDIVISION_CODES_ISO3166: set[str] = set(POLITICAL_SUBDIVISIONS.subdivision_code)
EPACEMS_STATES: set[str] = set(
    POLITICAL_SUBDIVISIONS.loc[
        POLITICAL_SUBDIVISIONS.is_epacems_state, "subdivision_code"
    ]
)
DIVISION_CODES_US_CENSUS: set[str] = set(
    POLITICAL_SUBDIVISIONS.division_code_us_census.dropna()
)

APPROXIMATE_TIMEZONES: dict[str, str] = {
    str(code): str(timezone)
    for code, timezone in zip(
        POLITICAL_SUBDIVISIONS.subdivision_code,
        POLITICAL_SUBDIVISIONS.timezone_approx,
        strict=True,
    )
}
"""Mapping of political subdivision code to the most common timezone in that area.

This is imperfect for states that have split timezones. See:
https://en.wikipedia.org/wiki/List_of_time_offsets_by_U.S._state_and_territory

For states that are split, we chose the timezone with a larger population. List of
timezones in pytz.common_timezones Canada:
https://en.wikipedia.org/wiki/Time_in_Canada#IANA_time_zone_database
"""

EIA191_STORAGE_REGIONS: list[str] = [
    "alaska",
    "east region",
    "midwest region",
    "mountain region",
    "pacific region",
    "south central region",
]
"""EIA storage regions for underground natural gas storage fields (Form 191)."""

NERC_REGIONS: list[str] = [
    "BASN",  # ASSESSMENT AREA Basin (WECC)
    "CALN",  # ASSESSMENT AREA California (WECC)
    "CALS",  # ASSESSMENT AREA California (WECC)
    "DSW",  # ASSESSMENT AREA Desert Southwest (WECC)
    "ASCC",  # Alaska
    "ISONE",  # ISO New England (NPCC)
    "ERCOT",  # lumped under TRE in 2017 Form instructions
    "NORW",  # ASSESSMENT AREA Northwest (WECC)
    "NYISO",  # ISO (NPCC)
    "PJM",  # RTO
    "ROCK",  # ASSESSMENT AREA Rockies (WECC)
    "ECAR",  # OLD RE Now part of RFC and SERC
    "FRCC",  # included in 2017 Form instructions, recently joined with SERC
    "HICC",  # Hawaii
    "MAAC",  # OLD RE Now part of RFC
    "MAIN",  # OLD RE Now part of SERC, RFC, MRO
    "MAPP",  # OLD/NEW RE Became part of MRO, resurfaced in 2010
    "MRO",  # RE included in 2017 Form instructions
    "NPCC",  # RE included in 2017 Form instructions
    "RFC",  # RE included in 2017 Form instructions
    "SERC",  # RE included in 2017 Form instructions
    "SPP",  # RE included in 2017 Form instructions
    "TRE",  # RE included in 2017 Form instructions (included ERCOT)
    "WECC",  # RE included in 2017 Form instructions
    "WSCC",  # OLD RE pre-2002 version of WECC
    "MISO",  # ISO unclear whether technically a regional entity, but lots of entries
    "ECAR_MAAC",
    "MAPP_WECC",
    "RFC_SERC",
    "SPP_WECC",
    "MRO_WECC",
    "ERCOT_SPP",
    "SPP_TRE",
    "ERCOT_TRE",
    "MISO_TRE",
    "FRCC_SERC",
    "VI",  # Virgin Islands
    "GU",  # Guam
    "PR",  # Puerto Rico
    "AS",  # American Samoa
    "UNK",
]
"""North American Reliability Corporation (NERC) regions.

See https://www.eia.gov/electricity/data/eia411/#tabs_NERC-3.
"""

US_TIMEZONES: list[str] = [
    "America/Anchorage",
    "America/Chicago",
    "America/Denver",
    "America/Los_Angeles",
    "America/New_York",
    "America/Phoenix",
    "Pacific/Honolulu",
]

GENERATION_ENERGY_SOURCES_EIA930 = [
    "coal",
    "gas",
    "hydro",
    "nuclear",
    "oil",
    "other",
    "solar",
    "unknown",
    "wind",
    "battery_storage",
    "geothermal",
    "hydro_excluding_pumped_storage",
    "other_energy_storage",
    "pumped_storage",
    "solar_w_integrated_battery_storage",
    "solar_wo_integrated_battery_storage",
    "unknown_energy_storage",
    "wind_w_integrated_battery_storage",
    "wind_wo_integrated_battery_storage",
]
"""Energy sources used to categorize generation in the EIA 930 data."""

ELECTRICITY_MARKET_MODULE_REGIONS: list[str] = [
    "florida_reliability_coordinating_council",
    "midcontinent_central",
    "midcontinent_east",
    "midcontinent_south",
    "midcontinent_west",
    "northeast_power_coordinating_council_new_england",
    "northeast_power_coordinating_council_new_york_city_and_long_island",
    "northeast_power_coordinating_council_upstate_new_york",
    "pjm_commonwealth_edison",
    "pjm_dominion",
    "pjm_east",
    "pjm_west",
    "serc_reliability_corporation_central",
    "serc_reliability_corporation_east",
    "serc_reliability_corporation_southeastern",
    "southwest_power_pool_central",
    "southwest_power_pool_north",
    "southwest_power_pool_south",
    "texas_reliability_entity",
    "united_states",
    "western_electricity_coordinating_council_basin",
    "western_electricity_coordinating_council_california_north",
    "western_electricity_coordinating_council_california_south",
    "western_electricity_coordinating_council_northwest_power_pool_area",
    "western_electricity_coordinating_council_rockies",
    "western_electricity_coordinating_council_southwest",
]
"""Regions that the EIA uses in their Electricity Market Module analysis.

According to EIA:

The Electricity Market Module (EMM) in the National Energy Modeling System
(NEMS) is made up of four primary submodules: electricity load and demand,
electricity capacity planning, electricity fuel dispatching, and electricity
finance and pricing, as well as the ReStore submodule which interfaces with
both the renewable and electricity modules The EMM also includes nonutility
capacity and generation as well as electricity transmission and trade.

We use 25 electricity supply regions to represent U.S. power markets. The
regions follow North American Electric Reliability Corporation (NERC)
assessment region boundaries and independent system operator (ISO) and regional
transmission organization (RTO) region boundaries (as of early 2019).
Subregions are based on regional pricing zones.

https://www.eia.gov/outlooks/aeo/assumptions/pdf/EMM_Assumptions.pdf
"""


CUSTOMER_CLASSES: list[str] = [
    "commercial",
    "industrial",
    "direct_connection",
    "other",
    "residential",
    "total",
    "transportation",
    "commercial_other",  # commercial *OR* other - used in EIA AEO only.
]

CUSTOMER_CLASSES_EIA176: list[str] = [
    "commercial",
    "electric_power",
    "industrial",
    "other",
    "residential",
    "vehicle_fuel",
]

SUPPLY_TYPES_EIA176: list[str] = [
    "natural_gas_production",
    "synthetic_gas_production",
    "underground_storage_withdrawals",
    "lng_storage_withdrawals",
    "above_ground_storage_withdrawals",
    "receipts_from_state_or_us_border",
    "citygate_receipts_total",
    "citygate_receipts_sales_customers",
    "citygate_receipts_transportation_customers",
    "other_receipts",
    "supplemental_gaseous_fuels",
    "total",
]

TECH_CLASSES: list[str] = [
    "backup",  # WHERE Is this used? because removed from DG table b/c not a real component
    "chp_cogen",
    "combustion_turbine",
    "fuel_cell",
    "hydro",
    "internal_combustion",
    "other",
    "pv",
    "steam",
    "storage_pv",
    "storage_nonpv",
    "all_storage",  # need 'all' as prefix so as not to confuse with other storage category
    "total",
    "virtual_pv",
    "virtual_pv_under_1mw",  # Broken out in EIA 861 in 2023
    "virtual_pv_over_1mw",  # Broken out in EIA 861 in 2023
    "wind",
]

REVENUE_CLASSES_EIA861: list[str] = [
    "credits_or_adjustments",
    "delivery_customers",
    "other",
    "retail_sales",
    "sales_for_resale",
    "total",
    "transmission",
    "unbundled",
]

REVENUE_CLASSES_EIA176: list[str] = [
    "sales",
    "transport",
]

SUPPLEMENTAL_GASEOUS_FUEL_TYPES_EIA176: list[str] = [
    "air_injection",
    "biomass",
    "biomass_gas",
    "blast_furnace_gas",
    "coke_oven_gas",
    "gas_holders",
    "leaks_condensate",
    "line_pressure",
    "manufactured_gas",
    "natural_gas",
    "other",
    "propane_air",
    "refinery_gas",
    "truck",
    "unknown",
    "vented_flared",
]

OTHER_DISPOSITION_TYPES_EIA176: list[str] = [
    "line_pressure",
    "other",
    "vented_flared",
    "plant_fuel",
    "plant_thermal_reduction",
    "leaks_condensate",
    "del_items_from_2001_form",
    "truck",
    "lost_leaks_condensate",
    "franchise_gas",
    "rail_or_barge",
    "gas_holders",
    "propane_air",
    "natural_gas",
    "migration",
    "refinery_gas",
    "unknown",
]

RELIABILITY_STANDARDS: list[str] = ["ieee_standard", "other_standard"]

FUEL_CLASSES: list[str] = [
    "gas",
    "oil",
    "other",
    "renewable",
    "water",
    "wind",
    "wood",
]

RTO_CLASSES: list[str] = [
    "caiso",
    "ercot",
    "isone",
    "miso",
    "nyiso",
    "other",
    "pjm",
    "spp",
]

EPACEMS_MEASUREMENT_CODES: list[str] = [
    "Calculated",
    "LME",
    "Measured",
    "Measured and Substitute",
    # Probably "other" methods that comply with Appendix G of Part 75 of 40 CFR
    # Part 75, but not explicitly listed in the regulation.
    "Other",
    "Substitute",
    # "Undetermined",  # Replaced with NULL
    # "Unknown Code",  # Replaced with NULL
    # "Not Applicable",  # Replaced with NULL
]
"""Valid emissions measurement codes for the EPA CEMS hourly data."""

EPAMATS_MEASUREMENT_CODES: list[str] = [
    "Manually Calculated",
    "Measured",
    "Startup or Shutdown",
    "Unavailable",
]
"""Valid emissions measurement codes for the EPA MATS hourly data.

"Unavailable" is entered by the respondent and does not mean the same thing as a
missing/NA value.
"""

TECH_DESCRIPTIONS: set[str] = {
    "Conventional Hydroelectric",
    "Conventional Steam Coal",
    "Natural Gas Steam Turbine",
    "Natural Gas Fired Combustion Turbine",
    "Natural Gas Internal Combustion Engine",
    "Nuclear",
    "Natural Gas Fired Combined Cycle",
    "Petroleum Liquids",
    "Hydroelectric Pumped Storage",
    "Solar Photovoltaic",
    "Batteries",
    "Geothermal",
    "Municipal Solid Waste",
    "Wood/Wood Waste Biomass",
    "Onshore Wind Turbine",
    "Coal Integrated Gasification Combined Cycle",
    "Other Gases",
    "Landfill Gas",
    "All Other",
    "Other Waste Biomass",
    "Petroleum Coke",
    "Solar Thermal without Energy Storage",
    "Solar Thermal with Energy Storage",
    "Other Natural Gas",
    "Flywheels",
    "Offshore Wind Turbine",
    "Natural Gas with Compressed Air Storage",
    "Hydrokinetic",
}
"""Valid technology descriptions from the EIA plant parts list."""

PLANT_PARTS: set[str] = {
    "plant",
    "plant_unit",
    "plant_prime_mover",
    "plant_technology",
    "plant_prime_fuel",
    "plant_ferc_acct",
    "plant_operating_year",
    "plant_gen",
    "plant_match_ferc1",
}
"""The plant parts in the EIA plant parts list."""

TECH_DESCRIPTIONS_NRELATB: set[str] = {
    "AEO",
    "Biopower",
    "CSP",
    "Coal_FE",
    "Coal_Retrofits",
    "CommPV",
    "Commercial Battery Storage",
    "DistributedWind",
    "Geothermal",
    "Hydropower",
    "LandbasedWind",
    "NaturalGas_FE",
    "NaturalGas_Retrofits",
    "Nuclear",
    "OffShoreWind",
    "Pumped Storage Hydropower",
    "ResPV",
    "Residential Battery Storage",
    "Utility-Scale Battery Storage",
    "Utility-Scale PV-Plus-Battery",
    "UtilityPV",
}
"""NREL ATB technology descriptions."""


TECH_DESCRIPTIONS_EIAAEO: list[str] = [
    "coal",
    "combined_cycle",
    "combustion_turbine_diesel",
    "distributed_generation",
    "diurnal_storage",
    "fossil_steam",  # Added in 2025
    "fuel_cells",
    "hydrogen",  # Added in 2025
    "hydrogen_turbine",  # Added in 2025
    "natural_gas",
    "nuclear",
    "oil_and_natural_gas_steam",
    "petroleum",
    "pumped_storage",
    "pumped_storage_other",
    "renewable_sources",
]
"""Types of generation technology reported in EIA AEO."""

FUEL_TYPES_EIAAEO: list[str] = [
    "coal",
    "distillate_fuel_oil",
    "residual_fuel_oil",
    "petroleum",
    "natural_gas",
    "other_gaseous_fuels",
    "renewable_sources",
    "other",
]
"""Type of fuel used for generation reported in EIA AEO."""

MODEL_CASES_EIAAEO: list[str] = [
    "aeo2022",
    "aeo2023",  # Added in 2025
    "alternative_electricity",  # Added in 2025
    "alternative_transportation",  # Added in 2025
    "alternative_electricity_and_transportation",  # Added in 2026
    "counterfactual_baseline",  # Added in 2026
    "fast_builds_plus_high_lng_price",
    "high_economic_growth",
    "high_electricity_demand",  # Added in 2026
    "high_lng_price",
    "high_macro_and_high_zero_carbon_technology_cost",
    "high_macro_and_low_zero_carbon_technology_cost",
    "high_oil_and_gas_supply",
    "high_oil_price",
    "high_uptake_of_inflation_reduction_act",
    "high_zero_carbon_technology_cost",
    "low_economic_growth",
    "low_lng_price",
    "low_macro_and_high_zero_carbon_technology_cost",
    "low_macro_and_low_zero_carbon_technology_cost",
    "low_oil_and_gas_supply",
    "low_oil_price",
    "low_uptake_of_inflation_reduction_act",
    "low_zero_carbon_technology_cost",
    "no_inflation_reduction_act",
    "reference",
]
"""Modeling cases for EIA AEO 2023.

See https://www.eia.gov/outlooks/archive/aeo23/assumptions/case_descriptions.php .

EIA's browser (https://www.eia.gov/outlooks/aeo/data/browser/#/?id=2-AEO2023) and
data API also include the AEO2022 Reference case, which is not listed on the case
descriptions page.
"""

ENERGY_USE_TYPES_EIAAEO: list[str] = [
    "biofuels_heat_and_coproducts",
    "byproduct_hydrogen",
    "coal",
    "coal_subtotal",
    "coal_to_liquids_heat_and_power",
    "delivered_energy",
    "distillate_fuel_oil",
    "e85",
    "electricity",
    "electricity_imports",
    "electricity_related_losses",
    "ev_charging_commercial",
    "ev_charging_residential",
    "hydrocarbon_gas_liquids",
    "hydrogen",
    "hydrogen_related_losses",
    "jet_fuel",
    "kerosene",
    "lease_and_plant_fuel",
    "liquefaction",
    "liquid_fuels_subtotal",
    "liquefied_petroleum_gases",
    "metallurgical_coal",
    "motor_gasoline",
    "natural_gas",
    "natural_gas_subtotal",
    "natural_gas_to_liquids_heat_and_power",
    "net_coal_coke_imports",
    "non_biogenic_municipal_waste",
    "nuclear",
    "other_industrial_coal",
    "other_petroleum",
    "other_coal",
    "passenger_rail",
    "petrochemical_feedstocks",
    "pipeline_fuel_natural_gas",
    "pipeline_natural_gas",
    "propane",
    "purchased_electricity",
    "renewable_energy",
    "residual_fuel_oil",
    "steam_coal",
    "total",
    "total_energy",  # this could be the same as total?
]
"""Energy use types from Table 2 of EIA AEO 2023-2025.

These are from the series titles, not the display titles in the EIA's data browser tool,
which may show different text."""


ENERGY_SOURCE_TYPES_FERC1: list[str] = [
    "steam_generation",
    "net_energy_generation",
    "sources_of_energy",
    "nuclear_generation",
    "hydro_conventional_generation",
    "megawatt_hours_purchased",
    "energy_received_through_power_exchanges",
    "energy_delivered_through_power_exchanges",
    "net_energy_through_power_exchanges",
    "electric_power_wheeling_energy_received",
    "electric_power_wheeling_energy_delivered",
    "net_transmission_energy_for_others_electric_power_wheeling",
    "other_energy_generation",
    "hydro_pumped_storage_generation",
    "pumping_energy",
    "transmission_losses_by_others_electric_power_wheeling",
    "megawatt_hours_purchased_for_energy_storage",
    "megawatt_hours_purchased_other_than_storage",
]
"""Energy source types for FERC Form 1 data."""

ENERGY_DISPOSITION_TYPES_FERC1: list[str] = [
    "megawatt_hours_sold_non_requirements_sales",
    "disposition_of_energy",
    "megawatt_hours_sold_sales_to_ultimate_consumers",
    "megawatt_hours_sold_requirements_sales",
    "non_charged_energy",
    "internal_use_energy",
    "energy_losses",
    "energy_stored",
]
"""Energy disposition types for FERC Form 1 data."""

UTILITY_PLANT_ASSET_TYPES_FERC1: list[str] = [
    "abandonment_of_leases",
    "accumulated_provision_for_depreciation_amortization_and_depletion_of_plant_utility",
    "accumulated_provision_for_depreciation_amortization_and_depletion_of_plant_utility_reported",
    "amortization_and_depletion_of_producing_natural_gas_land_and_land_rights_utility_plant_in_service",
    "amortization_and_depletion_utility_plant_leased_to_others",
    "amortization_of_other_utility_plant_utility_plant_in_service",
    "amortization_of_plant_acquisition_adjustment",
    "amortization_of_underground_storage_land_and_land_rights_utility_plant_in_service",
    "amortization_utility_plant_held_for_future_use",
    "construction_work_in_progress",
    "depreciation_amortization_and_depletion_utility_plant_in_service",
    "depreciation_amortization_and_depletion_utility_plant_leased_to_others",
    "depreciation_and_amortization_utility_plant_held_for_future_use",
    "depreciation_utility_plant_held_for_future_use",
    "depreciation_utility_plant_in_service",
    "depreciation_utility_plant_leased_to_others",
    "utility_plant_acquisition_adjustment",
    "utility_plant_and_construction_work_in_progress",
    "utility_plant_held_for_future_use",
    "utility_plant_in_service_classified",
    "utility_plant_in_service_classified_and_property_under_capital_leases",
    "utility_plant_in_service_classified_and_unclassified",
    "utility_plant_in_service_completed_construction_not_classified",
    "utility_plant_in_service_experimental_plant_unclassified",
    "utility_plant_in_service_plant_purchased_or_sold",
    "utility_plant_in_service_property_under_capital_leases",
    "utility_plant_leased_to_others",
    "utility_plant_net",
]
"""Utility plant asset types for FERC Form 1 data."""

LIABILITY_TYPES_FERC1: list[str] = [
    "accounts_payable",
    "accounts_payable_to_associated_companies",
    "accumulated_deferred_income_taxes",
    "accumulated_deferred_income_taxes_accelerated_amortization_property",
    "accumulated_deferred_income_taxes_other",
    "accumulated_deferred_income_taxes_other_property",
    "accumulated_deferred_investment_tax_credits",
    "accumulated_miscellaneous_operating_provisions",
    "accumulated_other_comprehensive_income",
    "accumulated_provision_for_injuries_and_damages",
    "accumulated_provision_for_pensions_and_benefits",
    "accumulated_provision_for_property_insurance",
    "accumulated_provision_for_rate_refunds",
    "advances_from_associated_companies",
    "asset_retirement_obligations",
    "bonds",
    "capital_stock_expense",
    "capital_stock_subscribed",
    "common_stock_issued",
    "current_and_accrued_liabilities",
    "customer_advances_for_construction",
    "customer_deposits",
    "deferred_credits",
    "deferred_gains_from_disposition_of_utility_plant",
    "derivative_instrument_liabilities_hedges",
    "derivatives_instrument_liabilities",
    "discount_on_capital_stock",
    "dividends_declared",
    "installments_received_on_capital_stock",
    "interest_accrued",
    "less_long_term_portion_of_derivative_instrument_liabilities",
    "less_long_term_portion_of_derivative_instrument_liabilities_hedges",
    "liabilities_and_other_credits",
    "long_term_debt",
    "long_term_portion_of_derivative_instrument_liabilities",
    "long_term_portion_of_derivative_instrument_liabilities_hedges",
    "matured_interest",
    "matured_long_term_debt",
    "miscellaneous_current_and_accrued_liabilities",
    "noncorporate_proprietorship",
    "notes_payable",
    "notes_payable_to_associated_companies",
    "obligations_under_capital_lease_noncurrent",
    "obligations_under_capital_leases_current",
    "other_deferred_credits",
    "other_long_term_debt",
    "other_noncurrent_liabilities",
    "other_paid_in_capital",
    "other_regulatory_liabilities",
    "preferred_stock_issued",
    "premium_on_capital_stock",
    "proprietary_capital",
    "reacquired_bonds",
    "reacquired_capital_stock",
    "retained_earnings",
    "stock_liability_for_conversion",
    "tax_collections_payable",
    "taxes_accrued",
    "unamortized_discount_on_long_term_debt_debit",
    "unamortized_gain_on_reacquired_debt",
    "unamortized_premium_on_long_term_debt",
    "unappropriated_undistributed_subsidiary_earnings",
]
"""Liability types for FERC Form 1 data."""

ASSET_TYPES_FERC1: list[str] = [
    "accounts_receivable_from_associated_companies",
    "accrued_utility_revenues",
    "accumulated_deferred_income_taxes",
    "accumulated_provision_for_amortization_of_nuclear_fuel_assemblies",
    "accumulated_provision_for_depreciation_and_amortization_of_nonutility_property",
    "accumulated_provision_for_uncollectible_accounts_credit",
    "advances_for_gas",
    "allowance_inventory_and_withheld",
    "amortization_fund_federal",
    "cash",
    "cash_and_working_funds",
    "clearing_accounts",
    "current_and_accrued_assets",
    "customer_accounts_receivable",
    "deferred_debits",
    "deferred_losses_from_disposition_of_utility_plant",
    "depreciation_fund",
    "derivative_instrument_assets",
    "derivative_instrument_assets_hedges",
    "derivative_instrument_assets_hedges_long_term",
    "derivative_instrument_assets_long_term",
    "extraordinary_property_losses",
    "fuel_stock",
    "fuel_stock_expenses_undistributed",
    "gas_stored_current",
    "gas_stored_underground_noncurrent",
    "interest_and_dividends_receivable",
    "investment_in_associated_companies",
    "investment_in_subsidiary_companies",
    "less_derivative_instrument_assets_hedges_long_term",
    "less_derivative_instrument_assets_long_term",
    "less_noncurrent_portion_of_allowances",
    "liquefied_natural_gas_stored_and_held_for_processing",
    "merchandise",
    "miscellaneous_current_and_accrued_assets",
    "miscellaneous_deferred_debits",
    "noncurrent_portion_of_allowances",
    "nonutility_property",
    "notes_receivable",
    "notes_receivable_from_associated_companies",
    "nuclear_fuel",
    "nuclear_fuel_assemblies_in_reactor_major_only",
    "nuclear_fuel_in_process_of_refinement_conversion_enrichment_and_fabrication",
    "nuclear_fuel_materials_and_assemblies_stock_account_major_only",
    "nuclear_fuel_net",
    "nuclear_fuel_under_capital_leases",
    "nuclear_materials_held_for_sale",
    "other_accounts_receivable",
    "other_electric_plant_adjustments",
    "other_investments",
    "other_materials_and_supplies",
    "other_preliminary_survey_and_investigation_charges",
    "other_property_and_investments",
    "other_regulatory_assets",
    "other_special_funds",
    "plant_materials_and_operating_supplies",
    "preliminary_natural_gas_and_other_survey_and_investigation_charges",
    "preliminary_natural_gas_survey_and_investigation_charges",
    "preliminary_survey_and_investigation_charges",
    "prepayments",
    "rents_receivable",
    "research_development_and_demonstration_expenditures",
    "residuals",
    "sinking_funds",
    "special_deposits",
    "special_funds",
    "special_funds_all",
    "spent_nuclear_fuel_major_only",
    "stores_expense_undistributed",
    "temporary_cash_investments",
    "temporary_facilities",
    "unamortized_debt_expense",
    "unamortized_loss_on_reacquired_debt",
    "unrecovered_plant_and_regulatory_study_costs",
    "unrecovered_purchased_gas_costs",
    "utility_plant_and_nuclear_fuel_net",
    "utility_plant_net",
    "working_funds",
]
"""Asset types for FERC Form 1 data."""

INCOME_TYPES_FERC1: list[str] = [
    "accretion_expense",
    "allowance_for_borrowed_funds_used_during_construction_credit",
    "allowance_for_other_funds_used_during_construction",
    "amortization_and_depletion_of_utility_plant",
    "amortization_of_conversion_expenses",
    "amortization_of_debt_discount_and_expense",
    "amortization_of_electric_plant_acquisition_adjustments",
    "amortization_of_gain_on_reacquired_debt_credit",
    "amortization_of_loss_on_reacquired_debt",
    "amortization_of_premium_on_debt_credit",
    "amortization_of_property_losses_unrecovered_plant_and_regulatory_study_costs",
    "costs_and_expenses_of_merchandising_jobbing_and_contract_work",
    "depreciation_expense",
    "depreciation_expense_for_asset_retirement_costs",
    "donations",
    "equity_in_earnings_of_subsidiary_companies",
    "expenditures_for_certain_civic_political_and_related_activities",
    "expenses_of_nonutility_operations",
    "extraordinary_deductions",
    "extraordinary_income",
    "extraordinary_items_after_taxes",
    "gain_on_disposition_of_property",
    "gains_from_disposition_of_allowances",
    "gains_from_disposition_of_plant",
    "income_before_extraordinary_items",
    "income_taxes_extraordinary_items",
    "income_taxes_federal",
    "income_taxes_operating_income",
    "income_taxes_other",
    "income_taxes_utility_operating_income_other",
    "interest_and_dividend_income",
    "interest_on_debt_to_associated_companies",
    "interest_on_long_term_debt",
    "investment_tax_credit_adjustments",
    "investment_tax_credit_adjustments_nonutility_operations",
    "investment_tax_credits",
    "life_insurance",
    "loss_on_disposition_of_property",
    "losses_from_disposition_of_allowances",
    "losses_from_disposition_of_service_company_plant",
    "maintenance_expense",
    "miscellaneous_amortization",
    "miscellaneous_deductions",
    "miscellaneous_nonoperating_income",
    "net_extraordinary_items",
    "net_income_loss",
    "net_interest_charges",
    "net_other_income_and_deductions",
    "net_utility_operating_income",
    "nonoperating_rental_income",
    "operating_revenues",
    "operation_expense",
    "other_deductions",
    "other_income",
    "other_income_deductions",
    "other_interest_expense",
    "penalties",
    "provision_for_deferred_income_taxes_credit_operating_income",
    "provision_for_deferred_income_taxes_credit_other_income_and_deductions",
    "provision_for_deferred_income_taxes_other_income_and_deductions",
    "provisions_for_deferred_income_taxes_utility_operating_income",
    "regulatory_credits",
    "regulatory_debits",
    "revenues_from_merchandising_jobbing_and_contract_work",
    "revenues_from_nonutility_operations",
    "taxes_on_other_income_and_deductions",
    "taxes_other_than_income_taxes_other_income_and_deductions",
    "taxes_other_than_income_taxes_utility_operating_income",
    "utility_operating_expenses",
]
"""Income types for FERC Form 1 data."""

FUNCTIONAL_STATUS_CODES_CENSUS: list[str] = [
    "A",
    "B",
    "C",
    "E",
    "F",
    "G",
    "I",
    "L",
    "M",
    "N",
    "S",
    "T",
]
"""Functional status codes for Census geographic entities.

https://www.census.gov/library/reference/code-lists/functional-status-codes.html
"""


COMMODITY_TYPES_PHMSAGAS = [
    "all",
    "natural_gas",
    "propane_gas",
    "landfill_gas",
    "synthetic_gas",
    "hydrogen_gas",
    "nitrogen_gas",
    "other",
]

INSTALL_DECADES_PHMSAGAS = [
    "pre_1940",
    "1940s",
    "1950s",
    "1960s",
    "1970s",
    "1980s",
    "1990s",
    "2000s",
    "2010s",
    "2020s",
    "unknown_decade",
]

MATERIAL_TYPES_PHMSAGAS = [
    "unprotected_steel_bare",
    "unprotected_steel_coated",
    "cathodically_protected_steel_bare",
    "cathodically_protected_steel_coated",
    # we have to put steel below *steel* bc the pattern will grab the
    # bare one first from the longer options if its listed first
    "steel",
    "pvc",
    "pe",
    "abs",
    "other_plastic",
    "plastic",
    "cast_or_wrought_iron",
    "wrought_iron",
    "ductile_iron",
    "copper",
    "other_alt",
    "other_material",
    "other",
    "reconditioned_cast_iron",
    "cast_iron",
    "all_materials",
    "total",
    "composite",
]

MAIN_PIPE_SIZES_PHMSAGAS = [
    "0.5_in_or_less",
    "0.5_to_1_in",
    "1_in_or_less",
    "1_to_2_in",
    "2_in_or_less",
    "2_to_4_in",
    "4_to_6_in",
    "4_to_8_in",
    "8_in",
    "8_to_12_in",
    "10_in",
    "12_in",
    "over_12_in",
    "total",
    "unknown",
]
LEAK_SOURCE_PHMSAGAS = [
    "construction_defect",
    "corrosion_failure",
    "equipment_failure",
    "excavation_damage",
    "incorrect_operation",
    "material_defect",
    "natural_force_damage",
    "other",
    "other_outside_force",
    "outside_force",
    "pipe_weld_joint_failure",
    "third_party",
    "total",
]
DAMAGE_TYPES_PHMSAGAS = ["notification", "locating", "excavation", "other", "total"]
DAMAGE_SUB_TYPES_PHMSAGAS = [
    "deteriorated_facility",
    "dug_after_expiry",
    "failed_clearance",
    "failed_to_protect_facilities",
    "improper_backfilling",
    "inaccurate_mark_abandoned_facility",
    "inaccurate_mark_incorrect_records",
    "inaccurate_mark_locator_error",
    "inaccurate_mark_tracer_wire",
    "incorrect_information",
    "issues_total",
    "marks_faded",
    "no_one_call_made",
    "not_marked_abandoned_facility",
    "not_marked_incomplete_marks",
    "not_marked_incorrect_records",
    "not_marked_locator_error",
    "not_marked_no_response",
    "not_marked_tracer_wire",
    "not_marked_unlocatable_facility",
    "one_call_center_error",
    "other_issues",
    "outside_ticket_area",
    "previous_damage",
    "prior_to_test_hole_verification",
    "prior_to_valid_start_time",
    "root_cause_not_listed",
    "total",
]

ASSET_TYPES_RUS7: set[str] = {
    "utility_plant_in_service",
    "construction_work_in_progress",
    "total_utility_plant",
    "net_utility_plant",
    "depreciation_and_amortization",
    "non_utility_property",
    "investments_subsidiary_companies",
    "investments_associated_orgs_patronage_capital",
    "investments_associated_orgs_other_general_funds",
    "investments_associated_orgs_other_non_general_funds",
    "investments_economic_development",
    "investments_other",
    "special_funds",
    "total_other_property_and_investments",
    "cash_general_funds",
    "cash_construction_funds_trustee",
    "special_deposits",
    "investments_temporary",
    "notes_receivable",
    "accounts_receivable_sales_of_energy",
    "accounts_receivable_other",
    "renewable_energy_credits",
    "materials_and_supplies",
    "prepayments",
    "other_current_and_accrued",
    "total_current_and_accrued",
    "regulatory",
    "other_deferred_debits",
    "total",
}
LIABILITY_TYPES_RUS7: set[str] = {
    "memberships",
    "patronage_capital",
    "operating_margins_prior_years",
    "operating_margins_current_year",
    "non_operating_margins",
    "other_margins_and_equities",
    "total_margins_and_equities",
    "long_term_debt_rus",
    "long_term_debt_ffb_rus_guaranteed",
    "long_term_debt_other_rus_guaranteed",
    "long_term_debt_other",
    "long_term_debt_rus_economic_development",
    "payments_unapplied",
    "total_long_term_debt",
    "noncurrent_obligations_under_capital_leases",
    "noncurrent_obligations_asset_retirement",
    "total_noncurrent_obligations",
    "notes_payable",
    "accounts_payable",
    "consumer_deposits",
    "current_maturities_long_term_debt",
    "economic_development",
    "current_maturities_capital_leases",
    "other_current_and_accrued_liabilities",
    "total_current_and_accrued_liabilities",
    "regulatory",
    "other_deferred_credits",
    "total_liabilities_and_other_credits",
}

ASSET_TYPES_RUS12: set[str] = {
    "utility_plant_in_service",
    "construction_work_in_progress",
    "total_utility_plant",
    "depreciation_and_amortization",
    "net_utility_plant",
    "non_utility_property",
    "investments_subsidiary_companies",
    "investments_associated_orgs_patronage_capital",
    "investments_associated_orgs_other_general_funds",
    "investments_associated_orgs_other_non_general_funds",
    "investments_economic_development",
    "investments_other",
    "special_funds",
    "total_other_property_and_investments",
    "cash_general_funds",
    "cash_construction_funds_trustee",
    "special_deposits",
    "investments_temporary",
    "notes_receivable",
    "accounts_receivable_sales_of_energy",
    "accounts_receivable_other",
    "fuel_stock",
    "renewable_energy_credits",
    "materials_and_supplies",
    "prepayments",
    "other_current_and_accrued",
    "total_current_and_accrued",
    "unamortized_debt_discount_property_losses",
    "regulatory",
    "other_deferred_debits",
    "accumulated_deferred_income_taxes_debits",
    "total",
}
LIABILITY_TYPES_RUS12: set[str] = {
    "memberships",
    "assigned_and_assignable_patronage_capital",
    "retired_this_year_patronage_capital",
    "retired_prior_years_patronage_capital",
    "patronage_capital",
    "operating_margins_prior_years",
    "operating_margins_current_year",
    "non_operating_margins",
    "other_margins_and_equities",
    "total_margins_and_equities",
    "long_term_debt_rus",
    "payments_unapplied",
    "long_term_debt_rus_economic_development",
    "long_term_debt_ffb_rus_guaranteed",
    "long_term_debt_other_rus_guaranteed",
    "long_term_debt_other",
    "total_long_term_debt",
    "noncurrent_obligations_under_capital_leases",
    "accumulated_operating_provisions",
    "total_other_noncurrent_liabilities",
    "notes_payable",
    "accounts_payable",
    "current_maturities_long_term_debt",
    "rural_development",
    "current_maturities_capital_leases",
    "taxes_accrued",
    "interest_accrued",
    "other_current_and_accrued",
    "total_current_and_accrued",
    "deferred_credits",
    "accumulated_deferred_income_taxes_credits",
    "total_liabilities_and_other_credits",
}

PRIME_MOVER_TYPES_RUS12: set[str] = {
    "Hydro",
    "Internal Combustion",
    "Large Wind",
    "Steam",
    "Photovoltaic",
}
RENEWABLE_FUEL_TYPES_RUS12: set[str] = {
    "Hydro",
    "Methane - landfill gas",
    "Wind",
    "Biomass - wood",
    "Methane - waste",
    "Hybrid",
    "Solar - photovoltaic",
    "Solar - thermal generation",
    "Other",
}

PLANT_TYPE_RUS12: set[str] = {
    "combined_cycle",
    "hydro",
    "internal_combustion",
    "nuclear",
    "other",
    "steam",
}
SOURCE_OF_ENERGY_RUS12: set[str] = {
    "energy_available_for_sale",
    "energy_used_by_borrower",
    "purchased_power",
    "total_energy_accounted",
    "total_energy_losses",
    "total_plant",
    "total_sales",
    "delivered_out_of_system_gross",
    "net_interchange",
    "received_into_system_gross",
    "delivered_out_of_system_wheeling",
    "net_energy_wheeled",
    "received_into_system_wheeling",
    "energy_furnished_without_charge",
}

PLANT_COST_TYPES_RUS12: set[str] = {
    "allowances",
    "coal_fuel",
    "coolants_and_water",
    "depreciation",
    "electric",
    "energy_for_compressed_air",
    "energy_for_pumped_storage",
    "fuel",
    "gas_fuel",
    "generation",
    "hydraulic",
    "interest",
    "less_fuel_acquisition_adjustment",
    "maintenance_boiler_plant",
    "maintenance_electric_plant",
    "maintenance_generating_and_electric_plant",
    "maintenance_miscellaneous_plant",
    "maintenance_other_plant",
    "maintenance_reactor_plant_equipment",
    "maintenance_reservoirs_dams_waterways",
    "maintenance_structures",
    "maintenance_supervision_and_engineering",
    "maintenance_total",
    "miscellaneous_power_generation",
    "net_fuel",
    "non_fuels_subtotal",
    "oil_fuel",
    "operations_total",
    "other_fuel",
    "other_generation",
    "other_nuclear_power",
    "plant_acquisition_adjustment",
    "power",
    "reactor_credits",
    "rents",
    "steam",
    "steam_other_sources",
    "steam_power",
    "supervision_and_engineering",
    "total",
    "total_fixed",
    "total_fuel",
    "water_for_power",
}

LOAN_STATUS_TYPES_RUS7 = ["loan_default", "loan_delinquency"]

LOAN_UNIT_TYPES_RUS7 = ["actual_pct", "anticipated_pct", "ytd_dollars"]

SERVICE_INTERRUPTION_TYPES_RUS7 = {
    "major_event",
    "other",
    "planned",
    "power_supplier",
    "total",
}

SERVICE_INTERRUPTION_PERIODS_RUS7 = ["five_year_average", "annual"]

SERVICE_STATUS_RUS7 = [
    "connected_this_year",
    "retired_this_year",
    "total_in_place",
    "idle_in_place",
]

TRANSMISSION_DISTRIBUTION_TYPES_RUS7 = [
    "distribution_overhead",
    "distribution_underground",
    "transmission_line",
    "total",
]

UTILITY_PLANT_GROUP_RUS7 = ["utility_plant_in_service", "total_utility_plant"]
UTILITY_PLANT_ITEM_RUS7 = [
    "construction_work_in_progress",
    "total",
    "all_other",
    "distribution",
    "general",
    "headquarters",
    "intangibles",
    "transmission",
    "regional_transmission_and_market_operation",
]

UTILITY_PLANT_GROUP_RUS12 = [
    "intangible_plant",
    "production_plant",
    "transmission_plant",
    "distribution_plant",
    "electric_plant_in_service",  # total = all the plants above totals + 2 sub-components
    "utility_plant_in_service",  # total = electric_plant_in_service + 7 sub-components
    "total_utility_plant",  # total = utility_plant_in_service + 1 sub-components
]
UTILITY_PLANT_ITEM_RUS12 = [
    "land_and_land_rights",
    "other",
    "station_equipment",
    "structures_and_improvements",
    "total",
    "general_plant",
    "hydro",
    "nuclear",
    "steam",
    "construction_work_in_progress",
    "acquisition_adjustments",
    "completed_construction",
    "electric_plant_held_for_future_use",
    "electric_plant_leased_to_others",
    "electric_plant_purchased_or_sold",
    "nuclear_fuel_assemblies",
    "rto_iso_plant",
]
DEPRECIATION_CHANGES_GROUP_RUS12 = [
    "electric_plant_in_service",
    "provision_for_depreciation_and_amortization",
]

DEPRECIATION_CHANGES_ITEMS_RUS12 = [
    "depreciation_distribution_plant",
    "depreciation_general_plant",
    "depreciation_hydraulic_production_plant",
    "depreciation_nuclear_production_plant",
    "depreciation_other_production_plant",
    "depreciation_steam_production_plant",
    "depreciation_transmission_plant",
    "retirement_work_in_progress",
    "total_depreciation",
    "amortization_acquisition_adj",
    "amortization_electric_plant_in_service",
    "amortization_leased_plant",
    "amortization_nuclear_fuel",
    "amortization_plant_held_for_future_use",
    "depreciation_and_amortization_other_plant",
    "depreciation_plant_held_for_future_use",
    "depreciation_plant_leased_to_others",
    "total",
]

DEPRECIATION_ITEMS_MISC_RUS12 = [
    "annual_accrual_charged_to_expense",
    "annual_accrual_charged_to_other_accounts",
    "book_cost_property_retired",
    "removal_cost_property_retired",
    "salvage_material_from_property_retired",
    "renewal_and_replacement_cost",
]


# FERC EQR
UNITS_FERCEQR: list[str] = [
    "KV",
    "KVA",
    "KVR",
    "KW",
    "KWH",
    "KW-DAY",
    "KW-MO",
    "KW-WK",
    "KW-YR",
    "MVAR-YR",
    "MW",
    "MWH",
    "MW-DAY",
    "MW-MO",
    "MW-WK",
    "MW-YR",
    "RKVA",
    "FLAT RATE",
]
"""Units of the contract quantity in FERC EQR (v3.5 data dictionary, Appendix E)."""

RATE_UNITS_FERCEQR: list[str] = [
    "$/KV",
    "$/KVA",
    "$/KVR",
    "$/KW",
    "$/KWH",
    "$/KW-DAY",
    "$/KW-MO",
    "$/KW-WK",
    "$/KW-YR",
    "$/MW",
    "$/MWH",
    "$/MW-DAY",
    "$/MW-MO",
    "$/MW-WK",
    "$/MW-YR",
    "$/MVAR-YR",
    "$/RKVA",
    "CENTS",
    "CENTS/KVR",
    "CENTS/KWH",
    "FLAT RATE",
]
"""Units of the price in FERC EQR (v3.5 data dictionary, Appendix F). The v4.0
draft adds ``MILLS/KWH``, ``MW/MIN`` and ``MW/0.1 HZ``, which we don't yet accept."""

PRODUCT_NAMES_FERCEQR_CONTRACTS: list[str] = [
    "BLACK START SERVICE",
    "CAPACITY",
    "CUSTOMER CHARGE",
    "DIRECT ASSIGNMENT FACILITIES CHARGE",
    "EMERGENCY ENERGY",
    "ENERGY",
    "ENERGY IMBALANCE",
    "EXCHANGE",
    "FUEL CHARGE",
    "GENERATOR IMBALANCE",
    "GRANDFATHERED BUNDLED",
    "INTERCONNECTION AGREEMENT",
    "MEMBERSHIP AGREEMENT",
    "MUST RUN AGREEMENT",
    "NEGOTIATED-RATE TRANSMISSION",
    "NETWORK",
    "NETWORK OPERATING AGREEMENT",
    "OTHER",
    "POINT-TO-POINT AGREEMENT",
    "PRIMARY FREQUENCY RESPONSE",
    "REACTIVE SUPPLY & VOLTAGE CONTROL",
    "REAL POWER TRANSMISSION LOSS",
    "REASSIGNMENT AGREEMENT",
    "REGULATION & FREQUENCY RESPONSE",
    "REQUIREMENTS SERVICE",
    "SCHEDULE SYSTEM CONTROL & DISPATCH",
    "SPINNING RESERVE",
    "SUPPLEMENTAL RESERVE",
    "SYSTEM OPERATING AGREEMENTS",
    "TOLLING ENERGY",
    "TRANSMISSION OWNERS AGREEMENT",
    "UPLIFT",
]
"""Product names allowed in the FERC EQR contracts table (v3.5 data dictionary,
Appendix A)."""

PRODUCT_NAMES_FERCEQR_TRANSACTIONS: list[str] = [
    "BLACK START SERVICE",
    "BOOKED OUT POWER",
    "CAPACITY",
    "CUSTOMER CHARGE",
    "ENERGY",
    "ENERGY IMBALANCE",
    "EXCHANGE",
    "FUEL CHARGE",
    "GENERATOR IMBALANCE",
    "GRANDFATHERED BUNDLED",
    "NEGOTIATED-RATE TRANSMISSION",
    "OTHER",
    "PRIMARY FREQUENCY RESPONSE",
    "REACTIVE SUPPLY & VOLTAGE CONTROL",
    "REAL POWER TRANSMISSION LOSS",
    "REGULATION & FREQUENCY RESPONSE",
    "REQUIREMENTS SERVICE",
    "SCHEDULE SYSTEM CONTROL & DISPATCH",
    "SPINNING RESERVE",
    "SUPPLEMENTAL RESERVE",
    "TOLLING ENERGY",
    "UPLIFT",
]
"""Product names allowed in the FERC EQR transactions table (v3.5 data dictionary,
Appendix A)."""
