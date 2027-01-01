# `pudl.extract.ferc714`

Routines used for extracting the raw FERC 714 data.

## `FERC714_CSV_ENCODING = OrderedDict({'yearly_id_certification': {'name': 'Part 1 Schedule 1 - Identification Certification.csv', 'encoding': 'iso-8859-1'}, 'yearly_balancing_authority_plants': {'name': 'Part 2 Schedule 1 - Balancing Authority Generating Plants.csv', 'encoding': 'iso-8859-1'}, 'monthly_balancing_authority_demand': {'name': 'Part 2 Schedule 2 - Balancing Authority Monthly Demand.csv', 'encoding': 'utf-8'}, 'yearly_balancing_authority_net_energy_load': {'name': 'Part 2 Schedule 3 - Balancing Authority Net Energy for Load.csv', 'encoding': 'utf-8'}, 'yearly_balancing_authority_adjacency': {'name': 'Part 2 Schedule 4 - Adjacent Balancing Authorities.csv', 'encoding': 'iso-8859-1'}, 'yearly_balancing_authority_interchange': {'name': 'Part 2 Schedule 5 - Balancing Authority Interchange.csv', 'encoding': 'iso-8859-1'}, 'hourly_balancing_authority_lambda': {'name': 'Part 2 Schedule 6 - Balancing Authority Hourly System Lambda.csv', 'encoding': 'utf-8'}, 'yearly_lambda_description': {'name': 'Part 2 Schedule 6 - System Lambda Description.csv', 'encoding': 'iso-8859-1'}, 'yearly_planning_area_description': {'name': 'Part 3 Schedule 1 - Planning Area Description.csv', 'encoding': 'iso-8859-1'}, 'yearly_planning_area_demand_forecast': {'name': 'Part 3 Schedule 2 - Planning Area Forecast Demand.csv', 'encoding': 'utf-8'}, 'hourly_planning_area_demand': {'name': 'Part 3 Schedule 2 - Planning Area Hourly Demand.csv', 'encoding': 'utf-8'}, 'respondent_id': {'name': 'Respondent IDs.csv', 'encoding': 'utf-8'}})`

Dictionary mapping PUDL tables to FERC-714 CSV filenames and character encodings.

## `FERC714_XBRL_SQLITE_ASSET_KEY = AssetKey('raw_ferc714_xbrl__sqlite')`

## `TABLE_NAME_MAP_FERC714 = OrderedDict({'core_ferc714__yearly_planning_area_demand_forecast': {'csv': 'Part 3 Schedule 2 - Planning Area Forecast Demand.csv', 'xbrl': 'planning_area_hourly_demand_and_forecast_summer_and_winter_peak_demand_and_annual_net_energy_for_load_table_03_2'}, 'core_ferc714__hourly_planning_area_demand': {'csv': 'Part 3 Schedule 2 - Planning Area Hourly Demand.csv', 'xbrl': 'planning_area_hourly_demand_and_forecast_summer_and_winter_peak_demand_and_annual_net_energy_for_load_03_2'}, 'core_ferc714__respondent_id': {'csv': 'Respondent IDs.csv', 'xbrl': 'identification_and_certification_01_1'}})`

A mapping of PUDL DB table names to their XBRL and CSV source table names.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `raw_ferc714_csv_assets = [raw_ferc714_csv_asset_factory(table_name) for table_name in FERC714_CSV_ENCODING]`

## `raw_ferc714_xbrl_assets = create_raw_ferc714_xbrl_assets()`

## `create_raw_ferc714_xbrl_assets()`

Create AssetSpecs for raw FERC 714 XBRL tables.

AssetSpecs allow you to specify and access assets that are generated elsewhere. In our case, the XBRL database contains the raw FERC 714 assets from 2021 onward. Prior to that, the assets are distributed as CSVs and are extracted with the `raw_ferc714_csv_asset_factory` function.

Returns:

| Type | Description |
| --- | --- |
| `list[AssetSpec]` | A list of FERC 714 AssetSpecs. |

## `raw_ferc714_csv_asset_factory(table_name)`

Generates an asset for building the raw CSV-based FERC 714 dataframe.

## `raw_ferc714_xbrl__metadata_json(context)`

Extract the FERC 714 XBRL Taxonomy metadata we've stored as JSON.

Returns:

| Type | Description |
| --- | --- |
| `dict[str, dict[str, list[dict[str, Any]]]]` | A dictionary keyed by PUDL table name, with an instant and a duration entry for each table, corresponding to the metadata for each of the respective instant or duration tables from XBRL if they exist. Table metadata is returned as a list of dictionaries, each of which can be interpreted as a row in a tabular structure, with each row annotating a separate XBRL concept from the FERC 714 filings. |
