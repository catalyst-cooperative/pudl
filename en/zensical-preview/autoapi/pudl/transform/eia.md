# `pudl.transform.eia`

Code for transforming EIA data that pertains to more than one EIA Form.

This module helps normalize EIA datasets and infers additional connections between EIA entities (i.e. utilities, plants, units, generators...). This includes:

- compiling a master list of plant, utility, boiler, and generator IDs that appear in any of the EIA 860 or 923 tables.
- inferring more complete boiler-generator associations.
- differentiating between static and time varying attributes associated with the EIA entities, storing the static fields with the entity table, and the variable fields in an annual table.

The boiler generator association inference (bga) takes the associations provided by the EIA 860, and expands on it using several methods which can be found in [`pudl.transform.eia._boiler_generator_assn`](<#pudl.transform.eia._boiler_generator_assn>).

## `EIA_FIPS_COUNTY_FIXES = pd.DataFrame([('AK', 'Akiachak', 'Bethel Census Area'), ('AK', 'Aleutian Islands', 'Aleutians East'), ('AK', 'Aleutians Ea', 'Aleutians East'), ('AK', 'Aleutians East Boro', 'Aleutians East Borough'), ('AK', 'Aleutians We', 'Aleutians West Census Area'), ('AK', 'Aleutians West (unorganized)', 'Aleutians West Census Area'), ('AK', 'Angoon', 'Hoonah-Angoon'), ('AK', 'Borough, Kodiak Island', 'Kodiak Island Borough'), ('AK', 'Chilkat Vall', 'Hoonah-Angoon Census Area'), ('AK', 'Chilkat Valley', 'Hoonah-Angoon Census Area'), ('AK', 'Chuathbaluk', 'Bethel Census Area'), ('AK', 'Copper Basin', 'Valdez-Cordova Census Area'), ('AK', 'Cordova', 'Valdez-Cordova'), ('AK', 'Crooked Creek', 'Bethel Census Area'), ('AK', 'Delta - No County', 'Southeast Fairbanks Census Area'), ('AK', 'Elfin Cove', 'Hoonah-Angoon Census Area'), ('AK', 'FRBS North Star', 'Fairbanks North Star Borough'), ('AK', 'Galena', 'Yukon-Koyukuk Census Area'), ('AK', 'Hoonah', 'Hoonah-Angoon'), ('AK', 'Kake', 'Prince of Wales-Hyder Census Area'), ('AK', 'Kasaan', 'Prince of Wales-Hyder Census Area'), ('AK', 'Kenai Penins', 'Kenai Peninsula'), ('AK', 'Ketchikan Ga', 'Ketchikan Gateway Borough'), ('AK', 'Ketchikan Gateway Bo', 'Ketchikan Gateway Borough'), ('AK', 'Klukwan', 'Hoonah-Angoon Census Area'), ('AK', 'Kodiak Isla', 'Kodiak Island Borough'), ('AK', 'Kodiak Islan', 'Kodiak Island'), ('AK', 'Kodiak Island Boroug', 'Kodiak Island Borough'), ('AK', 'Kuskokwim Bay', 'Bethel Census Area'), ('AK', 'Kwigillingok', 'Bethel Census Area'), ('AK', 'LARSEN BAY', 'Kodiak Island Borough'), ('AK', 'Lake & Peninsula Bor', 'Lake and Peninsula Borough'), ('AK', 'Lake & Peninsula Borough', 'Lake and Peninsula'), ('AK', 'Lake and Pen', 'Lake and Peninsula'), ('AK', 'Larsen Bay', 'Kodiak Island Borough'), ('AK', 'Matanuska Su', 'Matanuska-Susitna Borough'), ('AK', 'Matanuska Susitna', 'Matanuska-Susitna'), ('AK', 'Matanuska Susitna Borough', 'Matanuska-Susitna'), ('AK', 'NW Arctic Borough', 'Northwest Arctic'), ('AK', 'Nenana', 'Yukon-Koyukuk Census Area'), ('AK', 'Nenana - No County', 'Yukon-Koyukuk Census Area'), ('AK', 'Nenena - No County', 'Yukon-Koyukuk Census Area'), ('AK', 'Northwest Ar', 'Northwest Arctic Borough'), ('AK', 'Northwest Arctic Bor', 'Northwest Arctic Borough'), ('AK', 'Notin', 'Hoonah-Angoon Census Area'), ('AK', 'Prince Wales', 'Prince of Wales-Hyder'), ('AK', 'Prince of Wa', 'Prince of Wales-Hyder Census Area'), ('AK', 'Prince of Wale', 'Prince of Wales-Hyder'), ('AK', 'Prince of Wales', 'Prince of Wales-Hyder Census Area'), ('AK', 'Prince Of Wales', 'Prince of Wales-Hyder Census Area'), ('AK', 'Prince of Wales Ketchikan', 'Prince of Wales-Hyder'), ('AK', 'Prince of Wales-Outer Ketchika', 'Prince of Wales-Hyder Census Area'), ('AK', 'Red Devil', 'Bethel Census Area'), ('AK', 'Skagway Hoonah Angoon', 'Hoonah-Angoon'), ('AK', 'Skagway Yaku', 'Skagway'), ('AK', 'Skagway-Hoonah-Angoon', 'Hoonah-Angoon Census Area'), ('AK', 'Skagway-Yakutat', 'Skagway'), ('AK', 'Sleetmute', 'Bethel Census Area'), ('AK', 'Southeast Fa', 'Southeast Fairbanks Census Area'), ('AK', 'Stony River', 'Bethel Census Area'), ('AK', 'Tanana', 'Yukon-Koyukuk Census Area'), ('AK', 'Tenakee Springs', 'Hoonah-Angoon Census Area'), ('AK', 'Valdez Cordo', 'Valdez-Cordova'), ('AK', 'Valdez Cordova', 'Valdez-Cordova'), ('AK', 'Wrangell Pet', 'Wrangell'), ('AK', 'Wrangell Petersburg', 'Wrangell'), ('AK', 'Wrangell-Petersburg', 'Petersburg Census Area'), ('AK', 'Yukon Koyuku', 'Yukon-Koyukuk'), ('AK', 'Yukon Koyukuk', 'Yukon-Koyukuk'), ('AK', 'Yukon-Koyuku', 'Yukon-Koyukuk'), ('AL', 'De Kalb', 'DeKalb'), ('AR', 'Hot Springs', 'Hot Spring County'), ('AR', 'Saint Franci', 'St. Francis'), ('AZ', 'Maricopa (see footnote)', 'Maricopa'), ('AZ', 'Nogales', 'Santa Cruz'), ('CA', 'San Bernadino', 'San Bernardino'), ('CA', 'San Bernardi', 'San Bernardino'), ('CA', 'San Francisc', 'San Francisco County'), ('CA', 'San Luis Obi', 'San Luis Obispo County'), ('CA', 'Santa Barbar', 'Santa Barbara County'), ('CT', 'Shelton', 'Fairfield'), ('DC', 'District of', 'District of Columbia'), ('FL', 'Dade', 'Miami-Dade'), ('FL', 'De Soto', 'DeSoto'), ('FL', 'Miami Dade', 'Miami-Dade'), ('FL', 'St. Loucie', 'St. Lucie'), ('FL', 'St. Lucic', 'St. Lucie'), ('GA', 'Chattahooche', 'Chattahoochee'), ('GA', 'De Kalb', 'DeKalb'), ('GA', 'Glasscock', 'Glascock County'), ('GA', 'Hillsborough', 'Hart'), ('IA', 'Hardin -remove', 'Hardin County'), ('IA', 'Harris', 'Harrison'), ('IA', 'Humbolt', 'Humboldt'), ('IA', 'Kossuh', 'Kossuth'), ('IA', 'Louisa-remove', 'Louisa County'), ('IA', 'Lousia', 'Louisa'), ('IA', 'O Brien', "O'Brien"), ('IA', 'Pottawattami', 'Pottawattamie'), ('IA', 'Poweshick', 'Poweshiek'), ('IA', 'Union-remove', 'Union County'), ('ID', 'Marshall', 'Custer County'), ('IL', 'Burke', 'Christian'), ('IL', 'Carol', 'DuPage County'), ('IL', 'De Kalb', 'DeKalb County'), ('IL', 'DeWitt', 'De Witt'), ('IL', 'Dewitt', 'De Witt'), ('IL', 'Du Page', 'DuPage'), ('IL', 'Green', 'Greene'), ('IL', 'JoDavies', 'Jo Daviess'), ('IL', 'La Salle', 'LaSalle'), ('IL', 'McCoupin', 'Macoupin'), ('IL', 'Kankakii', 'Kankakee'), ('IN', 'De Kalb', 'DeKalb County'), ('IN', 'De Kalb County', 'DeKalb County'), ('IN', 'La Porte', 'LaPorte'), ('IN', 'Putman', 'Putnam'), ('IN', 'Pyke', 'Pike'), ('IN', 'Sulliva', 'Sullivan'), ('KS', 'Leaveworth', 'Leavenworth'), ('KY', 'Hawkins', 'Hopkins County'), ('KY', 'LAURE', 'Larue County'), ('KY', 'Spenser', 'Spencer'), ('KY', 'Sullivan', 'Union County'), ('KY', 'West Mccraken', 'Mccracken'), ('KY', 'WOLE', 'Wolfe County'), ('LA', 'Burke', 'Iberia'), ('LA', 'Bolivar', 'Tangipahoa'), ('LA', 'DeSoto', 'De Soto'), ('LA', 'East Baton R', 'East Baton Rouge Parish'), ('LA', 'East Felicia', 'East Feliciana Parish'), ('LA', 'Jefferson Da', 'Jefferson Davis'), ('LA', 'Morehouse Pa', 'Morehouse Parish'), ('LA', 'Pointe Coupe', 'Pointe Coupee'), ('LA', 'Saint Helina', 'St. Helena Parish'), ('LA', 'Saint Tamman', 'St. Tammany Parish'), ('LA', 'West Baton R', 'West Baton Rouge'), ('LA', 'West Feleciana', 'West Feliciana'), ('LA', 'West Felicia', 'West Feliciana Parish'), ('MA', 'North Essex', 'Essex'), ('MD', 'Baltimore Ci', 'Baltimore City'), ('MD', 'Balto. City', 'Baltimore City'), ('MD', 'Prince Georg', "Prince George's County"), ('MD', 'Prince Geroges', "Prince George's County"), ('MD', 'Worchester', 'Worcester'), ('MI', 'Antim', 'Antrim'), ('MI', 'Graitiot', 'Gratiot County'), ('MI', 'Grand Traver', 'Grand Traverse'), ('MI', 'Missauke', 'Missaukee County'), ('MN', 'Fairbault', 'Faribault'), ('MN', 'La Qui Parle', 'Lac qui Parle County'), ('MN', 'Lac Qui Parl', 'Lac Qui Parle'), ('MN', 'Lake of The', 'Lake of the Woods'), ('MN', 'Olmstead', 'Olmsted County'), ('MN', 'Ottertail', 'Otter Tail'), ('MN', 'Yellow Medic', 'Yellow Medicine'), ('MO', 'Cape Girarde', 'Cape Girardeau'), ('MO', 'De Kalb', 'DeKalb'), ('MO', 'Paris', 'Monroe County'), ('MO', 'Saint Charle', 'St. Charles County'), ('MO', 'Saint Franco', 'St. Francois County'), ('MO', 'Sainte Genev', 'Ste. Genevieve County'), ('MS', 'Clark', 'Clarke'), ('MS', 'De Soto', 'DeSoto'), ('MS', 'Henderson', 'Harrison'), ('MS', 'Homoshitto', 'Amite'), ('MS', 'Jefferson Da', 'Jefferson Davis'), ('MT', 'Anaconda-Dee', 'Deer Lodge'), ('MT', 'Butte-Silver', 'Silver Bow'), ('MT', 'Golden Valle', 'Golden Valley'), ('MT', 'Lewis and Cl', 'Lewis and Clark'), ('NC', 'Cherokee (NP&L)', 'Cherokee County'), ('NC', 'Clay (NP&L)', 'Clay County'), ('NC', 'Gilford', 'Guilford'), ('NC', 'Graham (NP&L)', 'Graham County'), ('NC', 'Hartford', 'Hertford'), ('NC', 'Jackson (NP&L)', 'Jackson County'), ('NC', 'Macon (NP&L)', 'Macon County'), ('NC', 'North Hampton', 'Northampton'), ('NC', 'Stanley', 'Stanly County'), ('NC', 'Swain (NP&L)', 'Swain County'), ('ND', 'Golden Valle', 'Golden Valley County'), ('ND', 'La Moure', 'LaMoure'), ('ND', 'Remsey', 'Ramsey County'), ('NH', 'Hillsboro', 'Hillsborough County'), ('NH', 'New Hampshire', 'Coos'), ('NH', 'Plaquemines', 'Coos'), ('NV', 'Carson City city', 'Carson City'), ('NY', 'Saint Lawren', 'St. Lawrence County'), ('NY', 'Westcherster', 'Westchester'), ('NY', 'West Chester', 'Westchester'), ('OH', 'Cochocton', 'Coshocton County'), ('OH', 'Columbian', 'Columbiana County'), ('OH', 'Tuscarawa', 'Tuscarawas County'), ('OK', 'Cimmaron', 'Cimarron'), ('OK', 'MuCurtain', 'McCurtain County'), ('OR', 'Unioin', 'Union'), ('PA', 'Northumberla', 'Northumberland'), ('PR', 'Aquadilla', 'Aguadilla'), ('PR', 'Cupey', 'San Juan'), ('PR', 'Sabana Grand', 'Sabana Grande'), ('PR', 'San Sebastia', 'San Sebastian'), ('PR', 'Trujillo Alt', 'Trujillo Alto'), ('RI', 'Portsmouth', 'Newport'), ('SD', 'Pierce', 'Hughes County'), ('SD', 'Valley Springs', 'Minnehaha County'), ('TN', 'Davison', 'Davidson'), ('TX', 'Collingswort', 'Collingsworth'), ('TX', 'De Witt', 'DeWitt'), ('TX', 'Hayes', 'Hays'), ('TX', 'San Augustin', 'San Augustine'), ('TX', 'LaSalle', 'La Salle'), ('VA', 'Albermarle', 'Albemarle County'), ('VA', 'Alexandria C', 'Alexandria City'), ('VA', 'Charlottesvi', 'Charlottesville City'), ('VA', 'Chesapeake C', 'Chesapeake City'), ('VA', 'City of Manassas', 'Manassas City'), ('VA', 'City of Suff', 'Suffolk City'), ('VA', 'City of Suffolk', 'Suffolk city'), ('VA', 'Clifton Forg', 'Alleghany'), ('VA', 'Clifton Forge', 'Alleghany'), ('VA', 'Colonial Hei', 'Colonial Heights City'), ('VA', 'Covington Ci', 'Covington City'), ('VA', 'Fredericksbu', 'Fredericksburg City'), ('VA', 'Hopewell Cit', 'Hopewell City'), ('VA', 'Isle of Wigh', 'Isle of Wight'), ('VA', 'King and Que', 'King and Queen'), ('VA', 'Lexington Ci', 'Lexington City'), ('VA', 'Manasas Park', 'Manassas Park city'), ('VA', 'Manassas Cit', 'Manassas City'), ('VA', 'Manassas Par', 'Manassas Park City'), ('VA', 'Northumberla', 'Northumberland'), ('VA', 'Petersburg C', 'Petersburg City'), ('VA', 'Poquoson Cit', 'Poquoson City'), ('VA', 'Portsmouth C', 'Portsmouth City'), ('VA', 'Prince Edwar', 'Prince Edward'), ('VA', 'Prince Georg', 'Prince George'), ('VA', 'Prince Willi', 'Prince William'), ('VA', 'Richmond Cit', 'Richmond City'), ('VA', 'Staunton Cit', 'Staunton City'), ('VA', 'Virginia', 'Virginia Beach city'), ('VA', 'Virginia Bea', 'Virginia Beach City'), ('VA', 'Waynesboro C', 'Waynesboro City'), ('VA', 'Winchester C', 'Winchester City'), ('WA', 'Wahkiakurn', 'Wahkiakum'), ('WV', 'Greenbriar', 'Greenbrier County')], columns=['state', 'eia_county', 'fips_county'])`

Table of fixes to county names to make them more aligned with census names.

This set of fixes was developed for EIA-861 for [`core_eia861__yearly_service_territory`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-service-territory>) and was expanded (slightly) to cover the remaining non-conforming EIA-860 and EIA-923 county names.

## `HARVESTABLE_ASSETS = ('_core_eia860__boiler_cooling', '_core_eia860__boiler_emissions_control_equipment_assn', '_core_eia923__boiler_fuel', '_core_eia860__boiler_generator_assn', '_core_eia860__boiler_stack_flue', '_core_eia860__boilers', '_core_eia923__coalmine', '_core_eia860__emissions_control_equipment', '_core_eia923__energy_storage', '_core_eia923__fuel_receipts_costs', '_core_eia923__generation', '_core_eia923__generation_fuel', '_core_eia923__generation_fuel_nuclear', '_core_eia860__generators', '_core_eia860__generators_energy_storage', '_core_eia860__generators_wind', '_core_eia860__generators_solar', '_core_eia860__generators_multifuel', '_core_eia860__ownership', '_core_eia860__plants', '_core_eia860__utilities')`

## `SPECIAL_CASE_HARVESTERS = {'latitude': partial(_lat_long, round_to=1), 'longitude': partial(_lat_long, round_to=1), 'generator_operating_date': _last_operating_date}`

Columns that get special harvesting treatment, and the function that does it.

## `finished_eia_assets = [finished_eia_asset_factory(table_name, _core_table_name, io_manager_key='parquet_io_manager') for table_name, _core_table_name in {'core_eia923__monthly_boiler_fuel': '_core_eia923__boiler_fuel', 'core_eia923__entity_coalmine': '_core_eia923__coalmine', 'core_eia923__monthly_energy_storage': '_core_eia923__energy_storage', 'core_eia923__fuel_receipts_costs': '_core_eia923__fuel_receipts_costs', 'core_eia923__monthly_generation': '_core_eia923__generation', 'core_eia923__monthly_generation_fuel': '_core_eia923__generation_fuel', 'core_eia923__monthly_generation_fuel_nuclear': '_core_eia923__generation_fuel_nuclear', 'core_eia860__scd_ownership': '_core_eia860__ownership', 'core_eia860__scd_emissions_control_equipment': '_core_eia860__emissions_control_equipment', 'core_eia860__assn_yearly_boiler_emissions_control_equipment': '_core_eia860__boiler_emissions_control_equipment_assn', 'core_eia860__assn_boiler_cooling': '_core_eia860__boiler_cooling', 'core_eia860__assn_boiler_stack_flue': '_core_eia860__boiler_stack_flue', 'core_eia860__scd_generators_wind': '_core_eia860__generators_wind', 'core_eia860__scd_generators_solar': '_core_eia860__generators_solar', 'core_eia860__scd_generators_energy_storage': '_core_eia860__generators_energy_storage', 'core_eia860__scd_generators_multifuel': '_core_eia860__generators_multifuel'}.items()]`

## `harvested_entities = [harvested_entity_asset_factory(entity, io_manager_key='parquet_io_manager') for entity in EiaEntity]`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `SpecialCaseHarvester`

Bases: `Protocol`

The call signature of a function that harvests an entity column specially.

Any extra, per-column harvester-specific arguments should be bound in the [`SPECIAL_CASE_HARVESTERS`](<#pudl.transform.eia.SPECIAL_CASE_HARVESTERS>) dispatch mapping using [`functools.partial`](<https://docs.python.org/3/library/functools.html#functools.partial>).

## `_add_additional_epacems_plants(plants_entity)`

Adds the info for plants that have IDs in the CEMS data but not EIA data.

The columns loaded are plant\_id\_eia, plant\_name, state, latitude, and longitude. Note that a side effect will be resetting the index on plants\_entity, if onecexists. If that's a problem, modify the code below.

Note that some of these plants disappear from the CEMS before the earliest EIA data PUDL processes, so if PUDL eventually ingests older data, these may be redundant.

The set of additional plants is every plant that appears in the hourly CEMS data (1995-2017) that never appears in the EIA 923 or 860 data (2009-2017 for EIA 923, 2011-2017 for EIA 860).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `plants_entity` | `DataFrame` | The plant entity table to which we will append additional plants. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The same plants\_entity table, with the addition of some missing EPA CEMS plants. |

## `_add_timezone(plants_entity)`

Add plant IANA timezone based on lat/lon or state if lat/lon is unavailable.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `plants_entity` | `DataFrame` | Plant entity table, including columns named "latitude", "longitude", and optionally "state" | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A DataFrame containing the same table, with a "timezone" column added. Timezone may be missing if lat / lon is missing or invalid. |

## `_assign_unit_ids_from_bga_graph(bga_out)`

Assign a `unit_id_pudl` to each linked generator via graph connectivity.

For each plant, builds one graph -- combining all years of data at once -- connecting generators to each other via two kinds of link:

- A boiler they've ever been associated with in common (an indirect link, via a shared boiler node).
- A raw EIA-reported `unit_id_eia` ("Unit Code") that they share with at least one other generator at the same plant, connecting the generators directly to each other. This is what lets generators with no boiler at all -- e.g. the boilerless combustion turbines of a combined cycle plant -- end up in the same unit as their siblings. See [\#5778](<https://github.com/catalyst-cooperative/pudl/issues/5778>).

Only generators with at least one of these links become graph nodes. A generator with neither -- no boiler, and no unit code shared with another generator -- is left with a null `unit_id_pudl`, since we have no evidence of which unit it belongs to.

Units are numbered deterministically within each plant, regardless of the order of the input rows. Units containing a boiler come first, ordered by the smallest boiler-linked generator they contain, which reproduces the numbering of the original boiler-only graph. Units made up only of boilerless generators are numbered after them, so adding them never renumbers a pre-existing unit.

Also logs (but does not raise on) a `unit_id_pudl` spanning more than one EIA-reported `unit_id_eia` code.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `bga_out` | `DataFrame` | must contain `plant_id_eia`, `generator_id`, `boiler_id`, and `unit_id_eia` columns, one row per generator (`boiler_id` and `unit_id_eia` may be null). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | One row per (`plant_id_eia`, `generator_id`, `boiler_id`) pair found in `bga_out`, with its assigned `unit_id_pudl` (null for unlinked generators) -- suitable for a left-merge back onto `bga_out`. |

## `_boiler_generator_assn(context, **clean_dfs)`

Creates a set of more complete boiler generator associations.

Creates a unique `unit_id_pudl` for each collection of boilers and generators within a plant that have ever been associated with each other, based on the boiler generator associations reported in EIA860, or on a shared EIA-reported `unit_id_eia` ("Unit Code") even where no boiler association exists at all -- e.g. the boilerless combustion turbines of a combined cycle plant. See [`_assign_unit_ids_from_bga_graph`](<#pudl.transform.eia._assign_unit_ids_from_bga_graph>) for the graph logic. Unfortunately, this information is not complete for years before 2014, as the gas turbine portion of combined cycle power plants in those earlier years were not reporting their fuel consumption, or existence as part of the plants.

For years 2014 and on, EIA860 contains a `unit_id_eia` value, allowing the combined cycle plant components to be associated with each other. For many plants not listed in the reported boiler generator associations, it is nonetheless possible to associate boilers and generators on a one-to-one basis, as they use identical strings to describe the units.

In the end, between the reported BGA table, the string matching, and the `unit_id_eia` values, it's possible to create a nearly complete mapping of the generation units, at least for 2014 and later.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `clean_dfs` |  | a dictionary of clean EIA dataframes that have passed through the early transform steps. | `{}` |

Returns:

| Type | Description |
| --- | --- |
| `tuple[DataFrame, DataFrame]` | A tuple of two dataframes: the boiler generator associations (matching `core_eia860__assn_boiler_generator`'s schema), and the `unit_id_pudl` of every generator linked into a unit, including boilerless generators (for `_core_eia860__generator_unit_ids`, consumed by `harvested_entity`). |

## `_compile_all_entity_records(entity, clean_dfs)`

Compile all of the entity records from each table they appear in.

Comb through each of the dataframes in clean\_dfs to pull out every instance of the entity id.

## `_last_operating_date(dirty_df, clean_df, entity_id_df, entity_idx, col, cols_to_consit)`

When there's no consistent generator operating date, take the last reported one.

For all of the entities where there is not a consistent enough reported operating date, this function keeps the most recently reported date.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `dirty_df` | `DataFrame` | a dataframe with entity records that have inconsistently reported operating dates. | *required* |
| `clean_df` | `DataFrame` | a dataframe with entity records that have consistently reported operating dates. | *required* |
| `entity_id_df` | `DataFrame` | a dataframe with a complete set of possible entity ids | *required* |
| `entity_idx` | `list[str]` | a list of the id(s) for the entity. Ex: for a plant entity, the entity\_idx is \['plant\_id\_eia'\]. For a generator entity, the entity\_idx is \['plant\_id\_eia', 'generator\_id'\]. | *required* |
| `col` | `str` | the column name of the column we are trying to harvest. | *required* |
| `cols_to_consit` | `list[str]` | a list of the columns to determine consistency. This either the \[entity\_id\] or the \[entity\_id, 'report\_date'\], depending on whether the entity is static or annual. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A dataframe with all of the entity ids. Some will have harvested records from the clean\_df. Some will have NA values if no consistently reported records were found. |

## `_lat_long(dirty_df, clean_df, entity_id_df, entity_idx, col, cols_to_consit, round_to=2)`

Harvests more complete lat/long in special cases.

For all of the entities were there is not a consistent enough reported record for latitude and longitude, this function reduces the precision of the reported lat/long by rounding down the reported records in order to get more complete set of consistent records.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `dirty_df` | `DataFrame` | dataframe with entity records having inconsistently reported lat/long. | *required* |
| `clean_df` | `DataFrame` | dataframe with entity records having consistently reported lat/long. | *required* |
| `entity_id_df` | `DataFrame` | a dataframe with a complete set of possible entity ids. | *required* |
| `entity_idx` | `list[str]` | a list of the id(s) for the entity. Ex: for a plant entity, the entity\_idx is \['plant\_id\_eia'\]. For a generator entity, the entity\_idx is \['plant\_id\_eia', 'generator\_id'\]. | *required* |
| `col` | `str` | the column name of the column we are trying to harvest. | *required* |
| `cols_to_consit` | `list[str]` | a list of the columns to determine consistency. This either the \[entity\_id\] or the \[entity\_id, 'report\_date'\], depending on whether the entity is static or annual. | *required* |
| `round_to` | `int` | The number of decimal places we want to preserve while rounding down. | `2` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | DataFrame with all of the entity ids. Some will have harvested records from the clean\_df. Some will have harvested records that were found after rounding. Some will have NaNs if no consistently reported records were found. |

## `_manage_strictness(col, special_case_strictness)`

Manage the strictness level for each column.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `col` | `str` | name of column | *required* |
| `special_case_strictness` | `Mapping[str, float]` | dictionary of column names (keys) and strictness values. The default strictness for harvesting consistent records is 0.7. If any column you want to have a different consistency requirement, add it into this special case dictionary. | *required* |

## `_restrict_years(df, eia_data_config=None)`

Restricts eia years for boiler generator association.

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | If the EIA data config doesn't include both EIA-860 and EIA-923. |

## `fillna_balancing_authority_codes_via_names(df)`

Fill null balancing authority (BA) codes via a map of the BA names to codes.

There are a handful of missing `balancing_authority_code_eia`'s that are easy to map given the balancing\_authority\_name\_eia. This function fills in null BA codes using the BA names. The map of the BA names to codes is generated via [`map_balancing_authority_names_to_codes`](<#pudl.transform.eia.map_balancing_authority_names_to_codes>).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | a data table with columns `balancing_authority_code_eia` and `balancing_authority_name_eia` | *required* |

## `find_timezone(*, lng, lat, state=None, strict=True, tz_finder)`

Find the timezone associated with the a specified input location.

Note that this function requires named arguments. The names are lng, lat, and state. lng and lat must be provided, but they may be NA. state isn't required, and isn't used unless lng/lat are NA or timezonefinder can't find a corresponding timezone.

Timezones based on states are imprecise, so it's far better to use lng/lat if possible. If `strict` is True, state will not be used. More on state-to-timezone conversion here: [https://en.wikipedia.org/wiki/List\_of\_time\_offsets\_by\_U.S.\_state\_and\_territory](<https://en.wikipedia.org/wiki/List_of_time_offsets_by_U.S._state_and_territory>)

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `lng` | `int or float in [-180, 180]` | Longitude, in decimal degrees | *required* |
| `lat` | `int or float in [-90, 90]` | Latitude, in decimal degrees | *required* |
| `state` | `str` | Abbreviation for US state or Canadian province | `None` |
| `strict` | `bool` | Raise an error if no timezone is found? | `True` |
| `tz_finder` | `TimezoneFinder` | A `timezonefinder.TimezoneFinder` instance. Required, since constructing one is expensive and callers should reuse a single instance. | *required* |

Returns:

| Name | Type | Description |
| --- | --- | --- |
| `str` | `str \| None` | The timezone (as an IANA string) for that location. |

> [!NOTE]
>
> **Todo**
>
> Update docstring.

## `finished_eia_asset_factory(table_name, _core_table_name, io_manager_key=None)`

An asset factory for finished EIA tables.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `table_name` | `str` | the name of the harvest table. | *required* |
| `_core_table_name` | `str` | the name of the unharvested input table | *required* |
| `io_manager_key` | `str \| None` | the name of the IO Manager of the final asset. | `None` |

Returns:

| Type | Description |
| --- | --- |
| `AssetsDefinition` | A harvested EIA asset. |

## `fix_balancing_authority_codes_with_state(plants, plants_entity)`

Fix selective balancing\_authority\_code\_eia's based on states.

There are some known errors in the `balancing_authority_code_eia` column that we can identify and fix based on the state where the plant is located. Where we update the `balancing_authority_code_eia` column, we also update the `balancing_authority_name_eia` column using the name generated by [`map_balancing_authority_names_to_codes`](<#pudl.transform.eia.map_balancing_authority_names_to_codes>).

This function should only be applied post-[`harvest_entity_tables`](<#pudl.transform.eia.harvest_entity_tables>). The `state` column is a "static" entity column so the first step in this function is merging the static and annually varying plants together. Then we fix known errors in the BA codes:

- reported PACE, but state is OR or CA, code should be PACW
- reported PACW, but state is UT, code should be PACE

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `plants` | `DataFrame` | annually harvested plant table with columns: `plant_id_eia`, `report_date` and `balancing_authority_code_eia`. | *required* |
| `plants_entity` | `DataFrame` | static harvested plant table with columns: `plant_id_eia` and `state`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | plants table that has the same set of columns and rows, with cleaned `balancing_authority_code_eia` column and an updated corresponding `balancing_authority_name_eia` column. |

## `harvest_entity_tables(entity, clean_dfs, special_case_strictness={}, debug=False)`

Compile consistent records for various entities.

For each entity (plants, generators, boilers, utilities), this function finds all the harvestable columns from any table that they show up in. It then determines how consistent the records are and keeps the values that are mostly consistent. It compiles those consistent records into one normalized table.

There are a few things to note here. First being that we are not expecting the outcome here to be perfect! We choose to pull the most consistent record as reported across all the EIA tables and years, but we also required a "strictness" level of 70% (this is currently a hard coded argument for [`occurrence_consistency`](<#pudl.transform.eia.occurrence_consistency>)). That means at least 70% of the records must be the same for us to use that value. So if values for an entity haven't been reported 70% consistently, then it will show up as a null value. We built in the ability to add special cases for columns where we want to apply a different method to, but the only ones we added was for latitude and longitude because they are by far the dirtiest.

We have determined which columns should be considered "static" or "annual". These can be found in constants in the `entities` dictionary. Static means That is should not change over time. Annual means there is annual variability. This distinction was made in part by testing the consistency and in part by an understanding of how the entities and columns relate in the real world.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `entity` | `HarvestableEntity` | An [`EiaEntity`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/resources/index.html#pudl.metadata.resources.EiaEntity>) (plants, generators, boilers, or utilities) or [`RusEntity`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/resources/index.html#pudl.metadata.resources.RusEntity>). | *required* |
| `clean_dfs` | `dict[str, DataFrame]` | A dictionary of table names (keys) and clean dfs (values). | *required* |
| `special_case_strictness` | `Mapping[str, float]` | dictionary of column names (keys) and strictness values. The default strictness for harvesting consistent records is 0.7. If any column you want to have a different consistency requirement, add it into this special case dictionary. | `{}` |
| `debug` | `bool` | if True, log when columns are inconsistent, but don't raise an error. | `False` |

Returns:

| Type | Description |
| --- | --- |
| `tuple` | entity\_df (the harvested entity table), annual\_df (the annual entity table), col\_dfs (a dictionary of dataframes, one per harvested column, with information) about their consistency and the values which were harvested) |

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | If the consistency of any record value is \<90% (when debug=False) |

> [!NOTE]
>
> **Todo**
>
> - Return to role of debug.
> - Determine what to do with null records
> - Determine how to treat mostly static records

## `harvested_entity_asset_factory(entity, io_manager_key=None)`

Create an asset definition for the harvested entity tables.

## `map_balancing_authority_names_to_codes(df)`

Build a map of the BA names to their most frequently associated BA codes.

We know there are some inconsistent pairings of codes and names so we grab the most consistently reported combo, making the assumption that the most consistent pairing is most likely to be the correct.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | a data table with columns `balancing_authority_code_eia` and `balancing_authority_name_eia` | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | a table with a unique index of `balancing_authority_name_eia` and a column of `balancing_authority_code`. |

## `occurrence_consistency(entity_idx, compiled_df, col, cols_to_consit, strictness=0.7)`

Find the occurrence of entities & the consistency of records.

We need to determine how consistent a reported value is in the records across all of the years or tables that the value is being reported, so we want to compile two key numbers: the number of occurrences of the entity and the number of occurrences of each reported record for each entity. With that information we can determine if the reported records are strict enough.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `entity_idx` | `list[str]` | a list of the id(s) for the entity. Ex: for a plant entity, the entity\_idx is \['plant\_id\_eia'\]. For a generator entity, the entity\_idx is \['plant\_id\_eia', 'generator\_id'\]. | *required* |
| `compiled_df` | `DataFrame` | a dataframe with every instance of the column we are trying to harvest. | *required* |
| `col` | `str` | the column name of the column we are trying to harvest. | *required* |
| `cols_to_consit` | `list[str]` | a list of the columns to determine consistency. This either the \[entity\_id\] or the \[entity\_id, 'report\_date'\], depending on whether the entity is static or annual. | *required* |
| `strictness` | `float` | How consistent do you want the column records to be? The default setting is .7 (so 70% of the records need to be consistent in order to accept harvesting the record). | `0.7` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A transformed version of compiled\_df with NaNs removed and with new columns with information about the consistency of the reported values. |
