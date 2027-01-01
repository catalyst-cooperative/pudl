# `pudl.analysis.plant_parts_eia`

Aggregate plant parts to make an EIA master plant-part table.

Practically speaking, a plant is a collection of generator(s). There are many attributes of generators (i.e. prime mover, primary fuel source, technology type). We can use these generator attributes to group generator records into larger aggregate records which we call "plant-parts". A plant part is a record which corresponds to a particular collection of generators that all share an identical attribute. E.g. all of the generators with unit\_id=2, or all of the generators with coal as their primary fuel source.

The EIA data about power plants (from EIA 923 and 860) is reported in tables with records that correspond to mostly generators and plants. Other datasets (cough cough FERC1) are less well organized and include plants, generators and other plant-parts all in the same table without any clear labels. The master plant-part table is an attempt to create records corresponding to many different plant-parts in order to connect specific slices of EIA plants to other datasets.

Because generators are often owned by multiple utilities, another dimension of the plant-part table involves generating two records for each owner: one for the portion of the plant part they own and one for the plant part as a whole. The portion records are labeled in the `ownership_record_type` column as "owned" and the total records are labeled as "total".

This module refers to "true granularities". Many plant parts we cobble together here in the master plant-part list refer to the same collection of infrastructure as other plant-part list records. For example, if we have a "plant\_prime\_mover" plant part record and a "plant\_unit" plant part record which were both cobbled together from the same two generators. We want to be able to reduce the plant-part list to only unique collections of generators, so we label the first unique granularity as a true granularity and label the subsequent records as false granularities with the `true_gran` column. In order to choose which plant-part to keep in these instances, we assigned a hierarchy of plant parts, the order of the keys in [`PLANT_PARTS`](<#pudl.analysis.plant_parts_eia.PLANT_PARTS>) and label whichever plant-part comes first as the unique granularity.

**Recipe Book for the plant-part list**

[`PLANT_PARTS`](<#pudl.analysis.plant_parts_eia.PLANT_PARTS>) is the main recipe book for how each of the plant-parts need to be compiled. These plant-parts represent ways to group generators based on widely reported values in EIA. All of these are logical ways to group collections of generators - in most cases - but some groupings of generators are more prevalent or relevant than others for certain types of plants.

The canonical example here is the `plant_unit`. A unit is a collection of generators that operate together - most notably the combined-cycle natural gas plants. Combined-cycle units generally consist of a number of gas turbines which feed excess steam to a number of steam turbines.

```pycon
>>> df_gens = pd.DataFrame({
...     'plant_id_eia': [1, 1, 1],
...     'generator_id': ['a', 'b', 'c'],
...     'unit_id_pudl': [1, 1, 1],
...     'prime_mover_code': ['CT', 'CT', 'CA'],
...     'capacity_mw': [50, 50, 100],
... })
>>> df_gens
    plant_id_eia    generator_id    unit_id_pudl    prime_mover_code    capacity_mw
0              1               a               1                  CT             50
1              1               b               1                  CT             50
2              1               c               1                  CA            100
```

A good example of a plant-part that isn't really logical also comes from a combined-cycle unit. Grouping this example plant by the `prime_mover_code` would generate two records that would basically never show up in FERC1. This stems from the inseparability of the generators.

```pycon
>>> df_plant_prime_mover = pd.DataFrame({
...     'plant_id_eia': [1, 1],
...     'plant_part': ['plant_prime_mover', 'plant_prime_mover'],
...     'prime_mover_code': ['CT', 'CA'],
...     'capacity_mw': [100, 100],
... })
>>> df_plant_prime_mover
    plant_id_eia         plant_part    prime_mover_code    capacity_mw
0              1  plant_prime_mover                  CT            100
1              1  plant_prime_mover                  CA            100
```

In this case the unit is more relevant:

```pycon
>>> df_plant_unit = pd.DataFrame({
...     'plant_id_eia': [1],
...     'plant_part': ['plant_unit'],
...     'unit_id_pudl': [1],
...     'capacity_mw': [200],
... })
>>> df_plant_unit
    plant_id_eia    plant_part    unit_id_pudl    capacity_mw
0              1    plant_unit               1            200
```

But if this same plant had both this combined-cycle unit and two more generators that were self contained "GT" or gas combustion turbine, a logical way to group these generators is to have different recprds for the combined-cycle unit and the gas-turbine.

```pycon
>>> df_gens = pd.DataFrame({
...     'plant_id_eia': [1, 1, 1, 1, 1],
...     'generator_id': ['a', 'b', 'c', 'd', 'e'],
...     'unit_id_pudl': [1, 1, 1, 2, 3],
...     'prime_mover_code': ['CT', 'CT', 'CA', 'GT', 'GT'],
...     'capacity_mw': [50, 50, 100, 75, 75],
... })
>>> df_gens
    plant_id_eia    generator_id    unit_id_pudl    prime_mover_code    capacity_mw
0              1               a               1                  CT             50
1              1               b               1                  CT             50
2              1               c               1                  CA            100
3              1               d               2                  GT             75
4              1               e               3                  GT             75
```

```pycon
>>> df_plant_part = pd.DataFrame({
...     'plant_id_eia': [1, 1],
...     'plant_part': ['plant_unit', 'plant_prime_mover'],
...     'unit_id_pudl': [1, pd.NA],
...     'prime_mover_code': [pd.NA, 'GT',],
...     'capacity_mw': [200, 150],
... })
>>> df_plant_part
    plant_id_eia           plant_part    unit_id_pudl    prime_mover_code    capacity_mw
0              1           plant_unit               1                 NaN            200
1              1    plant_prime_mover            <NA>                  GT            150
```

In this case, the `plant_unit` record would have a null `prime_mover_code` because the unit contains more than one `prime_mover_code`. Same goes for the `unit_id_pudl` of the `plant_prime_mover` record. This is handled in the [`AddConsistentAttributes`](<#pudl.analysis.plant_parts_eia.AddConsistentAttributes>).

**Overview of flow for generating the plant-part table:**

The two main classes which enable the generation of the plant-part table are:

- [`MakeMegaGenTbl`](<#pudl.analysis.plant_parts_eia.MakeMegaGenTbl>): All of the plant parts are compiled from generators. So this class generates a big dataframe of generators with any ID and data columns we'll need. This is also where we add records regarding utility ownership slices. The table includes two records for every generator-owner: one for the "total" generator (assuming the owner owns 100% of the generator) and one for the report ownership fraction of that generator with all of the data columns scaled to the ownership fraction.
- [`MakePlantParts`](<#pudl.analysis.plant_parts_eia.MakePlantParts>): This class uses the generator dataframe as well as the information stored in [`PLANT_PARTS`](<#pudl.analysis.plant_parts_eia.PLANT_PARTS>) to know how to aggregate each of the plant parts. Then we have plant part dataframes with the columns which identify the plant part and all of the data columns aggregated to the level of the plant part. With that compiled plant part dataframe we also add in qualifier columns with [`AddConsistentAttributes`](<#pudl.analysis.plant_parts_eia.AddConsistentAttributes>). A qualifier column is a column which contain data that is not endemic to the plant part record (it is not one of the identifying columns or aggregated data columns) but the data is still useful data that is attributable to each of the plant part records. For more detail on what a qualifier column is, see [`AddConsistentAttributes.execute`](<#pudl.analysis.plant_parts_eia.AddConsistentAttributes.execute>).

**Generating the plant-parts list**

For debugging and development purposes, you can build the plant parts using the classes from this module directly in a notebook or script like this:

```python
gens_mega = MakeMegaGenTbl().execute(
    mcoe=out_eia__yearly_generators,
    own_eia860=out_eia860__yearly_ownership,
)
plant_parts_eia = MakePlantParts().execute(
    gens_mega=out_eia__yearly_generators_by_ownership,
    plants_eia860=out_eia__yearly_plants,
    utils_eia860=out_eia__yearly_utilities,
)
```

## `CONSISTENT_ATTRIBUTE_COLS = ['fuel_type_code_pudl', 'planned_generator_retirement_date', 'generator_retirement_date', 'generator_id', 'unit_id_pudl', 'technology_description', 'energy_source_code_1', 'prime_mover_code', 'ferc_acct_name', 'generator_operating_year']`

A list of column names to add as attributes when they are consistent into the aggregated plant-part records.

All the plant part ID columns must be in consistent attributes.

## `FIRST_COLS = ['plant_id_eia', 'report_date', 'plant_part', 'generator_id', 'unit_id_pudl', 'prime_mover_code', 'energy_source_code_1', 'technology_description', 'ferc_acct_name', 'utility_id_eia', 'true_gran', 'appro_part_label']`

## `IDX_OWN_TO_ADD = ['utility_id_eia', 'ownership_record_type']`

List of additional columns beyond the [`IDX_TO_ADD`](<#pudl.analysis.plant_parts_eia.IDX_TO_ADD>) to add to the id\_cols in [`PLANT_PARTS`](<#pudl.analysis.plant_parts_eia.PLANT_PARTS>) when we are dealing with plant-part records that have been broken out into "owned" and "total" records for each of their owners.

## `IDX_TO_ADD = ['report_date', 'operational_status_pudl']`

List of additional columns to add to the id\_cols in [`PLANT_PARTS`](<#pudl.analysis.plant_parts_eia.PLANT_PARTS>). The id\_cols are the base columns that we need to aggregate on, but we also need to add the report date to keep the records time sensitive and the operational\_status\_pudl to separate the operating plant-parts from the non-operating plant-parts.

## `MAX_MIN_ATTRIBUTES_DICT = {'installation_year': {'assign_col': {'installation_year': lambda x: x.generator_operating_year}, 'dtype': 'Int64', 'keep': 'first'}, 'construction_year': {'assign_col': {'construction_year': lambda x: x.generator_operating_year}, 'dtype': 'Int64', 'keep': 'last'}}`

## `PLANT_PARTS = OrderedDict({'plant': {'id_cols': ['plant_id_eia']}, 'plant_match_ferc1': {'id_cols': ['plant_id_eia', 'ferc1_generator_agg_id']}, 'plant_unit': {'id_cols': ['plant_id_eia', 'unit_id_pudl']}, 'plant_prime_mover': {'id_cols': ['plant_id_eia', 'prime_mover_code']}, 'plant_technology': {'id_cols': ['plant_id_eia', 'technology_description']}, 'plant_prime_fuel': {'id_cols': ['plant_id_eia', 'energy_source_code_1']}, 'plant_ferc_acct': {'id_cols': ['plant_id_eia', 'ferc_acct_name']}, 'plant_operating_year': {'id_cols': ['plant_id_eia', 'generator_operating_year']}, 'plant_gen': {'id_cols': ['plant_id_eia', 'generator_id']}})`

Dict: this dictionary contains a key for each of the 'plant parts' that should end up in the plant parts list. The top-level value for each key is another dictionary, which contains keys:

- id\_cols (the primary key type id columns for this plant part). The plant\_id\_eia column must come first.

## `PRIORITY_ATTRIBUTES_DICT = {'operational_status': ['existing', 'proposed', 'retired']}`

## `SUM_COLS = ['total_fuel_cost', 'net_generation_mwh', 'capacity_mw', 'capacity_eoy_mw', 'total_mmbtu']`

List of columns to sum when aggregating a table.

## `WTAVG_DICT = {'fuel_cost_per_mwh': 'capacity_mw', 'unit_heat_rate_mmbtu_per_mwh': 'capacity_mw', 'fuel_cost_per_mmbtu': 'capacity_mw'}`

Dict of columns (keys) to perform weighted averages on and weight column (values)

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `plant_parts_assets = [plant_part_asset_factory(part_name) for part_name in PLANT_PARTS if part_name != 'plant_match_ferc1']`

## `AssignCol = Callable[[pd.DataFrame], pd.Series]`

Type: a function that computes a new column from a dataframe, for `assign()`.

## `PlantPartName = Literal['plant', 'plant_match_ferc1', 'plant_unit', 'plant_prime_mover', 'plant_technology', 'plant_prime_fuel', 'plant_ferc_acct', 'plant_operating_year', 'plant_gen']`

Type: the names of the plant parts, which are the keys of [`PLANT_PARTS`](<#pudl.analysis.plant_parts_eia.PLANT_PARTS>).

## `AddAttribute`

Base class for adding attributes to plant-part tables.

### `assign_col_dict = assign_col_dict`

### `attribute_col = attribute_col`

### `base_cols = self.id_cols + IDX_TO_ADD`

### `id_cols = PLANT_PARTS[part_name]['id_cols']`

### `part_name = part_name`

### `assign_col(gens_mega)`

Add a new column to gens\_mega.

## `AddConsistentAttributes`

Bases: `AddAttribute`

Adder of attributes records to a plant-part table.

### `execute(part_df, gens_mega)`

Get qualifier records.

For an individual dataframe of one plant part (e.g. only "plant\_prime\_mover" plant part records), we typically have identifying columns and aggregated data columns. The identifying columns for a given plant part are only those columns which are required to uniquely specify a record of that type of plant part. For example, to uniquely specify a plant\_unit record, we need both `plant_id_eia`, `unit_id_pudl`, `report_date` and nothing else. In other words, the identifying columns for a given plant part would make up a natural composite primary key for a table composed entirely of that type of plant part. Every plant part is cobbled together from generator records, so each record in each part\_df can be thought of as a collection of generators.

Identifier and qualifier columns are the same columns; whether a column is an identifier or a qualifier is a function of the plant part you're considering. All the other columns which could be identifiers in the context of other plant parts (but aren't for this plant part) are qualifiers.

This method takes a part\_df and goes and checks whether or not the data we are trying to grab from the record\_name column is consistent across every component generator from each record.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `part_df` | `DataFrame` | dataframe containing records associated with one plant part. | *required* |
| `gens_mega` | `DataFrame` | a table of all of the generators with identifying columns and data columns, sliced by ownership which makes "total" and "owned" records for each generator owner. | *required* |

### `get_consistent_qualifiers(record_df)`

Get fully consistent qualifier records.

When data is a qualifier column is identical for every record in a plant part, we associate this data point with the record. If the data points for the related generator records are not identical, then nothing is associated with the record.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `record_df` | `DataFrame` | the dataframe with the record | *required* |

## `AddMaxMinAttribute`

Bases: `AddAttribute`

Add Attributes based on the maximum or minimum value of a sorted attribute.

This object adds an attribute based on the maximum or minimum of another attribute within a group of plant parts uniquely identified by their base ID columns.

### `execute(part_df, gens_mega, att_dtype, keep='first')`

Add the attribute to the plant part df based on sorting of another attribute.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `part_df` | `DataFrame` | dataframe containing records associated with one plant part. | *required* |
| `gens_mega` | `DataFrame` | a table of all of the generators with identifying columns and data columns, sliced by ownership which makes "total" and "owned" records for each generator owner. | *required* |
| `att_dtype` | `str` | Pandas data type of the new attribute | *required* |
| `keep` | `Literal['first', 'last']` | Whether to keep the first or last record in a sorted grouping of attributes. Passing in "first" indicates the new attribute is a maximum attribute. See [`pandas.DataFrame.drop_duplicates`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.drop_duplicates.html#pandas.DataFrame.drop_duplicates>). | `'first'` |

## `AddPriorityAttribute`

Bases: `AddAttribute`

Add Attributes based on a priority sorting from [`PRIORITY_ATTRIBUTES_DICT`](<#pudl.analysis.plant_parts_eia.PRIORITY_ATTRIBUTES_DICT>).

This object associates one attribute from the generators that make up a plant-part based on a sorted list within [`PRIORITY_ATTRIBUTES_DICT`](<#pudl.analysis.plant_parts_eia.PRIORITY_ATTRIBUTES_DICT>). For example, for "operational\_status" we will grab the highest level of operational status that is associated with each records' component generators. The order of operational status is defined within the method as: 'existing', 'proposed', then 'retired'. For example if a plant\_unit is composed of two generators, and one of them is "existing" and another is "retired" the entire plant\_unit will be considered "existing".

### `execute(part_df, gens_mega)`

Add the attribute to the plant-part df based on priority.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `part_df` | `DataFrame` | dataframe containing records associated with one plant part. | *required* |
| `gens_mega` | `DataFrame` | a table of all of the generators with identifying columns and data columns, sliced by ownership which makes "total" and "owned" records for each generator owner. | *required* |

## `MakeMegaGenTbl`

Compiler for a MEGA generator table with ownership integrated.

Here is how the table is compiled, step by step.

**Input Tables**

Here is an example of one plant with three generators. We will use `capacity_mw` as the data column.

```pycon
>>> mcoe = pd.DataFrame({
...     'plant_id_eia': [1, 1, 1],
...     'report_date': ['2020-01-01', '2020-01-01','2020-01-01'],
...     'generator_id': ['a', 'b', 'c'],
...     'utility_id_eia': [111, 111, 111],
...     'unit_id_pudl': [1, 1, 1],
...     'prime_mover_code': ['CT', 'CT', 'CA'],
...     'technology_description': [
...         'Natural Gas Fired Combined Cycle', 'Natural Gas Fired Combined Cycle', 'Natural Gas Fired Combined Cycle'
...     ],
...     'operational_status': ['existing', 'existing','existing'],
...     'generator_retirement_date': [pd.NA, pd.NA, pd.NA],
...     'capacity_mw': [50, 50, 100],
... }).astype({
...     'generator_retirement_date': "datetime64[ns]",
...     'report_date': "datetime64[ns]",
... })
>>> mcoe
    plant_id_eia    report_date     generator_id   utility_id_eia   unit_id_pudl    prime_mover_code              technology_description   operational_status  generator_retirement_date    capacity_mw
0              1     2020-01-01                a              111              1                  CT    Natural Gas Fired Combined Cycle             existing               NaT              50
1              1     2020-01-01                b              111              1                  CT    Natural Gas Fired Combined Cycle             existing               NaT              50
2              1     2020-01-01                c              111              1                  CA    Natural Gas Fired Combined Cycle             existing               NaT             100
```

The ownership table from EIA 860 includes one record for every owner of each generator. In this example generator `c` has two owners.

```pycon
>>> df_own_eia860 = pd.DataFrame({
...     'plant_id_eia': [1, 1, 1, 1],
...     'report_date': ['2020-01-01', '2020-01-01','2020-01-01', '2020-01-01'],
...     'generator_id': ['a', 'b', 'c', 'c'],
...     'utility_id_eia': [111, 111, 111, 111],
...     'owner_utility_id_eia': [111, 111, 111, 888],
...     'fraction_owned': [1, 1, .75, .25]
... }).astype({'report_date': "datetime64[ns]"})
>>> df_own_eia860
    plant_id_eia    report_date   generator_id      utility_id_eia  owner_utility_id_eia  fraction_owned
0              1     2020-01-01              a                 111                   111            1.00
1              1     2020-01-01              b                 111                   111            1.00
2              1     2020-01-01              c                 111                   111            0.75
3              1     2020-01-01              c                 111                   888            0.25
```

**Output Mega Generators Table**

`MakeMegaGenTbl().execute(mcoe, df_own_eia860, slice_cols=['capacity_mw'])` produces the output table `gens_mega` which includes two main sections: the generators with a "total" ownership stake for each of their owners and the generators with an "owned" ownership stake for each of their owners. For the generators that are owned 100% by one utility, the records are identical except the `ownership_record_type` column. For the generators that have more than one owner, there are two "total" records with 100% of the capacity of that generator - one for each owner - and two "owned" records with the capacity scaled to the ownership stake of each of the owner utilities - represented by `fraction_owned`.

### `id_cols_list = make_id_cols_list()`

### `execute(mcoe, own_eia860, slice_cols=SUM_COLS, validate_own_merge='one_to_many')`

Make the mega generators table with ownership integrated.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `mcoe` | `DataFrame` | generator-based mcoe table with DEFAULT\_GENS\_COLS generator attributes from [`out_eia__yearly_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-generators>) | *required* |
| `own_eia860` | `DataFrame` | ownership table from [`out_eia__yearly_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-generators>) | *required* |
| `slice_cols` | `list[str]` | list of columns to slice by ownership fraction in [`pudl.helpers.scale_by_ownership`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.scale_by_ownership>). Default is [`SUM_COLS`](<#pudl.analysis.plant_parts_eia.SUM_COLS>) | `SUM_COLS` |
| `validate_own_merge` | `MergeValidate` | how the merge between `mcoe` and `own_eia860` is to be validated via `pd.merge`. If there should be one record for each plant/generator/date in `mcoe` then the default `one_to_many` should be used. | `'one_to_many'` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | a table of all of the generators with identifying columns and data columns, sliced by ownership which makes "total" and "owned" records for each generator owner. The "owned" records have the generator's data scaled to the ownership percentage (e.g. if a 200 MW generator has a 75% stake owner and a 25% stake owner, this will result in two "owned" records with 150 MW and 50 MW). The "total" records correspond to the full plant for every owner (e.g. using the same 2-owner 200 MW generator as above, each owner will have a records with 200 MW). |

### `get_gens_mega_table(mcoe)`

Compile the main generators table that will be used as base of PPL.

This generator table will be used to compile all of the "plant-parts", so we need to ensure that any of the id columns from the other plant-parts are in this generator table as well as all of the data columns that we are going to aggregate to the various plant-parts.

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A dataframe of all of the generators there ever were and all of the data PUDL has to offer about those generators. |

### `label_operating_gens(gen_df)`

Label the operating generators.

We want to distinguish between "operating" generators (those that report as "existing" and those that retire mid-year) and everything else so that we can group the operating generators into their own plant-parts separate from retired or proposed generators. We do this by creating a new label column called "operational\_status\_pudl".

This method also adds a column called "capacity\_eoy\_mw", which is the end of year capacity of the generators. We assume that if a generator isn't "existing", its EOY capacity should be zero.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_df` | `DataFrame` | annual table of all generators from EIA. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | An annual table of all generators from EIA that operated within each reporting year. |

> [!NOTE]
>
> **Todo**
>
> This function results in warning: `PerformanceWarning: DataFrame is highly fragmented...` I expect this is because of the number of columns that are being assigned here via `.loc[:, col_to_assign]`.

### `label_operator_utility(gen_df)`

Preserve the operator utility's IDs and name before ownership is integrated.

The `utility_id_eia`, `utility_id_pudl` and `utility_name_eia` columns of the generators table identify the utility that operates each generator. Once [`pudl.helpers.scale_by_ownership`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.scale_by_ownership>) runs, those columns describe each generator's owners instead, so we stash the operator's IDs and name in dedicated columns first. Jointly owned generators typically have a single operator and several owners, and knowing who operates a generator makes it possible to reconcile ownership-scaled generation with the utility-level data reported in EIA-861. See [https://github.com/catalyst-cooperative/pudl/issues/5550](<https://github.com/catalyst-cooperative/pudl/issues/5550>)

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gen_df` | `DataFrame` | annual table of all generators from EIA, with the operator utility's `utility_id_eia`, `utility_id_pudl` and `utility_name_eia`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The same table with `operator_utility_id_eia`, `operator_utility_id_pudl` and `operator_utility_name_eia` columns added. |

## `MakePlantParts`

Compile the plant parts for the master unit list.

This object generates a master list of different "plant-parts", which are various collections of generators - i.e. units, fuel-types, whole plants, etc. - as well as various ownership arrangements. Each plant-part is included in the master plant-part table associated with each of the plant-part's owner twice - once with the data scaled to the fraction of each owners' ownership and another for a total plant-part for each owner.

This master plant parts table is generated by first creating a complete generators table - with all of the data columns we will be aggregating to different plant-part's and sliced and scaled by ownership. Then we use the complete generator table to aggregate by each of the plant-part categories. Next we add a label for each plant-part record which indicates whether or not the record is a unique grouping of generator records.

The coordinating function here is [`execute`](<#pudl.analysis.plant_parts_eia.MakePlantParts.execute>).

### `id_cols_list = make_id_cols_list()`

### `parts_to_ids = make_parts_to_ids_dict()`

### `_clean_plant_parts(plant_parts_eia)`

### `add_additional_cols(plant_parts_eia, plants_eia860, utils_eia860)`

Add additional data and id columns.

This method adds a set of either calculated columns or PUDL ID columns.

Returns:

<table>       <thead>         <tr>           <th>Type</th>           <th>Description</th>         </tr>       </thead>       <tbody>           <tr class="doc-section-item">             <td>                   <code><a class="autorefs autorefs-external" href="https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame">DataFrame</a></code>             </td>             <td>               <div class="doc-md-description">                 <p>The EIA plant parts table with these additional columns:</p> <ul> <li>utility_id_pudl +</li> <li>plant_id_pudl +</li> <li>capacity_factor +</li> <li>ownership_dupe (boolean): indicator of whether the &quot;owned&quot;   record has a corresponding &quot;total&quot; duplicate.</li> </ul>               </div>             </td>           </tr>       </tbody>     </table>

### `add_attributes(part_df, attribute_df, part_name)`

Add constant and min/max attributes to plant parts.

### `add_one_to_many(plant_parts_eia, part_name, path_to_one_to_many)`

Integrate 1:m FERC-EIA matches into the plant part list.

In the FERC:EIA manual match, more than one EIA record may be matched to a FERC record. This method reads in a .csv of one to many matches generated during the validation stage of.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `plant_parts_eia` | `DataFrame` | the master unit list table. | *required* |
| `part_name` | `Literal['plant_match_ferc1']` | should always be "plant\_match\_ferc1". | *required* |
| `path_to_one_to_many` | `Path` | a Path to the one\_to\_many csv file in `src/pudl/package_data/glue`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The EIA plant parts table with one-to-many matches aggregated as plant parts. |

### `create_one_plant_part(part_name, gens_mega)`

Create a table of attributes for one plant part.

### `execute(concatenated_plant_parts, plants_eia860, utils_eia860)`

Add 1:m matches and additional columns to concatenated plant parts.

Returns:

| Type | Description |
| --- | --- |
|  | The complete plant parts list |

## `MaxMinAttribute`

Bases: `TypedDict`

Recipe for an attribute taken from the max or min of a sorted column.

### `assign_col`

### `dtype`

### `keep`

## `PlantPart`

Plant-part table maker.

The coordinating method here is [`execute`](<#pudl.analysis.plant_parts_eia.PlantPart.execute>).

**Examples**

Below are some examples of how the main processing step in this class operates: [`PlantPart.ag_part_by_own_slice`](<#pudl.analysis.plant_parts_eia.PlantPart.ag_part_by_own_slice>). If we have a plant with four generators that looks like this:

```pycon
>>> gens_mega = pd.DataFrame({
...     'plant_id_eia': [1, 1, 1, 1],
...     'report_date': ['2020-01-01', '2020-01-01', '2020-01-01', '2020-01-01',],
...     'utility_id_eia': [111, 111, 111, 111],
...     'generator_id': ['a', 'b', 'c', 'd'],
...     'prime_mover_code': ['ST', 'GT', 'CT', 'CA'],
...     'energy_source_code_1': ['BIT', 'NG', 'NG', 'NG'],
...     'ownership_record_type': ['total', 'total', 'total', 'total',],
...     'operational_status_pudl': ['operating', 'operating', 'operating', 'operating'],
...     'capacity_mw': [400, 50, 125, 75],
... }).astype({
...     'report_date': 'datetime64[ns]',
... })
>>> gens_mega
    plant_id_eia   report_date      utility_id_eia  generator_id    prime_mover_code        energy_source_code_1    ownership_record_type   operational_status_pudl         capacity_mw
0              1    2020-01-01                 111             a                  ST                         BIT                    total                 operating                 400
1              1    2020-01-01                 111             b                  GT                          NG                    total                 operating                  50
2              1    2020-01-01                 111             c                  CT                          NG                    total                 operating                 125
3              1    2020-01-01                 111             d                  CA                          NG                    total                 operating                  75
```

This `gens_mega` table can then be aggregated by `plant`, `plant_prime_fuel`, `plant_prime_mover`, or `plant_gen`.

### `id_cols = PLANT_PARTS[part_name]['id_cols']`

### `part_name = part_name`

### `add_new_plant_name(part_df, gens_mega)`

Add plants names into the compiled plant part df.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `part_df` | `DataFrame` | dataframe containing records associated with one plant part (ex: all plant's or plant\_prime\_mover's). | *required* |
| `gens_mega` | `DataFrame` | a table of all of the generators with identifying columns and data columns, sliced by ownership which makes "total" and "owned" records for each generator owner. | *required* |

### `add_record_count_per_plant(part_df)`

Add a record count for each set of plant part records in each plant.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `part_df` | `DataFrame` | dataframe containing records associated with one plant part (ex: all plant's or plant\_prime\_mover's). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | augmented version of `part_df` with a new column named `record_count` |

### `ag_fraction_owned(part_ag)`

Calculate the fraction owned for a plant-part df.

This method takes a dataframe of records that are aggregated to the level of a plant-part (with certain `id_cols`) and appends a fraction\_owned column, which indicates the % ownership that a particular utility owner has for each aggregated plant-part record.

For partial owner records (ownership\_record\_type == "owned"), fraction\_owned is calculated based on the portion of the capacity and the total capacity of the plant. For total owner records (ownership\_record\_type == "total"), the fraction\_owned is always 1.

This method is meant to be run after [`ag_part_by_own_slice`](<#pudl.analysis.plant_parts_eia.PlantPart.ag_part_by_own_slice>).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `part_ag` | `DataFrame` |  | *required* |

### `ag_part_by_own_slice(gens_mega, sum_cols=SUM_COLS, wtavg_dict=WTAVG_DICT)`

Aggregate the plant part by separating ownership types.

There are total records and owned records in this master unit list. Those records need to be aggregated differently to scale. The "total" ownership slice is now grouped and aggregated as a single version of the full plant and then the utilities are merged back. The "owned" ownership slice is grouped and aggregated with the utility\_id\_eia, so the portions of generators created by scale\_by\_ownership will be appropriately aggregated to each plant part level.

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | pandas.DataFrame: dataframe aggregated to the level of the part\_name |

### `execute(gens_mega, sum_cols=SUM_COLS, wtavg_dict=WTAVG_DICT)`

Get a table of data aggregated by a specific plant-part.

This method will take `gens_mega` and aggregate the generator records to the level of the plant-part. This is mostly done via [`ag_part_by_own_slice`](<#pudl.analysis.plant_parts_eia.PlantPart.ag_part_by_own_slice>). Then several additional columns are added and the records are labeled as true or false granularities.

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | a table with records that have been aggregated to a plant-part. |

## `TrueGranLabeler`

Label the plant-part table records with their true granularity.

The coordinating function here is `execute`.

### `execute(ppe)`

Merge the true granularity labels onto the plant part df.

This method will add the columns `true_gran`, `appro_part_label`, and `appro_record_id_eia` to the plant parts list which denote whether each plant-part is a true or false granularity.

First the plant part list records are matched to generators. Then the matched records are sorted by the order of keys in PLANT\_PARTS and the highest granularity record for each generator is marked as the true granularity. The appropriate true granular part label and record id is then merged on to get the plant part table with true granularity labels.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `ppe` | `DataFrame` | (pd.DataFrame) The plant parts list | *required* |

## `add_record_id(part_df, id_cols, plant_part_col='plant_part', year=True)`

Add a record id to a compiled part df.

We need a standardized way to refer to these compiled records that contains enough information in the id itself that in theory we could deconstruct the id and determine which plant id and plant part id columns are associated with this record.

## `make_id_cols_list()`

Get a list of the id columns (primary keys) for all of the plant parts.

Returns:

| Name | Type | Description |
| --- | --- | --- |
| `list` | `list[Any]` | a list of the ID columns for all of the plant-parts, including `report_date` |

## `make_parts_to_ids_dict()`

Make dict w/ plant-part names (keys) to the main id column (values).

All plant-parts have 1 or 2 ID columns in [`PLANT_PARTS`](<#pudl.analysis.plant_parts_eia.PLANT_PARTS>) plant\_id\_eia and a secondary column (with the exception of the "plant" plant-part). The plant\_id\_eia column is always first, so we're going to grab the last column.

Returns:

| Type | Description |
| --- | --- |
| `dict[PlantPartName, str]` | Dictionary with plant-part names (keys) corresponding to the main ID column (value). |

## `match_to_single_plant_part(multi_gran_df, ppe, part_name='plant_gen', cols_to_keep=[], one_to_many=False)`

Match data with a variety of granularities to a single plant-part.

This method merges an input dataframe (`multi_gran_df`) containing data that has a heterogeneous set of plant-part granularities with a subset of the EIA plant-part list that has a single granularity. Currently this is only tested where the single granularity is generators. In general this will be a one-to-many merge in which values from single records in the input data end up associated with several records from the plant part list.

First, we select a subset of the full EIA plant-part list corresponding to the plant part specified by the `part_name` argument. In theory this could be the plant, generator, fuel type, etc. Currently only generators are supported. Then, we iterate over all the possible plant parts, selecting the subset of records in `multi_gran_df` that have that granularity, and merge the homogeneous subset of the plant part list that we selected above onto that subset of the input data. Each iteration uses a different set of columns to merge on -- the columns which define the primary key for the plant part being merged. Each iteration creates a separate dataframe, corresponding to a particular plant part, and at the end they are all concatenated together and returned.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `multi_gran_df` | `DataFrame` | a data table where all records have been linked to EIA plant-part list but they may be heterogeneous in its plant-part granularities (i.e. some records could be of `plant` plant-part type while others are `plant_gen` or `plant_prime_mover`). All of the plant-part list columns need to be present in this table. | *required* |
| `ppe` | `DataFrame` | the EIA plant-part list. | *required* |
| `part_name` | `PlantPartName` | name of the single plant part to match to. Must be a key in PLANT\_PARTS dictionary. | `'plant_gen'` |
| `cols_to_keep` | `list[str]` | columns from the original data `multi_gran_df` that you want to show up in the output. These should not be columns that show up in the `ppe`. | `[]` |
| `one_to_many` | `bool` | boolean (False by default). If True, add `plant_match_ferc1` into plant parts list. | `False` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A dataframe in which records correspond to `part_name` (in the current implementation: the records all correspond to EIA generators!). This is an intermediate table that cannot be used directly for analysis because the data columns from the original dataset are duplicated and still need to be scaled up/down. |

## `out_eia__yearly_assn_plant_parts_plant_gen(out_eia__yearly_plant_parts)`

Build association table between EIA plant parts and EIA generators.

In order to easily determine what generator records are associated with every plant part record, we made this association table. This table associates every plant part record (identified as `record_id_eia`) to the possibly many 'plant\_gen' records (identified as `record_id_eia_plant_gen`).

## `out_eia__yearly_generators_by_ownership(out_eia__yearly_generators, out_eia860__yearly_ownership)`

Create mega generators table asset.

## `out_eia__yearly_plant_parts(out_eia__yearly_plants, out_eia__yearly_utilities, **part_dfs)`

Create plant parts list asset by concatenating all plant-part assets.

## `plant_part_asset_factory(part_name)`

Asset factory to create assets for each individual plant part.

## `plant_parts_eia_distinct(plant_parts_eia)`

Get the EIA plant\_parts with only the unique granularities.

Read in the pickled dataframe or generate it from the full PPE. Get only the records of the PPE that are "true granularities" and those which are not duplicates based on their ownership so the FERC to EIA matching model doesn't get confused as to which option to pick if there are many records with duplicate data.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `plant_parts_eia` | `DataFrame` | EIA plant parts table. | *required* |

## `reassign_id_ownership_dupes(plant_parts_eia)`

Reassign the record\_id for the records that are labeled ownership\_dupe.

This function is used after the EIA plant-parts table is created.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `plant_parts_eia` | `DataFrame` | EIA plant parts table. | *required* |
