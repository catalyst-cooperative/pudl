# `pudl.transform.eia861`

Module to perform data cleaning functions on EIA861 data tables.

All transformations include:

- Replace . values with NA.

## `BA_ID_NAME_FIXES = pd.DataFrame([('2001-01-01', 40577, 99999, 'Multiple Control Areas'), ('2002-01-01', 40577, 99999, 'Multiple Control Areas'), ('2002-01-01', 2759, 13781, 'Xcel Energy'), ('2002-01-01', 1004, 40604, 'Heartland Consumer Power Dist.'), ('2002-01-01', 5659, 20847, 'Wisconsin Electric Power'), ('2002-01-01', 5588, 9417, 'Interstate Power & Light'), ('2002-01-01', 6112, 9417, 'INTERSTATE POWER & LIGHT'), ('2002-01-01', 6138, 13781, 'Xcel Energy'), ('2002-01-01', 6276, pd.NA, 'Vectren Energy Delivery'), ('2002-01-01', 6501, 9417, 'Interstate Power and Light'), ('2002-01-01', 6579, 4716, 'Dairyland Power Coop'), ('2002-01-01', 6848, pd.NA, pd.NA), ('2002-01-01', 7140, 18195, 'Southern Co Services Inc'), ('2002-01-01', 7257, 22500, 'Westar Energy'), ('2002-01-01', 7444, 14232, 'Minnkota Power Cooperative'), ('2002-01-01', 8490, 22500, 'Westar'), ('2002-01-01', 8632, 12825, 'NorthWestern Energy'), ('2002-01-01', 8770, 22500, 'Westar Energy'), ('2002-01-01', 8796, 13434, 'ISO New England'), ('2002-01-01', 9699, pd.NA, 'Tri-State G&T'), ('2002-01-01', 10040, 13781, 'Xcel Energy'), ('2002-01-01', 10171, 56669, 'Midwest Indep System Operator'), ('2002-01-01', 11053, 9417, 'INTERSTATE POWER & LIGHT'), ('2002-01-01', 11148, 2775, 'California ISO'), ('2002-01-01', 11522, 1, 'Maritimes-Canada'), ('2002-01-01', 11731, 13781, 'XCEL Energy'), ('2002-01-01', 11788, 9417, 'Interstate Power & Light'), ('2002-01-01', 12301, 14232, 'Minnkota Power Cooperative'), ('2002-01-01', 12698, 20391, 'Aquila Networks - MPS'), ('2002-01-01', 12706, 18195, 'Southern Co Services Inc'), ('2002-01-01', 3258, 9417, 'Interstate Power & Light'), ('2002-01-01', 3273, 15473, 'Public Regulatory Commission'), ('2002-01-01', 3722, 9417, 'Interstate Power and Light'), ('2002-01-01', 1417, 12825, 'NorthWestern Energy'), ('2002-01-01', 1683, 12825, 'Northwestern Energy'), ('2002-01-01', 1890, 5416, 'Duke Energy Corporation'), ('2002-01-01', 4319, 20447, 'Okla. Municipal Pwr. Authority'), ('2002-01-01', 18446, 9417, 'Interstate Power and Light'), ('2002-01-01', 19108, pd.NA, 'NC Rural Electrification Auth.'), ('2002-01-01', 19545, 28503, 'Western Area Power Admin'), ('2002-01-01', 12803, 18195, 'Southern Illinois Power'), ('2002-01-01', 13382, 8283, 'Harrison County Rural Electric'), ('2002-01-01', 13423, 829, 'Town of New Carlisle'), ('2002-01-01', 13815, 13781, 'Xcel Energy'), ('2002-01-01', 14649, 18195, 'GSOC (Georgia System Operation'), ('2002-01-01', 15672, 924, 'Associated Electric Coop Inc'), ('2002-01-01', 16023, 9417, 'Interstate Power and Light'), ('2002-01-01', 16463, pd.NA, 'Central Louisiana Electric Co.'), ('2002-01-01', 16922, 22500, 'Westar Energy'), ('2002-01-01', 16992, 9417, 'Interstate Power and Light'), ('2002-01-01', 17643, 924, 'Associated Electric Coop Inc'), ('2002-01-01', 17706, 9417, 'Interstate Power & Light'), ('2002-01-01', 20811, 19876, 'Dominion NC Power'), ('2002-01-01', 3227, 15466, 'Xcel Energy'), ('2002-01-01', 20227, 14063, 'OG&E'), ('2002-01-01', 17787, 13337, 'Mun. Energy Agcy of Nebraska'), ('2002-01-01', 19264, 17718, 'Excel Energy'), ('2002-01-01', 11701, 19578, 'We Energies'), ('2002-01-01', 28802, 14725, 'PJM Interconnection'), ('2002-01-01', 20546, 1692, 'Big Rivers Electric Corp.'), ('2002-01-01', 6223, 1, 'Maritimes-Canada'), ('2002-01-01', 14405, 19876, 'VA Power'), ('2002-01-01', 14405, 14725, 'PJM'), ('2002-01-01', 12698, 20391, 'Aquila Networks - L&P'), ('2002-01-01', 16267, 12698, 'Aquila'), ('2002-01-01', 15871, 5723, 'ERC of Texas'), ('2002-01-01', 6753, 28503, 'Regional Office'), ('2002-01-01', 5571, 14328, 'Pacific Gas and Electric Co.'), ('2002-01-01', 367, pd.NA, 'Western Area Power Admin'), ('2002-01-01', 3247, 13501, 'NYISO'), ('2002-01-01', 11014, 5723, 'Ercot'), ('2002-01-01', 20845, 12427, 'Michigan Power Pool 12427'), ('2002-01-01', 17267, pd.NA, 'Watertown, SD'), ('2002-01-01', 12811, pd.NA, 'First Energy Corp.'), ('2002-01-01', 17368, 13501, 'NYISO'), ('2002-01-01', 5877, 13501, 'NYISO'), ('2002-01-01', 3240, pd.NA, 'Pacific NW Generating Cooperat'), ('2002-01-01', 3037, pd.NA, 'Trans Electric'), ('2002-01-01', 12199, 28503, 'WAPA-Rocky Mountain'), ('2002-01-01', 8936, 14378, 'Pacificorp'), ('2002-01-01', 40604, pd.NA, 'Watertown, SD Office'), ('2002-01-01', 19108, pd.NA, 'USDA- Rural Utility Service'), ('2002-01-01', 8199, 20391, 'Aquila'), ('2002-01-01', 12698, 20391, 'Aquila Networks - WPC'), ('2002-01-01', 12698, 20391, 'Aquila Networks - WPK'), ('2002-01-01', 20387, 14725, 'PJM West'), ('2002-01-01', 588, 20447, 'Western Farmers Elec Coop Inc'), ('2002-01-01', 17561, 5723, 'ERCOT ISO'), ('2002-01-01', 17320, 13781, 'Xcel Energy'), ('2002-01-01', 13676, 17716, 'Southwestern Power Admin.'), ('2002-01-01', 5703, 13501, 'NTISO'), ('2002-01-01', 113, 13501, 'NYISO'), ('2002-01-01', 4486, pd.NA, 'REMC of Western Indiana'), ('2002-01-01', 1039, 13501, 'NYISO'), ('2002-01-01', 5609, pd.NA, 'NMISA'), ('2002-01-01', 3989, pd.NA, 'WAPA'), ('2002-01-01', 13539, 13501, 'NY Independent System Operator'), ('2002-01-01', 15263, 14725, 'PJM West'), ('2002-01-01', 12796, 14725, 'PJM West'), ('2002-01-01', 3539, 13434, 'ISO New England'), ('2002-01-01', 3575, 13434, 'ISO New England'), ('2002-01-01', 3559, 13434, 'ISO New England'), ('2002-01-01', 18193, pd.NA, pd.NA), ('2002-01-01', 838, 3413, 'Chelan PUD'), ('2002-01-01', 1049, 1738, 'Bonneville'), ('2002-01-01', 9248, 14725, 'PJM'), ('2002-01-01', 15026, 803, 'APS Control Area'), ('2002-01-01', 798, 16572, 'Salt River Project'), ('2002-01-01', 5603, 13501, 'ISO - NEW YORK'), ('2002-01-01', 12260, 19876, 'Dominion Virginia Power'), ('2002-01-01', 14788, 17716, 'Southwest Power Administration'), ('2002-01-01', 12909, 22500, 'Westar Energy'), ('2002-01-01', 5605, 9417, 'Interstate Power and Light'), ('2002-01-01', 10908, 9417, 'Interstate Power and Light'), ('2003-01-01', 3258, 9417, 'Interstate Power & Light'), ('2003-01-01', 6501, 9417, 'Interstate Power & Light'), ('2003-01-01', 10650, 9417, 'Interstate Power & Light'), ('2003-01-01', 16992, 9417, 'Interstate Power & Light'), ('2003-01-01', 3722, 9417, 'Interstate Power & Light'), ('2003-01-01', 11788, 9417, 'Interstate Power & Light'), ('2003-01-01', 5588, 9417, 'Interstate Power & Light'), ('2003-01-01', 11053, 9417, 'Interstate Power & Light'), ('2003-01-01', 16023, 9417, 'Interstate Power & Light'), ('2003-01-01', 17706, 9417, 'Interstate Power & Light'), ('2003-01-01', 18446, 9417, 'Interstate Power & Light'), ('2004-01-01', 5309, 18195, 'Southern Company Services Inc'), ('2004-01-01', 192, 192, 'Ryant T. Rose'), ('2004-01-01', 6501, 9417, 'Interstate Power & Light'), ('2004-01-01', 16992, 9417, 'Interstate Power & Light'), ('2004-01-01', 8192, 14725, 'PJM-West'), ('2004-01-01', 192, 192, 'Phillip K. Peter, Sr.'), ('2004-01-01', 192, 192, 'Nelson Kinegak'), ('2004-01-01', 1004, 40604, 'Heartland Consumer Power Dist.'), ('2004-01-01', 3258, 9417, 'Interstate Power & Light'), ('2004-01-01', 3722, 9417, 'Interstate Power & Light'), ('2004-01-01', 19879, pd.NA, 'Kevin Smalls St Croix Districe'), ('2004-01-01', 11788, 9417, 'Interstate Power & Light'), ('2004-01-01', 4191, 13434, 'NEISO'), ('2004-01-01', 10650, 9417, 'Interstate Power & Light'), ('2004-01-01', 11053, 9417, 'Interstate Power & Light'), ('2004-01-01', 18446, 9417, 'Interstate Power & Light'), ('2004-01-01', 27000, pd.NA, 'Multiple Operators'), ('2004-01-01', 19879, pd.NA, 'Corey Hodge - St Thomass/St Jo'), ('2004-01-01', 13382, 8283, 'Harrison County Rural Electric'), ('2004-01-01', 10784, pd.NA, 'Hawkeye Tri-county REC'), ('2004-01-01', 16922, pd.NA, 'The Brown Atchison Electric Co'), ('2004-01-01', 15026, 803, 'APS Control Area'), ('2005-01-01', 192, 192, 'Ryant T. Rose'), ('2005-01-01', 192, 192, 'Phillip K. Peter, Sr.'), ('2005-01-01', 192, 182, 'Nelson Kinegak'), ('2005-01-01', 3258, 9417, 'Interstate Power & Light'), ('2005-01-01', 1004, 40604, 'Heartland Consumer Power Dist.'), ('2005-01-01', 5309, 18195, 'Southern Company Services Inc'), ('2005-01-01', 6501, 9417, 'Interstate Power & Light'), ('2005-01-01', 10623, 6455, 'Florida Power Corp'), ('2005-01-01', 10650, 9417, 'Interstate Power & Light'), ('2005-01-01', 13382, 8283, 'Harrison County Rural Electric'), ('2005-01-01', 16922, pd.NA, 'The Brown Atchison Electric Co'), ('2005-01-01', 3722, 9417, 'Interstate Power & Light'), ('2005-01-01', 4191, 13434, 'NEISO'), ('2005-01-01', 11788, 9417, 'Interstate Power & Light'), ('2005-01-01', 8192, 14725, 'PJM-West'), ('2005-01-01', 11053, 9417, 'Interstate Power & Light'), ('2005-01-01', 13815, 13781, 'Northern States Power Co'), ('2005-01-01', 15026, 803, 'APS Control Area'), ('2005-01-01', 18446, 9417, 'Interstate Power & Light'), ('2005-01-01', 19879, pd.NA, 'Kevin Smalls St Croix Districe'), ('2005-01-01', 19879, pd.NA, 'Corey Hodge - St Thomass/St Jo'), ('2005-01-01', 27000, pd.NA, 'Multiple Operators'), ('2005-01-01', 10610, 13501, 'ISO New York'), ('2006-01-01', 10610, 13501, 'ISO New York'), ('2008-01-01', 10610, 13501, 'ISO New York'), ('2009-01-01', 10610, 13501, 'ISO New York'), ('2010-01-01', 6389, 3755, 'Cleveland Electric Illum Co'), ('2010-01-01', 6389, 13998, 'Ohio Edison Co'), ('2010-01-01', 6389, 18997, 'Toledo Edison Co'), ('2010-01-01', 6949, 10000, 'Kansas City Power & Light Co'), ('2010-01-01', 14127, 14127, 'Omaha Public Power District'), ('2010-01-01', 11196, 13434, 'ISO New England'), ('2010-01-01', 97, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 3258, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 3405, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 3755, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 7292, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 8847, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 11701, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 13032, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 13998, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 14716, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 17141, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 18997, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 21249, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 40582, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 54862, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 56162, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 56496, 56669, 'Midwest Independent System Operator'), ('2010-01-01', 10610, 13501, 'ISO New York'), ('2011-01-01', 1968, 56669, 'Midwest Independent System Operator'), ('2011-01-01', 20806, 56669, 'Midwest Independent System Operator'), ('2011-01-01', 29296, 56669, 'Midwest Independent System Operator'), ('2012-01-01', 1968, 56669, 'Midwest Independent System Operator'), ('2012-01-01', 20806, 56669, 'Midwest Independent System Operator'), ('2012-01-01', 29296, 56669, 'Midwest Independent System Operator')], columns=['report_date', 'utility_id_eia', 'balancing_authority_id_eia', 'balancing_authority_name_eia']).assign(report_date=lambda x: pd.to_datetime(x.report_date)).pipe(apply_pudl_dtypes, field_namespace='eia').dropna(subset=['report_date', 'balancing_authority_name_eia', 'utility_id_eia']).set_index(['report_date', 'balancing_authority_name_eia', 'utility_id_eia'])`

## `BA_NAME_FIXES = pd.DataFrame([('Omaha Public Power District', 14127, 'OPPD'), ('Kansas City Power & Light Co', 10000, 'KCPL'), ('Toledo Edison Co', 18997, pd.NA), ('Ohio Edison Co', 13998, pd.NA), ('Cleveland Electric Illum Co', 3755, pd.NA)], columns=['balancing_authority_name_eia', 'balancing_authority_id_eia', 'balancing_authority_code_eia'])`

## `NERC_NUMERIC_CODES = {25470: 'MRO'}`

## `NERC_SPELLCHECK = {'GUSTAVUSAK': 'ASCC', 'AK': 'ASCC', 'HI': 'HICC', 'ERCTO': 'ERCOT', 'RFO': 'RFC', 'RF': 'RFC', 'REC': 'RFC', 'SSP': 'SPP', 'VACAR': 'SERC', 'GATEWAY': 'SERC', 'TERR': 'GU', 'TX': 'TRE', 'NY': 'NPCC', 'NEW': 'NPCC', 'YORK': 'NPCC', 'MISE': 'MISO'}`

## `_YN_TO_BOOL = {'Y': True, 'X': True, 'N': False, True: True, False: False}`

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_check_for_dupes(df, df_name, subset)`

## `_combine_88888_values(df, idx_cols)`

Combine the data associated with 88888 utility\_id\_values.

This function sums the numeric columns (see [`_is_numeric_valued`](<#pudl.transform.eia861._is_numeric_valued>)) of rows with a utility\_id\_eia of 88888 into a single row per primary key. Null values are treated as compatible with non-null values: they are ignored when summing numeric columns (a column that is null in every row of a group stays null rather than becoming zero), and they don't conflict with the single non-null value of a non-numeric column (which includes booleans). If a non-numeric column has more than one distinct non-null value within a primary key, the rows are impossible to combine. E.g.: boolean columns where one value is Y and the other is N. In that case only the first row (after sorting) is kept and its numeric values are not summed. This results in a small loss of data, but is necessary to ensure that the primary key remains unique.

There's a similar de-duplication process happening in the `_tidy_class_dfs` function, but the procedure for 88888 has been abstracted out here to avoid confusion and the ability to treat these cases differently. The 88888 utility\_id\_eia values are known withholdings whereas the duplicate primary key rows are unknown data quality issues.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | The dataframe to process. | *required* |
| `idx_cols` | `list[str]` | The index (primary key) columns of the input dataframe. They must identify unique records in the input data. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A dataframe with the combined or dropped 88888 utility\_id\_eia values and unique pks. |

## `_compare_nerc_physical_w_nerc_operational(df)`

Show df rows where physical NERC region does not match operational region.

In the Utility Data table, there is the 'nerc\_region' index column, otherwise interpreted as nerc region in which the utility is physically located and the 'nerc\_regions\_of\_operation' column that depicts the nerc regions the utility operates in. In most cases, these two columns are the same, however there are certain instances where this is not true. There are also instances where a utility operates in multiple nerc regions in which case one row will match and another row will not. The output of this function in a table that shows only the utilities where the physical nerc region does not match the operational region ever, meaning there is no additional row for the same utility during the same year where there is a match between the cols.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | core\_eia861\_\_yearly\_utility\_data\_nerc table. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A DataFrame with rows for utilities where NO listed operating nerc region matches the "physical location" nerc region column that's a part of the index. |

## `_compare_totals(data_cols, idx_cols, class_type, df_name)`

Compare reported totals with sum of component columns.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `data_cols` | `DataFrame` | A DataFrame containing only the columns with normalized information. | *required* |
| `idx_cols` | `list` | A list of the primary keys for the given denormalized DataFrame. | *required* |
| `class_type` | `str` | The name (either 'customer\_class' or 'tech\_class') of the column for which you'd like to compare totals to components. | *required* |
| `df_name` | `str` | The name of the dataframe. | *required* |

## `_core_eia861__balancing_authority(raw_eia861__balancing_authority)`

Transform the EIA 861 Balancing Authority table.

Transformations include:

- Fill in balancing authority IDs based on date, utility ID, and BA Name.
- Backfill balancing authority codes based on BA ID.
- Fix BA code and ID typos.
- Combine 88888 utility ID EIA rows with duplicate primary keys.
- Remove 88888 utility ID EIA rows with duplicate primary keys containing distinct, non-consolidateable qualitative information. See \_combine\_88888\_values and \_pre\_process for details.

## `_dedupe_cols_agg(data_dupes, df_name, idx_cols, class_type)`

Sum numeric duplicates and keep non-null value for non-numeric columns.

## `_drop_dupes(df, df_name, subset)`

## `_filter_class_cols(df, class_list)`

## `_filter_non_class_cols(df, class_list)`

## `_harvest_associations(dfs, cols)`

Compile all unique, non-null combinations of values `cols` within `dfs`.

Find all unique, non-null combinations of the columns `cols` in the dataframes `dfs` within records that are selected by `query`. All of `cols` must be present in each of the `dfs`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `dfs` | `list[DataFrame]` | DataFrames to search for unique combinations of values. | *required* |
| `cols` | `list[str]` | Columns within which to find unique, non-null combinations of values. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | if no associations for cols are found in dfs. |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A dataframe containing all the unique, non-null combinations of values found in `cols`. |

## `_is_numeric_valued(col)`

Whether a column holds numbers (or nothing but nulls), whatever its dtype.

The raw EIA-861 spreadsheets mark missing values with placeholders like `"."`, so columns of numbers are often read as `object`. Pandas 2 happened to downcast many of them to `float64` when the placeholders were replaced, but pandas 3 does not, so the dtype alone can't be trusted to say whether a column should be summed. Booleans (numpy and nullable) are not numeric.

## `_make_yn_bool(col)`

Turn Y/N reporting in a series into nullable booleans.

Codes are matched case-insensitively. `Y` and `X` (a checked box) are `True` and `N` is `False`. Existing booleans are kept and nulls stay null. To convert a dataframe, use `df.apply(_make_yn_bool)`.

Raises:

| Type | Description |
| --- | --- |
| `AssertionError` | if there are non-null values that are not Y, X, N or a boolean. |

## `_pct_to_mw(df, pct_col)`

Turn pct col into mw capacity using total capacity col.

## `_post_process(df, name=None)`

Post-processing applied to all EIA-861 dataframes.

## `_pre_process(df, idx_cols)`

Pre-processing applied to all EIA-861 dataframes.

- Standardize common NA values found in EIA spreadsheets.
- Drop the `early_release` column, which only contains non-null values when the data is an early release, and we extract this information from the filenames, as it's uniform across the whole dataset.
- Convert report\_year column to report\_date.
- If we've gotten an empty dataframe, make sure it has a data\_maturity column.

## `_thousand_to_one(df_object)`

Turn reporting in thousands of dollars to regular dollars for df or series.

## `_tidy_class_dfs(df, df_name, idx_cols, class_list, class_type, keep_totals=False)`

Stack multiple data columns and create a categorical column for filtering.

Many EIA-861 tables are reported in a wide format, with several columns reporting the same type of value, but within different categories. E.g. electricity sales by customer class, with each customer class in a separate column, and separate sets of customer class columns for the dollar value of sales, and the MWh of electricity sold.

This function takes those groups of columns and stacks each of them into a single data column creating another categorical column describing the class to which each record pertains.

Non-data columns are separated before the reshaping, and recombined with the reshaped data after the fact, broadcasting their values across all of the records that they pertain to.

This function also checks for duplicate primary key values in the reshaped data, and consolidates them by summing the data values.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | The dataframe containing the data to be reshaped. | *required* |
| `df_name` | `str` | A string describing the dataframe, for logging. | *required* |
| `idx_cols` | `list[str]` | The index (primary key) columns of the input dataframe. They must identify unique records in the input data. | *required* |
| `class_list` | `list[str]` | List of values which will ultimately be found in the `class_type` column, and which should initially be found as suffixes on the names of the columns to be reshaped. | *required* |
| `class_type` | `str` | The name of the categorical column produced by the reshaping. | *required* |
| `keep_totals` | `bool` | If True, retain total values which are the sum of all the categories. If False (the default) these duplicative rows are dropped. In either case the totals are checked using [`_compare_totals`](<#pudl.transform.eia861._compare_totals>) and logging output is generated at the DEBUG level. | `False` |

Returns:

| Type | Description |
| --- | --- |
| `tuple[DataFrame, list[str]]` | A tuple of a tidier long-form version of the input dataframe, and the primary key columns of that dataframe (`idx_cols` plus `class_type`). |

## `add_backfilled_ba_code_column(df, by_cols)`

Make a backfilled Balancing Authority Code column based on codes in later years.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` |  | table with columns: `balancing_authority_code_eia`, `report_date` and all `by_cols` | *required* |
| `by_cols` | `list[str]` | list of columns to use as `by` argument in [`pandas.DataFrame.groupby`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.groupby.html#pandas.DataFrame.groupby>) | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | pandas.DataFrame: An altered version of `df` with an additional column `balancing_authority_code_eia_bfilled` |

## `backfill_ba_codes_by_ba_id(df)`

Fill in missing BA Codes by backfilling based on BA ID.

> [!NOTE]
>
> The BA Code to ID mapping can change from year to year. If a Balancing Authority is bought by another entity, the code may change, but the old EIA BA ID will be retained.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame` | The transformed EIA 861 Balancing Authority dataframe (core\_eia861\_\_yearly\_balancing\_authority). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | pandas.DataFrame: The core\_eia861\_\_yearly\_balancing\_authority dataframe, but with many fewer NA values in the balancing\_authority\_code\_eia column. |

## `clean_nerc(nerc_df, idx_cols)`

Clean NERC region entries.

This function examines reported NERC regions and makes sure the output column of the same name has reliable, singular NERC region acronyms. To do so, this function identifies entries where there are two or more NERC regions specified in a single cell (such as SPP & ERCOT) and makes a standardized hybrid entry separated by an underscore (e.g., FRCC\_SERC). It also converts non-recognized reported NERC regions to 'UNK'.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `nerc_df` | `DataFrame` | A DataFrame with the column 'nerc\_region' to be cleaned. | *required* |
| `idx_cols` | `list[str]` | A list of the primary keys and `nerc_region`. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A DataFrame with correct and clean NERC regions. |

## `core_demand_side_management_eia861(raw_eia861__demand_side_management)`

Transform the EIA 861 Demand Side Management table.

In 2013, the EIA changed the contents of the 861 form so that information pertaining to demand side management was no longer housed in a single table, but rather two separate ones pertaining to energy efficiency and demand response. While the pre and post 2013 tables contain similar information, one column in the pre-2013 demand side management table may not have an obvious column equivalent in the post-2013 energy efficiency or demand response data. We've addressed this by keeping the demand side management and energy efficiency and demand response tables separate. Use the DSM table for pre 2013 data and the EE / DR tables for post 2013 data. Despite the uncertainty of comparing across these years, the data are similar and we hope to provide a cohesive dataset in the future with all years and comparable columns combined.

Transformations include:

- Clean up NERC codes and ensure one per row.
- Remove has\_demand\_side\_management and data\_observed columns (they are all the same).
- Tidy subset of the data by customer class.
- Convert Y/N columns to booleans.
- Convert 1000s of dollars into dollars.

## `core_distributed_generation_eia861(raw_eia861__distributed_generation)`

Transform the EIA 861 Distributed Generation table.

Transformations include:

- Map full spelling onto code values.
- Convert pre-2010 percent values in mw values.
- Remove total columns calculable with other fields.
- Tidy subset of the data by tech class.
- Tidy subset of the data by fuel class.

## `core_eia861__assn_balancing_authority(**dfs)`

Compile a balancing authority, utility, state association table.

For the years up through 2012, the only BA-Util information that's available comes from the core\_eia861\_\_yearly\_balancing\_authority table, and it does not include any state-level information. However, there is utility-state association information in the core\_eia861\_\_yearly\_sales and other data tables.

For the years from 2013 onward, there's explicit BA-Util-State information in the data tables (e.g. [`core_eia861__yearly_sales`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-sales>)). These observed associations can be compiled to give us a picture of which BA-Util-State associations exist. However, we need to merge in the balancing authority IDs since the data tables only contain the balancing authority codes.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `dfs` | `DataFrame` | A dictionary of transformed EIA 861 dataframes. This must include any dataframes from which we want to compile BA-Util-State associations, which means this function has to be called after all the basic transform functions that depend on only a single raw table. | `{}` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | An association table describing the annual linkages between balancing authorities, states, and utilities. Becomes [`core_eia861__assn_balancing_authority`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-assn-balancing-authority>). |

## `core_eia861__assn_utility(**data_dfs)`

Harvest a Utility-Date-State Association Table.

## `core_eia861__yearly_advanced_metering_infrastructure(raw_eia861__advanced_metering_infrastructure)`

Transform the EIA 861 Advanced Metering Infrastructure table.

Transformations include:

- Tidy data by customer class.
- Drop total\_meters columns (it's calculable with other fields).

## `core_eia861__yearly_balancing_authority(_core_eia861__balancing_authority)`

Finish the normalization of the core\_eia861\_\_yearly\_balancing\_authority table.

The [`core_eia861__assn_balancing_authority`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-assn-balancing-authority>) table depends on information that is only available in the UN-normalized form of the [`core_eia861__yearly_balancing_authority`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-balancing-authority>) table, and also on having access to a bunch of transformed data tables, so it can compile the observed combinations of report dates, balancing authorities, states, and utilities. This means that we have to hold off on the final normalization of the [`core_eia861__yearly_balancing_authority`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-balancing-authority>) table until the rest of the transform process is over.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `_core_eia861__balancing_authority` | `DataFrame` | A cleaned up version of the originally reported balancing authority table. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The final, normalized version of the [`core_eia861__yearly_balancing_authority`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-balancing-authority>) table, linking together balancing authorities and utility IDs by year, but without information about what states they were operating in (which is captured in [`core_eia861__assn_balancing_authority`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-assn-balancing-authority>)). |

## `core_eia861__yearly_demand_response(raw_eia861__demand_response)`

Transform the EIA 861 Demand Response table.

Transformations include:

- Fill in NA balancing authority codes with UNK (because it's part of the primary key).
- Tidy subset of the data by customer class.
- Drop duplicate rows based on primary keys.
- Convert 1000s of dollars into dollars.

## `core_eia861__yearly_distribution_systems(raw_eia861__distribution_systems)`

Transform the EIA 861 Distribution Systems table.

- No additional transformations.

## `core_eia861__yearly_dynamic_pricing(raw_eia861__dynamic_pricing)`

Transform the EIA 861 Dynamic Pricing table.

Transformations include:

- Tidy subset of the data by customer class.
- Convert Y/N columns to booleans.
- Combine 88888 utility ID EIA rows with duplicate primary keys.
- Remove 88888 utility ID EIA rows with duplicate primary keys containing distinct, non-consolidateable qualitative information. See \_combine\_88888\_values and \_pre\_process for details.

## `core_eia861__yearly_energy_efficiency(raw_eia861__energy_efficiency)`

Transform the EIA 861 Energy Efficiency table.

Transformations include:

- Tidy subset of the data by customer class.
- Drop website column (almost no valid information).
- Convert 1000s of dollars into dollars.

## `core_eia861__yearly_green_pricing(raw_eia861__green_pricing)`

Transform the EIA 861 Green Pricing table.

Transformations include:

- Tidy subset of the data by customer class.
- Convert 1000s of dollars into dollars.

## `core_eia861__yearly_mergers(raw_eia861__mergers)`

Transform the EIA 861 Mergers table.

## `core_eia861__yearly_reliability(raw_eia861__reliability)`

Transform the EIA 861 Reliability table.

Transformations include:

- Tidy subset of the data by reliability standard.
- Convert Y/N columns to booleans.
- Map full spelling onto code values.
- Drop duplicate rows.

## `core_eia861__yearly_sales(raw_eia861__sales)`

Transform the EIA 861 Sales table.

Transformations include:

- Tidy data by customer class.
- Drop primary key duplicates.
- Convert 1000s of dollars into dollars.
- Convert data\_observed field I/O into boolean.
- Map full spelling onto code values.
- Combine 88888 utility ID EIA rows with duplicate primary keys.
- Remove 88888 utility ID EIA rows with duplicate primary keys containing distinct, non-consolidateable qualitative information. See \_combine\_88888\_values and \_pre\_process for details.

## `core_eia861__yearly_service_territory(raw_eia861__service_territory, _core_censuspep__yearly_geocodes)`

Transform the EIA 861 utility service territory table.

Transformations include:

- Homogenize spelling of county names.
- Add field for state/county FIPS code.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_eia861__service_territory` | `DataFrame` | Raw EIA-861 utility service territory dataframe. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | The cleaned utility service territory dataframe. |

## `core_eia861__yearly_short_form(raw_eia861__short_form)`

Transform the EIA 861 Short Form table.

Transformations include:

- Drop primary key duplicates.
- Convert N/Y values to boolean
- Change NA BA codes to 'UNK'

## `core_net_metering_eia861(raw_eia861__net_metering)`

Transform the EIA 861 Net Metering table.

Transformations include:

- Tidy subset of the data by customer class.
- Tidy subset of the data by tech class.

## `core_non_net_metering_eia861(raw_eia861__non_net_metering)`

Transform the EIA 861 Non-Net Metering table.

Transformations include:

- Drop duplicate rows.
- Tidy subset of the data by customer class.
- Tidy subset of the data by tech class.

## `core_operational_data_eia861(raw_eia861__operational_data)`

Transform the EIA 861 Operational Data table.

Transformations include:

- Remove rows with NA utility id.
- Clean up NERC codes and ensure one per row.
- Convert data\_observed field I/O into boolean.
- Tidy subset of the data by revenue class.
- Convert 1000s of dollars into dollars.
- Combine 88888 utility ID EIA rows with duplicate primary keys.
- Remove 88888 utility ID EIA rows with duplicate primary keys containing distinct, non-consolidateable qualitative information. See \_combine\_88888\_values and \_pre\_process for details.

## `core_utility_data_eia861(raw_eia861__utility_data)`

Transform the EIA 861 Utility Data table.

Transformations include:

- Clean up NERC codes and ensure one per row.
- Tidy subset of the data by NERC region.
- Tidy subset of the data by RTO.
- Convert Y/N columns to booleans.
- Combine 88888 utility ID EIA rows with duplicate primary keys.
- Remove 88888 utility ID EIA rows with duplicate primary keys containing distinct, non-consolidateable qualitative information. See \_combine\_88888\_values and \_pre\_process for details.
