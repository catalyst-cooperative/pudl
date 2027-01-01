# `pudl.analysis.timeseries_cleaning`

Screen timeseries for anomalies and impute missing and anomalous values.

For a narrative discussion of these methods aimed at data users, see [Timeseries Imputation](<https://docs.catalyst.coop/pudl/en/latest/methodology/timeseries_imputation.html>).

The screening methods were originally designed to identify unrealistic data in the electricity demand timeseries reported in [EIA Form 930 – Hourly and Daily Balancing Authority Operations Report](<https://docs.catalyst.coop/pudl/en/latest/data_sources/eia930.html>), and we have also applied them to demand data from [FERC Form 714 – Annual Electric Balancing Authority Area and Planning Area Report](<https://docs.catalyst.coop/pudl/en/latest/data_sources/ferc714.html>).

Screening methods are adapted from code written and maintained by:

- [Tyler Ruggles](<https://github.com/truggles>)
- [Alicia Wongel](<https://github.com/awongel>)
- [Greg Schivley](<https://github.com/gschivley>)
- [David Farnham](<https://github.com/d-farnham>)

And described at:

- [https://doi.org/10.1038/s41597-020-0483-x](<https://doi.org/10.1038/s41597-020-0483-x>)
- [https://zenodo.org/record/3737085](<https://zenodo.org/record/3737085>)
- [https://github.com/truggles/EIA\_Cleaned\_Hourly\_Electricity\_Demand\_Code](<https://github.com/truggles/EIA_Cleaned_Hourly_Electricity_Demand_Code>)

The imputation methods were designed for multivariate time series forecasting. They are adapted from code published by [Xinyu Chen](<https://xinychen.github.io/>) and described at:

- [https://arxiv.org/abs/2006.10436](<https://arxiv.org/abs/2006.10436>)
- [https://arxiv.org/abs/2008.03194](<https://arxiv.org/abs/2008.03194>)
- [https://github.com/xinychen/tensor-learning](<https://github.com/xinychen/tensor-learning>)

## `STANDARD_UTC_OFFSETS = {'Pacific/Honolulu': -10, 'America/Anchorage': -9, 'America/Los_Angeles': -8, 'America/Denver': -7, 'America/Phoenix': -7, 'America/Chicago': -6, 'America/New_York': -5, 'America/Halifax': -4}`

Hour offset from Coordinated Universal Time (UTC) by time zone.

Time zones are canonical names (e.g. 'America/Denver') from tzdata ( [https://www.iana.org/time-zones](<https://www.iana.org/time-zones>)) mapped to their standard-time UTC offset.

## `logger = get_logger(__name__)`

## `AlignedTimeseriesDataFrame`

Bases: `DataFrameModel`

Define schema of input tables for timeseries cleaning.

This model is nearly identical to a `UTCTimeseriesDataFrame`, but the `datetime_utc` values are aligned to "local" `datetime`'s using a fixed UTC offset.

### `datetime`

Datetimes shifted by UTC offset to align all timeseries'.

### `flags = pa.Field(nullable=True)`

Column indicating why value was flagged for imputation.

### `id_col`

Entity ID column(s). Used to group timeseries by entity.

### `value_col = pa.Field(nullable=True)`

Column containing actual values to impute.

## `FlaggedTimeseries`

Container class used to flag values in a timeseries matrix for imputation.

### `columns`

### `flags`

### `index`

### `uuid`

### `x`

### `flag(mask, flag)`

Flag values.

Flags values (if not already flagged) and nulls flagged values.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `mask` | `ndarray` | Boolean mask of the values to flag. | *required* |
| `flag` | `ImputationReasonCodes` | Flag name. | *required* |

### `from_timeseries_matrix(matrix, flags=None)`

Create a timeseries object from a dataframe.

### `to_dataframes()`

Convert back to a dataframe.

## `ImputeTimeseriesSettings`

Define settings used for timeseries imputation.

### `blocks = 1`

Split timeseries matrix into equal sized blocks before running imputation.

### `method = 'tubal'`

Imputation method to use.

- tubal indicates [`impute_latc_tubal`](<#pudl.analysis.timeseries_cleaning.impute_latc_tubal>)
- tnn indicates [`impute_latc_tnn`](<#pudl.analysis.timeseries_cleaning.impute_latc_tnn>)

### `method_override_for_latest_year = None`

Override the imputation method for the most recent year in a given run.

Unlike `method_overrides`, which is keyed by a specific calendar year and so is fixed at settings-construction (module import) time, this override is resolved at run time against the actual years being imputed (from `years_from_context`). Use this instead of hardcoding a year based on wall-clock date -- e.g. `date.today().year` -- which makes two builds of the same input data pick different methods depending on when they happen to run.

### `method_overrides = field(default_factory=dict)`

Override stated imputation method for specific years.

### `min_data = 100`

Minimum number of values which must be non-null to do imputation on year.

### `min_data_fraction = 0.7`

Fraction of values in a year which must be non-null to do imputation on year.

### `periods = 24`

Number of consecutive values in each series to fold into a group.

See [`fold_tensor`](<#pudl.analysis.timeseries_cleaning.fold_tensor>). The default of 24 is meant for hourly data with a diurnal periodicity.

### `simulate_flags_settings = None`

Settings to simulate flagged values and score imputation.

Defaults to None which will not do any simulation/scoring.

## `SimulateFlagsSettings`

Define settings used to simulate flagged values for scoring imputation.

### `mape_threshold = 0.05`

Maximum allowable mean absolute percent error computed on simulated values. Will be checked in an asset check.

### `max_flag_rate = 0.5`

Max ratio of bad points in a section of data to be used for reference.

### `min_flag_rate = 0.1`

Min ratio of bad points in a section of data to be used for reference.

### `num_months = 30`

The number of months of data to simulate.

### `output_io_manager_key = 'io_manager'`

Specify io-manager for final simulated asset.

In some cases we use the parquet IO-manager so we can build notebooks/visualizations on simulated data.

## `SimulationDataFrame`

Bases: `DataFrameModel`

Collection of months of data which will be used to simulate flagged values.

Each row in this dataframe identifies a pairing of two entity IDs and two months that can be used to evaluate the performance of the imputation. The "reference" is a month in which a high proportion of reported values were flagged for imputation, and the "simulation" is a month in which there were no values flagged for imputation. The pattern of flagged (null) values in the reference month will be used to mask the reported values found in the simulation month so they can be imputed, and then the imputed values will be compared to the originally reported data to evaluate the imputation's performance.

### `reference_id_col`

### `reference_month`

### `simulation_id_col`

### `simulation_month`

## `TimeseriesMatrix`

Bases: `DataFrameModel`

Define schema for timeseries matrix used during imputation.

TimeseriesMatrix is the main type used during imputation. It is a dataframe with a `datetime` row index (e.g. '2006-01-01 00:00:00', ..., '2019-12-31 23:00:00') in local time ignoring daylight-savings, and a `id_col` column index (e.g. 101, ..., 329). Since the columns are dynamically generated by pivoting a `AlignedTimeseriesDataFrame`, this model only explicitly defines the `datetime` index. The primary purpose of this type is to annotate methods in this module, so the expected inputs and outputs are immediately clear.

### `datetime`

Index timeseries matrix by datetime.

## `UTCTimeseriesDataFrame`

Bases: `DataFrameModel`

Define schema of input tables for timeseries cleaning.

This model defines the expected structure of an input dataframe to the timeseries imputation process. It will be be immediately converted to a [`AlignedTimeseriesDataFrame`](<#pudl.analysis.timeseries_cleaning.AlignedTimeseriesDataFrame>), then pivoted to a [`TimeseriesMatrix`](<#pudl.analysis.timeseries_cleaning.TimeseriesMatrix>).

### `datetime_utc`

Datetimes in UTC timezone.

### `id_col`

Entity ID column(s). Used to group timeseries by entity.

### `timezone`

Local timezone of entity.

### `value_col = pa.Field(nullable=True)`

Column containing actual values to impute.

## `_add_simulated_flag_col(imputed_df, simulation_df)`

Return a modified `imputed_df` with a column indicating which rows should be flagged for simulation.

This will find all flagged values from a reference month and apply the flag pattern to a simulation month. The flag pattern is determined by calculating the hour of the month for each flagged (how many hours is this after the start of the month), and flagging the corresponding hour in the simulation month. Reference months are chosen by finding months with a relatively high rate of imputation, while simulation months have no values which were flagged for imputation.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `imputed_df` | `DataFrame[AlignedTimeseriesDataFrame]` | Production DataFrame with imputed values, which is used to find sections with high rates of imputation. | *required* |
| `simulation_df` | `DataFrame[SimulationDataFrame]` | DataFrame with reference and simulation months. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame[AlignedTimeseriesDataFrame]` | DataFrame which contains all ID/datetime pairs that should be flagged for simulated imputation. |

## `_find_single_delta(ts, relative_median_prediction, relative_median_prediction_long, rolling_iqr_of_diff, iqr_of_diff_of_relative_median_prediction, reverse=False)`

## `_mat2ten(matrix, shape, mode)`

Fold matrix into a tensor.

## `_merge_imputed(aligned_df, matrix, flags)`

Helper function to melt imputed timeseries matrix and merge back on input asset.

## `_resolve_imputation_methods(years, settings)`

Map each year being imputed to the method that should be used for it.

## `_shift_utc(utc, utc_offset)`

Shift `utc` by UTC offset.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `utc` | `Series` | UTC times (tz-naive `datetime64[ns]` or `datetime64[ns, UTC]`). | *required* |
| `utc_offset` | `Series` | For each datetime in `utc` a corresponding offset in hours. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `Series` | Shifted datetimes (tz-naive `datetime64[ns]`). |

Examples:

```pycon
>>> s = pd.Series([pd.Timestamp(2020, 1, 1), pd.Timestamp(2020, 1, 1)])
>>> _shift_utc(s, [-7, -6])
0   2019-12-31 17:00:00
1   2019-12-31 18:00:00
dtype: datetime64[us]
```

## `_svt_tnn(matrix, tau, theta)`

Singular value thresholding (SVT) truncated nuclear norm (TNN) minimization.

## `_ten2mat(tensor, mode)`

Unfold tensor into a matrix.

## `_tsvt(tensor, phi, tau)`

Tensor singular value thresholding (TSVT).

## `array_diff(x, periods=1, axis=0, fill=np.nan)`

First discrete difference of array elements.

This is a fast numpy implementation of [`pd.DataFrame.diff`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.diff.html#pandas.DataFrame.diff>).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `periods` | `int` | Periods to shift for calculating difference, accepts negative values. | `1` |
| `axis` | `int` | Array axis along which to calculate the difference. | `0` |
| `fill` | `Any` | Value to use at the margins where a difference cannot be calculated. | `nan` |

Returns:

| Type | Description |
| --- | --- |
| `ndarray` | Array of same shape and type as `x` with discrete element differences. |

Examples:

```pycon
>>> x = np.random.random((4, 2))
>>> np.all(array_diff(x, 1)[1:] == pd.DataFrame(x).diff(1).to_numpy()[1:])
np.True_
>>> np.all(array_diff(x, 2)[2:] == pd.DataFrame(x).diff(2).to_numpy()[2:])
np.True_
>>> np.all(array_diff(x, -1)[:-1] == pd.DataFrame(x).diff(-1).to_numpy()[:-1])
np.True_
```

## `diff(ts, shift=1)`

Values minus the value of their neighbor.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `shift` | `int` | Positions to shift for calculating the difference. Positive values select a preceding (left) neighbor. | `1` |

## `encode_run_length(x)`

Encode vector with run-length encoding.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `x` | `Sequence \| ndarray` | Vector to encode. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `tuple[ndarray, ndarray]` | Values and their run lengths. |

Examples:

```pycon
>>> x = np.array([0, 1, 1, 0, 1])
>>> encode_run_length(x)
(array([0, 1, 0, 1]), array([1, 2, 1, 1]))
>>> encode_run_length(x.astype('bool'))
(array([False,  True, False,  True]), array([1, 2, 1, 1]))
>>> encode_run_length(x.astype('<U1'))
(array(['0', '1', '0', '1'], dtype='<U1'), array([1, 2, 1, 1]))
>>> encode_run_length(np.where(x == 0, np.nan, x))
(array([nan,  1., nan,  1.]), array([1, 2, 1, 1]))
```

## `flag_anomalous_region(ts, window=48, threshold=0.15)`

Flag values surrounded by flagged values (ANOMALOUS\_REGION).

Original null values are not considered flagged values.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `window` | `int` | Width of regions. | `48` |
| `threshold` | `float` | Fraction of flagged values required for a region to be flagged. | `0.15` |

## `flag_bad_years(ts, min_data=100, min_data_fraction=0.9)`

Flag entire years, which are missing a large portion of values (BAD\_YEAR).

This method checks two separate thresholds to determine whether a year is "bad". First, it finds the range from the first non-null hour to the last non-null hour for each respondent-year. If that total range is less than `min_data`, then the year is dropped. Next, it checks if the ratio of values within that range which are non-null is greater than `min_data_fraction`. If not, then the year will also be dropped. This ensures that if there is a section of the year that is mostly complete, even if the rest of the year is NULL, then it will still be included for imputation.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `ts` | `FlaggedTimeseries` | Timeseries matrix as described in [`FlaggedTimeseries`](<#pudl.analysis.timeseries_cleaning.FlaggedTimeseries>). | *required* |
| `min_data` | `int` | Minimum number of non-null hours in a year. | `100` |
| `min_data_fraction` | `float` | Minimum fraction of non-null hours between the first and last non-null hour in a year. | `0.9` |

## `flag_double_delta(ts, iqr_window=240, multiplier=2)`

Flag values very different from neighbors on either side (DOUBLE\_DELTA).

Flags values whose differences to both neighbors on either side exceeds a `multiplier` times the rolling interquartile range (IQR) of neighbor difference.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `iqr_window` | `int` | Number of values in the moving window for the rolling IQR of neighbor difference. | `240` |
| `multiplier` | `float` | Number of times the rolling IQR of neighbor difference the value's difference to its neighbors must exceed for the value to be flagged. | `2` |

## `flag_global_outlier(ts, medians=9)`

Flag values greater or less than n times the global median (GLOBAL\_OUTLIER).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `medians` | `float` | Number of times the median the value must exceed the median. | `9` |

## `flag_global_outlier_neighbor(ts, neighbors=1)`

Flag values neighboring global outliers (GLOBAL\_OUTLIER\_NEIGHBOR).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `neighbors` | `int` | Number of neighbors to flag on either side of each outlier. | `1` |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | Global outliers must be flagged first. |

## `flag_identical_run(ts, length=3)`

Flag the last values in identical runs (IDENTICAL\_RUN).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `length` | `int` | Run length to flag. If `3`, the third (and subsequent) identical values are flagged. | `3` |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | Run length must be 2 or greater. |

## `flag_local_outlier(ts, window=48, shifts=range(-240, 241, 24), long_window=480, iqr_window=240, multiplier=(3.5, 2.5))`

Flag local outliers (LOCAL\_OUTLIER\_HIGH, LOCAL\_OUTLIER\_LOW).

Flags values which are above or below the [`median_prediction`](<#pudl.analysis.timeseries_cleaning.median_prediction>) by more than a `multiplier` times the [`rolling_iqr_of_rolling_median_offset`](<#pudl.analysis.timeseries_cleaning.rolling_iqr_of_rolling_median_offset>).

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `window` | `int` | Number of values in the moving window for the local rolling median. | `48` |
| `shifts` | `Sequence[int]` | Positions to shift the local rolling median offset by, for computing its median. | `range(-240, 241, 24)` |
| `long_window` | `int` | Number of values in the moving window for the regional (long) rolling median. | `480` |
| `iqr_window` | `int` | Number of values in the moving window for the rolling interquartile range (IQR). | `240` |
| `multiplier` | `tuple[float, float]` | Number of times the [`rolling_iqr_of_rolling_median_offset`](<#pudl.analysis.timeseries_cleaning.rolling_iqr_of_rolling_median_offset>) the value must be above (HIGH) and below (LOW) the [`median_prediction`](<#pudl.analysis.timeseries_cleaning.median_prediction>) to be flagged. | `(3.5, 2.5)` |

## `flag_negative_or_zero(ts)`

Flag negative or zero values (NEGATIVE\_OR\_ZERO).

## `flag_null(ts)`

Flag null values (MISSING\_VALUE).

## `flag_ruggles(timeseries_matrix, min_data=100, min_data_fraction=0.9)`

Flag values following the method of Ruggles and others (2020).

Assumes values are hourly electricity demand.

- description: [https://doi.org/10.1038/s41597-020-0483-x](<https://doi.org/10.1038/s41597-020-0483-x>)
- code: [https://github.com/truggles/EIA\_Cleaned\_Hourly\_Electricity\_Demand\_Code](<https://github.com/truggles/EIA_Cleaned_Hourly_Electricity_Demand_Code>)

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `timeseries_matrix` | `DataFrame[TimeseriesMatrix]` | Aligned timeseries matrix for imputation. | *required* |
| `min_data` | `int` | Minimum number of non-null hours in a year. | `100` |
| `min_data_fraction` | `float` | Minimum fraction of non-null hours between the first and last | `0.9` |

Returns:

| Type | Description |
| --- | --- |
| `tuple[DataFrame[TimeseriesMatrix], DataFrame[TimeseriesMatrix]]` | Two `TimeseriesMatrix` dataframes with the same shape. The first contains the input timeseries with flagged values Nulled out in preparation for imputation. The second contains the actual flags for reference. |

## `flag_single_delta(ts, window=48, shifts=range(-240, 241, 24), long_window=480, iqr_window=240, multiplier=5, rel_multiplier=15)`

Flag values very different from the nearest unflagged value (SINGLE\_DELTA).

Flags values whose difference to the nearest unflagged value, with respect to value and relative median prediction, differ by less than a multiplier times the rolling interquartile range (IQR) of the difference - `multiplier` times [`rolling_iqr_of_diff`](<#pudl.analysis.timeseries_cleaning.rolling_iqr_of_diff>) and `rel_multiplier` times [`iqr_of_diff_of_relative_median_prediction`](<#pudl.analysis.timeseries_cleaning.iqr_of_diff_of_relative_median_prediction>), respectively.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `window` | `int` | Number of values in the moving window for the rolling median (for the relative median prediction). | `48` |
| `shifts` | `Sequence[int]` | Positions to shift the local rolling median offset by, for computing its median (for the relative median prediction). | `range(-240, 241, 24)` |
| `long_window` | `int` | Number of values in the moving window for the long rolling median (for the relative median prediction). | `480` |
| `iqr_window` | `int` | Number of values in the moving window for the rolling IQR of neighbor difference. | `240` |
| `multiplier` | `float` | Number of times the rolling IQR of neighbor difference the value's difference to its neighbor must exceed for the value to be flagged. | `5` |
| `rel_multiplier` | `float` | Number of times the rolling IQR of relative median prediction the value's prediction difference to its neighbor must exceed for the value to be flagged. | `15` |

## `fold_tensor(x, periods=24)`

Fold into a 3-dimensional tensor representation.

Folds the series `x` (number of observations, number of series) into a 3-d tensor (number of series, number of groups, number of periods), splitting observations into groups of length `periods`. For example, each group may represent a day and each period the hour of the day.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `x` | `ndarray` | Series array to fold. Uses [`x`](<#pudl.analysis.timeseries_cleaning.FlaggedTimeseries.x>) by default. | *required* |
| `periods` | `int` | Number of consecutive values in each series to fold into a group. | `24` |

Returns:

<table>       <thead>         <tr>           <th>Type</th>           <th>Description</th>         </tr>       </thead>       <tbody>           <tr class="doc-section-item">             <td>                   <code><a class="autorefs autorefs-external" href="https://numpy.org/doc/stable/reference/generated/numpy.ndarray.html#numpy.ndarray">ndarray</a></code>             </td>             <td>               <div class="doc-md-description">                 <div class="language-pycon highlight"><pre><span></span><code><span id="pudl.analysis.timeseries_cleaning.fold_tensor--__span-0-1"><a href="#pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-1" id="pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-1" name="pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-1"></a><span class="gp">&gt;&gt;&gt; </span><span class="n">x</span> <span class="o">=</span> <span class="n">np</span><span class="o">.</span><span class="n">column_stack</span><span class="p">([[</span><span class="mi">1</span><span class="p">,</span> <span class="mi">2</span><span class="p">,</span> <span class="mi">3</span><span class="p">,</span> <span class="mi">4</span><span class="p">,</span> <span class="mi">5</span><span class="p">,</span> <span class="mi">6</span><span class="p">],</span> <span class="p">[</span><span class="mi">10</span><span class="p">,</span> <span class="mi">20</span><span class="p">,</span> <span class="mi">30</span><span class="p">,</span> <span class="mi">40</span><span class="p">,</span> <span class="mi">50</span><span class="p">,</span> <span class="mi">60</span><span class="p">]])</span>&#10;</span><span id="pudl.analysis.timeseries_cleaning.fold_tensor--__span-0-2"><a href="#pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-2" id="pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-2" name="pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-2"></a><span class="gp">&gt;&gt;&gt; </span><span class="n">tensor</span> <span class="o">=</span> <span class="n">fold_tensor</span><span class="p">(</span><span class="n">x</span><span class="p">,</span> <span class="n">periods</span><span class="o">=</span><span class="mi">3</span><span class="p">)</span>&#10;</span><span id="pudl.analysis.timeseries_cleaning.fold_tensor--__span-0-3"><a href="#pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-3" id="pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-3" name="pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-3"></a><span class="gp">&gt;&gt;&gt; </span><span class="n">tensor</span><span class="p">[</span><span class="mi">0</span><span class="p">]</span>&#10;</span><span id="pudl.analysis.timeseries_cleaning.fold_tensor--__span-0-4"><a href="#pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-4" id="pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-4" name="pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-4"></a><span class="go">array([[1, 2, 3],</span>&#10;</span><span id="pudl.analysis.timeseries_cleaning.fold_tensor--__span-0-5"><a href="#pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-5" id="pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-5" name="pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-5"></a><span class="go">       [4, 5, 6]])</span>&#10;</span><span id="pudl.analysis.timeseries_cleaning.fold_tensor--__span-0-6"><a href="#pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-6" id="pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-6" name="pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-6"></a><span class="gp">&gt;&gt;&gt; </span><span class="n">np</span><span class="o">.</span><span class="n">all</span><span class="p">(</span><span class="n">x</span> <span class="o">==</span> <span class="n">unfold_tensor</span><span class="p">(</span><span class="n">tensor</span><span class="p">,</span> <span class="n">x</span><span class="o">.</span><span class="n">shape</span><span class="p">))</span>&#10;</span><span id="pudl.analysis.timeseries_cleaning.fold_tensor--__span-0-7"><a href="#pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-7" id="pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-7" name="pudl.analysis.timeseries_cleaning.fold_tensor--__codelineno-0-7"></a><span class="go">np.True_</span>&#10;</span></code></pre></div>               </div>             </td>           </tr>       </tbody>     </table>

## `get_simulated_flag_mask(settings, imputed_df, simulation_group)`

Return a flag mask to flag values for simulated imputation.

Find months of data with high rate of flagged values, and use these sections as a reference to flag values in otherwise good sections of data. This allows us to impute data in a realistic scenario where we have good reported data, which we can compare to in order to compute quantitative metrics to validate the quality of our imputation.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `settings` | `SimulateFlagsSettings` | Settings object, which contains all configurable settings for simulation. | *required* |
| `imputed_df` | `DataFrame[AlignedTimeseriesDataFrame]` | Production DataFrame with imputed values, which is used to find sections with high rates of imputation. | *required* |
| `simulation_group` | `str` | Allows testing imputation performance on different groups of data like BA/subregion demand, which can be combined into a single imputation. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `tuple[DataFrame[TimeseriesMatrix], set[int]]` | Tuple of `timeseries_matrix`, and `flag_matrix` modified with simulation data. |

## `impute(df, mask=None, periods=24, blocks=1, method='tubal', **kwargs)`

Impute null values.

> [!NOTE]
>
> The imputation method requires that nulls be replaced by zeros, so the series cannot already contain zeros.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `mask` | `ndarray \| None` | Boolean mask of values to impute in addition to any null values in [`x`](<#pudl.analysis.timeseries_cleaning.FlaggedTimeseries.x>). | `None` |
| `periods` | `int` | Number of consecutive values in each series to fold into a group. See [`fold_tensor`](<#pudl.analysis.timeseries_cleaning.fold_tensor>). Default of 24 is meant for hourly data with a diurnal periodicity. | `24` |
| `blocks` | `int` | Number of blocks into which to split the series for imputation. This has been found to reduce processing time for `method='tnn'`. | `1` |
| `method` | `str` | Imputation method to use ('tubal': [`impute_latc_tubal`](<#pudl.analysis.timeseries_cleaning.impute_latc_tubal>), 'tnn': [`impute_latc_tnn`](<#pudl.analysis.timeseries_cleaning.impute_latc_tnn>)). | `'tubal'` |
| `kwargs` | `Any` | Optional arguments to `method`. | `{}` |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame[TimeseriesMatrix]` | Array of same shape as [`x`](<#pudl.analysis.timeseries_cleaning.FlaggedTimeseries.x>) with all null values (and those selected by `mask`) replaced with imputed values. |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | Zero values present. Replace with very small value. |

## `impute_flagged_values(df, years, method, periods=24, blocks=1)`

Impute null values in input timeseries matrix.

Imputation is performed separately for each year, with only the respondents reporting data in that year.

> [!NOTE]
>
> The imputation is parallelized internally, and by default will use all available CPU cores. If you want to limit the number of cores used, you can set the `OMP_NUM_THREADS` environment variable to the desired number of threads.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `df` | `DataFrame[TimeseriesMatrix]` | Timeseries matrix as described in `_prepare_timeseries_matrix` defined within [`impute_timeseries_asset_factory`](<#pudl.analysis.timeseries_cleaning.impute_timeseries_asset_factory>). | *required* |
| `years` | `list[int]` | list of years to input | *required* |
| `periods` | `int` | Number of consecutive values in each series to fold into a group. See [`fold_tensor`](<#pudl.analysis.timeseries_cleaning.fold_tensor>). | `24` |
| `blocks` | `int` | Number of blocks into which to split the series for imputation. This has been found to reduce processing time for the tnn method. | `1` |
| `method` | `dict[int, Literal['tubal', 'tnn']]` | Maps each year to the appropriate imputation method. "tubal" uses [`impute_latc_tubal`](<#pudl.analysis.timeseries_cleaning.impute_latc_tubal>) and "tnn" uses [`impute_latc_tnn`](<#pudl.analysis.timeseries_cleaning.impute_latc_tnn>). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame[TimeseriesMatrix]` | Copy of `df` with imputed values. |

## `impute_latc_tnn(tensor, lags=[1], alpha=[1 / 3, 1 / 3, 1 / 3], rho0=1e-07, lambda0=2e-07, theta=20, epsilon=1e-07, max_iterations=300, min_iterations=50)`

Impute tensor values with LATC-TNN method by Chen and Sun (2020).

Uses low-rank autoregressive tensor completion (LATC) with truncated nuclear norm (TNN) minimization.

- description: [https://arxiv.org/abs/2006.10436](<https://arxiv.org/abs/2006.10436>)
- code: [https://github.com/xinychen/tensor-learning/blob/master/mats](<https://github.com/xinychen/tensor-learning/blob/master/mats>)

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `tensor` | `ndarray` | Observational series in the form (series, groups, periods). Null values are replaced with zeros, so any zeros will be treated as null. | *required* |
| `lags` | `Sequence[int]` |  | `[1]` |
| `alpha` | `Sequence[float]` |  | `[1 / 3, 1 / 3, 1 / 3]` |
| `rho0` | `float` |  | `1e-07` |
| `lambda0` | `float` |  | `2e-07` |
| `theta` | `int` |  | `20` |
| `epsilon` | `float` | Convergence criterion. A smaller number will result in more iterations. | `1e-07` |
| `max_iterations` | `int` | Maximum number of iterations. | `300` |
| `min_iterations` | `int` | Minimum number of iterations before the `epsilon` convergence check is allowed to stop the loop. The relative change between iterations can dip transiently in the first few iterations without indicating genuine convergence, so `epsilon` alone is not a safe stopping criterion for iterations before this floor. | `50` |

Returns:

| Type | Description |
| --- | --- |
| `ndarray` | Tensor with missing values in `tensor` replaced by imputed values. |

## `impute_latc_tubal(tensor, lags=[1], rho0=1e-07, lambda0=2e-07, epsilon=1e-07, max_iterations=300, min_iterations=50)`

Impute tensor values with LATC-Tubal method by Chen, Chen and Sun (2020).

Uses low-tubal-rank autoregressive tensor completion (LATC-Tubal). It is much faster than [`impute_latc_tnn`](<#pudl.analysis.timeseries_cleaning.impute_latc_tnn>) for very large datasets, with comparable accuracy.

- description: [https://arxiv.org/abs/2008.03194](<https://arxiv.org/abs/2008.03194>)
- code: [https://github.com/xinychen/tensor-learning/blob/master/mats](<https://github.com/xinychen/tensor-learning/blob/master/mats>)

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `tensor` | `ndarray` | Observational series in the form (series, groups, periods). Null values are replaced with zeros, so any zeros will be treated as null. | *required* |
| `lags` | `Sequence[int]` |  | `[1]` |
| `rho0` | `float` |  | `1e-07` |
| `lambda0` | `float` |  | `2e-07` |
| `epsilon` | `float` | Convergence criterion. A smaller number will result in more iterations. | `1e-07` |
| `max_iterations` | `int` | Maximum number of iterations. | `300` |
| `min_iterations` | `int` | Minimum number of iterations before the `epsilon` convergence check is allowed to stop the loop. The relative change between iterations dips sharply in the first \~10 iterations, before bouncing back up by several orders of magnitude once the algorithm starts doing real work, and the internal basis (`phi`) is recomputed every 10 iterations thereafter, causing a smaller periodic dip-and-bounce for the rest of the run. `epsilon` alone is not a safe stopping criterion for iterations before this floor. | `50` |

Returns:

| Type | Description |
| --- | --- |
| `ndarray` | Tensor with missing values in `tensor` replaced by imputed values. |

## `impute_timeseries_asset_factory(input_asset_name, output_asset_name, years_from_context, id_col, value_col='demand_mwh', imputed_value_col='demand_imputed_mwh', reported_value_col='demand_reported_mwh', simulation_group_col=None, output_io_manager_key='parquet_io_manager', op_tags=None, settings=ImputeTimeseriesSettings())`

Produces assets to impute values for a given timeseries table/column.

This factory function produces a set of assets which perform timeseries imputation on one column in a specified table. This process is split into a series of assets to reduce peak memory usage by offloading intermediate products onto disk. The assets also correspond with the three steps that make up the the timeseries imputation process:

1. Convert datetime UTC to local datetimes and pivot dataframe to timeseries matrix
2. Flag anomalous and missing values in timeseries
3. Perform imputation and melt back to expected output table structure

This factory also has the ability to produce a set of simulation assets. These assets mirror the production assets, but they will impute a selection of values which were not actually flagged for imputation. This means we can impute data where the reported data is actually deemed "good", allowing us to compare the imputed values to the reported. We then compute Mean Absolute Percentage Error to score the imputation. We can produce these simulated assets during our nightly builds for ongoing monitoring of the imputation, or just as one off way to validate or compare imputation methods.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `input_asset_name` | `str` | Name of upstream asset to perform imputation on. | *required* |
| `output_asset_name` | `str` | Name of final output asset with imputed column. | *required* |
| `years_from_context` | `Callable` | Function to generate the list of years on which to perform imputation on. | *required* |
| `id_col` | `str` | Name of column identifying entities to group timeseries by. | *required* |
| `value_col` | `str` | Column imputation will be performed on. | `'demand_mwh'` |
| `imputed_value_col` | `str` | Name of column in output asset with imputed values. | `'demand_imputed_mwh'` |
| `reported_value_col` | `str` | Name of column in output asset with original reported values. | `'demand_reported_mwh'` |
| `output_io_manager_key` | `str` | IO-manager to use for final output asset. | `'parquet_io_manager'` |
| `simulation_group_col` | `str \| None` | In cases where we are combining multiple datasets into a single imputation run (like BA/subregion demand), this column is used to compute simulation results for each set independently. This should point to a categorical column which defines which group a row belongs to. | `None` |
| `op_tags` | `dict[str, Any] \| None` | Tags applied to every op produced by the factory. Use `{"dagster/priority": N}` to raise scheduling priority for assets on the critical execution path. | `None` |
| `settings` | `ImputeTimeseriesSettings` | Configurable options for imputation (see [`ImputeTimeseriesSettings`](<#pudl.analysis.timeseries_cleaning.ImputeTimeseriesSettings>)). | `ImputeTimeseriesSettings()` |

## `insert_run_length(x, values, lengths, mask=None, padding=0, intersect=False, rng=None)`

Insert run-length encoded values into a vector.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `x` | `Sequence \| ndarray` | Vector to insert values into. | *required* |
| `values` | `Sequence \| ndarray` | Values to insert. | *required* |
| `lengths` | `Sequence[int] \| ndarray` | Length of run to insert for each value in `values`. | *required* |
| `mask` | `Sequence[bool] \| ndarray \| None` | Boolean mask, of the same length as `x`, where values can be inserted. By default, values can be inserted anywhere in `x`. | `None` |
| `padding` | `int` | Minimum space between inserted runs and, if `mask` is provided, the edges of masked-out areas. | `0` |
| `intersect` | `bool` | Whether to allow inserted runs to intersect each other. | `False` |
| `rng` | `Generator \| None` | Random number generator to use for choosing run positions. Defaults to a seeded generator for reproducible results. | `None` |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | Padding must zero or greater. |
| `ValueError` | Run length must be greater than zero. |
| `ValueError` | Could not find space for run of length {length}. |

Returns:

| Type | Description |
| --- | --- |
| `ndarray` | Copy of array `x` with values inserted. |

Examples:

```pycon
>>> x = [0, 0, 0, 0]
>>> mask = [True, False, True, True]
>>> insert_run_length(x, values=[1, 2], lengths=[1, 2], mask=mask)
array([1, 0, 2, 2])
```

If we use unique values for the background and each inserted run, the run length encoding of the result (ignoring the background) is the same as the inserted run, albeit in a different order.

```pycon
>>> x = np.zeros(10, dtype=int)
>>> values = [1, 2, 3]
>>> lengths = [1, 2, 3]
>>> x = insert_run_length(x, values=values, lengths=lengths)
>>> rvalues, rlengths = encode_run_length(x[x != 0])
>>> order = np.argsort(rvalues)
>>> all(rvalues[order] == values) and all(rlengths[order] == lengths)
True
```

Null values can be inserted into a vector such that the new null runs match the run length encoding of the existing null runs.

```pycon
>>> x = [1, 2, np.nan, np.nan, 5, 6, 7, 8, np.nan]
>>> is_nan = np.isnan(x)
>>> rvalues, rlengths = encode_run_length(is_nan)
>>> xi = insert_run_length(
...     x,
...     values=[np.nan] * rvalues.sum(),
...     lengths=rlengths[rvalues],
...     mask=~is_nan
... )
>>> np.isnan(xi).sum() == 2 * is_nan.sum()
np.True_
```

The same as above, with non-zero `padding`, yields a unique solution:

```pycon
>>> insert_run_length(
...     x,
...     values=[np.nan] * rvalues.sum(),
...     lengths=rlengths[rvalues],
...     mask=~is_nan,
...     padding=1
... )
array([nan,  2., nan, nan,  5., nan, nan,  8., nan])
```

## `iqr_of_diff_of_relative_median_prediction(ts, shift=1, **kwargs)`

Interquartile range of running difference of relative median prediction.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `shift` | `int` | Positions to shift for calculating the difference. Positive values select a preceding (left) neighbor. | `1` |
| `kwargs` | `Any` | Arguments to [`relative_median_prediction`](<#pudl.analysis.timeseries_cleaning.relative_median_prediction>). | `{}` |

## `median_of_rolling_median_offset(ts, window=48, shifts=range(-240, 241, 24))`

Median of the offset from the rolling median.

Calculated by shifting the rolling median offset ([`rolling_median_offset`](<#pudl.analysis.timeseries_cleaning.rolling_median_offset>)) by different numbers of values, then taking the median at each position. Estimates the typical local cycle in cyclical data.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `window` | `int` | Number of values in the moving window for the rolling median. | `48` |
| `shifts` | `Sequence[int]` | Number of values to shift the rolling median offset by. | `range(-240, 241, 24)` |

## `median_prediction(ts, window=48, shifts=range(-240, 241, 24), long_window=480)`

Values predicted from local and regional rolling medians.

Calculated as `{ local median } + { median of local median offset } * { local median } / { regional median }`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `window` | `int` | Number of values in the moving window for the local rolling median. | `48` |
| `shifts` | `Sequence[int]` | Positions to shift the local rolling median offset by, for computing its median. | `range(-240, 241, 24)` |
| `long_window` | `int` | Number of values in the moving window for the regional (long) rolling median. | `480` |

## `melt_imputed_timeseries_matrix(imputed_matrix, flag_matrix)`

Melt imputed timeseries matrix and flag matrix to time-aligned dataframe.

## `pivot_aligned_timeseries_dataframe(aligned_df, value_col='value_col')`

Pivot aligned timeseries dataframe into timeseries matrix and pad if needed.

Padding finds the complete list of hours from the start of the first day present in the timeseries to the end of the last, and then fills any missing hours with NULLs.

## `relative_median_prediction(ts, **kwargs)`

Values divided by their value predicted from medians.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `kwargs` | `Any` | Arguments to [`median_prediction`](<#pudl.analysis.timeseries_cleaning.median_prediction>). | `{}` |

## `rolling_iqr_of_diff(ts, shift=1, window=240)`

Rolling interquartile range (IQR) of difference between neighboring values.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `shift` | `int` | Positions to shift for calculating the difference. | `1` |
| `window` | `int` | Number of values in the moving window for the rolling IQR. | `240` |

## `rolling_iqr_of_rolling_median_offset(ts, window=48, iqr_window=240)`

Rolling interquartile range (IQR) of rolling median offset.

Estimates the spread of the local cycles in cyclical data.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `window` | `int` | Number of values in the moving window for the rolling median. | `48` |
| `iqr_window` | `int` | Number of values in the moving window for the rolling IQR. | `240` |

## `rolling_median(ts, window=48)`

Rolling median of values.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `window` | `int` | Number of values in the moving window. | `48` |

## `rolling_median_offset(ts, window=48)`

Values minus the rolling median.

Estimates the local cycle in cyclical data by removing longterm trends.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `window` | `int` | Number of values in the moving window. | `48` |

## `simulate_nulls(x, lengths=None, padding=1, intersect=False, overlap=False, rng=None)`

Find non-null values to null to match a run-length distribution.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `x` | `ndarray` | Timeseries matrix as described in `_prepare_timeseries_matrix` defined within [`impute_timeseries_asset_factory`](<#pudl.analysis.timeseries_cleaning.impute_timeseries_asset_factory>). | *required* |
| `lengths` | `Sequence[int] \| None` | Length of null runs to simulate for each series. By default, uses the run lengths of null values in each series. | `None` |
| `padding` | `int` | Minimum number of non-null values between simulated null runs and between simulated and existing null runs. | `1` |
| `intersect` | `bool` | Whether simulated null runs can intersect each other. | `False` |
| `overlap` | `bool` | Whether simulated null runs can overlap existing null runs. If `True`, `padding` is ignored. | `False` |
| `rng` | `Generator \| None` | Random number generator to use for choosing run positions. Pass a seeded generator for reproducible output; defaults to a fresh, unseeded generator. | `None` |

Returns:

| Type | Description |
| --- | --- |
| `ndarray` | Boolean mask of current non-null values to set to null. |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | Could not find space for run of length {length}. |

Examples:

```pycon
>>> x = np.column_stack([[1, 2, np.nan, 4, 5, 6, 7, np.nan, np.nan]])
>>> simulate_nulls(x).ravel()
array([ True, False, False, False, True, True, False, False, False])
>>> simulate_nulls(x, lengths=[4], padding=0).ravel()
array([False, False, False, True, True, True, True, False, False])
```

## `slice_axis(x, start=None, end=None, step=None, axis=0)`

Return an index that slices an array along an axis.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `x` | `ndarray` | Array to slice. | *required* |
| `start` | `int \| None` | Start index of slice. | `None` |
| `end` | `int \| None` | End index of slice. | `None` |
| `step` | `int \| None` | Step size of slice. | `None` |
| `axis` | `int` | Axis along which to slice. | `0` |

Returns:

| Type | Description |
| --- | --- |
| `tuple[slice, ...]` | Tuple of [`slice`](<https://docs.python.org/3/builtins/functions.html#slice>) that slices array `x` along axis `axis` (`x[..., start:stop:step]`). |

Examples:

```pycon
>>> x = np.random.random((3, 4, 5))
>>> np.all(x[1:] == x[slice_axis(x, start=1, axis=0)])
np.True_
>>> np.all(x[:, 1:] == x[slice_axis(x, start=1, axis=1)])
np.True_
>>> np.all(x[:, :, 1:] == x[slice_axis(x, start=1, axis=2)])
np.True_
```

## `summarize_flags(imputed_df, id_col, value_col, flag_col)`

Summarize flagged values by flag, count and median.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `imputed_df` | `DataFrame` | DataFrame | *required* |

## `summarize_imputed(matrix, imputed_matrix, mask)`

Summarize the fit of imputed values to actual values.

Summarizes the agreement between actual and imputed values with the following statistics:

- `mpe`: Mean percent error, `(actual - imputed) / actual`.
- `mape`: Mean absolute percent error, `abs(mpe)`.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `matrix` | `DataFrame[TimeseriesMatrix]` | Timeseries matrix of actual values. | *required* |
| `imputed_matrix` | `DataFrame[TimeseriesMatrix]` | Timeseries matrix of the same shape as `matrix` with imputed values. See [`impute`](<#pudl.analysis.timeseries_cleaning.impute>). | *required* |
| `mask` | `ndarray` | Boolean mask of imputed values that were not null in `matrix`. See [`simulate_nulls`](<#pudl.analysis.timeseries_cleaning.simulate_nulls>). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Table of imputed value statistics for each series. |

## `unfold_tensor(tensor, shape)`

Unfold a 3-dimensional tensor representation.

Performs the reverse of [`fold_tensor`](<#pudl.analysis.timeseries_cleaning.fold_tensor>).

## `utc_dataframe_to_aligned(input_df)`

Return DataFrame with `datetime_utc` shifted by offset to align timeseries'.
