# `pudl.analysis.timeseries_evaluation`

Routines for evaluating and visualizing timeseries data.

Some types of evaluations we'd like to enable:

Scatter plot colored and/or down-selected by an ID or categorical column, comparing two highly correlated time series. Allow user to select time range or ID/categorical to plot.

Weighted histogram of a given timeseries variable. Allow selection by ID or categorical column.

Line plot showing two different timeseries overlaid on each other. Allow zooming and panning along the whole series. Color code values by a categorical column (imputation codes).

Static reported vs. imputed values with color coded points for the imputations

## `_filter_df(df, idx_cols, idx_vals, start_date=None, end_date=None, time_col='datetime_utc')`

Filter a dataframe based on index columns and date range.

## `extract_baseline_eia930_imputation()`

Download and extract an existing imputation of the EIA-930 demand data.

Useful as a baseline for evaluating our imputation results in development. Originally by Tyler Ruggles, Alicia Wongel, and David Farnham (2025). See: [https://doi.org/10.5281/zenodo.14768167](<https://doi.org/10.5281/zenodo.14768167>) (data) and [https://doi.org/10.5281/zenodo.14768152](<https://doi.org/10.5281/zenodo.14768152>) (code).

## `plot_compare_imputation(df, idx_cols, idx_vals, start_date, end_date, reported_col, timeseries_a, timeseries_b, time_col='datetime_utc', ylabel='Demand [MWh]')`

Plot two timeseries of the same information like demand for comparison.

## `plot_correlation(df, timeseries_x, timeseries_y, idx_cols, idx_vals=None, xylim=None, xlabel='', ylabel='', title='', time_col='datetime_utc', start_date=None, end_date=None, log=True, legend=True, alpha=0.1)`

Plot the correlation between two analogous time series.

## `plot_imputation(df, idx_cols, idx_vals, start_date, end_date, reported_col, imputed_col, time_col='datetime_utc', ylabel='Demand [MWh]')`

Compare reported values with imputed values visually.

Select a particular time series based on the ID columns and limit the data displayed based on the provided start and end dates. Plot both the reported and imputed values, color coding imputed values based on the reason for imputation.
