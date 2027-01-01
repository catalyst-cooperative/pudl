# `pudl.extract`

Modules implementing the "Extract" step of the PUDL ETL pipeline.

Each module in this subpackage implements data extraction for a single data source from the PUDL [Data Sources](<https://docs.catalyst.coop/pudl/en/latest/data_sources/index.html#data-sources>). This process begins with the original data as retrieved by the [`pudl.workspace`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/workspace/index.html#pudl.workspace>) subpackage, and ends with a dictionary of "raw" [`pandas.DataFrame`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.html#pandas.DataFrame>)s, that have been minimally altered from the original data, and are ready for normalization and data cleaning by the data source specific modules in the [`pudl.transform`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/index.html#pudl.transform>) subpackage.
