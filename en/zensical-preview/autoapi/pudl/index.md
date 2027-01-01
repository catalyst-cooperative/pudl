# `pudl`

The Public Utility Data Liberation (PUDL) Project.

## `FERCEQR_BUILDS_BASE_PATH = UPath('s3://pudl.catalyst.coop/ferceqr/', anon=True)`

Base path to PUDL nightly builds outputs.

## `PARQUET_COMPRESSION = 'zstd'`

The compression codec for all of PUDL's Parquet outputs.

The compression levels below depend on this codec, so revisit them if it changes.

PUDL uses ZSTD because it compresses our data better than the default SNAPPY, is fast, and read time is independent of compression level. This list only includes codes that are supported by all of Pandas, Polars, DuckDB, and PyArrow.

## `PARQUET_COMPRESSION_LEVEL = 3`

The compression level for [`PARQUET_COMPRESSION`](<#pudl.PARQUET_COMPRESSION>), for most Parquet outputs.

Higher levels will typically write more slowly, and use more memory. Depending on the algorithm, higher compression levels may also impact the time and resources required to read the file. Note that different compression algorithms have different allowable compression level values. See the Parquet documentation for more details:

[https://parquet.apache.org/docs/file-format/data-pages/compression/](<https://parquet.apache.org/docs/file-format/data-pages/compression/>)

PUDL uses ZSTD level 3 because it is the Polars default and higher compression levels have little impact on our data but significantly increase write times. On both PUDL's float-dominated numeric time series and our wider string-dominated tables ZSTD level 9 only saves about 3% in overall combined file size compared to level 3, and took about 2.5 times as long to write.

## `PARQUET_GEOMETRY_COMPRESSION_LEVEL = 9`

The compression level for Parquet files with geometry columns.

Geometries (WKB) compress far better than PUDL's other data, and dominate the size of the files that contain them: on the Census tract table, zstd level 9 was about 25% smaller than level 3, so it is worth the slower write.

## `PUDL_DBT_PATH = PUDL_ROOT_PATH / 'dbt'`

Resolved absolute path to the dbt directory.

## `PUDL_DOCS_PATH = PUDL_ROOT_PATH / 'docs'`

Resolved absolute path to the docs directory.

## `PUDL_EEL_HOLE_BASE_PATH = UPath('s3://pudl.catalyst.coop/eel-hole/', anon=True)`

Base path to eel-hole s3 outputs.

## `PUDL_NIGHTLY_BUILDS_BASE_PATH = UPath('s3://pudl.catalyst.coop/nightly/', anon=True)`

## `PUDL_PACKAGE_DATA_PATH = PUDL_ROOT_PATH / 'src/pudl/package_data'`

Resolved absolute path to the package\_data directory.

## `PUDL_ROOT_PATH = Path(__file__).resolve().parents[2]`

Resolved absolute path to the repository root.

## `PUDL_SETTINGS_PATH = PUDL_PACKAGE_DATA_PATH / 'settings'`

Resolved absolute path to the package\_data/settings directory.
