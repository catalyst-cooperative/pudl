# Data Access

We publish the PUDL pipeline outputs in several ways to serve different users and use cases. We're always trying to increase the accessibility of the PUDL data, so if you have a suggestion, please [open a GitHub issue](<https://github.com/catalyst-cooperative/pudl/issues>). If you have a question, you can [create a GitHub discussion](<https://github.com/orgs/catalyst-cooperative/discussions/new?category=help-me>).

We recommend working with tables with the `out_` prefix, as these tables contain the most complete and easiest to work with data. For more information about the different types of tables, read through [PUDL's naming conventions](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/naming_conventions.html#asset-naming>).

## Quick Reference

| [Platform](<#access-platform>) | [Format](<#access-format>) | [Version](<#access-version>) | User Types | Use Cases |
| --- | --- | --- | --- | --- |
| [PUDL Data Viewer](<#access-viewer>) | Parquet, CSV | `nightly` | Data Explorer, Spreadsheet Analyst, Jupyter Notebook User | Explore PUDL data interactively in a web browser, including hourly timeseries data. Select data to download as CSVs for local analysis in spreadsheets. Download full tables as Parquet files to play with programmatically. |
| [Kaggle](<#access-kaggle>) | Parquet, DuckDB, SQLite | `nightly` | Data Scientist, Data Analyst, Jupyter Notebook User | Work with PUDL data products in Jupyter Notebooks via the web with minimal setup. Explore curated and contributed analyses and visualizations using PUDL data. notebooks. Create and share your own interactive notebooks using PUDL data. |
| [Cloud Storage](<#access-cloud>) | Parquet, DuckDB, SQLite | `nightly`, `stable` | Data Scientist, Analytics Engineer, Data Engineer, Cloud Developer | Performant remote queries of clearly versioned PUDL Parquet outputs from cloud computing platforms or GitHub Actions. Fast bulk download of outputs for local use. Parquet based data warehouse for large-scale data analysis in the cloud. Integrates well with Pandas, Polars, DuckDB, and other dataframe libraries. |
| [Zenodo Archives](<#access-zenodo>) | Parquet, DuckDB, SQLite | `stable` | Researcher, Publisher, Archivist | Access a specific, immutable version of the PUDL data by DOI for [citation](<https://docs.catalyst.coop/pudl/en/zensical-preview/citations_media/how_to_cite_pudl.html>) in academic publications or other applications where long-term reproducibility is needed. Web-based bulk download of data for local analysis. |
| [Coding Agents (PUDL Agent Skill)](<#access-agent-skill>) | Parquet | `nightly`, `stable` | Coding Agent User | Let an AI coding agent (Claude Code, OpenCode, Pi, etc.) discover PUDL tables, look up column meanings and data-quality caveats, and load the Parquet outputs into a notebook or script. |

## How Should You Access PUDL Data?

In order to serve a wider variety of users, we provide several ways to access PUDL data. When choosing an access method you'll want to consider:

- What tool or platform do you want to use to access the data?
- What data format are you most comfortable with?
- Which historical version of the data do you want?

### Data Platform

PUDL data is distributed on a number of different platforms to accommodate a variety of different use cases. These include [PUDL Data Viewer](<#access-viewer>), [Kaggle](<#access-kaggle>), [Cloud Storage](<#access-cloud>), [Zenodo Archives](<#access-zenodo>), and the [PUDL agent skill](<#access-agent-skill>) for use with AI coding agents.

### Data Format

PUDL data is distributed in several file formats:

- [Apache Parquet](<https://parquet.apache.org/docs/>): a compressed, columnar storage format in which each file stores a single table. Parquet supports rich data types and metadata, and is highly performant. **Parquet is PUDL's primary output format**, and the format we recommend for all new work.
- [DuckDB](<https://duckdb.org>): a fast, self-contained analytical database that holds many tables in a single file. We publish the fully processed PUDL data as a single `pudl.duckdb` database, assembled from the Parquet outputs. It preserves the full set of column types and primary key constraints, but omits foreign key constraints to keep the file size down.
- [SQLite](<https://www.sqlite.org>): a self-contained relational database that holds many tables in a single file, supported by many programming languages and tools.

> [!WARNING]
>
> **The \`\`pudl.sqlite\`\` database is being deprecated.** It is currently provided purely for backwards compatibility, and **we will stop producing SQLite versions of the fully processed PUDL data in 2027**. Please migrate to the Parquet outputs or the new `pudl.duckdb` database. The SQLite versions of the [minimally processed raw FERC data](<#access-raw-ferc>) are also deprecated. That data is available as Parquet, and for the XBRL era as DuckDB.

Not every table is available in every format:

- **Parquet only**: The hourly data tables are distributed only as Parquet files. These tables have `hourly` in their names, and are excluded from the `pudl.duckdb` and `pudl.sqlite` databases.
- **No DuckDB for the DBF era**: The [minimally processed FERC data](<#access-raw-ferc>) converted from XBRL is available as Parquet and DuckDB, but the data converted from DBF is only available as Parquet and SQLite. We recommend Parquet for both eras. See [Raw FERC DBF & XBRL data converted to Parquet](<#access-raw-ferc-parquet>).

All Parquet data is available through [PUDL Data Viewer](<#access-viewer>) for previewing. It can be downloaded as a CSV through that platform if you need to work with it in spreadsheets. For programmatic use we **strongly recommend** that you access the Parquet files in S3 directly. See [Cloud Storage](<#access-cloud>).

The `pudl.duckdb` and `pudl.sqlite` databases and the raw FERC databases can be downloaded from S3 (see [Cloud Storage](<#access-cloud>)) or our regular versioned releases (see [Zenodo Archives](<#access-zenodo>)). All the converted FERC databases can also be accessed through [PUDL Data Viewer](<#access-viewer>).

### Data Version

We assign a version number to our quarterly data releases so they can be easily identified. These versions are based on the date of publication. For example, `v2024.11.0` would be the first release of the data that happened in November 2024. These are referred to as `stable` releases, and are archived for long-term access and [citation](<https://docs.catalyst.coop/pudl/en/zensical-preview/citations_media/how_to_cite_pudl.html>).

We also provide access to a `nightly` development build of the data, which is updated most weekday mornings. These builds are useful for beta testing new outputs, but are ephemeral and may not be as well validated as the `stable` releases. Nightly builds are not archived and can't be cited. See [Why Cite a Versioned Release?](<https://docs.catalyst.coop/pudl/en/zensical-preview/citations_media/how_to_cite_pudl.html#cite-why-versioned>).

## PUDL Data Viewer

The [PUDL Data Viewer](<https://data.catalyst.coop/>) provides flexible search of table metadata, live data preview with filtering and sorting, and CSV export of up to 5 million rows. It provides access to all of the PUDL Parquet outputs, the minimally processed FERC Form 1, 2, 6, 60, and 714 data, and the FERC EQR.

It also provides links to download Parquet files for each table, which you can view locally with tools like [Tad](<https://www.tadviewer.com/>).

## Kaggle

Are you comfortable with Jupyter Notebooks? Want to explore a fresh version of all available PUDL data without needing to do any environment setup? We provide several [example notebooks on Kaggle](<https://www.kaggle.com/catalystcooperative/code>). (they are also pushed to our [PUDL Examples Repo on GitHub](<https://github.com/catalyst-cooperative/pudl-examples>)). These notebooks pull data directly from the Parquet outputs in S3 (see below) and so can also be used locally if you're familiar with setting up a Python environment and running Jupyter.

Our nightly build outputs also automatically update the [PUDL Kaggle dataset](<https://www.kaggle.com/datasets/catalystcooperative/pudl-project>) once a week. This dataset contains all the PUDL outputs, so it's quite large and can take a few minutes to copy into your Kaggle notebook's private workspace, but once it's copied, access will be fast.

## Cloud Storage

All PUDL data products are freely available in the [AWS Open Data Registry](<https://registry.opendata.aws/catalyst-cooperative-pudl/>) including both `stable` and `nightly` outputs and multiple years of past stable releases. These include data in Parquet, DuckDB, and SQLite formats. The AWS S3 bucket is:

```bash
s3://pudl.catalyst.coop
```

The same outputs are available in a similarly named "requester pays" Google Cloud Storage bucket. However, you will need to authenticate your GCP account. The GCS bucket is:

```bash
gs://pudl.catalyst.coop
```

The SQLite databases must be downloaded for local use, but Parquet and DuckDB files can be queried remotely using a number of different tools. Some examples below:

### Pandas

Using [Pandas read\_parquet()](<https://pandas.pydata.org/docs/reference/api/pandas.read_parquet.html>)

> [!NOTE]
>
> You will need to install pandas with the [extra cloud dependencies](<https://pandas.pydata.org/pandas-docs/stable/getting_started/install.html#install-optional-dependencies>).

```python
import pandas as pd

# Outputs from the most recent nightly build:
nightly_df = pd.read_parquet(
    "s3://pudl.catalyst.coop/nightly/core_eia__codes_energy_sources.parquet"
)
# Outputs from the most recent stable data release:
stable_df = pd.read_parquet(
    "s3://pudl.catalyst.coop/stable/core_eia__codes_energy_sources.parquet"
)
# A specific stable version of the data:
versioned_df = pd.read_parquet(
    "s3://pudl.catalyst.coop/v2024.11.0/core_eia__codes_energy_sources.parquet"
)
```

### DuckDB

[DuckDB](<https://duckdb.org/2021/06/25/querying-parquet.html>) with the [httpfs extension](<https://duckdb.org/docs/guides/network_cloud_storage/s3_import.html>) can query the PUDL outputs in place on S3 — you don't need to download anything first.

> [!NOTE]
>
> Our bucket name contains dots (`pudl.catalyst.coop`), which breaks DuckDB's default virtual-host S3 addressing: the request goes to `pudl.catalyst.coop.s3.us-west-2.amazonaws.com`, and AWS's wildcard TLS certificate (`*.s3.us-west-2.amazonaws.com`) only covers a single label, so the handshake fails. Create an anonymous S3 secret that uses path-style addressing to avoid this. It applies to both `read_parquet()` and `ATTACH`:

```sql
-- Install the httpfs extension once and it will be available in subsequent sessions
INSTALL httpfs;
LOAD httpfs;
CREATE SECRET (TYPE s3, PROVIDER config, REGION 'us-west-2', URL_STYLE 'path');
```

To query an individual Parquet file:

```sql
SELECT * FROM read_parquet('s3://pudl.catalyst.coop/nightly/core_eia__codes_energy_sources.parquet');
```

To query the full `pudl.duckdb` database, attach it read-only and refer to its tables by name:

```sql
ATTACH 's3://pudl.catalyst.coop/nightly/pudl.duckdb' AS pudl (READ_ONLY);
SELECT
    report_date,
    plant_id_eia,
    generator_id,
    capacity_mw
FROM pudl.out_eia__yearly_generators
WHERE technology_description = 'Nuclear';
```

The same works from the [DuckDB Python API](<https://duckdb.org/docs/stable/clients/python/overview>):

```python
import duckdb

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute(
    "CREATE SECRET (TYPE s3, PROVIDER config, REGION 'us-west-2', URL_STYLE 'path')"
)
con.execute("ATTACH 's3://pudl.catalyst.coop/nightly/pudl.duckdb' AS pudl (READ_ONLY)")
df = con.execute(
    "SELECT * FROM pudl.out_eia__yearly_generators WHERE technology_description = 'Nuclear'"
).df()
```

Downloading `pudl.duckdb` for local use works too, and will be faster if you plan to run many queries — see [Direct Links for Bulk Download](<#direct-download>).

### Polars

[Polars](<https://docs.pola.rs/>) can scan the [Parquet outputs directly from S3](<https://docs.pola.rs/user-guide/io/cloud-storage/>), using lazy evaluation so that filters and column selection are pushed down and only the data you actually need is downloaded:

```python
import polars as pl

lf = pl.scan_parquet(
    "s3://pudl.catalyst.coop/nightly/out_eia__yearly_generators.parquet",
    storage_options={"aws_region": "us-west-2", "aws_skip_signature": "true"},
)
df = (
    lf.filter(pl.col("technology_description") == "Nuclear")
    .select("report_date", "plant_id_eia", "generator_id", "capacity_mw")
    .collect()
)
```

### R (dplyr)

The [arrow](<https://arrow.apache.org/docs/r/>) package lets you [open a Parquet file directly from S3](<https://www.pmassicotte.com/posts/2024-05-01-query-s3-duckplyr/>) with [dplyr](<https://dplyr.tidyverse.org/>) verbs. Column selection and row filters are pushed down to Arrow, so only the data you ask for is read; call `collect()` to pull the result into a regular data frame:

```r
library(arrow)
library(dplyr)

generators <- open_dataset(
  "s3://pudl.catalyst.coop/nightly/out_eia__yearly_generators.parquet",
  format = "parquet"
)

df <- generators |>
  filter(technology_description == "Nuclear") |>
  select(report_date, plant_id_eia, generator_id, capacity_mw) |>
  collect()
```

### The AWS CLI

You can also use [the AWS CLI](<https://aws.amazon.com/cli/>) to see what data is available and download it locally. For example, to list the contents of the AWS S3 bucket to see what historic versions are available:

```bash
aws s3 ls --no-sign-request s3://pudl.catalyst.coop/
```

To list the contents of a particular version:

```bash
aws s3 ls --no-sign-request s3://pudl.catalyst.coop/v2026.8.0/
```

To download the full PUDL DuckDB database (9 GB) from the nightly build outputs:

```bash
aws s3 cp --no-sign-request s3://pudl.catalyst.coop/nightly/pudl.duckdb .
```

### Direct Links for Bulk Download

The links below allow bulk download of the most recent `nightly` builds of the PUDL Parquet, DuckDB, and SQLite outputs, as well as their associated metadata in JSON. Each database is listed with every way to get its data and metadata. Expand a database to see its downloads.

#### PUDL databases and metadata

> [!NOTE]
>
> **PUDL: Main Database**
>
> | Contents | Format | Years | Size | Download |
> | --- | --- | --- | --- | --- |
> | Fully processed data, all tables | Parquet (ZIP) | all years | \~12.0 GB | [pudl\_parquet.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/pudl_parquet.zip>) |
> | Fully processed data, excluding hourly tables | DuckDB | all years | \~10.6 GB | [pudl.duckdb](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/pudl.duckdb>) |
> | Parquet Data Package descriptor | JSON | all years | \~3.4 MB | [pudl\_parquet\_datapackage.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/pudl_parquet_datapackage.json>) |
> | Fully processed data, excluding hourly tables (deprecated) | SQLite (ZIP) | all years | \~3.5 GB | [pudl.sqlite.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/pudl.sqlite.zip>) |

> [!NOTE]
>
> **Census DP1: Profile of General Demographic Characteristics**
>
> | Contents | Format | Years | Size | Download |
> | --- | --- | --- | --- | --- |
> | Census 2010 DP1 data | SQLite (ZIP) | 2010 | \~510 MB | [censusdp1tract.sqlite.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/censusdp1tract.sqlite.zip>) |

The Parquet ZIP file contains one file per table, with a `datapackage.json` descriptor. The descriptor is a [Frictionless Data Package v2](<https://datapackage.org/>) listing every PUDL Parquet table with full column types, constraints, and foreign keys, so you can browse the schema of every table without downloading any data. The hourly tables are only distributed as Parquet. The Census DP1 data is only available as SQLite.

#### Raw FERC DBF & XBRL data converted to Parquet

The minimally processed FERC data is also published as Parquet, with one directory per form and filing era. Each directory holds one Parquet file per raw table, plus a `datapackage.json` [Frictionless Data Package](<https://specs.frictionlessdata.io/data-package/>) descriptor listing the tables and their columns. These descriptors follow the original (v1) conventions and are not validated against the Data Package v2 standard. We recommend Parquet for programmatic access, since DuckDB, Polars, and pandas can read just the tables, columns, and rows you need directly from S3 without downloading a whole database. It is also what the [PUDL Data Viewer](<#access-viewer>) serves for the raw FERC tables.

| Form | DBF (older filings) | XBRL (2021 onward) |
| --- | --- | --- |
| FERC Form 1 | `s3://pudl.catalyst.coop/nightly/ferc1_dbf/` | `s3://pudl.catalyst.coop/nightly/ferc1_xbrl/` |
| FERC Form 2 | `s3://pudl.catalyst.coop/nightly/ferc2_dbf/` | `s3://pudl.catalyst.coop/nightly/ferc2_xbrl/` |
| FERC Form 6 | `s3://pudl.catalyst.coop/nightly/ferc6_dbf/` | `s3://pudl.catalyst.coop/nightly/ferc6_xbrl/` |
| FERC Form 60 | `s3://pudl.catalyst.coop/nightly/ferc60_dbf/` | `s3://pudl.catalyst.coop/nightly/ferc60_xbrl/` |
| FERC Form 714 | (none) | `s3://pudl.catalyst.coop/nightly/ferc714_xbrl/` |

The same directories are published under `stable/` and under each versioned release (e.g. `v2026.8.0/`) in place of `nightly/`. Within a directory, tables and their descriptor have predictable names:

```text
s3://pudl.catalyst.coop/nightly/<form>_<era>/datapackage.json
s3://pudl.catalyst.coop/nightly/<form>_<era>/<table_name>.parquet
```

> [!NOTE]
>
> The `<form>_<era>_datapackage.json` files at the top level of `nightly/` (e.g. `ferc1_xbrl_datapackage.json`) describe the SQLite files in [Raw FERC data and metadata](<#access-raw-ferc>), not these Parquet files. To browse the schema of the Parquet tables, use the `datapackage.json` inside the form/era directory.

For example, to list every Form 1 XBRL table and query one of them with DuckDB:

```sql
INSTALL httpfs;
LOAD httpfs;
-- Path-style S3 addressing is required because our bucket name contains dots.
CREATE SECRET (TYPE s3, PROVIDER config, REGION 'us-west-2', URL_STYLE 'path');
SELECT file FROM glob('s3://pudl.catalyst.coop/nightly/ferc1_xbrl/*.parquet');
SELECT * FROM read_parquet(
    's3://pudl.catalyst.coop/nightly/ferc1_xbrl/identification_001_duration.parquet'
);
```

Or with Polars:

```python
import polars as pl

df = pl.scan_parquet(
    "s3://pudl.catalyst.coop/nightly/ferc1_xbrl/identification_001_duration.parquet",
    storage_options={"aws_region": "us-west-2", "aws_skip_signature": "true"},
).collect()
```

#### Raw FERC data and metadata

We convert the raw FERC DBF and XBRL filings into formats that are easier to work with and publish them with every nightly build, whether or not the data has been integrated into the main PUDL database. Each form is listed below with every way to get its data and metadata. Expand a form to see its downloads. The DBF era (2020 and earlier) and the XBRL era (2021 to the present) are published separately because their tables differ. See [Raw FERC Data](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/raw_ferc_data.html>) for more on the two eras.

> [!NOTE]
>
> **FERC Form 1: Annual Report of Major Electric Utilities**
>
> | Contents | Format | Years | Size | Download |
> | --- | --- | --- | --- | --- |
> | Data derived from DBF | Parquet (ZIP) | 1994-2020 | \~130 MB | [ferc1\_dbf.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc1_dbf.zip>) |
> | DBF Data Package descriptor | JSON | 1994-2020 | \~270 KB | [ferc1\_dbf\_datapackage.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc1_dbf_datapackage.json>) |
> | Data derived from XBRL | Parquet (ZIP) | 2021-present | \~95 MB | [ferc1\_xbrl.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc1_xbrl.zip>) |
> | Data derived from XBRL | DuckDB | 2021-present | \~240 MB | [ferc1\_xbrl.duckdb](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc1_xbrl.duckdb>) |
> | XBRL Data Package descriptor | JSON | 2021-present | \~2.3 MB | [ferc1\_xbrl\_datapackage.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc1_xbrl_datapackage.json>) |
> | XBRL taxonomy metadata | JSON | 2021-present | \~8.5 MB | [ferc1\_xbrl\_taxonomy\_metadata.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc1_xbrl_taxonomy_metadata.json>) |
> | Chart of accounts | JSON | all years | \~230 KB | [ferc1\_accounts.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc1_accounts.json>) |
> | Schedule index | JSON | all years | \~84 KB | [ferc1\_schedules.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc1_schedules.json>) |
> | Data derived from DBF (deprecated) | SQLite (ZIP) | 1994-2020 | \~280 MB | [ferc1\_dbf.sqlite.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc1_dbf.sqlite.zip>) |
> | Data derived from XBRL (deprecated) | SQLite (ZIP) | 2021-present | \~250 MB | [ferc1\_xbrl.sqlite.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc1_xbrl.sqlite.zip>) |

> [!NOTE]
>
> **FERC Form 2: Annual Report of Major Natural Gas Companies**
>
> | Contents | Format | Years | Size | Download |
> | --- | --- | --- | --- | --- |
> | Data derived from DBF | Parquet (ZIP) | 1996-2020 | \~34 MB | [ferc2\_dbf.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc2_dbf.zip>) |
> | DBF Data Package descriptor | JSON | 1996-2020 | \~220 KB | [ferc2\_dbf\_datapackage.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc2_dbf_datapackage.json>) |
> | Data derived from XBRL | Parquet (ZIP) | 2021-present | \~15 MB | [ferc2\_xbrl.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc2_xbrl.zip>) |
> | Data derived from XBRL | DuckDB | 2021-present | \~99 MB | [ferc2\_xbrl.duckdb](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc2_xbrl.duckdb>) |
> | XBRL Data Package descriptor | JSON | 2021-present | \~2.3 MB | [ferc2\_xbrl\_datapackage.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc2_xbrl_datapackage.json>) |
> | XBRL taxonomy metadata | JSON | 2021-present | \~7.2 MB | [ferc2\_xbrl\_taxonomy\_metadata.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc2_xbrl_taxonomy_metadata.json>) |
> | Chart of accounts | JSON | all years | \~230 KB | [ferc2\_accounts.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc2_accounts.json>) |
> | Schedule index | JSON | all years | \~86 KB | [ferc2\_schedules.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc2_schedules.json>) |
> | Data derived from DBF (deprecated) | SQLite (ZIP) | 1996-2020 | \~75 MB | [ferc2\_dbf.sqlite.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc2_dbf.sqlite.zip>) |
> | Data derived from XBRL (deprecated) | SQLite (ZIP) | 2021-present | \~37 MB | [ferc2\_xbrl.sqlite.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc2_xbrl.sqlite.zip>) |

> [!NOTE]
>
> **FERC Form 6: Annual Report of Oil Pipeline Companies**
>
> | Contents | Format | Years | Size | Download |
> | --- | --- | --- | --- | --- |
> | Data derived from DBF | Parquet (ZIP) | 2000-2020 | \~19 MB | [ferc6\_dbf.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc6_dbf.zip>) |
> | DBF Data Package descriptor | JSON | 2000-2020 | \~130 KB | [ferc6\_dbf\_datapackage.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc6_dbf_datapackage.json>) |
> | Data derived from XBRL | Parquet (ZIP) | 2021-present | \~11 MB | [ferc6\_xbrl.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc6_xbrl.zip>) |
> | Data derived from XBRL | DuckDB | 2021-present | \~56 MB | [ferc6\_xbrl.duckdb](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc6_xbrl.duckdb>) |
> | XBRL Data Package descriptor | JSON | 2021-present | \~1.3 MB | [ferc6\_xbrl\_datapackage.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc6_xbrl_datapackage.json>) |
> | XBRL taxonomy metadata | JSON | 2021-present | \~3.0 MB | [ferc6\_xbrl\_taxonomy\_metadata.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc6_xbrl_taxonomy_metadata.json>) |
> | Chart of accounts | JSON | all years | \~46 KB | [ferc6\_accounts.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc6_accounts.json>) |
> | Schedule index | JSON | all years | \~45 KB | [ferc6\_schedules.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc6_schedules.json>) |
> | Data derived from DBF (deprecated) | SQLite (ZIP) | 2000-2020 | \~44 MB | [ferc6\_dbf.sqlite.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc6_dbf.sqlite.zip>) |
> | Data derived from XBRL (deprecated) | SQLite (ZIP) | 2021-present | \~30 MB | [ferc6\_xbrl.sqlite.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc6_xbrl.sqlite.zip>) |

> [!NOTE]
>
> **FERC Form 60: Annual Report of Centralized Service Companies**
>
> | Contents | Format | Years | Size | Download |
> | --- | --- | --- | --- | --- |
> | Data derived from DBF | Parquet (ZIP) | 2006-2020 | \~2.0 MB | [ferc60\_dbf.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc60_dbf.zip>) |
> | DBF Data Package descriptor | JSON | 2006-2020 | \~72 KB | [ferc60\_dbf\_datapackage.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc60_dbf_datapackage.json>) |
> | Data derived from XBRL | Parquet (ZIP) | 2021-present | \~3.9 MB | [ferc60\_xbrl.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc60_xbrl.zip>) |
> | Data derived from XBRL | DuckDB | 2021-present | \~21 MB | [ferc60\_xbrl.duckdb](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc60_xbrl.duckdb>) |
> | XBRL Data Package descriptor | JSON | 2021-present | \~980 KB | [ferc60\_xbrl\_datapackage.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc60_xbrl_datapackage.json>) |
> | XBRL taxonomy metadata | JSON | 2021-present | \~2.0 MB | [ferc60\_xbrl\_taxonomy\_metadata.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc60_xbrl_taxonomy_metadata.json>) |
> | Chart of accounts | JSON | all years | \~58 KB | [ferc60\_accounts.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc60_accounts.json>) |
> | Schedule index | JSON | all years | \~27 KB | [ferc60\_schedules.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc60_schedules.json>) |
> | Data derived from DBF (deprecated) | SQLite (ZIP) | 2006-2020 | \~2.9 MB | [ferc60\_dbf.sqlite.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc60_dbf.sqlite.zip>) |
> | Data derived from XBRL (deprecated) | SQLite (ZIP) | 2021-present | \~5.5 MB | [ferc60\_xbrl.sqlite.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc60_xbrl.sqlite.zip>) |

> [!NOTE]
>
> **FERC Form 714: Annual Electric Balancing Authority Area and Planning Area Report**
>
> | Contents | Format | Years | Size | Download |
> | --- | --- | --- | --- | --- |
> | Data derived from XBRL | Parquet (ZIP) | 2021-present | \~31 MB | [ferc714\_xbrl.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc714_xbrl.zip>) |
> | Data derived from XBRL | DuckDB | 2021-present | \~60 MB | [ferc714\_xbrl.duckdb](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc714_xbrl.duckdb>) |
> | XBRL Data Package descriptor | JSON | 2021-present | \~66 KB | [ferc714\_xbrl\_datapackage.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc714_xbrl_datapackage.json>) |
> | XBRL taxonomy metadata | JSON | 2021-present | \~190 KB | [ferc714\_xbrl\_taxonomy\_metadata.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc714_xbrl_taxonomy_metadata.json>) |
> | Schedule index | JSON | all years | \~9 KB | [ferc714\_schedules.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc714_schedules.json>) |
> | Data derived from XBRL (deprecated) | SQLite (ZIP) | 2021-present | \~240 MB | [ferc714\_xbrl.sqlite.zip](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc714_xbrl.sqlite.zip>) |

The Parquet ZIP files contain one file per table, with a `datapackage.json` descriptor. The XBRL taxonomy metadata describes the structure of the XBRL filings. There is no DuckDB version of the DBF-derived data yet, and Form 714 has no DBF era.

#### Querying the raw FERC DuckDB files

The DuckDB files let you query the raw FERC XBRL data remotely, without downloading it. Within DuckDB you can do queries like this:

```sql
INSTALL httpfs;
LOAD httpfs;
-- Path-style S3 addressing is required because our bucket name contains dots.
-- See the DuckDB notes under Cloud Storage above.
CREATE SECRET (TYPE s3, PROVIDER config, REGION 'us-west-2', URL_STYLE 'path');
ATTACH 's3://pudl.catalyst.coop/nightly/ferc1_xbrl.duckdb' AS ferc1_xbrl (READ_ONLY);
SELECT * FROM ferc1_xbrl.transmission_lines_added_during_year_424_duration;
```

You can also use the [DuckDB Python API](<https://duckdb.org/docs/stable/clients/python/overview>) to create a connection and execute the above statements, and then use that connection with [`pandas.read_sql`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.read_sql.html#pandas.read_sql>) and other libraries that understand DBAPI connections.

#### FERC charts of accounts and schedule indexes

Two JSON files per form help you find the raw tables that hold a given schedule or account. Their download links are in the tables above.

- `ferc{N}_accounts.json` (Forms 1, 2, 6 and 60): the form's chart of accounts from 18 C.F.R., with each account's description, chart, section, parent account, and eCFR citation.
- `ferc{N}_schedules.json` (Forms 1, 2, 6, 60 and 714): every schedule of the form, with its title, a description, the XBRL, DBF and PUDL tables that hold its data, and the FERC accounts it cites. It includes the schedules FERC has dropped, with the final year each was required.

A JSON Schema for each kind of file describes every field, and is the same for all the forms:

- [ferc\_accounts.schema.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc_accounts.schema.json>)
- [ferc\_schedules.schema.json](<https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/ferc_schedules.schema.json>)

They are also rendered as browsable pages in the [data dictionaries](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/index.html>). See [FERC charts of accounts and schedule indexes](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/metadata.html#ferc-account-schedule-metadata>) for how they are compiled.

### FERC EQR (Form 920)

In early 2026 we started processing and distributing the [FERC Electric Quarterly Reports (EQR)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferceqr.html>) dataset as a partitioned Apache Parquet dataset. Even as Parquet the EQR is well over 100 GB, so unlike the other PUDL data products, we can't archive it on Zenodo or provide access to multiple historical versions through S3. Instead, we update a single set of outputs in S3 on a quarterly basis. The current outputs can be found at:

```bash
aws s3 ls --no-sign-request s3://pudl.catalyst.coop/ferceqr/
```

Each of the subdirectories corresponds to a table. Like the main PUDL database, these tables are documented in the [PUDL Data Dictionary](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html>):

- [`core_ferceqr__contracts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-contracts>)
- [`core_ferceqr__quarterly_identity`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-quarterly-identity>)
- [`core_ferceqr__quarterly_index_pub`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-quarterly-index-pub>)
- [`core_ferceqr__transactions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-transactions>)

A [Frictionless Data Package v2](<https://datapackage.org/>) descriptor for the whole dataset, with the size and SHA-256 hash of every file, is published at `s3://pudl.catalyst.coop/ferceqr/datapackage.json`.

The subdirectories contain a number of Parquet files (`2025q3.parquet`, `2025q2.parquet`, etc.), each containing one quarter of data for that table. Most tools for reading Parquet files out of cloud storage are able to query and read from many files sharing the same schema at the same time, typically with file globbing wildcards. Note that the EQR tables (particularly [`core_ferceqr__transactions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-transactions>)) can be much larger than memory, so you will need to select only a subset of the data and/or use tools that are designed to work with large data efficiently like [DuckDB](<https://duckdb.org/docs/stable/>) or [Polars](<https://docs.pola.rs/>). Some brief examples:

```sql
INSTALL httpfs;
LOAD httpfs;
-- Path-style S3 addressing is required because our bucket name contains dots.
CREATE SECRET (TYPE s3, PROVIDER config, REGION 'us-west-2', URL_STYLE 'path');
SELECT * FROM 's3://pudl.catalyst.coop/ferceqr/core_ferceqr__contracts/*.parquet'
WHERE seller_company_name LIKE '%Bonneville%'
LIMIT 10;
```

```python
import duckdb

# Path-style S3 addressing is required because our bucket name contains dots.
con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute(
    "CREATE SECRET (TYPE s3, PROVIDER config, REGION 'us-west-2', URL_STYLE 'path')"
)
# Query S3 with DuckDB and convert the result to pandas
df = con.execute("""
   SELECT *
   FROM 's3://pudl.catalyst.coop/ferceqr/core_ferceqr__contracts/*.parquet'
   WHERE seller_company_name LIKE '%Bonneville%'
   LIMIT 10
""").to_df()
```

```python
import polars as pl

# Use scan_parquet (lazy evaluation) and filter
df = (
    pl.scan_parquet(
        "s3://pudl.catalyst.coop/ferceqr/core_ferceqr__contracts/*.parquet",
        storage_options={"aws_region": "us-west-2", "aws_skip_signature": "True"},
    )
    .filter(pl.col("seller_company_name").str.contains("Bonneville"))
    .head(10)
    .collect()
)
```

## Coding Agents (PUDL Agent Skill)

If you already work with an AI coding agent (Claude Code, OpenCode, Pi, and similar tools), you can install the **PUDL agent skill** from the [catalyst-cooperative/agent-skills](<https://github.com/catalyst-cooperative/agent-skills>) repository on GitHub. The skill teaches your agent how to:

- discover which PUDL tables exist and what each table and column means,
- surface data-quality caveats and usage warnings recorded in the table metadata, and
- load the Parquet outputs directly from S3 or a local directory into a notebook or script.

It reads the same published Parquet outputs and Frictionless metadata described elsewhere on this page, and does not require the `pudl` Python package to be installed. See the [skill's README](<https://github.com/catalyst-cooperative/agent-skills/tree/main/skills/pudl>) for installation and usage instructions. It builds on a companion `datapackage` skill defined in the same repository which provides similar help for any dataset described by a `datapackage.json` descriptor.

## Zenodo Archives

If you want a specific, immutable version of our data for any reason, you can find them all [here on Zenodo](<https://zenodo.org/doi/10.5281/zenodo.3653158>). Zenodo assigns long-lived DOIs to each archive, suitable for citation in academic journals and other publications. The most recent versioned PUDL data release can always be found using this Concept DOI: [https://doi.org/10.5281/zenodo.3653158](<https://doi.org/10.5281/zenodo.3653158>)

When you cite PUDL, use the DOI for the specific version you used, not the Concept DOI. See [How to Cite PUDL](<https://docs.catalyst.coop/pudl/en/zensical-preview/citations_media/how_to_cite_pudl.html>) for details and example citations.

From Zenodo you can download the `pudl.duckdb` database, individual SQLite databases, a zipfile containing all the Parquet files bundled together (`pudl_parquet.zip`, which includes a `datapackage.json` descriptor), and the standalone `pudl_parquet_datapackage.json` descriptor for browsing the schema without downloading any data.

The documentation for the latest such stable build is [here](<https://docs.catalyst.coop/pudl/en/stable/>). You can access the documentation for a specific version by hovering over the version selector at the bottom left of the page.

## Raw Data

Sometimes you want to see the raw data that is published by the government, but it's hard to find or difficult to download, or you want to see what an older version of the published data looked like prior to being revised or deleted.

We use Zenodo to archive and version our raw data inputs. You can find all of our archives in [the Catalyst Cooperative Community](<https://zenodo.org/communities/catalyst-cooperative/>).

These have been minimally processed - in some cases, we've compressed them or grouped them into ZIP archives to fit the Zenodo repository requirements. In all cases we've added some metadata to help identify the resources you're looking for. But, apart from that, these datasets are unmodified.

## Development Environment

If you want to run the PUDL data processing pipeline yourself from scratch, run the software tests, or make changes to the source code, you'll need to set up our development environment. This is a bit involved, so it has its [own separate documentation](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/dev_setup.html>).

Most users shouldn't need to do this, and will probably find working with the pre-processed data via one of the other access modes easier. But if you want to [contribute to the project](<https://docs.catalyst.coop/pudl/en/zensical-preview/CONTRIBUTING.html>), please give it a shot!
