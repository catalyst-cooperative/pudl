# FERC Form 2 -- Annual Report of Major Natural Gas Companies

|  |  |
| --- | --- |
| **Source URL** | [https://www.ferc.gov/industries-data/natural-gas/resources/industry-forms/form-no-2-major-natural-gas-pipeline-annual](<https://www.ferc.gov/industries-data/natural-gas/resources/industry-forms/form-no-2-major-natural-gas-pipeline-annual>) |
| **Source Description** | The Federal Energy Regulatory Commission (FERC) Form 2 is a comprehensive financial and operating report submitted for natural gas pipelines rate regulation and financial audits. |
| **Respondents** | Major interstate natural gas pipeline companies. |
| **Records Liberated** | \~5.5 million (\~410 raw tables) |
| **Source Format** | XBRL (.XBRL) and Visual FoxPro Database (.DBC/.DBF) |
| **Download Size** | 2097 MB |
| **Temporal Coverage** | 1996-2025 |
| **PUDL Code** | `ferc2` |
| **Unprocessed Source Data Archive** | [10.5281/zenodo.5879542](<https://doi.org/10.5281/zenodo.5879542>) |
| **Issues** | [Open FERC Form 2 -- Annual Report of Major Natural Gas Companies issues](<https://github.com/catalyst-cooperative/pudl/issues?utf8=✓&q=is%3Aissue+is%3Aopen+label%3Aferc2>) |

## Background

The FERC Form 2, otherwise known as the **Annual Report of Major Natural Gas Companies**, contains financial and operating data for the interstate natural gas pipeline companies that FERC regulates. It is the natural gas counterpart of the electric utility [FERC Form 1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc1.html>): a balance sheet, income statement, statement of retained earnings and cash flows, followed by detailed schedules for gas plant, revenues from transportation and storage, operating and maintenance expenses, and the pipeline system itself (compressor stations, storage projects, transmission lines, peak deliveries and the monthly gas account). The accounts are defined by the Uniform System of Accounts for natural gas companies ([18 C.F.R. Part 201](<https://www.ecfr.gov/current/title-18/part-201>)).

> [!NOTE]
>
> FERC's jurisdiction over natural gas is narrower than over electricity. Form 2 mostly describes interstate gas transmission pipeline companies and not the local gas distribution utilities that most customers buy from.

Form 2 is accompanied by the abbreviated Form 2-A, filed by nonmajor natural gas companies, and the quarterly Form 3-Q, which supplements both.

> [!NOTE]
>
> PUDL has not yet integrated any Form 2 data into the main PUDL database. This page collects the raw data and the documentation we have gathered about it.

### Download additional documentation

Blank forms and instructions archived from FERC. The PDFs are from the DBF reporting era (2020 and earlier), and the HTML form is the current XBRL-era form.

- [Ferc2 Blank 2005-03-31 (PDF)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc2/ferc2_blank_2005-03-31.pdf>)
- [Ferc2 Blank 2010-06-30 (PDF)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc2/ferc2_blank_2010-06-30.pdf>)
- [Ferc2 Blank 2020-12-31 (PDF)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc2/ferc2_blank_2020-12-31.pdf>)
- [Ferc2 Blank 2025-07-31 (HTML)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc2/ferc2_blank_2025-07-31.html>)
- [Ferc2 Blank 2026-04-01 (HTML)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc2/ferc2_blank_2026-04-01.html>)
- [Ferc2A Blank 2025-07-31 (HTML)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc2/ferc2a_blank_2025-07-31.html>)
- [Ferc2A Blank 2026-04-01 (HTML)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc2/ferc2a_blank_2026-04-01.html>)
- [Ferc3Q Gas Blank 2025-07-31 (HTML)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc2/ferc3q_gas_blank_2025-07-31.html>)
- [Ferc3Q Gas Blank 2026-04-01 (HTML)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc2/ferc3q_gas_blank_2026-04-01.html>)

Other resources:

- [FERC's Form No. 2 page](<https://www.ferc.gov/industries-data/natural-gas/resources/industry-forms/form-no-2-major-natural-gas-pipeline-annual>) has the current form, filing instructions and orders.
- [FERC Form 2, 2-A and 3-Q (gas) historical VFP data](<https://www.ferc.gov/industries-data/natural-gas/industry-forms/form-2-2a-3-q-gas-historical-vfp-data>) is where FERC publishes the DBF-era database.
- [18 C.F.R. § 260.1](<https://www.ecfr.gov/current/title-18/section-260.1>) and [§ 260.2](<https://www.ecfr.gov/current/title-18/section-260.2>) prescribe Forms 2 and 2-A.
- The [Form 2 XBRL taxonomy](<https://xbrlview.ferc.gov/yeti/resources/yeti-gwt/Yeti.jsp#tax~(id~1*v~155)!net~(a~3*l~4)!lang~(code~en)!rg~(rg~5*p~1)>) in FERC's taxonomy viewer shows the structure of the XBRL filings.

### Data available through PUDL

No Form 2 tables have been integrated into the main PUDL database yet. The raw data covers 1996 to the present, in about 410 tables and 5.5 million records. It is published as Apache Parquet files and, for the XBRL era, as a DuckDB database. SQLite databases are also available while they are being deprecated. See [Data Access](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html>) for download links, and [Raw FERC Data](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/raw_ferc_data.html>) for how the DBF and XBRL reporting eras differ.

The compiled schedule index covers all 84 schedules of the current form, and the chart of accounts has 586 accounts. Browse them in the [Form 2 schedules and accounts](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc2_schedules_accounts.html>) data dictionary to work out which raw tables hold a given piece of information, or download them as JSON (see [FERC charts of accounts and schedule indexes](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html#access-ferc-metadata>)).

### Who submits this data?

Under [18 C.F.R. § 260.1](<https://www.ecfr.gov/current/title-18/section-260.1>) a natural gas company must file Form 2 if its combined gas transported or stored for a fee exceeded 50 million dekatherms (Dth) in each of the three previous calendar years. Nonmajor companies whose total gas sales or volume transactions exceeded 200,000 Dth in each of those years file the abbreviated Form 2-A ([§ 260.2](<https://www.ecfr.gov/current/title-18/section-260.2>)). Newly established entities use projected data to decide which applies. Annual reports are due on April 18 of the following year and must be filed electronically.

### What does the original data look like?

Form 2 data comes in the two reporting eras described on the [Raw FERC Data](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/raw_ferc_data.html>) page.

- **DBF era (1996-2020):** Years 1996 to 1999 come both as split archives and as full archives, and we use the aggregated archives. Data for 1991 to 1995 uses different formats that we haven't yet investigated, so PUDL's coverage begins in 1996. The raw DBF database has 117 tables, most named `f2_<page>_<description>`.
- **XBRL era (2021-present):** The raw XBRL database has about 300 tables. The unprocessed filings are archived on Zenodo under [concept DOI 10.5281/zenodo.5879542](<https://doi.org/10.5281/zenodo.5879542>).

## Notable Irregularities

Besides the general issues described on the [Raw FERC Data](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/raw_ferc_data.html>) page, we noticed this about Form 2:

- **An account number the form gets wrong.** On page 336 the blank form labels amortization of underground storage land "Account 402.2", but the number of that account in the regulations is 404.2. The schedule index leaves the reference out.

## PUDL Data Transformations

Form 2 data hasn't been integrated into the main PUDL database yet, so there are no PUDL transformations to describe. The raw data is published as FERC reported it.
