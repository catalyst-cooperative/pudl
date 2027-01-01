# FERC Form 6 -- Annual Report of Oil Pipeline Companies

|  |  |
| --- | --- |
| **Source URL** | [https://www.ferc.gov/industries-data/oil/oil-industry-forms](<https://www.ferc.gov/industries-data/oil/oil-industry-forms>) |
| **Source Description** | The Federal Energy Regulatory Commission (FERC) Form 6 is a comprehensive financial and operating report submitted for oil pipelines rate regulation and financial audits. |
| **Respondents** | Interstate oil pipeline carriers. |
| **Records Liberated** | \~3.5 million (\~220 raw tables) |
| **Source Format** | XBRL (.XBRL) and Visual FoxPro Database (.DBC/.DBF) |
| **Download Size** | 184 MB |
| **Temporal Coverage** | 2000-2025 |
| **PUDL Code** | `ferc6` |
| **Unprocessed Source Data Archive** | [10.5281/zenodo.7126395](<https://doi.org/10.5281/zenodo.7126395>) |
| **Issues** | [Open FERC Form 6 -- Annual Report of Oil Pipeline Companies issues](<https://github.com/catalyst-cooperative/pudl/issues?utf8=✓&q=is%3Aissue+is%3Aopen+label%3Aferc6>) |

## Background

The FERC Form 6, otherwise known as the **Annual Report of Oil Pipeline Companies**, contains financial and operating data for the interstate oil pipeline carriers that FERC regulates under the Interstate Commerce Act. The form was formerly the Interstate Commerce Commission's Form P. It has a balance sheet, income statement, statement of retained income and cash flows, followed by schedules for carrier property and depreciation, investments in and payables to affiliates, long-term debt, operating revenues and expenses, pipeline taxes, and operating statistics such as barrels received and delivered, barrel-miles and miles of pipeline operated. The accounts are defined by the Uniform System of Accounts for oil pipeline companies ([18 C.F.R. Part 352](<https://www.ecfr.gov/current/title-18/part-352>)).

Page 700, the **Annual Cost of Service Based Analysis Schedule**, reports the cost of service, rate base, rate of return and interstate throughput that FERC uses, following its Opinion No. 154-B methodology, when it reviews oil pipeline rates. Unlike the rest of the form it is also filed by carriers that are otherwise exempt from filing Form 6 (see below). Each oil pipeline carrier also files the quarterly Form 6-Q.

> [!NOTE]
>
> PUDL has not yet integrated any Form 6 data into the main PUDL database. This page collects the raw data and the documentation we have gathered about it.

### Download additional documentation

Blank forms and instructions archived from FERC. The PDF is from the DBF reporting era (2020 and earlier) and includes Form 6-Q. The HTML forms are the current XBRL-era forms.

- [Ferc6 Blank 2022-11-30 (PDF)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc6/ferc6_blank_2022-11-30.pdf>)
- [Ferc6 Blank 2025-07-31 (HTML)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc6/ferc6_blank_2025-07-31.html>)
- [Ferc6 Blank 2026-04-01 (HTML)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc6/ferc6_blank_2026-04-01.html>)
- [Ferc6Q Blank 2025-07-31 (HTML)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc6/ferc6q_blank_2025-07-31.html>)
- [Ferc6Q Blank 2026-04-01 (HTML)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc6/ferc6q_blank_2026-04-01.html>)

Other resources:

- [FERC oil industry forms](<https://www.ferc.gov/industries-data/oil/oil-industry-forms>) lists the current forms, filing instructions and orders.
- [Form No. 6](<https://www.ferc.gov/oil/general-information/oil-industry-forms/form-no-6-annual-report-oil-pipeline-companies>) and [Form No. 6-Q](<https://www.ferc.gov/oil/general-information/oil-industry-forms/form-no-6-q-quarterly-report-oil-pipeline-companies>) are FERC's pages for the annual and quarterly reports.
- [18 C.F.R. § 357.2](<https://www.ecfr.gov/current/title-18/section-357.2>) and [§ 357.4](<https://www.ecfr.gov/current/title-18/section-357.4>) prescribe Forms 6 and 6-Q.
- The [Form 6 XBRL taxonomy](<https://xbrlview.ferc.gov/yeti/resources/yeti-gwt/Yeti.jsp#tax~(id~24*v~153)!net~(a~473*l~116)!lang~(code~en)!rg~(rg~6*p~1)>) in FERC's taxonomy viewer shows the structure of the XBRL filings.

### Data available through PUDL

No Form 6 tables have been integrated into the main PUDL database yet. The raw data covers 2000 to the present, in about 220 tables and 3.5 million records. It is published as Apache Parquet files and, for the XBRL era, as a DuckDB database. SQLite databases are also available while they are being deprecated. See [Data Access](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html>) for download links, and [Raw FERC Data](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/raw_ferc_data.html>) for how the DBF and XBRL reporting eras differ.

The compiled schedule index covers all 42 schedules of the current form, and the chart of accounts has 151 accounts. Browse them in the [Form 6 schedules and accounts](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html>) data dictionary to work out which raw tables hold a given piece of information, or download them as JSON (see [FERC charts of accounts and schedule indexes](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html#access-ferc-metadata>)).

### Who submits this data?

Under [18 C.F.R. § 357.2](<https://www.ecfr.gov/current/title-18/section-357.2>) what an oil pipeline carrier files depends on its annual jurisdictional operating revenues in each of the three previous calendar years:

- **$500,000 or more:** the full Form 6.
- **More than $350,000 but less than $500,000:** pages 1 (identification and attestation), 301 (operating revenue accounts) and 700 (cost of service analysis).
- **$350,000 or less:** pages 1 and 700.

Newly established entities use projected data to decide which applies. Annual reports are due on April 18 of the following year and must be filed electronically. Every oil pipeline carrier also files the quarterly Form 6-Q, due 70 days after the end of each quarter ([§ 357.4](<https://www.ecfr.gov/current/title-18/section-357.4>)).

### What does the original data look like?

Form 6 data comes in the two reporting eras described on the [Raw FERC Data](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/raw_ferc_data.html>) page.

- **DBF era (2000-2020):** The raw DBF database has 71 tables, most named `f6_<description>`. The PDF of the blank form in the table above shows the layout of each schedule.
- **XBRL era (2021-present):** The raw XBRL database has about 150 tables. The unprocessed filings are archived on Zenodo under [concept DOI 10.5281/zenodo.7126395](<https://doi.org/10.5281/zenodo.7126395>).

## Notable Irregularities

Besides the general issues described on the [Raw FERC Data](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/raw_ferc_data.html>) page, we noticed this about Form 6:

- **Not every respondent files every page.** Exempt carriers file only pages 1, 301 and 700, so most tables have far fewer respondents than the form's full schedules imply.

## PUDL Data Transformations

Form 6 data hasn't been integrated into the main PUDL database yet, so there are no PUDL transformations to describe. The raw data is published as FERC reported it.
