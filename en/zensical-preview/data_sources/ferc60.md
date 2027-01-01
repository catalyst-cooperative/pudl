# FERC Form 60 -- Annual Report of Centralized Service Companies

|  |  |
| --- | --- |
| **Source URL** | [https://www.ferc.gov/filing-forms/service-companies-filing-forms](<https://www.ferc.gov/filing-forms/service-companies-filing-forms>) |
| **Source Description** | The Federal Energy Regulatory Commission (FERC) Form 60 is a comprehensive financial and operating report submitted for centralized service companies. |
| **Respondents** | Centralized service companies in utility holding company systems. |
| **Records Liberated** | \~0.2 million (\~110 raw tables) |
| **Source Format** | XBRL (.XBRL) and Visual FoxPro Database (.DBC/.DBF) |
| **Download Size** | 64 MB |
| **Temporal Coverage** | 2006-2025 |
| **PUDL Code** | `ferc60` |
| **Unprocessed Source Data Archive** | [10.5281/zenodo.7126434](<https://doi.org/10.5281/zenodo.7126434>) |
| **Issues** | [Open FERC Form 60 -- Annual Report of Centralized Service Companies issues](<https://github.com/catalyst-cooperative/pudl/issues?utf8=✓&q=is%3Aissue+is%3Aopen+label%3Aferc60>) |

## Background

The FERC Form 60, otherwise known as the **Annual Report of Centralized Service Companies**, contains financial data for the service companies that sell administrative, managerial, financial, accounting, recordkeeping, legal or engineering services to the other companies in the same utility holding company system. These centralized service companies don't fit into [FERC Form 1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc1.html>), [Form 2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc2.html>) or [Form 6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc6.html>), because they serve electric, gas and oil pipeline affiliates alike. FERC began collecting the form after Congress repealed the Public Utility Holding Company Act of 1935 and replaced it with the Public Utility Holding Company Act of 2005, which gave FERC access to the books and records of holding company systems.

The form is a balance sheet, income statement and a set of schedules for service company property, investments, receivables from associate companies, proprietary capital, long-term debt and current liabilities, followed by schedules analyzing what the service company charged and billed its associate and nonassociate companies and how it allocated its costs. The accounts are defined by the Uniform System of Accounts for centralized service companies ([18 C.F.R. Part 367](<https://www.ecfr.gov/current/title-18/part-367>)).

> [!NOTE]
>
> PUDL has not yet integrated any Form 60 data into the main PUDL database. This page collects the raw data and the documentation we have gathered about it.

### Download additional documentation

Blank forms and instructions archived from FERC. The PDFs are from the DBF reporting era (2020 and earlier), and the HTML form is the current XBRL-era form. The PDFs begin with the form's general instructions.

- [Ferc60 Blank 2019-05-31 (PDF)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc60/ferc60_blank_2019-05-31.pdf>)
- [Ferc60 Blank 2023-01-31 (PDF)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc60/ferc60_blank_2023-01-31.pdf>)
- [Ferc60 Blank 2025-07-31 (HTML)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc60/ferc60_blank_2025-07-31.html>)
- [Ferc60 Blank 2026-04-01 (HTML)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc60/ferc60_blank_2026-04-01.html>)

Other resources:

- [FERC Form 60 historical VFP data](<https://www.ferc.gov/filing-forms/service-companies-filing-forms/Form-60-Historical-VFP-Data>) is where FERC publishes the DBF-era database.
- [18 C.F.R. § 369.1](<https://www.ecfr.gov/current/title-18/section-369.1>) prescribes the form and [§ 366.23](<https://www.ecfr.gov/current/title-18/section-366.23>) requires centralized service companies to file it.
- The [Form 60 XBRL taxonomy](<https://xbrlview.ferc.gov/yeti/resources/yeti-gwt/Yeti.jsp#tax~(id~6*v~152)!net~(a~103*l~29)!lang~(code~en)!rg~(rg~7*p~1)>) in FERC's taxonomy viewer shows the structure of the XBRL filings.

### Data available through PUDL

No Form 60 tables have been integrated into the main PUDL database yet. The raw data covers 2006 to the present, in about 110 tables and 0.2 million records. It is published as Apache Parquet files and, for the XBRL era, as a DuckDB database. SQLite databases are also available while they are being deprecated. See [Data Access](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html>) for download links, and [Raw FERC Data](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/raw_ferc_data.html>) for how the DBF and XBRL reporting eras differ.

The compiled schedule index covers the 23 schedules of the current form and 4 that FERC has dropped, and the chart of accounts has 171 accounts. Browse them in the [Form 60 schedules and accounts](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc60_schedules_accounts.html>) data dictionary to work out which raw tables hold a given piece of information, or download them as JSON (see [FERC charts of accounts and schedule indexes](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html#access-ferc-metadata>)).

The form identifies most schedules by a Roman numeral, Schedule I through Schedule XXI, and most DBF table names use those numerals: `f60_i_comp_bal` holds Schedule I, which starts on page 101. The schedule index gives both the name and the page of every schedule, as does the List of Schedules on page 2 of the blank form.

### Who submits this data?

Under [18 C.F.R. § 366.23](<https://www.ecfr.gov/current/title-18/section-366.23>) every centralized service company in a holding company system must file Form 60, unless FERC exempts it or grants a waiver. A centralized service company is one that provides services such as administrative, managerial, financial, accounting, recordkeeping, legal or engineering services to other companies in the same holding company system ([§ 367.1](<https://www.ecfr.gov/current/title-18/section-367.1>)). Service companies that only provide a discrete good or service, such as fuel supply or construction companies, don't file Form 60. They file a short narrative description of their functions (FERC-61) instead. Annual reports are due on May 1 of the following year and must be filed electronically.

### What does the original data look like?

Form 60 data comes in the two reporting eras described on the [Raw FERC Data](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/raw_ferc_data.html>) page.

- **DBF era (2006-2020):** The raw DBF database has 44 tables, named `f60_<schedule>_<description>`. Most use the Roman numeral of the schedule, a few use the page number (`f60_001` and `f60_002`), and three use the account number (`f60_457`, `f60_458` and `f60_930_2`).
- **XBRL era (2021-present):** The raw XBRL database has about 65 tables. The unprocessed filings are archived on Zenodo under [concept DOI 10.5281/zenodo.7126434](<https://doi.org/10.5281/zenodo.7126434>).

## Notable Irregularities

Besides the general issues described on the [Raw FERC Data](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/raw_ferc_data.html>) page, we noticed these about Form 60:

- **Few respondents.** Only 57 respondents appear in the DBF respondent table, so most tables have just a few dozen filers each year.
- **Some tables aren't placed in the schedule index.** A few DBF tables can't be tied to a schedule from their names (`f60_920_dept_salary`, `f60_xvii_expns_dept_srv` and `f60_stmt_comp_cap_billed`), so the schedule index leaves them out.
- **The chart of accounts refers to other charts.** Form 60 uses the accounts of Form 1 and Form 2 for the operating expense accounts it shares with them, so the chart of accounts has ranges such as 500-598 that point to another form's chart.
- **An account number the form gets wrong.** On page 301 the blank form numbers an income statement line 409.4, but the regulations number income taxes on extraordinary items 409.3. The schedule index leaves the reference out.

## PUDL Data Transformations

Form 60 data hasn't been integrated into the main PUDL database yet, so there are no PUDL transformations to describe. The raw data is published as FERC reported it.
