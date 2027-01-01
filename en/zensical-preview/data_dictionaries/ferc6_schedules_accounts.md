# FERC Form 6 Schedules and Accounts

This page lists the schedules and chart of accounts of FERC Form 6, and where the data for each is found in the raw data. It is generated from the compiled `ferc6_schedules.json` and `ferc6_accounts.json` files when the documentation is built. See [FERC charts of accounts and schedule indexes](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html#access-ferc-metadata>) to download them, and [FERC Form 6 -- Annual Report of Oil Pipeline Companies](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc6.html>) for more about the form.

Every schedule and account has its own link target, so it can be linked to directly. The anchors are `#ferc6-schedule-<page>` and `#ferc6-account-<account>`, with any dots or underscores in the number written as hyphens.

## Schedules

Schedules are identified by the page number of the blank form on which they begin, as in the form's own list of schedules. The form has 42 schedules.

### Schedule 1: Identification and Verification

Identifies the oil pipeline company filing the FERC Form 6, including its exact legal name, address, contact person information, reporting period, and whether the filing is an original or resubmission. Also includes the certification of a principal officer verifying the accuracy and completeness of all statements in the report.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`annual_corporate_officer_certification_001_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/annual_corporate_officer_certification_001_duration>), [`identification_001_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/identification_001_duration>)
>
> **Raw DBF tables:** [`f6_ident_attsttn`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_ident_attsttn>)

### Schedule 2: List of Schedules

A table of contents listing all schedules included in the FERC Form 6 annual report, with reference page numbers, revision dates, and a remarks column where filers may note which schedules are not applicable or have no data. Also includes checkboxes regarding whether two copies of the Annual Report to Stockholders will be submitted or whether no such report has been prepared.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`list_of_schedule_002_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/list_of_schedule_002_duration>)
>
> **Raw DBF tables:** [`f6_list_of_sched`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_list_of_sched>), [`f6_list_of_sched_add`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_list_of_sched_add>)

### Schedule 101: General Information

Provides detailed corporate information about the oil pipeline company, including date of incorporation, reference to governing laws and charter, a listing of constituent or merged companies, dates and authorities for consolidations and mergers effected during the year, reorganization history, and whether business was conducted under any other name during the year. Filers must cite specific legal references and explain all corporate combinations.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`general_information_101_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/general_information_101_duration>)
>
> **Raw DBF tables:** [`f6_general_info`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_general_info>)

### Schedule 102: Control Over Respondent

Identifies all companies that exercise control over the reporting oil pipeline company, whether directly or indirectly, listing the controlling company name, direct parent, and percentage of stock held. Control includes power to direct management through stock ownership, common directors, officers, contracts, or other means, as defined in 18 C.F.R. Part 352.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`control_over_respondent_102_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/control_over_respondent_102_duration>), [`control_over_respondent_102_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/control_over_respondent_102_instant>)
>
> **Raw DBF tables:** [`f6_cntrl_over_resp`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_cntrl_over_resp>)

### Schedule 103: Companies Controlled by Respondent

Lists all companies controlled by the reporting oil pipeline company, the kind of business each controlled company conducts, and the percentage of stock held by the respondent. This schedule is the outward-facing counterpart to Schedule 102, together documenting the full ownership and control structure of the respondent's corporate family.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`companies_controlled_by_respondent_103_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/companies_controlled_by_respondent_103_duration>), [`companies_controlled_by_respondent_103_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/companies_controlled_by_respondent_103_instant>)
>
> **Raw DBF tables:** [`f6_ctrl_by_resp`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_ctrl_by_resp>)

### Schedule 104: Principal General Officers

Lists the principal general officers of the oil pipeline company at the end of the reporting period, including their titles, names, and office addresses. This schedule documents the senior executive leadership responsible for overseeing the company's regulated pipeline operations and financial reporting.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`principal_general_officers_104_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/principal_general_officers_104_duration>)
>
> **Raw DBF tables:** [`f6_principal_officers`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_principal_officers>)

### Schedule 105: Directors

Lists all members of the board of directors of the oil pipeline company at the end of the reporting period, including their names, titles, and addresses. The schedule provides transparency about the governance structure of FERC-regulated oil pipeline companies and complements Schedule 104 on executive officers.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`directors_105_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/directors_105_duration>)
>
> **Raw DBF tables:** [`f6_directors`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_directors>)

### Schedule 108: Important Changes During the Year

Describes significant events and changes that occurred during the reporting period affecting the oil pipeline company's structure, operations, or finances. Required disclosures include changes to capital stock, long-term debt, franchises, mergers, consolidations, rate changes, major operational developments, and other material events that affect the financial condition or operations of the respondent. Both annual and quarterly filers must complete this schedule.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`important_changes_during_the_quarter_year_108_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/important_changes_during_the_quarter_year_108_duration>)
>
> **Raw DBF tables:** [`f6_important_changes`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_important_changes>)

### Schedule 110: Comparative Balance Sheet Statement

Presents the oil pipeline company's balance sheet in comparative format showing assets, liabilities, and equity at the end of the current and prior reporting periods. Prepared in conformity with the Uniform System of Accounts (18 C.F.R. Part 352). References the supporting schedules on pages 200-254 for detailed breakdowns of specific balance sheet line items. For quarterly filings, includes both current period end and the prior December 31 year-end balance.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`comparative_balance_sheet_110_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/comparative_balance_sheet_110_instant>)
>
> **Raw DBF tables:** [`f6_comp_bal_sheet`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_comp_bal_sheet>)
>
> **Accounts:** [14](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-14>), [20](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-20>)

### Schedule 114: Income Statement

Reports the oil pipeline company's operating and non-operating income and expenses for both year-to-date and quarterly periods. Includes carrier operating revenues (Account 600), operating expenses (Account 610), net carrier operating income, income from noncarrier property (Account 620), interest and dividend income (Account 630), miscellaneous income (Account 640), unusual or infrequent credits and charges (Account 645), and net income. Cross-references supporting schedules (301, 302, 335, 336, 337) for each line item.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`income_statement_114_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/income_statement_114_duration>)
>
> **Raw DBF tables:** [`f6_income_stmnt`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_income_stmnt>)
>
> **Accounts:** [600](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-600>), [610](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-610>), [620](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-620>), [630](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-630>), [640](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-640>), [645](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-645>), [650](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-650>), [660](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-660>), [665](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-665>), [670](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-670>), [671](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-671>), [675](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-675>), [676](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-676>), [680](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-680>), [695](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-695>), [696](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-696>), [697](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-697>)

### Schedule 116: Statement of Accumulated Other Comprehensive Income and Hedging Activities

Reports accumulated other comprehensive income items on a net-of-tax basis, including unrealized gains and losses on available-for-sale securities, minimum pension liability adjustments, foreign currency hedges, other adjustments, and other cash flow hedge categories such as interest rate swaps. For fair value hedges, filers must provide in footnotes the affected accounts and related amounts. The schedule also reports net income from the income statement and total comprehensive income.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`statement_of_accumulated_other_comprehensive_income_and_hedging_activities_116_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statement_of_accumulated_other_comprehensive_income_and_hedging_activities_116_duration>), [`statement_of_accumulated_other_comprehensive_income_and_hedging_activities_116_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/statement_of_accumulated_other_comprehensive_income_and_hedging_activities_116_instant>)
>
> **Raw DBF tables:** [`f6_cmpinc_hedge`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_cmpinc_hedge>), [`f6_cmpinc_hedge_a`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_cmpinc_hedge_a>)
>
> **Accounts:** [77](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-77>)

### Schedule 118: Appropriated Retained Income

Provides an analysis of the balance in Account 74, Appropriated Retained Income, at end of year, showing each class of appropriation with the balance at end of the current year and the balance at end of the previous year. Common appropriation classes include additions to property through retained income, debt service reserves, and sinking fund requirements.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`appropriated_retained_income_118_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/appropriated_retained_income_118_instant>), [`appropriated_retained_income_other_appropriations_118_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/appropriated_retained_income_other_appropriations_118_duration>), [`appropriated_retained_income_other_appropriations_118_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/appropriated_retained_income_other_appropriations_118_instant>)
>
> **Raw DBF tables:** [`f6_approp_ret_inc`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_approp_ret_inc>)
>
> **Accounts:** [74](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-74>)

### Schedule 119: Unappropriated Retained Income Statement

Reports items of the retained income accounts classified in accordance with the Uniform System of Accounts for both the current and prior year-to-date periods. Includes beginning retained income balance, net income, dividends declared, other debits and credits, and ending balance. Also reports assigned Federal income tax consequences (Accounts 710 and 720) and equity in undistributed earnings of affiliated companies (equity method). Line 18 must agree with Line 12 of the Income Statement (Schedule 114).

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`unappropriated_retained_income_statement_119_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/unappropriated_retained_income_statement_119_duration>), [`unappropriated_retained_income_statement_119_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/unappropriated_retained_income_statement_119_instant>)
>
> **Raw DBF tables:** [`f6_unapprop_ret_inc`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_unapprop_ret_inc>)
>
> **Accounts:** [700](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-700>), [705](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-705>), [710](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-710>), [720](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-720>), [740](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-740>), [750](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-750>)

### Schedule 120: Statement of Cash Flows

Presents cash flows from operating, investing, and financing activities for current and prior year-to-date periods. Coding conventions specify treatment of proceeds vs. payments, bond types, commercial paper, and specific investing items. Non-cash investing and financing activities must be disclosed in Notes to Financial Statements (Schedule 122). Operating activities include only gains and losses pertaining to operations; investing and financing activity gains and losses are reported in their respective sections.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`statement_of_cash_flows_120_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statement_of_cash_flows_120_duration>), [`statement_of_cash_flows_120_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/statement_of_cash_flows_120_instant>), [`statement_of_cash_flows_cash_provided_by_other_sources_120_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statement_of_cash_flows_cash_provided_by_other_sources_120_duration>), [`statement_of_cash_flows_construction_and_acquisition_of_plant_120_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statement_of_cash_flows_construction_and_acquisition_of_plant_120_duration>), [`statement_of_cash_flows_non_cash_charges_120_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statement_of_cash_flows_non_cash_charges_120_duration>), [`statement_of_cash_flows_other_adjustment_to_short_term_debt_120_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statement_of_cash_flows_other_adjustment_to_short_term_debt_120_duration>), [`statement_of_cash_flows_other_adjustments_to_financing_activities_120_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statement_of_cash_flows_other_adjustments_to_financing_activities_120_duration>), [`statement_of_cash_flows_other_adjustments_to_investing_cash_flows_120_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statement_of_cash_flows_other_adjustments_to_investing_cash_flows_120_duration>), [`statement_of_cash_flows_other_adjustments_to_operating_cash_charges_120_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statement_of_cash_flows_other_adjustments_to_operating_cash_charges_120_duration>), [`statement_of_cash_flows_other_payment_for_retirement_to_financing_acitivities_120_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statement_of_cash_flows_other_payment_for_retirement_to_financing_acitivities_120_duration>)
>
> **Raw DBF tables:** [`f6_stmnt_cash_flow`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_stmnt_cash_flow>)

### Schedule 122: Notes to Financial Statements

Provides important disclosures supporting the four basic financial statements. For annual filings, covers: accounting principles and estimates, significant commitments and contingencies (including IRS assessments and refund claims), pension and postretirement benefit accounting changes and details, income tax accounting methods, rate and regulatory matters, and effects of any business acquisitions or divestitures. For quarterly filings, provides disclosures sufficient to prevent the interim information from being misleading, focusing on significant changes since the most recent annual report.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`notes_to_financial_statements_122_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/notes_to_financial_statements_122_duration>)
>
> **Raw DBF tables:** [`f6_note_fin_stmnt`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_note_fin_stmnt>)

### Schedule 200: Receivable From Affiliated Companies

Details the various affiliated company debtors and the character of transactions constituting the current asset Account 13, Receivables from Affiliated Companies, at year end. Items amounting to $500,000 or more must be listed individually; smaller balances may be combined under a 'Minor accounts, less than $500,000' caption.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`receivables_from_affiliated_companies_200_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/receivables_from_affiliated_companies_200_duration>), [`receivables_from_affiliated_companies_200_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/receivables_from_affiliated_companies_200_instant>), [`receivables_from_affiliated_companies_totals_200_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/receivables_from_affiliated_companies_totals_200_instant>)
>
> **Raw DBF tables:** [`f6_recv_affiliated`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_recv_affiliated>)
>
> **Accounts:** [13](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-13>)

### Schedule 202: Investments in Affiliated Companies

Details investments in affiliated companies classified by security type under Account 20 (Investments in Affiliated Companies) and Account 22 (Investments in Sinking and Other Funds). Investment categories include stock, bonds (including U.S. government bonds), unsecured notes, investment advances, and other secured obligations. For equity method investments, reports beginning balance, equity adjustments, undistributed earnings, amortization, and disposals. Also details the extent of control the respondent exercises over each affiliate.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`investments_in_affiliated_companies_202_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_affiliated_companies_202_duration>), [`investments_in_affiliated_companies_202_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_affiliated_companies_202_instant>), [`investments_in_affiliated_companies_bonds_including_u_s_government_bonds_202_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_affiliated_companies_bonds_including_u_s_government_bonds_202_duration>), [`investments_in_affiliated_companies_bonds_including_u_s_government_bonds_202_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_affiliated_companies_bonds_including_u_s_government_bonds_202_instant>), [`investments_in_affiliated_companies_investment_advances_202_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_affiliated_companies_investment_advances_202_duration>), [`investments_in_affiliated_companies_investment_advances_202_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_affiliated_companies_investment_advances_202_instant>), [`investments_in_affiliated_companies_other_secured_obligations_202_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_affiliated_companies_other_secured_obligations_202_duration>), [`investments_in_affiliated_companies_other_secured_obligations_202_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_affiliated_companies_other_secured_obligations_202_instant>), [`investments_in_affiliated_companies_stock_202_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_affiliated_companies_stock_202_duration>), [`investments_in_affiliated_companies_stock_202_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_affiliated_companies_stock_202_instant>), [`investments_in_affiliated_companies_totals_202_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_affiliated_companies_totals_202_duration>), [`investments_in_affiliated_companies_totals_202_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_affiliated_companies_totals_202_instant>), [`investments_in_affiliated_companies_unsecured_notes_202_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_affiliated_companies_unsecured_notes_202_duration>), [`investments_in_affiliated_companies_unsecured_notes_202_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_affiliated_companies_unsecured_notes_202_instant>), [`investments_in_sinking_and_other_funds_202_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_sinking_and_other_funds_202_duration>), [`investments_in_sinking_and_other_funds_202_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_sinking_and_other_funds_202_instant>)
>
> **Raw DBF tables:** [`f6_invest_affil`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_invest_affil>), [`f6_invest_affiliated`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_invest_affiliated>)
>
> **Accounts:** [20](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-20>), [22](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-22>)

### Schedule 204: Investments in Common Stocks of Affiliated Companies

Two related schedules presented on facing pages. Schedule 204 details equity method investments in common stocks of affiliated companies (Account 20), showing beginning balance, adjustments for equity in earnings, undistributed earnings, amortization, disposals, and ending balance for each carrier and noncarrier affiliate. The companion schedule lists companies controlled directly by the respondent through means other than stock title, identifying the means of establishment, whether control is sole or joint, and any other parties sharing control.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`companies_controlled_directly_by_respondent_other_than_through_title_to_securities_204_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/companies_controlled_directly_by_respondent_other_than_through_title_to_securities_204_duration>), [`investments_in_common_stocks_of_affiliated_companies_204_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_common_stocks_of_affiliated_companies_204_duration>), [`investments_in_common_stocks_of_affiliated_companies_204_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_common_stocks_of_affiliated_companies_204_instant>), [`investments_in_common_stocks_of_affiliated_companies_total_204_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_common_stocks_of_affiliated_companies_total_204_duration>), [`investments_in_common_stocks_of_affiliated_companies_total_204_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/investments_in_common_stocks_of_affiliated_companies_total_204_instant>)
>
> **Raw DBF tables:** [`f6_invest_affil`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_invest_affil>), [`f6_invest_affil_a`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_invest_affil_a>)
>
> **Accounts:** [20](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-20>)

### Schedule 212: Carrier Property

Provides an analysis of changes during the year in Account 30, Carrier Property, by carrier property accounts, excluding undivided joint interest property (reported in Schedule 214). Reports beginning balance, expenditures for new construction and improvements (including transfers from Account 187, Construction Work in Progress), expenditures for existing property purchased or acquired, property sold or retired, other adjustments and transfers, net change, and ending balance. Acquisitions or sales exceeding $250,000 must be footnoted with company name, mileage, date, and original cost. Transfers to or from Account 34 (Noncarrier Property) must be explained in Schedule 220.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`carrier_property_212_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/carrier_property_212_duration>), [`carrier_property_212_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/carrier_property_212_instant>)
>
> **Raw DBF tables:** [`f6_carrier_property`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_carrier_property>)
>
> **Accounts:** [30](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-30>), [34](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-34>), [101](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-101>), [102](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-102>), [103](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-103>), [104](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-104>), [105](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-105>), [106](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-106>), [107](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-107>), [108](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-108>), [109](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-109>), [110](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-110>), [111](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-111>), [112](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-112>), [113](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-113>), [114](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-114>), [115](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-115>), [116](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-116>), [117](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-117>), [151](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-151>), [152](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-152>), [153](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-153>), [154](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-154>), [155](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-155>), [156](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-156>), [157](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-157>), [158](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-158>), [159](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-159>), [160](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-160>), [161](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-161>), [162](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-162>), [163](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-163>), [164](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-164>), [165](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-165>), [166](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-166>), [167](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-167>), [171](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-171>), [176](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-176>), [179](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-179>), [183](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-183>), [184](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-184>), [185](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-185>), [186](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-186>), [186.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-186-1>), [187](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-187>)

### Schedule 214: Undivided Joint Interest Property

Provides an analysis of changes during the year in Account 30, Carrier Property, specifically for the respondent's proportionate interest in undivided joint interest pipelines. Each undivided joint interest pipeline in which the respondent has an interest is reported separately by pipeline name, using the same column structure as Schedule 212. The total carrier property from Schedule 212 and the sum of all undivided joint interest properties from Schedule 214 together represent all carrier property owned by the reporting entity at year end.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`undivided_joint_interest_property_214_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/undivided_joint_interest_property_214_duration>), [`undivided_joint_interest_property_214_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/undivided_joint_interest_property_214_instant>)
>
> **Raw DBF tables:** [`f6_undiv_joint_int_prop`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_undiv_joint_int_prop>)
>
> **Accounts:** [30](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-30>), [34](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-34>), [101](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-101>), [102](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-102>), [103](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-103>), [104](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-104>), [105](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-105>), [106](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-106>), [107](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-107>), [108](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-108>), [109](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-109>), [110](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-110>), [111](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-111>), [112](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-112>), [113](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-113>), [114](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-114>), [115](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-115>), [116](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-116>), [117](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-117>), [151](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-151>), [152](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-152>), [153](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-153>), [154](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-154>), [155](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-155>), [156](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-156>), [157](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-157>), [158](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-158>), [159](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-159>), [160](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-160>), [161](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-161>), [162](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-162>), [163](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-163>), [164](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-164>), [165](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-165>), [166](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-166>), [167](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-167>), [171](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-171>), [176](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-176>), [179](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-179>), [183](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-183>), [184](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-184>), [185](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-185>), [186](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-186>), [186.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-186-1>), [187](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-187>)

### Schedule 216: Accrued Depreciation - Carrier Property

Reports the accrued depreciation on carrier property, exclusive of depreciation on undivided joint interest property (which is reported separately in Schedule 217). For each carrier property account category (gathering lines, trunk lines, etc.), shows balance at beginning of year, depreciation charges to Account 540 and 541, net charges for property retirements, other debits, balance at end of year, and annual composite depreciation rates.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`accrued_depreciation_carrier_property_216_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/accrued_depreciation_carrier_property_216_duration>), [`accrued_depreciation_carrier_property_216_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/accrued_depreciation_carrier_property_216_instant>)
>
> **Raw DBF tables:** [`f6_acc_depr_carrier`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_acc_depr_carrier>), [`f6_depr_carrier_prop`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_depr_carrier_prop>)
>
> **Accounts:** [31](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-31>), [101](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-101>), [102](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-102>), [103](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-103>), [104](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-104>), [105](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-105>), [106](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-106>), [107](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-107>), [108](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-108>), [109](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-109>), [110](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-110>), [111](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-111>), [112](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-112>), [113](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-113>), [114](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-114>), [115](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-115>), [116](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-116>), [117](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-117>), [151](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-151>), [152](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-152>), [153](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-153>), [154](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-154>), [155](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-155>), [156](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-156>), [157](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-157>), [158](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-158>), [159](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-159>), [160](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-160>), [161](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-161>), [162](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-162>), [163](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-163>), [164](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-164>), [165](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-165>), [166](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-166>), [167](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-167>), [171](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-171>), [176](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-176>), [179](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-179>), [183](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-183>), [184](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-184>), [185](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-185>), [186](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-186>), [186.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-186-1>), [187](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-187>), [540](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-540>), [541](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-541>)

### Schedule 217: Accrued Depreciation - Undivided Joint Interest Property

Reports accrued depreciation for carrier property owned as undivided joint interest pipeline property, corresponding to the property investments reported in Schedule 214. Reports by system or pipeline name to distinguish multiple undivided joint interest pipeline interests. Uses the same column structure as Schedule 216, including charges to Accounts 540 and 541, retirement credits, and annual composite rates.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`accrued_depreciation_undivided_joint_interest_property_217_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/accrued_depreciation_undivided_joint_interest_property_217_duration>), [`accrued_depreciation_undivided_joint_interest_property_217_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/accrued_depreciation_undivided_joint_interest_property_217_instant>)
>
> **Raw DBF tables:** [`f6_acc_depr_system`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_acc_depr_system>), [`f6_depr_sys_prop`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_depr_sys_prop>)
>
> **Accounts:** [31](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-31>), [101](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-101>), [102](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-102>), [103](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-103>), [104](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-104>), [105](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-105>), [106](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-106>), [107](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-107>), [108](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-108>), [109](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-109>), [110](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-110>), [111](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-111>), [112](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-112>), [113](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-113>), [114](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-114>), [115](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-115>), [116](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-116>), [117](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-117>), [151](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-151>), [152](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-152>), [153](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-153>), [154](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-154>), [155](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-155>), [156](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-156>), [157](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-157>), [158](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-158>), [159](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-159>), [160](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-160>), [161](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-161>), [162](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-162>), [163](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-163>), [164](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-164>), [165](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-165>), [166](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-166>), [167](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-167>), [171](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-171>), [176](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-176>), [179](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-179>), [183](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-183>), [184](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-184>), [185](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-185>), [186](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-186>), [186.1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-186-1>), [540](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-540>), [541](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-541>)

### Schedule 218: Amortization Base and Reserve

Provides an analysis of the amortization base (Account 32, Carrier Property - Intangible Assets) and its corresponding amortization reserve (Account 540/541 for intangible asset depreciation). Reports beginning balances, debits and credits to the base account and the reserve account, and ending balances for each category of intangible carrier property being amortized.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`amortization_base_and_reserve_218_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/amortization_base_and_reserve_218_duration>), [`amortization_base_and_reserve_218_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/amortization_base_and_reserve_218_instant>), [`amortization_base_and_reserve_totals_218_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/amortization_base_and_reserve_totals_218_duration>), [`amortization_base_and_reserve_totals_218_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/amortization_base_and_reserve_totals_218_instant>)
>
> **Raw DBF tables:** [`f6_amort_base`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_amort_base>)
>
> **Accounts:** [32](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-32>), [540](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-540>), [541](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-541>)

### Schedule 220: Noncarrier Property

Lists each item of noncarrier property included in Account 34, Noncarrier Property, at year end. For each item, provides a general description of the property, the date it was first included in Account 34, and the book cost. Relates directly to Schedule 335 (Income from Noncarrier Property), which reports revenues and expenses generated by these assets. Transfers to or from Account 34 from Carrier Property (Schedule 212) must be explained here.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`noncarrier_property_220_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/noncarrier_property_220_duration>), [`noncarrier_property_220_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/noncarrier_property_220_instant>), [`noncarrier_property_totals_220_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/noncarrier_property_totals_220_instant>)
>
> **Raw DBF tables:** [`f6_noncarrier_prop`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_noncarrier_prop>)
>
> **Accounts:** [34](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-34>)

### Schedule 221: Other Deferred Charges

Details each type of deferred charge included in Account 44, Other Deferred Charges, at year end. Reports the description of each deferred charge type and the balance at end of year. Deferred charges represent costs paid or accrued that are to be allocated to future accounting periods, such as unamortized debt issuance costs, deferred regulatory assets, or other items awaiting future amortization.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`other_deferred_charges_221_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/other_deferred_charges_221_duration>), [`other_deferred_charges_221_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/other_deferred_charges_221_instant>), [`other_deferred_charges_totals_221_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/other_deferred_charges_totals_221_instant>)
>
> **Raw DBF tables:** [`f6_other_defer_chrgs`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_other_defer_chrgs>)
>
> **Accounts:** [44](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-44>)

### Schedule 225: Payables to Affiliated Companies

Details payables to affiliated companies constituting Account 51, Payables to Affiliated Companies, at year end. Reports the name of each affiliated company creditor, the nature of the liability, and the balance at end of year. Items under $500,000 may be combined. This schedule is the liability counterpart to Schedule 200 (Receivables from Affiliated Companies).

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`payables_to_affiliated_companies_225_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/payables_to_affiliated_companies_225_duration>), [`payables_to_affiliated_companies_225_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/payables_to_affiliated_companies_225_instant>), [`payables_to_affiliated_companies_totals_225_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/payables_to_affiliated_companies_totals_225_instant>)
>
> **Raw DBF tables:** [`f6_payables_affil`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_payables_affil>)
>
> **Accounts:** [51](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-51>)

### Schedule 226: Long Term Debt

Provides detailed information on all long-term debt obligations, classified into categories: mortgage bonds, collateral trust bonds, income bonds, debt to affiliated companies, and miscellaneous obligations. For each issuance, reports nominal date of issue, maturity date, amounts held in treasury and sinking funds, amounts pledged, amounts due within one year, amounts due after one year, annual interest rate, interest payment dates, interest accrued, interest charged, and interest paid. Corresponds to long-term debt accounts (Account 57-series) in the Uniform System of Accounts.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`long_term_debt_collateral_trust_bonds_226_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_collateral_trust_bonds_226_duration>), [`long_term_debt_collateral_trust_bonds_226_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_collateral_trust_bonds_226_instant>), [`long_term_debt_collateral_trust_bonds_totals_226_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_collateral_trust_bonds_totals_226_duration>), [`long_term_debt_collateral_trust_bonds_totals_226_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_collateral_trust_bonds_totals_226_instant>), [`long_term_debt_debt_to_affiliated_companies_226_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_debt_to_affiliated_companies_226_duration>), [`long_term_debt_debt_to_affiliated_companies_226_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_debt_to_affiliated_companies_226_instant>), [`long_term_debt_debt_to_affiliated_companies_totals_226_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_debt_to_affiliated_companies_totals_226_duration>), [`long_term_debt_debt_to_affiliated_companies_totals_226_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_debt_to_affiliated_companies_totals_226_instant>), [`long_term_debt_income_bonds_226_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_income_bonds_226_duration>), [`long_term_debt_income_bonds_226_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_income_bonds_226_instant>), [`long_term_debt_income_bonds_totals_226_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_income_bonds_totals_226_duration>), [`long_term_debt_income_bonds_totals_226_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_income_bonds_totals_226_instant>), [`long_term_debt_miscellaneous_obligations_226_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_miscellaneous_obligations_226_duration>), [`long_term_debt_miscellaneous_obligations_226_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_miscellaneous_obligations_226_instant>), [`long_term_debt_miscellaneous_obligations_totals_226_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_miscellaneous_obligations_totals_226_duration>), [`long_term_debt_miscellaneous_obligations_totals_226_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_miscellaneous_obligations_totals_226_instant>), [`long_term_debt_mortgage_bonds_226_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_mortgage_bonds_226_duration>), [`long_term_debt_mortgage_bonds_226_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_mortgage_bonds_226_instant>), [`long_term_debt_mortgage_bonds_totals_226_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_mortgage_bonds_totals_226_duration>), [`long_term_debt_mortgage_bonds_totals_226_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_mortgage_bonds_totals_226_instant>), [`long_term_debt_total_226_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_total_226_duration>), [`long_term_debt_total_226_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/long_term_debt_total_226_instant>)
>
> **Raw DBF tables:** [`f6_long_term_debt`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_long_term_debt>)
>
> **Accounts:** [57](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-57>), [60](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-60>)

### Schedule 230: Analysis of Federal Income and Other Taxes Deferred

Reports current and noncurrent deferred income tax accounts, showing items causing temporary differences between financial reporting and tax reporting. Current deferred taxes correspond to Account 19-5 (Deferred Income Tax Assets) and Account 59 (Deferred Income Tax Liabilities); noncurrent accumulated deferred taxes correspond to Account 45 (Accumulated Deferred Income Tax Assets) and Account 64 (Accumulated Deferred Income Tax Liabilities). Tracks beginning balance, net change for current year temporary differences, adjustments for loss carryforwards and carry-backs, and ending balance. Net credits/debits must agree with Account 671 (Provision for Deferred Taxes) and Account 696 (Provision for Deferred Taxes-Extraordinary Items).

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`analysis_of_federal_income_and_other_taxes_deferred_230_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/analysis_of_federal_income_and_other_taxes_deferred_230_duration>), [`analysis_of_federal_income_and_other_taxes_deferred_230_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/analysis_of_federal_income_and_other_taxes_deferred_230_instant>), [`analysis_of_federal_income_and_other_taxes_deferred_totals_230_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/analysis_of_federal_income_and_other_taxes_deferred_totals_230_duration>), [`analysis_of_federal_income_and_other_taxes_deferred_totals_230_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/analysis_of_federal_income_and_other_taxes_deferred_totals_230_instant>)
>
> **Raw DBF tables:** [`f6_analysis_inc_tax`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_analysis_inc_tax>)
>
> **Accounts:** [19](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-19>), [45](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-45>), [59](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-59>), [64](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-64>), [671](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-671>), [696](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-696>)

### Schedule 250: Capital Stock

Details all classes and series of capital stock (Account 70) outstanding at year end, including both preferred and common stock. Reports for each class: shares authorized by charter, par or stated value per share, call price, shares and dollar amounts outstanding per balance sheet, shares and cost of reacquired (treasury) stock, and shares and amounts held in sinking and other funds. References to SEC 10-K filings are permitted for applicable stock exchange reporting information if fiscal years are compatible.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`capital_stock_account_70_250_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/capital_stock_account_70_250_duration>), [`capital_stock_account_70_250_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/capital_stock_account_70_250_instant>), [`capital_stock_account_70_totals_250_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/capital_stock_account_70_totals_250_instant>), [`capital_stock_common_stock_250_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/capital_stock_common_stock_250_duration>), [`capital_stock_common_stock_250_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/capital_stock_common_stock_250_instant>), [`capital_stock_common_stock_totals_250_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/capital_stock_common_stock_totals_250_instant>), [`capital_stock_preferred_stock_250_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/capital_stock_preferred_stock_250_duration>), [`capital_stock_preferred_stock_250_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/capital_stock_preferred_stock_250_instant>), [`capital_stock_preferred_stock_totals_250_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/capital_stock_preferred_stock_totals_250_instant>)
>
> **Raw DBF tables:** [`f6_capital_stock`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_capital_stock>)
>
> **Accounts:** [70](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-70>)

### Schedule 252: Capital Stock Changes During the Year

Details all stock actually or nominally issued and all stock reacquired or canceled during the year. For each issuance reports: class of stock, date of issue, purpose and regulatory authorization, number of shares, net proceeds received, cash value of other property or services received as consideration, discounts or premiums, and issuance expenses. For reacquisitions, reports number of shares and purchase price. Nominally issued stock requires only class, date, purpose, and number of shares.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`capital_stock_changes_during_the_year_252_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/capital_stock_changes_during_the_year_252_duration>)
>
> **Raw DBF tables:** [`f6_cap_stk_chgs`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_cap_stk_chgs>)

### Schedule 254: Additional Paid-in Capital

Details additions to and deductions from Account 73, Additional Paid-in Capital, during the year. Reports each item, the contra account credited or debited for each transaction, and the dollar amount. Additional paid-in capital arises from capital contributions in excess of par value, gains on treasury stock transactions, donated capital, and other equity transactions not charged to retained income.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`additional_paid_in_capital_254_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/additional_paid_in_capital_254_duration>), [`additional_paid_in_capital_254_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/additional_paid_in_capital_254_instant>), [`additional_paid_in_capital_additions_254_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/additional_paid_in_capital_additions_254_duration>), [`additional_paid_in_capital_deductions_254_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/additional_paid_in_capital_deductions_254_duration>)
>
> **Raw DBF tables:** [`f6_paid_in_cap`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_paid_in_cap>)
>
> **Accounts:** [73](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-73>)

### Schedule 300: Operating Revenue

Reports the oil pipeline company's total pipeline operating revenues year-to-date, broken out by crude oil and products for each revenue sub-account: Gathering Revenues (200), Trunk Revenues (210), Delivery Revenues (220), Allowance Oil Revenue (230), Storage and Demurrage Revenue (240), Rental Revenue (250), and Incidental Revenue (260). This quarterly summary schedule covers only current-period throughput revenues; Schedule 301 provides the detailed annual Account 600 data with prior-year comparisons.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`operating_revenues_300_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/operating_revenues_300_duration>)
>
> **Raw DBF tables:** [`f6_300_op_revenues`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_300_op_revenues>)
>
> **Accounts:** [200](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-200>), [210](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-210>), [220](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-220>), [230](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-230>), [240](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-240>), [250](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-250>), [260](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-260>)

### Schedule 301: Operating Revenue Accounts

Reports the respondent's annual pipeline operating revenues classified under Account 600 in accordance with the Uniform System of Accounts. Revenues are reported separately for crude oil and products across gathering, trunk, and delivery services. For revenue sub-accounts 200 (Gathering Revenues), 210 (Trunk Revenues), and 220 (Delivery Revenues), the amounts derived from interstate transportation and intrastate transportation of oil must be separately identified, with the two figures summing to the total for each sub-account.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`operating_revenue_accounts_account_600_301_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/operating_revenue_accounts_account_600_301_duration>), [`operating_revenue_accounts_account_600_interstate_301_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/operating_revenue_accounts_account_600_interstate_301_duration>)
>
> **Raw DBF tables:** [`f6_op_rev_accts`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_op_rev_accts>), [`f6_op_rev_accts_a`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_op_rev_accts_a>)
>
> **Accounts:** [200](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-200>), [210](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-210>), [220](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-220>), [230](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-230>), [240](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-240>), [250](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-250>), [260](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-260>), [600](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-600>)

### Schedule 302: Operating Expense Accounts

States the pipeline operating expenses classified under Account 610 in accordance with the Uniform System of Accounts. Expenses are broken out separately for crude oil (gathering, trunk, and delivery) and products (trunk and delivery) pipelines, with grand totals. Expense categories include operations and maintenance (salaries and wages 300, materials and supplies 310, outside services 320, operating fuel and power 330), general and administrative categories (500-570 range), depreciation (540), amortization (541), pipeline taxes (580), and other operating expenses (590-592).

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`operating_expense_accounts_account_610_302_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/operating_expense_accounts_account_610_302_duration>)
>
> **Raw DBF tables:** [`f6_op_exp_accts`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_op_exp_accts>)
>
> **Accounts:** [300](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-300>), [310](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-310>), [320](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-320>), [330](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-330>), [340](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-340>), [350](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-350>), [390](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-390>), [500](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-500>), [510](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-510>), [520](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-520>), [530](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-530>), [540](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-540>), [541](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-541>), [550](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-550>), [560](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-560>), [570](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-570>), [580](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-580>), [590](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-590>), [591](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-591>), [592](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-592>), [610](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-610>)

### Schedule 305: Pipeline Taxes

Details taxes accrued and charged to Account 580, Pipeline Taxes, in the respondent's income account for the year, exclusive of income taxes. Reports separately: (A) state, local, and other taxes listed by state name with dollar amounts; and (B) U.S. government taxes by kind of tax. If an important adjustment was made in Account 580 for taxes applicable to a prior year, the full particulars must be disclosed in a footnote.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`pipeline_taxes_other_than_income_taxes_305_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/pipeline_taxes_other_than_income_taxes_305_duration>), [`pipeline_taxes_other_than_income_taxes_other_us_taxes_305_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/pipeline_taxes_other_than_income_taxes_other_us_taxes_305_duration>), [`pipeline_taxes_other_than_income_taxes_us_government_taxes_305_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/pipeline_taxes_other_than_income_taxes_us_government_taxes_305_duration>)
>
> **Raw DBF tables:** [`f6_pipeline_tax`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_pipeline_tax>), [`f6_pipeline_tax_a`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_pipeline_tax_a>)
>
> **Accounts:** [580](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-580>)

### Schedule 335: Income from Noncarrier Property

Reports revenues, expenses, and net income or loss from each class of noncarrier property included in Account 620, Income (net) from Noncarrier Property, during the year. For each property class, provides a general description, total revenues, total expenses, and net income. If income from a property relates to only part of the year, the particulars must be explained in a footnote. The underlying noncarrier property assets are inventoried in Schedule 220.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`income_from_noncarrier_property_335_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/income_from_noncarrier_property_335_duration>), [`income_from_noncarrier_property_totals_335_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/income_from_noncarrier_property_totals_335_duration>)
>
> **Raw DBF tables:** [`f6_inc_noncarrier`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_inc_noncarrier>)
>
> **Accounts:** [620](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-620>)

### Schedule 336: Interest and Dividend Income

Details individual items of interest and dividend income from investments accounted for under the cost method, corresponding to Account 630 (Interest and Dividend Income) and Account 640 (Miscellaneous Income). For each item, reports dividend income and interest income amounts. This schedule supports the income statement for returns on cost-method investments, as distinguished from the equity method investment income reported in Schedule 204.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`interest_and_dividend_income_336_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/interest_and_dividend_income_336_duration>), [`interest_and_dividend_income_table_336_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/interest_and_dividend_income_table_336_duration>)
>
> **Raw DBF tables:** [`f6_int_div_inc`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_int_div_inc>)
>
> **Accounts:** [630](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-630>), [640](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-640>)

### Schedule 337: Miscellaneous Items in Income and Retained Income Accounts for the Year

Itemizes non-routine items affecting income and retained income during the year, including: miscellaneous income items (Account 640), miscellaneous income charges (Account 660), extraordinary income credits and charges (Account 645), income taxes on extraordinary items, and other credits and debits to retained income. This schedule provides transparency for all items outside of normal operating income that affect the income statement and retained earnings, requiring account number and descriptive detail for each entry.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_337_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_337_duration>), [`miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_income_taxes_on_extraordinary_items_337_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_income_taxes_on_extraordinary_items_337_duration>), [`miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_miscellaneous_income_337_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_miscellaneous_income_337_duration>), [`miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_miscellaneous_income_charges_337_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_miscellaneous_income_charges_337_duration>), [`miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_miscellaneous_income_extraordinary_items_337_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_miscellaneous_income_extraordinary_items_337_duration>), [`miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_other_credits_to_retained_income_337_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_other_credits_to_retained_income_337_duration>), [`miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_other_debits_to_retained_income_337_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_other_debits_to_retained_income_337_duration>), [`miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_totals_337_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/miscellaneous_items_in_income_and_retained_income_accounts_for_the_year_totals_337_duration>)
>
> **Raw DBF tables:** [`f6_misc_ret_inc`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_misc_ret_inc>)
>
> **Accounts:** [640](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-640>), [645](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-645>), [660](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-660>), [680](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-680>), [695](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-695>), [710](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-710>), [720](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-720>)

### Schedule 351: Payments for Services Rendered by Other Than Employees

Lists payments made during the year to individuals or organizations other than employees in exchange for services rendered to the oil pipeline company. Reports the name of each recipient, the nature of the services provided, and the amount paid. This schedule provides transparency about significant contracted services, consulting arrangements, legal services, and other professional services.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`payments_for_services_rendered_by_other_than_employees_351_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/payments_for_services_rendered_by_other_than_employees_351_duration>), [`payments_for_services_rendered_by_other_than_employees_totals_351_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/payments_for_services_rendered_by_other_than_employees_totals_351_duration>)
>
> **Raw DBF tables:** [`f6_pay_oth_emp`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_pay_oth_emp>)

### Schedule 600: Statistics of Operations

Reports oil pipeline throughput statistics for pipeline owned and operated by the respondent, as well as for pipeline owned by the respondent but operated by others (Schedule 600a). Details barrels received and delivered, by state of origin for crude oil and by product type for refined products, categorized as received from connecting carriers, from gathering lines, and into trunk lines. Also reports total barrel-miles for crude oil and products on trunk lines on an annual basis only. Barrel-miles are calculated as the sum of barrels per segment multiplied by segment miles.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`statistics_of_operations_600_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statistics_of_operations_600_duration>), [`statistics_of_operations_operator_600a_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statistics_of_operations_operator_600a_duration>), [`statistics_of_operations_totals_600_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statistics_of_operations_totals_600_duration>), [`statistics_of_operations_totals_operator_600a_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statistics_of_operations_totals_operator_600a_duration>), [`statistics_of_operations_totals_operator_totals_600a_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/statistics_of_operations_totals_operator_totals_600a_duration>)
>
> **Raw DBF tables:** [`f6_stats_oper`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_stats_oper>), [`f6_stats_oper_a`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_stats_oper_a>)

### Schedule 602: Miles of Pipeline Operated at End of Year

Reports the miles of pipeline operated by the respondent at year end, categorized by four ownership and operating arrangements: (A) owned and operated by respondent, (B) owned in undivided joint interest and operated by respondent, (C) owned in undivided joint interest and operated by others, and (D) owned by others but operated by respondent. For each category, reports each pipeline by name and termini, with miles of gathering lines and trunk lines (crude and products separately) at beginning of year, increases, decreases, and end of year.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`miles_of_pipeline_operated_at_end_of_year_602_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/miles_of_pipeline_operated_at_end_of_year_602_duration>), [`miles_of_pipeline_operated_at_end_of_year_subtotal_602_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/miles_of_pipeline_operated_at_end_of_year_subtotal_602_duration>), [`miles_of_pipeline_operated_at_end_of_year_total_602_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/miles_of_pipeline_operated_at_end_of_year_total_602_duration>)
>
> **Raw DBF tables:** [`f6_miles_pipe_a`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_miles_pipe_a>), [`f6_miles_pipe_b`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_miles_pipe_b>), [`f6_miles_pipe_c`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_miles_pipe_c>), [`f6_miles_pipe_d`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_miles_pipe_d>), [`f6_miles_pipeline`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_miles_pipeline>)

### Schedule 700: Annual Cost of Service Based Analysis Schedule

Provides a cost-of-service based analysis for oil pipeline rate regulation under FERC Opinion No. 154-B et seq. methodology. Reports operating and maintenance expenses, depreciation expense, AFUDC depreciation, amortization of deferred earnings, rate base components (original cost, unamortized starting rate base write-up, accumulated net deferred earnings, and total trended original cost rate base), rate of return percentage, dollar return, income tax allowance, and total cost of service. Also reports total interstate operating revenues (from Schedule 301), interstate throughput in barrels, and interstate throughput in barrel-miles. Any material changes in application of the methodology must be described in a footnote with recalculated values.

> [!NOTE]
>
> **Raw tables and accounts**
>
> **Raw XBRL tables:** [`annual_cost_of_service_based_analysis_schedule_700_duration`](<https://data.catalyst.coop/preview/ferc6_xbrl/annual_cost_of_service_based_analysis_schedule_700_duration>), [`annual_cost_of_service_based_analysis_schedule_700_instant`](<https://data.catalyst.coop/preview/ferc6_xbrl/annual_cost_of_service_based_analysis_schedule_700_instant>)
>
> **Raw DBF tables:** [`f6_annual_cost_serv`](<https://data.catalyst.coop/preview/ferc6_dbf/f6_annual_cost_serv>)

## Chart of accounts

The chart has 151 accounts, in the order of the regulation. Accounts the regulation implies but doesn't list on their own are included so that every sub-account has a parent.

### Balance sheet

Defined in [18 CFR Part 352](<https://www.ecfr.gov/current/title-18/part-352>).

> [!NOTE]
>
> **Show the 58 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 10 | Cash | Assets | Current Assets | — |
> | 10-5 | Special deposits | Assets | Current Assets | Sub-account of [10](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-10>) |
> | 11 | Temporary investments | Assets | Current Assets | — |
> | 12 | Notes receivable | Assets | Current Assets | — |
> | 13 | Receivables from affiliated companies | Assets | Current Assets | — |
> | 14 | Accounts receivable | Assets | Current Assets | — |
> | 14-5 | Accumulated provision for uncollectible accounts | Assets | Current Assets | Sub-account of [14](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-14>) |
> | 15 | Interest and dividends receivable | Assets | Current Assets | — |
> | 16 | Oil inventory | Assets | Current Assets | — |
> | 17 | Material and supplies | Assets | Current Assets | — |
> | 18 | Prepayments | Assets | Current Assets | — |
> | 19 | Other current assets | Assets | Current Assets | — |
> | 19-5 | Deferred income tax assets | Assets | Current Assets | Sub-account of [19](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-19>) |
> | 20 | Investments in affiliated companies | Assets | Investments and Special Funds | — |
> | 21 | Other investments | Assets | Investments and Special Funds | — |
> | 22 | Sinking and other funds | Assets | Investments and Special Funds | — |
> | 23 | Reductions in Security Values—Credit | Assets | Investments and Special Funds | — |
> | 24 | Allowance for Net Unrealized Loss on Noncurrent Marketable Equity Securities—Credit | Assets | Investments and Special Funds | — |
> | 30 | Carrier property | Assets | Tangible Property | — |
> | 31 | Accrued depreciation—Carrier property | Assets | Tangible Property | — |
> | 32 | Accrued amortization—Carrier property | Assets | Tangible Property | — |
> | 33 | Operating oil supply | Assets | Tangible Property | — |
> | 34 | Noncarrier property | Assets | Tangible Property | — |
> | 35 | Accrued depreciation—Noncarrier property | Assets | Tangible Property | — |
> | 40 | Organization costs and other intangibles | Assets | Other Assets and Deferred Charges | — |
> | 41 | Accrued amortization of intangibles | Assets | Other Assets and Deferred Charges | — |
> | 43 | Miscellaneous other assets | Assets | Other Assets and Deferred Charges | — |
> | 44 | Other deferred charges | Assets | Other Assets and Deferred Charges | — |
> | 45 | Accumulated deferred income tax assets | Assets | Other Assets and Deferred Charges | — |
> | 46 | Derivative instrument assets | Assets | Other Assets and Deferred Charges | — |
> | 47 | Derivative instrument assets-Hedges | Assets | Other Assets and Deferred Charges | — |
> | 50 | Notes payable | Liabilities and Stockholders' Equity | Current Liabilities | — |
> | 51 | Payables to affiliated companies | Liabilities and Stockholders' Equity | Current Liabilities | — |
> | 52 | Accounts payable | Liabilities and Stockholders' Equity | Current Liabilities | — |
> | 53 | Salaries and wages payable | Liabilities and Stockholders' Equity | Current Liabilities | — |
> | 54 | Interest payable | Liabilities and Stockholders' Equity | Current Liabilities | — |
> | 55 | Dividends payable | Liabilities and Stockholders' Equity | Current Liabilities | — |
> | 56 | Taxes payable | Liabilities and Stockholders' Equity | Current Liabilities | — |
> | 57 | Long-term debt payable within one year | Liabilities and Stockholders' Equity | Current Liabilities | — |
> | 58 | Other current liabilities | Liabilities and Stockholders' Equity | Current Liabilities | — |
> | 59 | Deferred income tax liabilities | Liabilities and Stockholders' Equity | Current Liabilities | — |
> | 60 | Long-term debt payable after one year | Liabilities and Stockholders' Equity | Noncurrent Liabilities | — |
> | 61 | Unamortized premium on long-term debt | Liabilities and Stockholders' Equity | Noncurrent Liabilities | — |
> | 62 | Unamortized discount and interest on long-term debt | Liabilities and Stockholders' Equity | Noncurrent Liabilities | — |
> | 63 | Other noncurrent liabilities | Liabilities and Stockholders' Equity | Noncurrent Liabilities | — |
> | 64 | Accumulated deferred income tax liabilities | Liabilities and Stockholders' Equity | Noncurrent Liabilities | — |
> | 65 | Derivative instrument liabilities | Liabilities and Stockholders' Equity | Noncurrent Liabilities | — |
> | 66 | Derivative instrument liabilities-Hedges | Liabilities and Stockholders' Equity | Noncurrent Liabilities | — |
> | 67 | Asset retirement obligations | Liabilities and Stockholders' Equity | Noncurrent Liabilities | — |
> | 70 | Capital stock | Liabilities and Stockholders' Equity | Stockholders' Equity | — |
> | 71 | Premiums on capital stock | Liabilities and Stockholders' Equity | Stockholders' Equity | — |
> | 72 | Capital stock subscriptions | Liabilities and Stockholders' Equity | Stockholders' Equity | — |
> | 73 | Additional paid-in capital | Liabilities and Stockholders' Equity | Stockholders' Equity | — |
> | 74 | Appropriated retained income | Liabilities and Stockholders' Equity | Stockholders' Equity | — |
> | 75 | Unappropriated retained income | Liabilities and Stockholders' Equity | Stockholders' Equity | — |
> | 75-5 | Unrealized Loss on Noncarrier Marketable Equity Securities | Liabilities and Stockholders' Equity | Stockholders' Equity | Sub-account of [75](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc6_schedules_accounts.html#ferc6-account-75>) |
> | 76 | Treasury stock | Liabilities and Stockholders' Equity | Stockholders' Equity | — |
> | 77 | Accumulated other comprehensive income | Liabilities and Stockholders' Equity | Stockholders' Equity | — |

### Carrier property

Defined in [18 CFR Part 352](<https://www.ecfr.gov/current/title-18/part-352>).

> [!NOTE]
>
> **Show the 43 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 101 | Land | Carrier Property Accounts | — | — |
> | 102 | Right of way | Carrier Property Accounts | — | — |
> | 103 | Line pipe | Carrier Property Accounts | — | — |
> | 104 | Line pipe fittings | Carrier Property Accounts | — | — |
> | 105 | Pipeline construction | Carrier Property Accounts | — | — |
> | 106 | Buildings | Carrier Property Accounts | — | — |
> | 107 | Boilers | Carrier Property Accounts | — | — |
> | 108 | Pumping equipment | Carrier Property Accounts | — | — |
> | 109 | Machine tools and machinery | Carrier Property Accounts | — | — |
> | 110 | Other station equipment | Carrier Property Accounts | — | — |
> | 111 | Oil tanks | Carrier Property Accounts | — | — |
> | 112 | Delivery facilities | Carrier Property Accounts | — | — |
> | 113 | Communication systems | Carrier Property Accounts | — | — |
> | 114 | Office furniture and equipment | Carrier Property Accounts | — | — |
> | 115 | Vehicles and other work equipment | Carrier Property Accounts | — | — |
> | 116 | Other property | Carrier Property Accounts | — | — |
> | 117 | Asset retirement costs | Carrier Property Accounts | — | — |
> | 151 | Land | Carrier Property Accounts | — | — |
> | 152 | Right of way | Carrier Property Accounts | — | — |
> | 153 | Line pipe | Carrier Property Accounts | — | — |
> | 154 | Line pipe fittings | Carrier Property Accounts | — | — |
> | 155 | Pipeline construction | Carrier Property Accounts | — | — |
> | 156 | Buildings | Carrier Property Accounts | — | — |
> | 157 | Boilers | Carrier Property Accounts | — | — |
> | 158 | Pumping equipment | Carrier Property Accounts | — | — |
> | 159 | Machine tools and machinery | Carrier Property Accounts | — | — |
> | 160 | Other station equipment | Carrier Property Accounts | — | — |
> | 161 | Oil tanks | Carrier Property Accounts | — | — |
> | 162 | Delivery facilities | Carrier Property Accounts | — | — |
> | 163 | Communication systems | Carrier Property Accounts | — | — |
> | 164 | Office furniture and equipment | Carrier Property Accounts | — | — |
> | 165 | Vehicles and other work equipment | Carrier Property Accounts | — | — |
> | 166 | Other property | Carrier Property Accounts | — | — |
> | 167 | Asset retirement costs | Carrier Property Accounts | — | — |
> | 171 | Land | Carrier Property Accounts | — | — |
> | 176 | Buildings | Carrier Property Accounts | — | — |
> | 179 | Machine tools and machinery | Carrier Property Accounts | — | — |
> | 183 | Communication systems | Carrier Property Accounts | — | — |
> | 184 | Office furniture and equipment | Carrier Property Accounts | — | — |
> | 185 | Vehicles and other work equipment | Carrier Property Accounts | — | — |
> | 186 | Other property | Carrier Property Accounts | — | — |
> | 186.1 | Asset retirement costs | Carrier Property Accounts | — | — |
> | 187 | Construction work in progress | Carrier Property Accounts | — | — |

### Operating revenue

Defined in [18 CFR Part 352](<https://www.ecfr.gov/current/title-18/part-352>).

> [!NOTE]
>
> **Show the 7 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 200 | Gathering revenues | Operating Revenues | — | — |
> | 210 | Trunk revenues | Operating Revenues | — | — |
> | 220 | Delivery revenues | Operating Revenues | — | — |
> | 230 | Allowance oil revenue | Operating Revenues | — | — |
> | 240 | Storage and demurrage revenue | Operating Revenues | — | — |
> | 250 | Rental revenue | Operating Revenues | — | — |
> | 260 | Incidental revenue | Operating Revenues | — | — |

### Operating expenses

Defined in [18 CFR Part 352](<https://www.ecfr.gov/current/title-18/part-352>).

> [!NOTE]
>
> **Show the 20 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 300 | Salaries and wages | Operations and Maintenance | — | — |
> | 310 | Materials and supplies | Operations and Maintenance | — | — |
> | 320 | Outside services | Operations and Maintenance | — | — |
> | 330 | Operating fuel and power | Operations and Maintenance | — | — |
> | 340 | Oil losses and shortages | Operations and Maintenance | — | — |
> | 350 | Rentals | Operations and Maintenance | — | — |
> | 390 | Other expenses | Operations and Maintenance | — | — |
> | 500 | Salaries and wages | General | — | — |
> | 510 | Materials and supplies | General | — | — |
> | 520 | Outside services | General | — | — |
> | 530 | Rentals | General | — | — |
> | 540 | Depreciation and amortization | General | — | — |
> | 541 | Depreciation expense for asset retirement costs | General | — | — |
> | 550 | Employee benefits | General | — | — |
> | 560 | Insurance | General | — | — |
> | 570 | Casualty and other losses | General | — | — |
> | 580 | Pipeline taxes | General | — | — |
> | 590 | Other expenses | General | — | — |
> | 591 | Accretion expense | General | — | — |
> | 592 | Gains or losses on asset retirement obligations | General | — | — |

### Income

Defined in [18 CFR Part 352](<https://www.ecfr.gov/current/title-18/part-352>).

> [!NOTE]
>
> **Show the 17 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 600 | Operating revenues | Income Accounts | Carrier Operating Income | — |
> | 610 | Operating expenses | Income Accounts | Carrier Operating Income | — |
> | 620 | Income (net) from noncarrier property | Income Accounts | Other Income and Deductions | — |
> | 630 | Interest and dividend income | Income Accounts | Other Income and Deductions | — |
> | 640 | Miscellaneous income | Income Accounts | Other Income and Deductions | — |
> | 645 | Unusual or infrequent items (credit) | Income Accounts | Other Income and Deductions | — |
> | 650 | Interest expense | Income Accounts | Other Income and Deductions | — |
> | 660 | Miscellaneous income charges | Income Accounts | Other Income and Deductions | — |
> | 665 | Unusual or infrequent items (debit) | Income Accounts | Other Income and Deductions | — |
> | 670 | Income taxes on income from continuing operations | Income Accounts | Other Income and Deductions | — |
> | 671 | Provision for deferred taxes | Income Accounts | Other Income and Deductions | — |
> | 675 | Income (loss) from operations of discontinued segments | Income Accounts | Discontinued Operations | — |
> | 676 | Gain (loss) on disposal of discontinued segments | Income Accounts | Discontinued Operations | — |
> | 680 | Extraordinary items (net) | Income Accounts | Extraordinary Items and Accounting Changes | — |
> | 695 | Income taxes on extraordinary items | Income Accounts | Extraordinary Items and Accounting Changes | — |
> | 696 | Provision for deferred taxes—extraordinary items | Income Accounts | Extraordinary Items and Accounting Changes | — |
> | 697 | Cumulative effect of changes in accounting principles | Income Accounts | Extraordinary Items and Accounting Changes | — |

### Retained income

Defined in [18 CFR Part 352](<https://www.ecfr.gov/current/title-18/part-352>).

> [!NOTE]
>
> **Show the 6 accounts**
>
> | Account | Description | Section | Group | Details |
> | --- | --- | --- | --- | --- |
> | 700 | Net balance transferred from income | Retained Income Accounts | Unappropriated Retained Income Statement | — |
> | 705 | Prior period adjustments to beginning retained income account | Retained Income Accounts | Unappropriated Retained Income Statement | — |
> | 710 | Other credits to retained income | Retained Income Accounts | Unappropriated Retained Income Statement | — |
> | 720 | Other debits to retained income | Retained Income Accounts | Unappropriated Retained Income Statement | — |
> | 740 | Appropriations of retained income | Retained Income Accounts | Unappropriated Retained Income Statement | — |
> | 750 | Dividend appropriations of retained income | Retained Income Accounts | Unappropriated Retained Income Statement | — |
