# Raw FERC Form 1 Data Dictionary

We have mapped the Visual FoxPro DBF files to their corresponding FERC Form 1 database tables and provided a short description of the contents of each table here.

> [!NOTE]
>
> - The mapping of File Name to Table Name is consistent across all years of data.
> - Page numbers correspond to the pages of the FERC Form 1 PDF as it appeared in 2015 and may not be valid for other years.
> - Many tables without descriptions were discontinued prior to 2015.
> - The "Freq" column indicates the reporting frequency -- A for Annual; Q for Quarterly. A/Q if the data is reported both annually and quarterly.

| Table Name / Data Link | File Name | Pages | Freq | Table Description |
| :--- | :--- | :--- | :--- | :--- |
| [f1\_106\_2009](<https://data.catalyst.coop/preview/ferc1_dbf/f1_106_2009>) | F1\_106\_2009.DBF | 106 | A | Information on Formula Rates |
| [f1\_106a\_2009](<https://data.catalyst.coop/preview/ferc1_dbf/f1_106a_2009>) | F1\_106A\_2009.DBF | 106 | A | Information on Formula Rates |
| [f1\_106b\_2009](<https://data.catalyst.coop/preview/ferc1_dbf/f1_106b_2009>) | F1\_106B\_2009.DBF | 106 | A | Information on Formula Rates |
| [f1\_208\_elc\_dep](<https://data.catalyst.coop/preview/ferc1_dbf/f1_208_elc_dep>) | F1\_208\_ELC\_DEP.DBF | 208 | Q | Electric Plant In Service and Accumulated Provision For Depreciation by Function |
| [f1\_231\_trn\_stdycst](<https://data.catalyst.coop/preview/ferc1_dbf/f1_231_trn_stdycst>) | F1\_231\_TRN\_STDYCST.DBF | 231 | A/Q | Transmission Service and Generation Interconnection Study Costs |
| [f1\_324\_elc\_expns](<https://data.catalyst.coop/preview/ferc1_dbf/f1_324_elc_expns>) | F1\_324\_ELC\_EXPNS.DBF | 324 | Q | Electric Production, Other Power Supply Expenses, Transmission and Distribution Expenses |
| [f1\_325\_elc\_cust](<https://data.catalyst.coop/preview/ferc1_dbf/f1_325_elc_cust>) | F1\_325\_ELC\_CUST.DBF | 325 | Q | Electric Customer Accounts, Service, Sales, Administration and General Expenses |
| [f1\_331\_transiso](<https://data.catalyst.coop/preview/ferc1_dbf/f1_331_transiso>) | F1\_331\_TRANSISO.DBF | 331 | A/Q | Transmission of Electricity by ISO/RTOs |
| [f1\_338\_dep\_depl](<https://data.catalyst.coop/preview/ferc1_dbf/f1_338_dep_depl>) | F1\_338\_DEP\_DEPL.DBF | 338 | Q | Depreciation, Depletion and Amortization of Electric Plant (FERC Accounts 403, 403.1, 404, and 405, except Amortization of Acquisition Adjustments) |
| [f1\_397\_isorto\_stl](<https://data.catalyst.coop/preview/ferc1_dbf/f1_397_isorto_stl>) | F1\_397\_ISORTO\_STL.DBF | 397 | A/Q | Amounts Included in ISO/RTO Settlement Statements |
| [f1\_398\_ancl\_ps](<https://data.catalyst.coop/preview/ferc1_dbf/f1_398_ancl_ps>) | F1\_398\_ANCL\_PS.DBF | 398 | A | Purchases and Sales of Ancillary Services |
| [f1\_399\_mth\_peak](<https://data.catalyst.coop/preview/ferc1_dbf/f1_399_mth_peak>) | F1\_399\_MTH\_PEAK.DBF | 399 | A/Q | Monthly Peak Loads and Energy Output |
| [f1\_400\_sys\_peak](<https://data.catalyst.coop/preview/ferc1_dbf/f1_400_sys_peak>) | F1\_400\_SYS\_PEAK.DBF | 400 | A/Q | Monthly Transmission System Peak Load |
| [f1\_400a\_iso\_peak](<https://data.catalyst.coop/preview/ferc1_dbf/f1_400a_iso_peak>) | F1\_400A\_ISO\_PEAK.DBF | 980, 400a | A/Q | Monthly ISO/RTO Transmission System Peak Load |
| [f1\_429\_trans\_aff](<https://data.catalyst.coop/preview/ferc1_dbf/f1_429_trans_aff>) | F1\_429\_TRANS\_AFF.DBF | 429 | A | Transactions with Associated (Affiliated) Companies |
| [f1\_acb\_epda](<https://data.catalyst.coop/preview/ferc1_dbf/f1_acb_epda>) | F1\_2.DBF | 336-337 | A | Depreciation & Amortization of Electric Plant (Basis for Amortization Charges) |
| [f1\_accumdepr\_prvsn](<https://data.catalyst.coop/preview/ferc1_dbf/f1_accumdepr_prvsn>) | F1\_3.DBF | 219 | A | Accumulated Provision for Depreciation of Elecric Utility Plant (Account 108) |
| [f1\_accumdfrrdtaxcr](<https://data.catalyst.coop/preview/ferc1_dbf/f1_accumdfrrdtaxcr>) | F1\_4.DBF | 266-267 | A | Accumulated Deferred Investment Tax Credits |
| [f1\_adit\_190\_detail](<https://data.catalyst.coop/preview/ferc1_dbf/f1_adit_190_detail>) | F1\_5.DBF | 234-234a | A | Accumulated Deferred Income Taxes (Individual Schedule Lines) |
| [f1\_adit\_190\_notes](<https://data.catalyst.coop/preview/ferc1_dbf/f1_adit_190_notes>) | F1\_6.DBF | 234-234b | A | Accumulated Deferred Income Taxes (Notes) |
| [f1\_adit\_amrt\_prop](<https://data.catalyst.coop/preview/ferc1_dbf/f1_adit_amrt_prop>) | F1\_7.DBF | 272-273 | A | Accumulated Deferred Income Taxes - Accelerated Amortization Property |
| [f1\_adit\_other](<https://data.catalyst.coop/preview/ferc1_dbf/f1_adit_other>) | F1\_8.DBF | 276-277 | A | Accumulated Deferred Income Taxes - Other |
| [f1\_adit\_other\_prop](<https://data.catalyst.coop/preview/ferc1_dbf/f1_adit_other_prop>) | F1\_9.DBF | 274-275 | A | Accumulated Deferred Income Taxes - Other Property |
| [f1\_allowances](<https://data.catalyst.coop/preview/ferc1_dbf/f1_allowances>) | F1\_10.DBF | 228-229 | A | SO2 Emissions Allowances |
| [f1\_allowances\_nox](<https://data.catalyst.coop/preview/ferc1_dbf/f1_allowances_nox>) | F1\_ALLOWANCES\_NOX.DBF | 228-229 | A | NOx Emissions Allowances |
| [f1\_audit\_log](<https://data.catalyst.coop/preview/ferc1_dbf/f1_audit_log>) | F1\_78.DBF |  |  | Not a data table. Has to do with data access logging? Appears only in 1994-1995 data. |
| [f1\_bal\_sheet\_cr](<https://data.catalyst.coop/preview/ferc1_dbf/f1_bal_sheet_cr>) | F1\_11.DBF | 112-113 | A/Q | Comparative Balance Sheet (Liabilities & Other Credits) |
| [f1\_capital\_stock](<https://data.catalyst.coop/preview/ferc1_dbf/f1_capital_stock>) | F1\_12.DBF | 250-251 | A | Capital Stock |
| [f1\_cash\_flow](<https://data.catalyst.coop/preview/ferc1_dbf/f1_cash_flow>) | F1\_13.DBF | 120-121 | A/Q | Statement of Cash Flows |
| [f1\_cmmn\_utlty\_p\_e](<https://data.catalyst.coop/preview/ferc1_dbf/f1_cmmn_utlty_p_e>) | F1\_14.DBF | 356 | A | Common Utility Plant & Expenses |
| [f1\_cmpinc\_hedge](<https://data.catalyst.coop/preview/ferc1_dbf/f1_cmpinc_hedge>) | F1\_CMPINC\_HEDGE.DBF | 990, 122(a)(b) | A/Q | Statement of Accumulated Comparative Income, Comparative Income, and Hedging Activities |
| [f1\_cmpinc\_hedge\_a](<https://data.catalyst.coop/preview/ferc1_dbf/f1_cmpinc_hedge_a>) | F1\_CMPINC\_HEDGE\_A.DBF | 990 |  | Statement of Accumulated Comparative Income, Comparative Income, and Hedging Activities |
| [f1\_co\_directors](<https://data.catalyst.coop/preview/ferc1_dbf/f1_co_directors>) | F1\_18.DBF | 105 | A | Names, Titles, and Addresses of Directors |
| [f1\_codes\_val](<https://data.catalyst.coop/preview/ferc1_dbf/f1_codes_val>) | F1\_76.DBF |  |  | Contains various DBF/Visual FoxPro error codes and their meanings. |
| [f1\_col\_lit\_tbl](<https://data.catalyst.coop/preview/ferc1_dbf/f1_col_lit_tbl>) | F1\_79.DBF |  |  | Descriptive headers for each column in the Form 1. Useful for discerning their semantic content. |
| [f1\_comp\_balance\_db](<https://data.catalyst.coop/preview/ferc1_dbf/f1_comp_balance_db>) | F1\_15.DBF | 110-111 | A/Q | Comparative Balance Sheet (Assets & Other Debits) |
| [f1\_construction](<https://data.catalyst.coop/preview/ferc1_dbf/f1_construction>) | F1\_16.DBF | 217 |  | Spending on Construction (1994-2002 only) |
| [f1\_control\_respdnt](<https://data.catalyst.coop/preview/ferc1_dbf/f1_control_respdnt>) | F1\_17.DBF | 102 | A | Control Over Respondent |
| [f1\_cptl\_stk\_expns](<https://data.catalyst.coop/preview/ferc1_dbf/f1_cptl_stk_expns>) | F1\_19.DBF | 254-254b | A | Capital Stock Expense |
| [f1\_csscslc\_pcsircs](<https://data.catalyst.coop/preview/ferc1_dbf/f1_csscslc_pcsircs>) | F1\_20.DBF | 252 |  | Information related to utility preferred capital stock. Reported 1994-2002. |
| [f1\_dacs\_epda](<https://data.catalyst.coop/preview/ferc1_dbf/f1_dacs_epda>) | F1\_21.DBF | 336-337 | A | Depreciation & Amortization of Electric Plant (Depreciation & Amortization Charges) |
| [f1\_dscnt\_cptl\_stk](<https://data.catalyst.coop/preview/ferc1_dbf/f1_dscnt_cptl_stk>) | F1\_22.DBF | 254 |  | Discount on capital stock |
| [f1\_edcfu\_epda](<https://data.catalyst.coop/preview/ferc1_dbf/f1_edcfu_epda>) | F1\_23.DBF | 336-337 | A | Depreciation & Amortization of Electric Plant (Factors Used in Estimating Depreciation Charges) |
| [f1\_elc\_op\_mnt\_expn](<https://data.catalyst.coop/preview/ferc1_dbf/f1_elc_op_mnt_expn>) | F1\_27.DBF | 320-323 | A | Electric Operation & Maintenance Expenses |
| [f1\_elc\_oper\_rev\_nb](<https://data.catalyst.coop/preview/ferc1_dbf/f1_elc_oper_rev_nb>) | F1\_26.DBF | 300-301b | A/Q | Electric Operating Revenues (Unbilled Revenues Only) |
| [f1\_elctrc\_erg\_acct](<https://data.catalyst.coop/preview/ferc1_dbf/f1_elctrc_erg_acct>) | F1\_24.DBF | 401-401a | A | Electric Energy Account |
| [f1\_elctrc\_oper\_rev](<https://data.catalyst.coop/preview/ferc1_dbf/f1_elctrc_oper_rev>) | F1\_25.DBF | 300-301a | A/Q | Electric Operating Revenues (Individual Schedule Lines) |
| [f1\_electric](<https://data.catalyst.coop/preview/ferc1_dbf/f1_electric>) | F1\_28.DBF | 429 |  | Electric distribution meters and line transformers. Reported 1994-2002. |
| [f1\_email](<https://data.catalyst.coop/preview/ferc1_dbf/f1_email>) | F1\_EMAIL.DBF |  |  | Respondent point of contact email addresses. |
| [f1\_envrnmntl\_expns](<https://data.catalyst.coop/preview/ferc1_dbf/f1_envrnmntl_expns>) | F1\_29.DBF | 431 |  | Environmental Expenses. Filed 1994-2002. We do not have a copy of this page. |
| [f1\_envrnmntl\_fclty](<https://data.catalyst.coop/preview/ferc1_dbf/f1_envrnmntl_fclty>) | F1\_30.DBF | 430 |  | Environmental Facilities. Filed 1994-2002. We do not have a copy of this page. |
| [f1\_footnote\_data](<https://data.catalyst.coop/preview/ferc1_dbf/f1_footnote_data>) | F1\_85.DBF | 450 | A/Q | Footnote Data. Used to be large binary attachments, now nearly empty. Not loaded into the combined FERC 1 SQLite DB. |
| [f1\_footnote\_tbl](<https://data.catalyst.coop/preview/ferc1_dbf/f1_footnote_tbl>) | F1\_87.DBF |  |  | Table containing pointers to the footnote data. Not loaded into the combined FERC 1 SQLite DB. |
| f1\_freeze | F1\_FREEZE.DBF |  |  |  |
| [f1\_fuel](<https://data.catalyst.coop/preview/ferc1_dbf/f1_fuel>) | F1\_31.DBF | 402-403b | A | Steam-Electric Generation Plant Statistics - Large Plants (Fuel Details) |
| [f1\_general\_info](<https://data.catalyst.coop/preview/ferc1_dbf/f1_general_info>) | F1\_32.DBF | 101 | A | General Information |
| [f1\_gnrt\_plant](<https://data.catalyst.coop/preview/ferc1_dbf/f1_gnrt_plant>) | F1\_33.DBF | 410-411 | A | Generating Plant Statistics (Small Plants) |
| [f1\_hydro](<https://data.catalyst.coop/preview/ferc1_dbf/f1_hydro>) | F1\_86.DBF | 406-407 | A | Hydroelectric Gen Plant Stats (Large Plants) |
| [f1\_ident\_attsttn](<https://data.catalyst.coop/preview/ferc1_dbf/f1_ident_attsttn>) | F1\_88.DBF | 1 | A/Q | Identification & Attestation |
| [f1\_important\_chg](<https://data.catalyst.coop/preview/ferc1_dbf/f1_important_chg>) | F1\_34.DBF | 108-109 | A/Q | Important Changes During the Quarter/Year |
| [f1\_incm\_stmnt\_2](<https://data.catalyst.coop/preview/ferc1_dbf/f1_incm_stmnt_2>) | F1\_35.DBF | 114-117b | A/Q | Statement of Income (Other Income & Deductions, Interest Charges, Extraordinary Items) |
| [f1\_income\_stmnt](<https://data.catalyst.coop/preview/ferc1_dbf/f1_income_stmnt>) | F1\_36.DBF | 114-117a | A/Q | Statement of Income |
| [f1\_leased](<https://data.catalyst.coop/preview/ferc1_dbf/f1_leased>) | F1\_90.DBF | 213 | A | Electric Plant Leased to Others |
| [f1\_load\_file\_names](<https://data.catalyst.coop/preview/ferc1_dbf/f1_load_file_names>) | F1\_80.DBF |  |  | Lists files containing various pieces of information to be loaded into the DBF database. Only present in 1995. |
| [f1\_long\_term\_debt](<https://data.catalyst.coop/preview/ferc1_dbf/f1_long_term_debt>) | F1\_93.DBF | 256-257 | A | Long-Term Debt |
| [f1\_misc\_dfrrd\_dr](<https://data.catalyst.coop/preview/ferc1_dbf/f1_misc_dfrrd_dr>) | F1\_38.DBF | 233 | A | Miscellaneous Deferred Debits |
| [f1\_miscgen\_expnelc](<https://data.catalyst.coop/preview/ferc1_dbf/f1_miscgen_expnelc>) | F1\_37.DBF | 335 | A | Miscellaneous General Expenses - Electric |
| [f1\_mthly\_peak\_otpt](<https://data.catalyst.coop/preview/ferc1_dbf/f1_mthly_peak_otpt>) | F1\_39.DBF | 401-401b | A | Monthly Peaks & Output |
| [f1\_mtrl\_spply](<https://data.catalyst.coop/preview/ferc1_dbf/f1_mtrl_spply>) | F1\_40.DBF | 227 | A | Materials & Supplies |
| [f1\_nbr\_elc\_deptemp](<https://data.catalyst.coop/preview/ferc1_dbf/f1_nbr_elc_deptemp>) | F1\_41.DBF | 323 |  | Payroll totals and number of permanent and temporary employees. Reported 1994-2001. |
| [f1\_nonutility\_prop](<https://data.catalyst.coop/preview/ferc1_dbf/f1_nonutility_prop>) | F1\_42.DBF | 221 |  | Investments in non-utility property. Reported 1994-2002. |
| [f1\_note\_fin\_stmnt](<https://data.catalyst.coop/preview/ferc1_dbf/f1_note_fin_stmnt>) | F1\_43.DBF | 122-123 | A/Q | Notes to Financial Statements |
| [f1\_nuclear\_fuel](<https://data.catalyst.coop/preview/ferc1_dbf/f1_nuclear_fuel>) | F1\_44.DBF | 202-203 | A | Nuclear Fuel Materials |
| [f1\_officers\_co](<https://data.catalyst.coop/preview/ferc1_dbf/f1_officers_co>) | F1\_45.DBF | 104 | A | Officers |
| [f1\_othr\_dfrrd\_cr](<https://data.catalyst.coop/preview/ferc1_dbf/f1_othr_dfrrd_cr>) | F1\_46.DBF | 269 | A | Other Deferred Credits |
| [f1\_othr\_pd\_in\_cptl](<https://data.catalyst.coop/preview/ferc1_dbf/f1_othr_pd_in_cptl>) | F1\_47.DBF | 253 | A | Other Paid-in Capital |
| [f1\_othr\_reg\_assets](<https://data.catalyst.coop/preview/ferc1_dbf/f1_othr_reg_assets>) | F1\_48.DBF | 232 | A/Q | Other Regulatory Assets |
| [f1\_othr\_reg\_liab](<https://data.catalyst.coop/preview/ferc1_dbf/f1_othr_reg_liab>) | F1\_49.DBF | 278 | A/Q | Other Regulatory Liabilities |
| [f1\_overhead](<https://data.catalyst.coop/preview/ferc1_dbf/f1_overhead>) | F1\_50.DBF | 218 |  | General description of construction overhead procedure. Reported 1994-2002. We have no copy of this page. |
| [f1\_pccidica](<https://data.catalyst.coop/preview/ferc1_dbf/f1_pccidica>) | F1\_51.DBF | 340 |  | Deductions of income and interest charges. Reported 1994-2001. |
| f1\_pins | F1\_PINS.DBF |  |  | Personal Identification Numbers used to authenticate respondents. Not distributed in FERC’s public data. |
| [f1\_plant](<https://data.catalyst.coop/preview/ferc1_dbf/f1_plant>) | F1\_92.DBF | 214 | A | Electric Plant Held for Future Use |
| [f1\_plant\_in\_srvce](<https://data.catalyst.coop/preview/ferc1_dbf/f1_plant_in_srvce>) | F1\_52.DBF | 204-207 | A | Electric Plant in Service |
| [f1\_privilege](<https://data.catalyst.coop/preview/ferc1_dbf/f1_privilege>) | F1\_81.DBF |  |  | Empty table pertaining to original DBF database permissions. |
| [f1\_pumped\_storage](<https://data.catalyst.coop/preview/ferc1_dbf/f1_pumped_storage>) | F1\_53.DBF | 408-409 | A | Pumped Storage Generating Plant Statistics (Large Plants) |
| [f1\_purchased\_pwr](<https://data.catalyst.coop/preview/ferc1_dbf/f1_purchased_pwr>) | F1\_54.DBF | 326-327 | A | Purchased Power |
| [f1\_r\_d\_demo\_actvty](<https://data.catalyst.coop/preview/ferc1_dbf/f1_r_d_demo_actvty>) | F1\_59.DBF | 352-353 | A | Research, Development & Demonstration Activities |
| [f1\_reconrpt\_netinc](<https://data.catalyst.coop/preview/ferc1_dbf/f1_reconrpt_netinc>) | F1\_55.DBF | 261 | A | Reconciliation of Reported Net Income with Taxable Income for Federal Income Taxes |
| [f1\_reg\_comm\_expn](<https://data.catalyst.coop/preview/ferc1_dbf/f1_reg_comm_expn>) | F1\_56.DBF | 350-351 | A | Regulatory Commission Expenses |
| [f1\_respdnt\_control](<https://data.catalyst.coop/preview/ferc1_dbf/f1_respdnt_control>) | F1\_57.DBF | 103 | A | Corporations Controlled by Respondent |
| [f1\_respondent\_id](<https://data.catalyst.coop/preview/ferc1_dbf/f1_respondent_id>) | F1\_1.DBF |  |  | Respondent ID |
| [f1\_retained\_erng](<https://data.catalyst.coop/preview/ferc1_dbf/f1_retained_erng>) | F1\_58.DBF | 118-119 | A/Q | Statement of Retained Earnings for the Year |
| [f1\_rg\_trn\_srv\_rev](<https://data.catalyst.coop/preview/ferc1_dbf/f1_rg_trn_srv_rev>) | F1\_RG\_TRN\_SRV\_REV.DBF | 302 | A/Q | Regional Transmission Service Revenues (Account 457.1) |
| [f1\_row\_lit\_tbl](<https://data.catalyst.coop/preview/ferc1_dbf/f1_row_lit_tbl>) | F1\_84.DBF |  |  | Descriptive labels for each numbered row in the Form 1. Useful for identifying semantic content and changes in line numbers from year to year. |
| [f1\_s0\_checks](<https://data.catalyst.coop/preview/ferc1_dbf/f1_s0_checks>) | F1\_S0\_CHECKS.DBF |  |  | Empty table, apparently related to validating calculations within the DBF database. |
| [f1\_s0\_filing\_log](<https://data.catalyst.coop/preview/ferc1_dbf/f1_s0_filing_log>) | F1\_S0\_FILING\_LOG.DBF |  |  | Records the email of whoever submitted each filing, and when it was submitted, received, and loaded. |
| [f1\_sale\_for\_resale](<https://data.catalyst.coop/preview/ferc1_dbf/f1_sale_for_resale>) | F1\_61.DBF | 310-311 | A | Sales for Resale |
| [f1\_sales\_by\_sched](<https://data.catalyst.coop/preview/ferc1_dbf/f1_sales_by_sched>) | F1\_60.DBF | 304 | A | Sales of Electricity by Rate Schedules |
| [f1\_sbsdry\_detail](<https://data.catalyst.coop/preview/ferc1_dbf/f1_sbsdry_detail>) | F1\_91.DBF | 224-225 | A | Investment in Subsidiary Companies (Account 123.1) |
| [f1\_sbsdry\_totals](<https://data.catalyst.coop/preview/ferc1_dbf/f1_sbsdry_totals>) | F1\_62.DBF | 224-225 | A | Investment in Subsidiary Companies (Total Line for Schedule) |
| [f1\_sched\_lit\_tbl](<https://data.catalyst.coop/preview/ferc1_dbf/f1_sched_lit_tbl>) | F1\_77.DBF |  |  | Strings used to describe the schedules in the form each year. |
| [f1\_schedules\_list](<https://data.catalyst.coop/preview/ferc1_dbf/f1_schedules_list>) | F1\_63.DBF | 002-004 | A/Q | Lists the schedules submitted by each respondent each quarter or year. |
| [f1\_security](<https://data.catalyst.coop/preview/ferc1_dbf/f1_security>) | F1\_SECURITY.DBF | 106 |  | Respondent password information. Empty table. |
| [f1\_security\_holder](<https://data.catalyst.coop/preview/ferc1_dbf/f1_security_holder>) | F1\_64.DBF | 106 |  | Shares held by the utility. Describes proxy voting. |
| [f1\_slry\_wg\_dstrbtn](<https://data.catalyst.coop/preview/ferc1_dbf/f1_slry_wg_dstrbtn>) | F1\_65.DBF | 354-355 | A | Distribution of Salaries & Wages |
| [f1\_steam](<https://data.catalyst.coop/preview/ferc1_dbf/f1_steam>) | F1\_89.DBF | 402-403a | A | Steam-Electric Generation Plant Statistics - Large Plants (Plant Information) |
| [f1\_substations](<https://data.catalyst.coop/preview/ferc1_dbf/f1_substations>) | F1\_66.DBF | 426-427 | A | Substations |
| [f1\_sys\_error\_log](<https://data.catalyst.coop/preview/ferc1_dbf/f1_sys_error_log>) | F1\_82.DBF |  |  | Database error logs. Reported 1994-1995 only. |
| [f1\_taxacc\_ppchrgyr](<https://data.catalyst.coop/preview/ferc1_dbf/f1_taxacc_ppchrgyr>) | F1\_67.DBF | 262-263 | A | Taxes Accrued, Prepaid & Charged During Year |
| [f1\_unique\_num\_val](<https://data.catalyst.coop/preview/ferc1_dbf/f1_unique_num_val>) | F1\_83.DBF |  |  | Very small junk table. |
| [f1\_unrcvrd\_cost](<https://data.catalyst.coop/preview/ferc1_dbf/f1_unrcvrd_cost>) | F1\_68.DBF | 230-230b | A | Unrecovered Plant & Regulatory Study Costs |
| [f1\_utltyplnt\_smmry](<https://data.catalyst.coop/preview/ferc1_dbf/f1_utltyplnt_smmry>) | F1\_69.DBF | 200-201 | A/Q | Summary of Utility Plant & Accumulated Provisions for Depreciation, Amortization, & Depletion |
| [f1\_work](<https://data.catalyst.coop/preview/ferc1_dbf/f1_work>) | F1\_70.DBF | 216 | A | Construction Work in Progress - Electric |
| [f1\_xmssn\_adds](<https://data.catalyst.coop/preview/ferc1_dbf/f1_xmssn_adds>) | F1\_71.DBF | 424-425 | A | Transmission Lines Added During Year |
| [f1\_xmssn\_elc\_bothr](<https://data.catalyst.coop/preview/ferc1_dbf/f1_xmssn_elc_bothr>) | F1\_72.DBF | 332 | A/Q | Transmission of Electricity by Others |
| [f1\_xmssn\_elc\_fothr](<https://data.catalyst.coop/preview/ferc1_dbf/f1_xmssn_elc_fothr>) | F1\_73.DBF | 328-330 | A/Q | Transmission of Electricity for Others |
| [f1\_xmssn\_line](<https://data.catalyst.coop/preview/ferc1_dbf/f1_xmssn_line>) | F1\_74.DBF | 422-423 | A | Transmission Line Statistics |
| [f1\_xtraordnry\_loss](<https://data.catalyst.coop/preview/ferc1_dbf/f1_xtraordnry_loss>) | F1\_75.DBF | 230-230a | A | Extraordinary Property Losses |
