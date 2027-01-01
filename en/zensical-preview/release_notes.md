# PUDL Release Notes

## v2027.XX.X (2027-XX-XX)

### Enhancements

- Added compiled metadata for the raw FERC forms: each form's chart of accounts (Forms 1, 2, 6 and 60) and an index relating each schedule (also Form 714) to its raw XBRL and DBF tables, PUDL tables and accounts, including the schedules that FERC has since dropped. Published as `ferc{N}_accounts.json` and `ferc{N}_schedules.json` with the build outputs, along with a JSON Schema that describes every field of each, `ferc_accounts.schema.json` and `ferc_schedules.schema.json`. See [FERC charts of accounts and schedule indexes](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/metadata.html#ferc-account-schedule-metadata>) and PR [!5869](<https://github.com/catalyst-cooperative/pudl/pull/5869> "GitHub Pull Request: catalyst-cooperative/pudl #5869").
- Each `sources` entry on a resource in the `datapackage.json` descriptors now has the data source's short `name` (`ferc1`, `eia860`) as well as its `title`. The `name` is the same field the package-level `sources` use, so it is the key to join the two on. The descriptor asset checks now fail if a resource's source is missing from the package-level `sources`. See PR [!5862](<https://github.com/catalyst-cooperative/pudl/pull/5862> "GitHub Pull Request: catalyst-cooperative/pudl #5862").
- The `datapackage.json` descriptors for the PUDL and FERC EQR Parquet outputs no longer contain empty `primaryKey` or `foreignKeys` lists for tables that have no such keys. The Table Schema standard requires these properties to be non-empty if present, so the empty lists caused the descriptors to fail validation against the Data Package v2 profile. The descriptor asset checks now validate against a vendored copy of the official Data Package v2 profile, which `frictionless` itself does not enforce, so this kind of error is caught before publication. See PR [!5862](<https://github.com/catalyst-cooperative/pudl/pull/5862> "GitHub Pull Request: catalyst-cooperative/pudl #5862").

### New Data

### Expanded Data Coverage

#### NREL-ATB

- Updated [NREL ATB](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/nrelatb.html>) with V2 of 2025 data, and rescue three columns that were added in 2025 but dropped on write-out. See issue [\#5892](<https://github.com/catalyst-cooperative/pudl/issues/5892> "GitHub Issue: catalyst-cooperative/pudl #5892") and PR [!5898](<https://github.com/catalyst-cooperative/pudl/pull/5898> "GitHub Pull Request: catalyst-cooperative/pudl #5898").

### Documentation

- Converted all of the documentation from reStructuredText to Markdown, including the docstrings and the table and column descriptions, and switched from Sphinx to [Zensical](<https://zensical.org>) for building it. A full build now takes under a minute instead of more than three. Page addresses and links to individual tables haven't changed. Every page is also published as Markdown, with an `.md` extension in place of `.html`, and listed in `llms.txt`. The descriptions in the `datapackage.json` descriptors and the Parquet file metadata now contain Markdown rather than reStructuredText. See [Building the documentation](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/build_docs.html>) and issue [agent-skills\#92](<https://github.com/catalyst-cooperative/agent-skills/issues/92>).
- Pointed the table links in the [FERC Form 1 data dictionary](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_db.html>) at the current PUDL Data Viewer table previews, and removed the note saying they were not working. See PR [!5870](<https://github.com/catalyst-cooperative/pudl/pull/5870> "GitHub Pull Request: catalyst-cooperative/pudl #5870").
- Added description of EPA plants in [`core_eia__entity_plants`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia-entity-plants>) table description. See [\#5791](<https://github.com/catalyst-cooperative/pudl/issues/5791> "GitHub Issue: catalyst-cooperative/pudl #5791") and [!5943](<https://github.com/catalyst-cooperative/pudl/pull/5943> "GitHub Pull Request: catalyst-cooperative/pudl #5943").
- Reorganized the direct download links on the [Data Access](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html>) page into collapsible tables with each file's format, years and size, including the new FERC metadata files. Recommended Parquet and DuckDB over the deprecated SQLite files. See PR [!5872](<https://github.com/catalyst-cooperative/pudl/pull/5872> "GitHub Pull Request: catalyst-cooperative/pudl #5872").
- Added a [Raw FERC Data](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/raw_ferc_data.html#raw-ferc-data>) page describing the raw FERC Forms 1, 2, 6, 60 and 714 data, how it differs between the DBF and XBRL eras, and the problems common to all the forms. See PR [!5873](<https://github.com/catalyst-cooperative/pudl/pull/5873> "GitHub Pull Request: catalyst-cooperative/pudl #5873").
- Added data source pages for [FERC Form 2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc2.html>), [Form 6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc6.html>) and [Form 60](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc60.html>), replacing the Other Data page, with archived DBF-era blank forms for Forms 6 and 60 and links to each form's XBRL taxonomy. See PR [!5874](<https://github.com/catalyst-cooperative/pudl/pull/5874> "GitHub Pull Request: catalyst-cooperative/pudl #5874").
- Added a schedules and accounts data dictionary page for each FERC form, such as [Form 1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/ferc1_schedules_accounts.html>), generated from the compiled FERC metadata. Each schedule and account has its own link target. See PR [!5875](<https://github.com/catalyst-cooperative/pudl/pull/5875> "GitHub Pull Request: catalyst-cooperative/pudl #5875").
- Added the `compile-ferc-metadata` agent skill, which defines the annual update of the compiled FERC charts of accounts and schedule indexes, with a table of sources and an update log. Also added the `ferc_schedule_worklist` command, which lists the schedules whose descriptions need review and checks that no others were edited. See [FERC charts of accounts and schedule indexes](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/metadata.html#ferc-account-schedule-metadata>) and PR [!5881](<https://github.com/catalyst-cooperative/pudl/pull/5881> "GitHub Pull Request: catalyst-cooperative/pudl #5881"). A `skill-validator` pre-commit hook and workflow check the skills in `skills/` against the Agent Skills specification.
- Listed every table on the data source page of each source that feeds it, grouped as core, output and pre-core tables, instead of matching the legacy `etl_group`. This adds the 32 [FERC Form 1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc1.html>) output tables, among others. Added [The Public Utility Data Liberation (PUDL) Project](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/pudl.html>) and [FERC CID - Company Identifier Listing](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferccid.html>) pages. See PR [!5871](<https://github.com/catalyst-cooperative/pudl/pull/5871> "GitHub Pull Request: catalyst-cooperative/pudl #5871").
- The generated `llms.txt` indexes in the documentation no longer contain raw HTML entities (e.g. `&#42;` or `&amp;`) in page descriptions. The Markdown mirror of the docs is published only as `<page>.html.md`, and its download links now work on nested pages. See PR [!5862](<https://github.com/catalyst-cooperative/pudl/pull/5862> "GitHub Pull Request: catalyst-cooperative/pudl #5862").
- The [usage warnings](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/usage_warnings.html>) page is now generated from the same definitions that supply the warnings in table descriptions, so the two can no longer drift apart. It now includes two harvesting-related warnings that were previously missing. See PR [!5684](<https://github.com/catalyst-cooperative/pudl/pull/5684> "GitHub Pull Request: catalyst-cooperative/pudl #5684").

### New Data Tests & Validations

- Validated every calculation printed on the RUS Form 12 balance sheet liabilities side (Part A, Section B) for [`core_rus12__yearly_balance_sheet_liabilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-balance-sheet-liabilities>) and [`out_rus12__yearly_balance_sheet_liabilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-balance-sheet-liabilities>), adding `subcomponents_sum_to_total` checks for net patronage capital (line 34d), total margins & equities (39), total long-term debt (46), total other noncurrent liabilities (49), total current & accrued liabilities (58) and total liabilities and other credits (61). Lines 34d and 46 subtract some of their inputs, so they use `negative_subcomponents_list`. All six pass with no exceptions. See issue [\#5717](<https://github.com/catalyst-cooperative/pudl/issues/5717> "GitHub Issue: catalyst-cooperative/pudl #5717") and PR [!5725](<https://github.com/catalyst-cooperative/pudl/pull/5725> "GitHub Pull Request: catalyst-cooperative/pudl #5725").
- Validated that ratios and fractions are between 0 and 1 across all PUDL tables. See PR [!5899](<https://github.com/catalyst-cooperative/pudl/pull/5899> "GitHub Pull Request: catalyst-cooperative/pudl #5899").
- Added 0-100 bounds tests for percentage columns in PUDL tables. See PR [!5902](<https://github.com/catalyst-cooperative/pudl/pull/5902> "GitHub Pull Request: catalyst-cooperative/pudl #5902").
- Replaced `expect_column_min_to_be_between` with `expect_column_values_to_be_between` in 353 tests that check every value of a column. The minimum test returns at most one row, so the `error_if` row limits set on 92 of them could never be exceeded. See PR [!5949](<https://github.com/catalyst-cooperative/pudl/pull/5949> "GitHub Pull Request: catalyst-cooperative/pudl #5949").

### Bug Fixes & Data Cleaning

- Converted RUS Form 7 service interruption durations from hours to minutes for 2006 and 2007 in [`core_rus7__yearly_service_interruptions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus7-yearly-service-interruptions>) and [`out_rus7__yearly_service_interruptions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus7-yearly-service-interruptions>). See [\#5924](<https://github.com/catalyst-cooperative/pudl/issues/5924> "GitHub Issue: catalyst-cooperative/pudl #5924").
- Fixed incorrect and missing utility states in [`core_eia860__scd_utilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-utilities>) and [`out_eia__yearly_utilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-utilities>) from 2009 onward. Previously, the plant state on each EIA-860 ownership record counted as the operator's state. See [\#5917](<https://github.com/catalyst-cooperative/pudl/issues/5917> "GitHub Issue: catalyst-cooperative/pudl #5917").
- Fixed an off-by-one error in `auto_match_utilities` that incorrectly combined a new `utility_id_pudl` with the largest existing one. Split two utility IDs that had been unintentionally combined previously (4C Acquisition and Kelso Community Solar II). See issue [\#5823](<https://github.com/catalyst-cooperative/pudl/issues/5823> "GitHub Issue: catalyst-cooperative/pudl #5823") and PR [!5825](<https://github.com/catalyst-cooperative/pudl/pull/5825> "GitHub Pull Request: catalyst-cooperative/pudl #5825").
- Filled in `unit_id_pudl` for boilerless generators that share an EIA-860 unit code with another generator, such as the combustion turbines of a combined cycle plant, and propagated it through [`core_eia860__scd_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators>) to the generator-level output tables. See [\#5778](<https://github.com/catalyst-cooperative/pudl/issues/5778> "GitHub Issue: catalyst-cooperative/pudl #5778") and [!5858](<https://github.com/catalyst-cooperative/pudl/pull/5858> "GitHub Pull Request: catalyst-cooperative/pudl #5858"). Thanks to [@grgmiller](<https://github.com/grgmiller> "GitHub User: grgmiller") for this contribution!
- Removed the duplicated `operating_margins` entry from the `subcomponents_sum_to_total` tests for `total_net_patronage_capital_or_margins` in `core_rus12__yearly_statement_of_operations`. See issue [\#5865](<https://github.com/catalyst-cooperative/pudl/issues/5865> "GitHub Issue: catalyst-cooperative/pudl #5865") and PR [!5868](<https://github.com/catalyst-cooperative/pudl/pull/5868> "GitHub Pull Request: catalyst-cooperative/pudl #5868").
- Reverted EIA-860 2025's apparent split of Elwood Energy (`plant_id_eia` 55199) into a new plant, MPH Elwood (69979), since EPA CEMS, EIA-923, and EIA-860M still report all nine turbines under 55199. See [\#5877](<https://github.com/catalyst-cooperative/pudl/issues/5877> "GitHub Issue: catalyst-cooperative/pudl #5877") and [!5878](<https://github.com/catalyst-cooperative/pudl/pull/5878> "GitHub Pull Request: catalyst-cooperative/pudl #5878").
- Corrected ten historical steam plant capacities in FERC Form 1 Schedule 402, including eight apparent unit errors and two apparent transcription errors. See issue [\#5913](<https://github.com/catalyst-cooperative/pudl/issues/5913> "GitHub Issue: catalyst-cooperative/pudl #5913") and PR [!5938](<https://github.com/catalyst-cooperative/pudl/pull/5938> "GitHub Pull Request: catalyst-cooperative/pudl #5938").

### Performance Improvements

### Developer Experience

- Added the [pudl-diff](<https://www.github.com/catalyst-cooperative/pudl-diff>) CLI tool as a part of the nightly builds to support rapid and detailed comparison of per-table changes as a result of code development. See issue [\#5691](<https://github.com/catalyst-cooperative/pudl/issues/5691> "GitHub Issue: catalyst-cooperative/pudl #5691") and PR [!5860](<https://github.com/catalyst-cooperative/pudl/pull/5860> "GitHub Pull Request: catalyst-cooperative/pudl #5860").
- The code that generates our dynamic documentation pages now lives in a new [`pudl.docs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/docs/index.html#pudl.docs>) subpackage, rather than in `docs/conf.py` and the metadata classes. It no longer depends on Sphinx, has unit tests, and tracks the files it generates in one place for cleanup. Removed the unused `metadata_to_rst` script. See PR [!5684](<https://github.com/catalyst-cooperative/pudl/pull/5684> "GitHub Pull Request: catalyst-cooperative/pudl #5684").

## v2026.12.0 (2026-12-08)

This is a regular monthly PUDL data release, primarily motivated by updating the EIA-860M monthly data through October 2026. We also include 2025 data for EIA-176, fresh data for FERC EQR, previously-mistakenly-excluded data for EIA-861, and the usual fresh data for EIA-191.

**Due to reduced funding, 2027 will return to quarterly releases only.** If your work relies on having monthly releases available, [get in touch!](<mailto:hello@catalyst.coop>)

### Enhancements

- Updated the configured log retention period of PUDL's data viewer to match what we say it is in the privacy policy (5 years). See PR [!5780](<https://github.com/catalyst-cooperative/pudl/pull/5780> "GitHub Pull Request: catalyst-cooperative/pudl #5780").

### New Data

- Added EPA CAMPD facility data as a new data source, in preparation for moving the EPA-EIA crosswalk pipeline into PUDL. See issue [\#5705](<https://github.com/catalyst-cooperative/pudl/issues/5705> "GitHub Issue: catalyst-cooperative/pudl #5705") and PRs [!5816](<https://github.com/catalyst-cooperative/pudl/pull/5816> "GitHub Pull Request: catalyst-cooperative/pudl #5816"), [!5826](<https://github.com/catalyst-cooperative/pudl/pull/5826> "GitHub Pull Request: catalyst-cooperative/pudl #5826").

### Expanded Data Coverage

#### EIA-176

- Updated [EIA-176](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia176.html>) with 2025 data. See issue [\#5806](<https://github.com/catalyst-cooperative/pudl/issues/5806> "GitHub Issue: catalyst-cooperative/pudl #5806") and PR [!5809](<https://github.com/catalyst-cooperative/pudl/pull/5809> "GitHub Pull Request: catalyst-cooperative/pudl #5809").

#### EIA-191

- Updated [EIA-191](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia191.html>) data through September 2026. See issue [\#5805](<https://github.com/catalyst-cooperative/pudl/issues/5805> "GitHub Issue: catalyst-cooperative/pudl #5805") and PRs [!5809](<https://github.com/catalyst-cooperative/pudl/pull/5809> "GitHub Pull Request: catalyst-cooperative/pudl #5809"), [!5829](<https://github.com/catalyst-cooperative/pudl/pull/5829> "GitHub Pull Request: catalyst-cooperative/pudl #5829").

#### EIA-860M

- Added Puerto Rico generators to the [`core_eia860m__changelog_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860m-changelog-generators>) table. Previously the Puerto Rico tabs of EIA-860M were only included in the EIA-860 tables. See issue [\#5370](<https://github.com/catalyst-cooperative/pudl/issues/5370> "GitHub Issue: catalyst-cooperative/pudl #5370") and PR [!5769](<https://github.com/catalyst-cooperative/pudl/pull/5769> "GitHub Pull Request: catalyst-cooperative/pudl #5769"). The EIA-860 data source page now notes that the August through November 2018 EIA-860M spreadsheets lack a Puerto Rico retired generators tab.
- Added [EIA-860m](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) data through October 2026. See issue [\#5803](<https://github.com/catalyst-cooperative/pudl/issues/5803> "GitHub Issue: catalyst-cooperative/pudl #5803") and PR [!5808](<https://github.com/catalyst-cooperative/pudl/pull/5808> "GitHub Pull Request: catalyst-cooperative/pudl #5808").

#### EIA-861

- [`core_eia861__yearly_distribution_systems`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-distribution-systems>) now covers 2013-2015 as well as 2016 onward. The raw files were always in the archives, but our metadata marked them as missing, so about 5,900 rows were never extracted. See [\#5289](<https://github.com/catalyst-cooperative/pudl/issues/5289> "GitHub Issue: catalyst-cooperative/pudl #5289") and [!5724](<https://github.com/catalyst-cooperative/pudl/pull/5724> "GitHub Pull Request: catalyst-cooperative/pudl #5724").

#### EIA-930

- Updated [EIA-930](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia930.html>) data through December 2026. See PR [!5829](<https://github.com/catalyst-cooperative/pudl/pull/5829> "GitHub Pull Request: catalyst-cooperative/pudl #5829").

#### EIA API Bulk Electricity Data

- Updated [EIA Bulk API](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eiaapi.html>) data through September 2026. See PR [!5829](<https://github.com/catalyst-cooperative/pudl/pull/5829> "GitHub Pull Request: catalyst-cooperative/pudl #5829").

#### EPA CEMS

- Updated [EPA CEMS](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) data through October 2026. See PR [!5829](<https://github.com/catalyst-cooperative/pudl/pull/5829> "GitHub Pull Request: catalyst-cooperative/pudl #5829").

#### EPA MATS

- Updated [EPA MATS](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epamats.html>) data through October 2026. See PR [!5829](<https://github.com/catalyst-cooperative/pudl/pull/5829> "GitHub Pull Request: catalyst-cooperative/pudl #5829").

#### FERC EQR

- Refreshed the [raw FERC EQR archives](<https://doi.org/10.5281/zenodo.24795564>) and processed outputs. Only 2022 and later quarters had data changes, but all of the published zipfiles appear to have been regenerated, including new timestamps, so every file in the archive was updated. Data still runs through 2026Q3, but that last quarter grew by about 265 MB (several percent). Issues with the FERC EQR server led us to make some robustness improvements to the archiving workflow. See [this PR](<https://github.com/catalyst-cooperative/pudl-archiver/pull/1496>) in the PUDL archiver repo. Zenodo DOI update here in [!5818](<https://github.com/catalyst-cooperative/pudl/pull/5818> "GitHub Pull Request: catalyst-cooperative/pudl #5818").

#### PHMSA

- Updated [PHMSA](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/phmsagas.html>) data through January 2025. See PR [!5829](<https://github.com/catalyst-cooperative/pudl/pull/5829> "GitHub Pull Request: catalyst-cooperative/pudl #5829")

### Documentation

- Added data source page for [EPA MATS](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epamats.html>). See PR [!5567](<https://github.com/catalyst-cooperative/pudl/pull/5567> "GitHub Pull Request: catalyst-cooperative/pudl #5567").
- Fixed spacing issue in `is_technology_mature`. See PR [!5794](<https://github.com/catalyst-cooperative/pudl/pull/5794> "GitHub Pull Request: catalyst-cooperative/pudl #5794").
- Made the PUDL Data Dictionary more prominent in the data documentation. See issue [\#5708](<https://github.com/catalyst-cooperative/pudl/issues/5708> "GitHub Issue: catalyst-cooperative/pudl #5708") and PR [!5798](<https://github.com/catalyst-cooperative/pudl/pull/5798> "GitHub Pull Request: catalyst-cooperative/pudl #5798").
- Fixed formatting issue in table metadata front matter. See issue [\#5517](<https://github.com/catalyst-cooperative/pudl/issues/5517> "GitHub Issue: catalyst-cooperative/pudl #5517") and PR [!5796](<https://github.com/catalyst-cooperative/pudl/pull/5796> "GitHub Pull Request: catalyst-cooperative/pudl #5796").
- Cleaned up citations, made them easier to navigate, and updated old preprints to their peer-reviewed versions. See PRs [!5781](<https://github.com/catalyst-cooperative/pudl/pull/5781> "GitHub Pull Request: catalyst-cooperative/pudl #5781"), [!5804](<https://github.com/catalyst-cooperative/pudl/pull/5804> "GitHub Pull Request: catalyst-cooperative/pudl #5804").

### New Data Tests & Validations

- Added `dbt` data validation tests for the FERC EQR tables based on the rules in the EQR Data Dictionary (v3.5, which the data follows; v4.0 is a draft). The `foreign_key` `dbt` generic test can now tolerate a fraction of failing rows (`max_failing_fraction`, strict by default), restrict the rows checked, and returns a sample of failures with the failure rate instead of every failing row. With `group_by` it first counts the distinct combinations of the key columns, which is fast on billions of rows, evaluates the failure rate within each group (with per-group tolerances in `max_failing_fraction_by_group`), and reports each failing combination with its row count and reproducible example rows. We use that to check that each FERC EQR product is priced in units of a plausible dimension (energy, power, ...). The allowed relationships are in the `ferceqr_unit_classes` and `ferceqr_product_unit_classes` `dbt` seeds. Added the `expect_mostly_unique_key` generic test, which checks that a key is unique up to a tolerated fraction of duplicate rows (`max_duplicate_fraction`), to set baselines for FERC EQR tables with no enforced primary key. `expect_column_fraction_outside_range` now accepts a one-sided range. FERC company IDs now have a `[CD]\d{6}` pattern constraint, and `rate_units` is required in `core_ferceqr__transactions`. The lists of valid FERC EQR products and units now live in [`pudl.metadata.enums`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/enums.html#pudl.metadata.enums>). See issue [\#5770](<https://github.com/catalyst-cooperative/pudl/issues/5770> "GitHub Issue: catalyst-cooperative/pudl #5770") and PRs [!5772](<https://github.com/catalyst-cooperative/pudl/pull/5772> "GitHub Pull Request: catalyst-cooperative/pudl #5772"), [!5807](<https://github.com/catalyst-cooperative/pudl/pull/5807> "GitHub Pull Request: catalyst-cooperative/pudl #5807").
- Added accounting validation tests for `core_rus12__yearly_balance_sheet_assets` and `out_rus12__yearly_balance_sheet_assets` to check that balance sheet components sum to their reported totals. See issue [\#5728](<https://github.com/catalyst-cooperative/pudl/issues/5728> "GitHub Issue: catalyst-cooperative/pudl #5728") and PR [!5749](<https://github.com/catalyst-cooperative/pudl/pull/5749> "GitHub Pull Request: catalyst-cooperative/pudl #5749").
- Validated that the margins and equities, long-term debt, noncurrent obligations, current and accrued liabilities, and total liabilities and other credits in [`core_rus7__yearly_balance_sheet_liabilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus7-yearly-balance-sheet-liabilities>) and [`out_rus7__yearly_balance_sheet_liabilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus7-yearly-balance-sheet-liabilities>) equal the sum of their subcomponents. Unapplied payments are subtracted from total long-term debt. See issue [\#5760](<https://github.com/catalyst-cooperative/pudl/issues/5760> "GitHub Issue: catalyst-cooperative/pudl #5760") and PR [!5762](<https://github.com/catalyst-cooperative/pudl/pull/5762> "GitHub Pull Request: catalyst-cooperative/pudl #5762").
- Validated that Total Utility Plant in Service and Total Utility Plant in [`core_rus7__yearly_utility_plant_changes`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus7-yearly-utility-plant-changes>) and [`out_rus7__yearly_utility_plant_changes`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus7-yearly-utility-plant-changes>) equal the sum of their Part E subcomponents for additions, retirements, adjustments and transfers, and ending balance. See issue [\#5828](<https://github.com/catalyst-cooperative/pudl/issues/5828> "GitHub Issue: catalyst-cooperative/pudl #5828").
- Unit tests check that the mapping files of each CSV and Excel dataset agree with each other, and list the mapping that is still unfinished. An integration test checks that the working and mapped partitions are all in the raw archives. See issue [\#5289](<https://github.com/catalyst-cooperative/pudl/issues/5289> "GitHub Issue: catalyst-cooperative/pudl #5289") and PR [!5724](<https://github.com/catalyst-cooperative/pudl/pull/5724> "GitHub Pull Request: catalyst-cooperative/pudl #5724").

### Bug Fixes & Data Cleaning

- The previous plant-level column `reporting_frequency_code` was determined to be reported at the level of the primary-key of each original EIA-923 tab, with some plants reporting sub-plant data at more than one reporting frequency. We have made this column a multi-entity column with a suffix delineating the entity (ex: `reporting_frequency_code_plant` or `reporting_frequency_code_generator`). See issue [\#1933](<https://github.com/catalyst-cooperative/pudl/issues/1933> "GitHub Issue: catalyst-cooperative/pudl #1933") and PR [!5799](<https://github.com/catalyst-cooperative/pudl/pull/5799> "GitHub Pull Request: catalyst-cooperative/pudl #5799").
- Fixed entries in EIA-860 tables where the wrong county name was specified. See issue [\#5786](<https://github.com/catalyst-cooperative/pudl/issues/5786> "GitHub Issue: catalyst-cooperative/pudl #5786") and PR [!5787](<https://github.com/catalyst-cooperative/pudl/pull/5787> "GitHub Pull Request: catalyst-cooperative/pudl #5787").
- Fixed `allocate_gen_fuel.py` misidentifying annual reporters in the [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>) and [`core_eia923__monthly_generation`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation>) tables, using the entity-level reporting-frequency code where available and a data-driven heuristic otherwise, and fixed a related bug that under-distributed an annual total across fewer than 12 months. Thanks to [@grgmiller](<https://github.com/grgmiller> "GitHub User: grgmiller") for identifying and fixing this. See issue [\#5420](<https://github.com/catalyst-cooperative/pudl/issues/5420> "GitHub Issue: catalyst-cooperative/pudl #5420") and PR [!5820](<https://github.com/catalyst-cooperative/pudl/pull/5820> "GitHub Pull Request: catalyst-cooperative/pudl #5820").
- Narrowly updated `allocate_gen_fuel.py` so that generators must now report *non-zero* generator-specific generation to be rescued from removal once its annual status says "retired" or "proposed". See [\#5810](<https://github.com/catalyst-cooperative/pudl/issues/5810> "GitHub Issue: catalyst-cooperative/pudl #5810") and [!5831](<https://github.com/catalyst-cooperative/pudl/pull/5831> "GitHub Pull Request: catalyst-cooperative/pudl #5831"). Thanks to [@grgmiller](<https://github.com/grgmiller> "GitHub User: grgmiller") for this contribution!

### Performance Improvements

- Fixed `persist_table_as_parquet` writing a row group for every tiny batch DuckDB emitted, which bloated FERC EQR files (e.g. 437 MB to 8 MB for `core_ferceqr__quarterly_identity`) and made them memory-hungry to read. See PR [!5772](<https://github.com/catalyst-cooperative/pudl/pull/5772> "GitHub Pull Request: catalyst-cooperative/pudl #5772").

### Developer Experience

- The files that map the layout of raw spreadsheets and CSVs to our column names are now change logs: a year only needs a row if its layout differs from the year before. Only working partitions are filled in, `file_map.csv` lists every year that is mapped, and `-1` marks data that doesn't exist. Extractors now take their metadata as a constructor argument. See issue [\#5289](<https://github.com/catalyst-cooperative/pudl/issues/5289> "GitHub Issue: catalyst-cooperative/pudl #5289") and PR [!5724](<https://github.com/catalyst-cooperative/pudl/pull/5724> "GitHub Pull Request: catalyst-cooperative/pudl #5724").
- Pyrefly type checking and a minimum of 80% type coverage are now required, enforced by new `pyrefly-check` and `pyrefly-coverage` pre-commit hooks and a `ci-pyrefly` GitHub Actions job (pre-commit.ci can't run them). The CI logs also summarize the baselined errors and remaining typing gaps. See PR [!5783](<https://github.com/catalyst-cooperative/pudl/pull/5783> "GitHub Pull Request: catalyst-cooperative/pudl #5783").
- Updated our community development workflow to permit it to be called from other repositories without having to maintain manual copies. See PR [!5793](<https://github.com/catalyst-cooperative/pudl/pull/5793> "GitHub Pull Request: catalyst-cooperative/pudl #5793").
- Fixed bug in metadata tests causing erroneous failures on irrelevant files. See PR [!5802](<https://github.com/catalyst-cooperative/pudl/pull/5802> "GitHub Pull Request: catalyst-cooperative/pudl #5802").

## v2026.11.0 (2026-11-10)

This is a regular quarterly PUDL release, with updates to EIA-860m, EIA-923, EIA-930, EPA CEMS, EPA MATS, and the EIA Bulk API data, plus a ton of other incidental updates.

This release upgrades PUDL dependencies to Pandas 3, DuckDB 2, Polars 2, and Splink 5. The upgrade to Pandas 3 came with some bonus bugfixes.

We've also got better data validation tests for FERC EQR and RUS, and a pile of bug fixes in RUS, EIA-861, EIA-176, and the EIA-860m changelog.

See below for details.

### Enhancements

- Standardized how distributed `datapackage.json` descriptors are produced. FERC EQR now has its own package, `FERCEQR_PACKAGE`, and a dedicated `ferceqr_datapackage` asset built with the same factory as `pudl_datapackage`. Descriptors list only the sources their tables use and describe partitioned tables with per-partition `bytes` and `hash` entries. Each quarterly FERC EQR archive is now verified against the md5 checksum in its Zenodo metadata, and downloading archives from remote storage requires setting `PUDL_FERCEQR_ALLOW_DOWNLOADS`. See [\#5279](<https://github.com/catalyst-cooperative/pudl/issues/5279> "GitHub Issue: catalyst-cooperative/pudl #5279") and [!5693](<https://github.com/catalyst-cooperative/pudl/pull/5693> "GitHub Pull Request: catalyst-cooperative/pudl #5693").

### Expanded Data Coverage

#### EIA-191

- Updated [EIA-191](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia191.html>) data through August 2026. See issue [\#5742](<https://github.com/catalyst-cooperative/pudl/issues/5742> "GitHub Issue: catalyst-cooperative/pudl #5742") and PR [!5743](<https://github.com/catalyst-cooperative/pudl/pull/5743> "GitHub Pull Request: catalyst-cooperative/pudl #5743").

#### EIA-860M

- Added [EIA-860m](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) data through September 2026. See PR [!5732](<https://github.com/catalyst-cooperative/pudl/pull/5732> "GitHub Pull Request: catalyst-cooperative/pudl #5732").

#### EIA-923

- Added [EIA-923](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia923.html>) data through August 2026. See PR [!5732](<https://github.com/catalyst-cooperative/pudl/pull/5732> "GitHub Pull Request: catalyst-cooperative/pudl #5732").

#### EIA-930

- Updated [EIA-930](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia930.html>) data through the beginning of November 2026. See issue [\#5742](<https://github.com/catalyst-cooperative/pudl/issues/5742> "GitHub Issue: catalyst-cooperative/pudl #5742") and PR [!5743](<https://github.com/catalyst-cooperative/pudl/pull/5743> "GitHub Pull Request: catalyst-cooperative/pudl #5743").

#### EIA API Bulk Electricity Data

- Updated the [EIA API](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eiaapi.html>) bulk electricity data through August 2026. See issue [\#5742](<https://github.com/catalyst-cooperative/pudl/issues/5742> "GitHub Issue: catalyst-cooperative/pudl #5742") and PR [!5743](<https://github.com/catalyst-cooperative/pudl/pull/5743> "GitHub Pull Request: catalyst-cooperative/pudl #5743").

#### EPA CEMS

- Updated the [EPA CEMS](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) with data through 2026 Q3 (September, 2026). See issue [\#5742](<https://github.com/catalyst-cooperative/pudl/issues/5742> "GitHub Issue: catalyst-cooperative/pudl #5742") and PR [!5748](<https://github.com/catalyst-cooperative/pudl/pull/5748> "GitHub Pull Request: catalyst-cooperative/pudl #5748").

#### EPA MATS

- Updated the raw EPA MATS archive with data through 2026 Q3 (September, 2026). This data is not yet deeply integrated into PUDL. See issue [\#5742](<https://github.com/catalyst-cooperative/pudl/issues/5742> "GitHub Issue: catalyst-cooperative/pudl #5742") and PR [!5748](<https://github.com/catalyst-cooperative/pudl/pull/5748> "GitHub Pull Request: catalyst-cooperative/pudl #5748").

#### FERC CID

- Updated the FERC company identifiers to the October 2026 release. See issue [\#5742](<https://github.com/catalyst-cooperative/pudl/issues/5742> "GitHub Issue: catalyst-cooperative/pudl #5742") and PR [!5743](<https://github.com/catalyst-cooperative/pudl/pull/5743> "GitHub Pull Request: catalyst-cooperative/pudl #5743").

#### FERC EQR

- Added full 2026Q3 data for [FERC EQR](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferceqr.html>). See issue [\#5745](<https://github.com/catalyst-cooperative/pudl/issues/5745> "GitHub Issue: catalyst-cooperative/pudl #5745") and PR [!5746](<https://github.com/catalyst-cooperative/pudl/pull/5746> "GitHub Pull Request: catalyst-cooperative/pudl #5746").

#### FERC Forms 2 and 6

- Re-archived the raw [FERC Form 2](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc2.html>) and [FERC Form 6](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc6.html>) XBRL data. Coverage still ends with 2025. This data is converted to SQLite, but not deeply integrated into PUDL. See issue [\#5742](<https://github.com/catalyst-cooperative/pudl/issues/5742> "GitHub Issue: catalyst-cooperative/pudl #5742") and PR [!5743](<https://github.com/catalyst-cooperative/pudl/pull/5743> "GitHub Pull Request: catalyst-cooperative/pudl #5743").

#### PHMSA

- Updated the raw [PHMSA](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/phmsagas.html>) archive with revised records. Coverage still ends with 2025. See issue [\#5742](<https://github.com/catalyst-cooperative/pudl/issues/5742> "GitHub Issue: catalyst-cooperative/pudl #5742") and PR [!5743](<https://github.com/catalyst-cooperative/pudl/pull/5743> "GitHub Pull Request: catalyst-cooperative/pudl #5743").

### New Data Tests & Validations

- Updated `dbt` data validation now to support FERC EQR data. This requires `dbt` configuration changes to handle partitioned parquet outputs. See issue [!4864](<https://github.com/catalyst-cooperative/pudl/pull/4864> "GitHub Pull Request: catalyst-cooperative/pudl #4864") and PR [!5676](<https://github.com/catalyst-cooperative/pudl/pull/5676> "GitHub Pull Request: catalyst-cooperative/pudl #5676"). This PR also applies basic validation tests to FERC EQR tables, including row count tests.
- Updated `dbt` data validation to support FERC EQR, whose partitioned parquet outputs required several configuration changes. The `external_location` of each table is now generated automatically, row count tests accept string partition keys such as `year_quarter`, and `dbt_helper` can generate row counts for partitioned tables. Validation tests can also run against remote parquet datasets without downloading the files, and the FERC EQR deployment asset now runs the EQR validations before publishing. All FERC EQR tables get basic validation tests, including row counts. See [\#4864](<https://github.com/catalyst-cooperative/pudl/issues/4864> "GitHub Issue: catalyst-cooperative/pudl #4864") and [!5676](<https://github.com/catalyst-cooperative/pudl/pull/5676> "GitHub Pull Request: catalyst-cooperative/pudl #5676").
- Validate that the net utility plant, total other property and investments, and total assets in [`core_rus7__yearly_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus7-yearly-balance-sheet-assets>) and [`out_rus7__yearly_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus7-yearly-balance-sheet-assets>) equal the sum of their subcomponents. The existing `total_utility_plant` and `total_current_and_accrued` tests no longer allow any failures. See [\#5566](<https://github.com/catalyst-cooperative/pudl/issues/5566> "GitHub Issue: catalyst-cooperative/pudl #5566") and [!5729](<https://github.com/catalyst-cooperative/pudl/pull/5729> "GitHub Pull Request: catalyst-cooperative/pudl #5729").

### Bug Fixes & Data Cleaning

- Added a missing US minor outlying islands territory entry to the [`core_pudl__codes_subdivisions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-pudl-codes-subdivisions>) table. See [\#5696](<https://github.com/catalyst-cooperative/pudl/issues/5696> "GitHub Issue: catalyst-cooperative/pudl #5696") and [!5716](<https://github.com/catalyst-cooperative/pudl/pull/5716> "GitHub Pull Request: catalyst-cooperative/pudl #5716").
- Restored non-utility property (RUS Form 7 Part C, line 6) to [`core_rus7__yearly_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus7-yearly-balance-sheet-assets>) and [`out_rus7__yearly_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus7-yearly-balance-sheet-assets>). A typo in the column map (`non_utility_property_asset`) meant the transform never picked it up. See [\#5566](<https://github.com/catalyst-cooperative/pudl/issues/5566> "GitHub Issue: catalyst-cooperative/pudl #5566") and [!5729](<https://github.com/catalyst-cooperative/pudl/pull/5729> "GitHub Pull Request: catalyst-cooperative/pudl #5729").
- Restored non-utility property (RUS Form 12 Section B, line 6) to [`core_rus12__yearly_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-balance-sheet-assets>) and [`out_rus12__yearly_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-balance-sheet-assets>). As in RUS 7, a typo in the column map (`non_utility_property_asset`) meant the transform never picked it up, and the RUS 12 `asset_type` values are corrected to match. See [!5737](<https://github.com/catalyst-cooperative/pudl/pull/5737> "GitHub Pull Request: catalyst-cooperative/pudl #5737"), a follow-up to [!5729](<https://github.com/catalyst-cooperative/pudl/pull/5729> "GitHub Pull Request: catalyst-cooperative/pudl #5729").
- Added `plant_function` values to a few factoids in [`out_ferc1__yearly_rate_base`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-rate-base>). See [!5690](<https://github.com/catalyst-cooperative/pudl/pull/5690> "GitHub Pull Request: catalyst-cooperative/pudl #5690").
- Made transforms in FERC 1, FERC 714, SEC 10-K, PHMSA, RUS and the EIA API extractor behave identically under pandas 2 and 3 by replacing in-place, chained and dtype-changing assignments. Along the way: the PHMSA operators cleanup no longer nulls non-string values like numeric zip codes. SEC 10-K ownership percentages no longer misread leader dots (`"...99"` was 0.0099, now 0.99), and `fraction_owned` is now always within 0-1, with out-of-range values (about 9% of non-null values, e.g. adjacent percentages run together) set to null and a field constraint enforcing the range. `drop_invalid_rows()` has a new `dropna` argument (default True) instead of requiring null values in `invalid_values`; outputs are unchanged. See [\#5616](<https://github.com/catalyst-cooperative/pudl/issues/5616> "GitHub Issue: catalyst-cooperative/pudl #5616"), [\#5623](<https://github.com/catalyst-cooperative/pudl/issues/5623> "GitHub Issue: catalyst-cooperative/pudl #5623") and [!5720](<https://github.com/catalyst-cooperative/pudl/pull/5720> "GitHub Pull Request: catalyst-cooperative/pudl #5720").
- `X` in the EIA-861 dynamic pricing time-of-use, critical peak, real time and variable peak columns is now treated as `True` (a checked box) instead of being turned into a null, which changes four 2018 rows of `core_eia861__yearly_dynamic_pricing`. All EIA-861 Y/N flag columns now share one case-insensitive conversion to booleans, so a lowercase `y` or `n` is no longer turned into a null in a few `core_eia861__yearly_reliability` rows, and unexpected codes other than Y, N and X raise an error. See [\#5617](<https://github.com/catalyst-cooperative/pudl/issues/5617> "GitHub Issue: catalyst-cooperative/pudl #5617"), [\#5601](<https://github.com/catalyst-cooperative/pudl/issues/5601> "GitHub Issue: catalyst-cooperative/pudl #5601") and [!5718](<https://github.com/catalyst-cooperative/pudl/pull/5718> "GitHub Pull Request: catalyst-cooperative/pudl #5718").
- Fixed the 2007-2011 EIA-861 advanced metering infrastructure column map, which was loading the utility ownership codes (e.g. `C` for cooperative) into `short_form` and leaving `entity_type` null. Those years of `core_eia861__yearly_advanced_metering_infrastructure` now have `entity_type` populated and `short_form` null. See [\#5617](<https://github.com/catalyst-cooperative/pudl/issues/5617> "GitHub Issue: catalyst-cooperative/pudl #5617") [!5718](<https://github.com/catalyst-cooperative/pudl/pull/5718> "GitHub Pull Request: catalyst-cooperative/pudl #5718").
- When EIA-861 rows for the withheld utility 88888 are combined, boolean columns are no longer summed, nulls are now compatible with non-null values, and the row kept when values conflict no longer depends on input row order, which may change a few rows in several EIA-861 tables. See [\#5612](<https://github.com/catalyst-cooperative/pudl/issues/5612> "GitHub Issue: catalyst-cooperative/pudl #5612") and [!5718](<https://github.com/catalyst-cooperative/pudl/pull/5718> "GitHub Pull Request: catalyst-cooperative/pudl #5718").
- Made the EIA-923 transforms behave the same under pandas 3: date and month columns are now assigned directly instead of through chained `.loc` assignment, and the numeric columns summed when de-duplicating EIA-923 generation fuel rows are explicitly cast to `float64`. See [\#5619](<https://github.com/catalyst-cooperative/pudl/issues/5619> "GitHub Issue: catalyst-cooperative/pudl #5619"), [\#5620](<https://github.com/catalyst-cooperative/pudl/issues/5620> "GitHub Issue: catalyst-cooperative/pudl #5620") and [!5719](<https://github.com/catalyst-cooperative/pudl/pull/5719> "GitHub Pull Request: catalyst-cooperative/pudl #5719").
- Made null handling in `stack_generators()`, the EIA-176 "other" gas disposition categorization and the EIA-860 ownership spot-fix behave identically under pandas 2 and 3. Pandas 3 changed how nulls are treated by `stack()`, `astype(str)` and string comparisons, which would otherwise have left spurious null energy sources, null primary keys, or unremoved bogus ownership records. See [\#5621](<https://github.com/catalyst-cooperative/pudl/issues/5621> "GitHub Issue: catalyst-cooperative/pudl #5621"), [\#5622](<https://github.com/catalyst-cooperative/pudl/issues/5622> "GitHub Issue: catalyst-cooperative/pudl #5622"), [\#5624](<https://github.com/catalyst-cooperative/pudl/issues/5624> "GitHub Issue: catalyst-cooperative/pudl #5624") and [!5721](<https://github.com/catalyst-cooperative/pudl/pull/5721> "GitHub Pull Request: catalyst-cooperative/pudl #5721").
- Stop `make_changelog()` from dropping records whose values reverted to an earlier state (e.g. `OP` -\> `OA` -\> `OP`), leaving the intermediate value looking like a permanent change. This adds 3-7% more rows to [`core_eia860m__changelog_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860m-changelog-generators>) and the entity resolution forensics tables. It also removes empty `valid_until_date` intervals, and ensures every series ends on the same date -- one month past the entity's final report date. See [\#5730](<https://github.com/catalyst-cooperative/pudl/issues/5730> "GitHub Issue: catalyst-cooperative/pudl #5730") and [!5731](<https://github.com/catalyst-cooperative/pudl/pull/5731> "GitHub Pull Request: catalyst-cooperative/pudl #5731").
- Fixed downstream effects of the FERC EQR datapackage refactor. PUDL `sources` again list sources without tables (e.g. `ferc2`), stale resource source IDs (`rus`, `ferc`, `censusdp1`) were corrected, `censuspep` and `eia860m` were added where used, and `eiawater` and `mshamines` moved to `pudl-archiver`. Production FERC EQR builds now also redeploy the Eel Hole data viewer, as PUDL builds do. See [!5746](<https://github.com/catalyst-cooperative/pudl/pull/5746> "GitHub Pull Request: catalyst-cooperative/pudl #5746").

### Developer Experience

- The FERC DBF field types we can't convert to SQL column types are now listed apart from the ones we can, instead of being mixed in as placeholder strings. A field of an unsupported type fails immediately with an error naming the type, field and table. See [!5734](<https://github.com/catalyst-cooperative/pudl/pull/5734> "GitHub Pull Request: catalyst-cooperative/pudl #5734").
- Plant part record IDs for records with a null `utility_id_eia` now end in `null` instead of `<NA>` (or `<na>`), consistent with the rest of the ID. This changes `record_id_eia` and `plant_part_id_eia` in `out_eia__yearly_plant_parts` and the related plant-part association tables for a few hundred records. See [\#5598](<https://github.com/catalyst-cooperative/pudl/issues/5598> "GitHub Issue: catalyst-cooperative/pudl #5598") and [!5721](<https://github.com/catalyst-cooperative/pudl/pull/5721> "GitHub Pull Request: catalyst-cooperative/pudl #5721").
- Replaced the standalone `pixi run unmapped-ids` pytest task with analogous Dagster assets ([`pudl.dagster.assets.core.unmapped_ids`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/assets/core/unmapped_ids.html#pudl.dagster.assets.core.unmapped_ids>)) that identify FERC1 and EIA plant/utility IDs missing from the manual PUDL ID mapping spreadsheet. CSVs are saved with other build outputs on `builds.catalyst.coop` and fail the ETL if they are non-empty. See issue [\#4338](<https://github.com/catalyst-cooperative/pudl/issues/4338> "GitHub Issue: catalyst-cooperative/pudl #4338") and PR [!5539](<https://github.com/catalyst-cooperative/pudl/pull/5539> "GitHub Pull Request: catalyst-cooperative/pudl #5539").
- Added a `DATAPACKAGES` registry of every datapackage PUDL distributes, with `all_resources()` and `find_resource()` helpers, so asset checks, the docs, the data dictionary, dbt tooling and a DuckDB views database per package cover FERC EQR as well as the main PUDL tables. Every `<name>_datapackage` asset now has blocking checks that validate its descriptor and compare the declared fields with the columns in its Parquet files, and Pandera schemas are strict. This exposed a redundant `filing_quarter` column in [`core_ferceqr__quarterly_identity`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-quarterly-identity>) which was removed. The datapackage and `deploy_ferceqr` assets also record richer Dagster metadata. See [\#5279](<https://github.com/catalyst-cooperative/pudl/issues/5279> "GitHub Issue: catalyst-cooperative/pudl #5279") and [!5735](<https://github.com/catalyst-cooperative/pudl/pull/5735> "GitHub Pull Request: catalyst-cooperative/pudl #5735").

### Major Dependency Updates

A bunch of Python tabular data libraries we depend on have had major releases in the last month (or finally made it into PUDL in the last month anyway), with big performance improvements and new features, but also breaking changes.

#### Pandas 3

- Upgraded to `pandas` 3 (`pandas>=3.1,<4`) and `pandas-stubs` 3.1, adapting PUDL to the new string dtype, stricter `setitem` dtype rules, mandatory Copy-on-Write, and `groupby(...).apply` no longer including grouping columns. We also fixed transforms that failed when only some years were processed (as in the fast ETL), removed pandas 2-only code and warning suppressions, and consolidated fragmented wide data frames that had caused thousands of warnings and slow transforms. See PRs [!5130](<https://github.com/catalyst-cooperative/pudl/pull/5130> "GitHub Pull Request: catalyst-cooperative/pudl #5130"), [!5718](<https://github.com/catalyst-cooperative/pudl/pull/5718> "GitHub Pull Request: catalyst-cooperative/pudl #5718"), [!5719](<https://github.com/catalyst-cooperative/pudl/pull/5719> "GitHub Pull Request: catalyst-cooperative/pudl #5719"), [!5720](<https://github.com/catalyst-cooperative/pudl/pull/5720> "GitHub Pull Request: catalyst-cooperative/pudl #5720"), [!5721](<https://github.com/catalyst-cooperative/pudl/pull/5721> "GitHub Pull Request: catalyst-cooperative/pudl #5721") and Epic [\#3737](<https://github.com/catalyst-cooperative/pudl/issues/3737> "GitHub Issue: catalyst-cooperative/pudl #3737").
- We aimed to keep the outputs the same, so any difference comes from a deliberate decision rather than from the upgrade. Where pandas 2 was correct or the right value was unclear we preserved its behavior, e.g. missing EIA-860M `generator_id` and `boiler_id` values stay the string `"nan"` ([\#5645](<https://github.com/catalyst-cooperative/pudl/issues/5645> "GitHub Issue: catalyst-cooperative/pudl #5645")), out-of-range dates stay `NaT` ([\#5644](<https://github.com/catalyst-cooperative/pudl/issues/5644> "GitHub Issue: catalyst-cooperative/pudl #5644")), and Unicode whitespace is still collapsed in strings ([\#5646](<https://github.com/catalyst-cooperative/pudl/issues/5646> "GitHub Issue: catalyst-cooperative/pudl #5646")).
- Where pandas 3 changed a value and the right one was clear, we fixed the data. This affects a small number of values: EIA-861 rows for the withheld utility 88888 (and the Texas state demand derived from them), the order of FERC 1 small plants rows and the plant and fuel types that depend on it, one malformed EIA-860M date, the dtype of `supplier_code_rus` in the RUS 7 energy purchased table, etc. See PR [!5130](<https://github.com/catalyst-cooperative/pudl/pull/5130> "GitHub Pull Request: catalyst-cooperative/pudl #5130") and the commit messages for details.
- For more on what changed in pandas 3, see the pandas [3.0 announcement](<https://pandas.pydata.org/community/blog/pandas-3.0.html>), the [3.0.0](<https://pandas.pydata.org/docs/whatsnew/v3.0.0.html>) and [3.1.0](<https://pandas.pydata.org/docs/whatsnew/v3.1.0.html>) release notes, and the [migration guides](<https://pandas.pydata.org/docs/user_guide/migration.html>).

#### DuckDB 2

- Upgraded to DuckDB 2.0. Its Python client fetches results differently and the SQL parser is new, requiring small query changes. See PR [!5726](<https://github.com/catalyst-cooperative/pudl/pull/5726> "GitHub Pull Request: catalyst-cooperative/pudl #5726"), the [announcement](<https://duckdb.org/2026/10/21/announcing-duckdb-200>) and [migration guide](<https://duckdb.org/docs/2.0/operations_manual/migration.html>).

#### Polars 2

- Upgraded to Polars 2 (in v2026.10.0). Lazy queries now stream by default without guaranteeing row order, and one `replace()` became `strict_replace()`. See PR [!5689](<https://github.com/catalyst-cooperative/pudl/pull/5689> "GitHub Pull Request: catalyst-cooperative/pudl #5689"), the [announcement](<https://pola.rs/posts/release-polars-2/>) and [upgrade guide](<https://docs.pola.rs/releases/upgrade/2/>).

#### Splink 5

- Upgraded to Splink 5 (in v2026.10.0) and ported the FERC 1 to EIA plant-parts record linkage to its new API. The linkage shifts slightly, as if the random seed had changed. See PR [!5698](<https://github.com/catalyst-cooperative/pudl/pull/5698> "GitHub Pull Request: catalyst-cooperative/pudl #5698") and the [Splink 5.0.0 release notes](<https://github.com/moj-analytical-services/splink/releases/tag/v5.0.0>).

## v2026.10.0 (2026-10-14)

This is a regular monthly PUDL data release, primarily motivated by updating the EIA-860M monthly data through August 2026. It also brings in final release 2025 data for the EIA-860, EIA-861, and EIA-923, plus straggler FERC Form 1 filings from 2025.

We made several important improvements for reproducibility in this release. These changes make all outputs fully deterministic, which will make it possible to detect specific changes between builds. We've also added the new table [`core_epamats__hourly_emissions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epamats-hourly-emissions>) brings hourly mercury and hydrogen chloride emissions into PUDL. Thanks to [@bsousa22](<https://github.com/bsousa22> "GitHub User: bsousa22") for this contribution! Finally, we fixed a longstanding bug in the net generation and fuel allocation that silently dropped legitimate data for generators transitioning between `proposed`/`existing`/`retired` status across a multi-year ETL run.

### Enhancements

- Added `county_id_fips` and `state_id_fips` to the [`core_eia__entity_plants`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia-entity-plants>), [`out_eia__monthly_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-monthly-generators>) and [`out_eia__yearly_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-generators>) tables. See PR [!5688](<https://github.com/catalyst-cooperative/pudl/pull/5688> "GitHub Pull Request: catalyst-cooperative/pudl #5688").
- [`out_eia__yearly_generators_by_ownership`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-generators-by-ownership>) now identifies each generator's operator as well as its owners, via new `operator_utility_id_eia`, `operator_utility_id_pudl` and `operator_utility_name_eia` columns, with foreign key checks on the IDs. See issue [\#5550](<https://github.com/catalyst-cooperative/pudl/issues/5550> "GitHub Issue: catalyst-cooperative/pudl #5550") and PR [!5585](<https://github.com/catalyst-cooperative/pudl/pull/5585> "GitHub Pull Request: catalyst-cooperative/pudl #5585").

### New Data

#### EPA MATS

- Created the [`core_epamats__hourly_emissions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epamats-hourly-emissions>) table, bringing hourly mercury and hydrogen chloride emissions data from the EPA into PUDL. See issue [\#5357](<https://github.com/catalyst-cooperative/pudl/issues/5357> "GitHub Issue: catalyst-cooperative/pudl #5357") and PR [!5572](<https://github.com/catalyst-cooperative/pudl/pull/5572> "GitHub Pull Request: catalyst-cooperative/pudl #5572"). Thanks to contributor [@bsousa22](<https://github.com/bsousa22> "GitHub User: bsousa22") for bringing in this data!

### Expanded Data Coverage

#### EIA-860

- Added final release data from 2025 for [EIA-860](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>). See issue [\#5589](<https://github.com/catalyst-cooperative/pudl/issues/5589> "GitHub Issue: catalyst-cooperative/pudl #5589") and PR [!5591](<https://github.com/catalyst-cooperative/pudl/pull/5591> "GitHub Pull Request: catalyst-cooperative/pudl #5591").

#### EIA-860M

- Added [EIA-860m](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) data through August 2026. See issue [\#5677](<https://github.com/catalyst-cooperative/pudl/issues/5677> "GitHub Issue: catalyst-cooperative/pudl #5677") and PR [!5680](<https://github.com/catalyst-cooperative/pudl/pull/5680> "GitHub Pull Request: catalyst-cooperative/pudl #5680").

#### EIA-861

- Added [EIA-861](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia861.html>) final release 2025 data. See issue [\#5701](<https://github.com/catalyst-cooperative/pudl/issues/5701> "GitHub Issue: catalyst-cooperative/pudl #5701") and PR [!5702](<https://github.com/catalyst-cooperative/pudl/pull/5702> "GitHub Pull Request: catalyst-cooperative/pudl #5702").

#### EIA-923

- Added final release data from 2025 for [EIA-923](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia923.html>), and monthly release from June 2026. See issue [\#5594](<https://github.com/catalyst-cooperative/pudl/issues/5594> "GitHub Issue: catalyst-cooperative/pudl #5594") and PR [!5599](<https://github.com/catalyst-cooperative/pudl/pull/5599> "GitHub Pull Request: catalyst-cooperative/pudl #5599").

#### FERC Form 1

- Integrated any updates or straggler filings from 2025 for [FERC Form 1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc1.html>). See PR [!5668](<https://github.com/catalyst-cooperative/pudl/pull/5668> "GitHub Pull Request: catalyst-cooperative/pudl #5668").

### Documentation

- Fixed dbt macro argument documentation in `dbt/macros/schema.yml` and `dbt/tests/data_tests/generic_tests/schema.yml` to match dbt 1.12's stricter validation of macro `arguments:` blocks against their jinja signatures, clearing a long list of spurious `dbt parse` warnings. Also standardized on the long-form `string` type name (rather than `str`) throughout, since both are accepted by dbt but were used inconsistently. See PR [!5593](<https://github.com/catalyst-cooperative/pudl/pull/5593> "GitHub Pull Request: catalyst-cooperative/pudl #5593").

### New Data Tests & Validations

- Added unit tests for the ID assignment process that builds [`core_epa__assn_eia_epacamd_subplant_ids`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epa-assn-eia-epacamd-subplant-ids>). Fixed several bugs that those tests exposed, including one that could split a physically connected group of generators into separate subplants. Simplified the underlying ID assignment logic to be entirely graph-based. See issue [!5675](<https://github.com/catalyst-cooperative/pudl/pull/5675> "GitHub Pull Request: catalyst-cooperative/pudl #5675") and PR [!5543](<https://github.com/catalyst-cooperative/pudl/pull/5543> "GitHub Pull Request: catalyst-cooperative/pudl #5543"). Part of an effort to harmonize the [Open Grid Emissions](<https://github.com/singularity-energy/open-grid-emissions>) initiative and PUDL. See epic [\#5439](<https://github.com/catalyst-cooperative/pudl/issues/5439> "GitHub Issue: catalyst-cooperative/pudl #5439") which is tracking that effort.
- Added minimum and maximum constraints for plant and Census latitudes and longitudes, to catch impossible locations. EIA-860M coordinates are not cleaned up (about 0.04% of its records are obviously wrong), so [`core_eia860m__changelog_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860m-changelog-generators>) is exempt, and new dbt tests cap the number of known bad records in it instead. See PR [!5697](<https://github.com/catalyst-cooperative/pudl/pull/5697> "GitHub Pull Request: catalyst-cooperative/pudl #5697").
- Added dbt tests that check whether plant coordinates fall in the state and county they report, using the DuckDB spatial extension and Census boundaries. Applied to [`core_eia__entity_plants`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia-entity-plants>), they currently flag 32 plants more than 5 km outside their reported state (including offshore wind farms) and 204 outside their reported county. These are not fixed yet. See PR [!5700](<https://github.com/catalyst-cooperative/pudl/pull/5700> "GitHub Pull Request: catalyst-cooperative/pudl #5700").

### Bug Fixes & Data Cleaning

- Made the [EIA-930](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia930.html>) and [FERC-714](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc714.html>) hourly demand imputation deterministic. The underlying tensor-completion algorithm previously relied on a unseeded random subsampling mechanism which meant `demand_imputed_pudl_mwh` values could shift slightly from one build to the next. For our hourly annual (8760) imputation blocks, the subsampling wasn't any faster than using all the data points, so we removed it. Added a guard against the algorithm stopping prematurely on a transient dip in its convergence metric. This was never observed happening, but seemed uncomfortably close to the set tolerance. Also stopped replacing values that were not flagged for imputation with the values estimated by the tensor completion. They should match the original reported value exactly now, rather than carrying tiny model reconstruction error. Tightened the corresponding dbt tolerance tests accordingly. See [\#5649](<https://github.com/catalyst-cooperative/pudl/issues/5649> "GitHub Issue: catalyst-cooperative/pudl #5649") and [!5656](<https://github.com/catalyst-cooperative/pudl/pull/5656> "GitHub Pull Request: catalyst-cooperative/pudl #5656").
- Fixed `allocate_gen_fuel.py` silently dropping legitimate generation and fuel data for generators transitioning between `proposed`/`existing` or `existing`/`retired` status across a multi-year ETL run. Unified the slightly different logics of these transitions into a single, shared, symmetric process. This simplification exposed a bug in which one generator's status transition could silently prevent data from another group of generators at the same plant from being allocated. Added extensive unit tests and new dbt data quality tests validating that \>=99.7% of all reported generation and fuel survives allocation. Thanks to [@grgmiller](<https://github.com/grgmiller> "GitHub User: grgmiller") for surfacing the issue and initiating the fix. See [\#5440](<https://github.com/catalyst-cooperative/pudl/issues/5440> "GitHub Issue: catalyst-cooperative/pudl #5440") and PRs [!5419](<https://github.com/catalyst-cooperative/pudl/pull/5419> "GitHub Pull Request: catalyst-cooperative/pudl #5419"), [!5511](<https://github.com/catalyst-cooperative/pudl/pull/5511> "GitHub Pull Request: catalyst-cooperative/pudl #5511").
- Fixed a bug where a skipped nightly/release build (i.e. one that found good build outputs for its commit and kicked off the `deploy-pudl.yml` workflow) uploaded its own small logfile to the build outputs bucket. This created newer object path with the same commit confusing `deploy-pudl` causing deployment to fail. See [\#5579](<https://github.com/catalyst-cooperative/pudl/issues/5579> "GitHub Issue: catalyst-cooperative/pudl #5579") and [!5580](<https://github.com/catalyst-cooperative/pudl/pull/5580> "GitHub Pull Request: catalyst-cooperative/pudl #5580").
- Fixed a broken metadata override in `CashFlowsTableTransformer` that left the `starting_balance`/`ending_balance` rows for `cash_and_cash_equivalents` in [`core_ferc1__yearly_cash_flows_sched120`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-cash-flows-sched120>) without `row_type_xbrl`, `is_within_table_calc`, `balance`, or `ferc_account` metadata. See [\#5587](<https://github.com/catalyst-cooperative/pudl/issues/5587> "GitHub Issue: catalyst-cooperative/pudl #5587") and [!5588](<https://github.com/catalyst-cooperative/pudl/pull/5588> "GitHub Pull Request: catalyst-cooperative/pudl #5588").
- Made `plant_id_ferc1` deterministic. The IDs assigned to FERC 1 steam plants used to be reshuffled by tiny changes in the input data, even when the plants themselves were unchanged. They now depend only on which records belong to each plant, so unrelated plants keep their IDs and differences between runs reflect real changes. IDs now start at 1 instead of 0, and are still not stable across data updates. We also corrected several hand-assigned `plant_id_pudl` values that split one plant across multiple IDs, which cut the number of `plant_id_ferc1` values spanning more than one `plant_id_pudl` from 6 to 2. See issue [\#5609](<https://github.com/catalyst-cooperative/pudl/issues/5609> "GitHub Issue: catalyst-cooperative/pudl #5609") and PR [!5642](<https://github.com/catalyst-cooperative/pudl/pull/5642> "GitHub Pull Request: catalyst-cooperative/pudl #5642").
- Updated the record-linkage which assigns `plant_id_ferc1` to make it insensitive to floating point noise. See issue [\#5609](<https://github.com/catalyst-cooperative/pudl/issues/5609> "GitHub Issue: catalyst-cooperative/pudl #5609") and PR [!5687](<https://github.com/catalyst-cooperative/pudl/pull/5687> "GitHub Pull Request: catalyst-cooperative/pudl #5687").
- Fixed tags for new 2025 XBRL factoids and rescued the `ferc_account` field in [`out_ferc1__yearly_rate_base`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-rate-base>). See [\#5520](<https://github.com/catalyst-cooperative/pudl/issues/5520> "GitHub Issue: catalyst-cooperative/pudl #5520") and [!5597](<https://github.com/catalyst-cooperative/pudl/pull/5597> "GitHub Pull Request: catalyst-cooperative/pudl #5597").
- Fixed `valid_until_date` in the `_core_eia__forensics_entity_resolution_*` and `_core_rus*__forensics_entity_resolution_borrowers` tables. Each record's end date was being drawn from an unrelated column of the same entity, and ties were sorted arbitrarily, so values were often wrong and changed between builds. It's now the next change in the same column, and the output is deterministic. See [\#5608](<https://github.com/catalyst-cooperative/pudl/issues/5608> "GitHub Issue: catalyst-cooperative/pudl #5608") and [!5641](<https://github.com/catalyst-cooperative/pudl/pull/5641> "GitHub Pull Request: catalyst-cooperative/pudl #5641").
- Made the FERC 1 to EIA plant-parts record linkage reproducible. The splink model sampled record pairs without a seed and broke ties between equally probable matches arbitrarily, so about 1% of the matches in [`out_pudl__yearly_assn_eia_ferc1_plant_parts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-pudl-yearly-assn-eia-ferc1-plant-parts>) changed on every run even with identical inputs. The sampling is now seeded and ties are broken by EIA record ID. See [\#5610](<https://github.com/catalyst-cooperative/pudl/issues/5610> "GitHub Issue: catalyst-cooperative/pudl #5610") and [!5643](<https://github.com/catalyst-cooperative/pudl/pull/5643> "GitHub Pull Request: catalyst-cooperative/pudl #5643").
- Made shared helpers in `pudl.helpers` behave identically under pandas 2 and 3. `standardize_percentages_ratio()` now accepts numeric strings (as some Excel-sourced columns arrive) and always returns `float64`; genuinely non-numeric values still raise. `scale_by_ownership()` now always returns `float64` for the scaled columns, where the dtype previously depended on the data (`Int64` if every value happened to be integral). String-cleaning, boolean and phone-number helpers were also hardened against pandas 3 dtype behavior changes. See [\#5613](<https://github.com/catalyst-cooperative/pudl/issues/5613> "GitHub Issue: catalyst-cooperative/pudl #5613"), [\#5614](<https://github.com/catalyst-cooperative/pudl/issues/5614> "GitHub Issue: catalyst-cooperative/pudl #5614"), [\#5615](<https://github.com/catalyst-cooperative/pudl/issues/5615> "GitHub Issue: catalyst-cooperative/pudl #5615") and [!5662](<https://github.com/catalyst-cooperative/pudl/pull/5662> "GitHub Pull Request: catalyst-cooperative/pudl #5662").
- Fixed the integer NERC region code `25470` reported by utility 55959 in 2013 and 2014 in the EIA-861 tables, which was becoming `UNK` instead of `MRO`. See PR [!5685](<https://github.com/catalyst-cooperative/pudl/pull/5685> "GitHub Pull Request: catalyst-cooperative/pudl #5685").
- Fixed a bug introduced in PR [!5506](<https://github.com/catalyst-cooperative/pudl/pull/5506> "GitHub Pull Request: catalyst-cooperative/pudl #5506") which improperly aggregated generators with multiple owners after an ineffective drop duplicates, resulting in double counting in a small number of [`out_eia__yearly_plant_parts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-plant-parts>) records. See issue [\#5651](<https://github.com/catalyst-cooperative/pudl/issues/5651> "GitHub Issue: catalyst-cooperative/pudl #5651") and PR [!5703](<https://github.com/catalyst-cooperative/pudl/pull/5703> "GitHub Pull Request: catalyst-cooperative/pudl #5703").
- Fixed a bug that gave plants with no reported state the state FIPS code `74` (U.S. Minor Outlying Islands). Those plants in [`core_eia__entity_plants`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia-entity-plants>), and the generators built from them, now have a null `state_id_fips`. See PR [!5697](<https://github.com/catalyst-cooperative/pudl/pull/5697> "GitHub Pull Request: catalyst-cooperative/pudl #5697").

### Performance Improvements

- Sped up the [FERC EQR](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferceqr.html>) batch deployment to cloud object storage from \~3 hours to \~5 minutes. Uploads to and server-side copies within S3 now go through `boto3` in the new [`pudl.deploy.s3_transfer`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/deploy/s3_transfer.html#pudl.deploy.s3_transfer>) module, while GCS and all other targets stay on `fsspec`/`UPath` and run in a thread pool. Deployment now stages each build under a per-build `._staging_{BUILD_ID}` prefix, verifies the staged files by name and size, snapshots the previous outputs into `._ferceqr_previous` for manual rollback, and then merges the staged files into the live prefix. Existing files that a build doesn't replace are left in place in anticipation of doing incremental per-file updates. The build VM was also bumped to `c4d-standard-32` after an out-of-memory crash. See issue [\#5317](<https://github.com/catalyst-cooperative/pudl/issues/5317> "GitHub Issue: catalyst-cooperative/pudl #5317") and PR [!5561](<https://github.com/catalyst-cooperative/pudl/pull/5561> "GitHub Pull Request: catalyst-cooperative/pudl #5561").
- Sped up the [FERC EQR](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferceqr.html>) batch ETL from \~45 minutes to \~25 minutes: a standalone Dagster gRPC code server, newest-quarter-first partitioning, and a bounded `ferceqr_extract` concurrency pool. Also fixed an intermittent out-of-memory kill that silently dropped a quarter from the build, by capping DuckDB's resource use per connection and streaming quarterly archive downloads instead of reading them into memory. See issue [\#5318](<https://github.com/catalyst-cooperative/pudl/issues/5318> "GitHub Issue: catalyst-cooperative/pudl #5318") and PR [!5595](<https://github.com/catalyst-cooperative/pudl/pull/5595> "GitHub Pull Request: catalyst-cooperative/pudl #5595").
- Switched all of PUDL's Parquet outputs from snappy to zstd compression, which makes the files substantially smaller. The codec and compression levels are now set in one place ([`pudl.PARQUET_COMPRESSION`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/index.html#pudl.PARQUET_COMPRESSION>) and related constants) and used by every Parquet writer. See [\#5603](<https://github.com/catalyst-cooperative/pudl/issues/5603> "GitHub Issue: catalyst-cooperative/pudl #5603") and [!5604](<https://github.com/catalyst-cooperative/pudl/pull/5604> "GitHub Pull Request: catalyst-cooperative/pudl #5604").

### Developer Experience

- Replaced all remaining uses of `importlib.resources` with direct `pathlib.Path` access to files under `src/pudl/package_data`, since PUDL is only ever run from a git checkout and no longer needs to support being installed as a distributable package. Also removed the now-unneeded dummy `__init__.py` files that made `package_data` subdirectories importable, which incidentally stops Sphinx from generating documentation pages for these non-code directories. See PR [!5592](<https://github.com/catalyst-cooperative/pudl/pull/5592> "GitHub Pull Request: catalyst-cooperative/pudl #5592").
- Upgraded to Pyrefly 1.3.0 and adopted its new concise baseline format. Fixed a handful of genuine typing gaps that the upgrade surfaced. Mostly this involved type narrowing in places where an object that might be `None` was subject to a regex match, dict lookup, or other operation that would fail on `None`. See PR [!5583](<https://github.com/catalyst-cooperative/pudl/pull/5583> "GitHub Pull Request: catalyst-cooperative/pudl #5583").
- Switched to using quieter, more compact `pytest` output instead of logging 1000s of tests to the terminal. Fast ETL in pipeline tests will still log. Made `pixi.lock` drift checking in pre-commit hooks more robust. Fixed open SQLite database warnings coming from FERC SQLite IO Manager. See PR [!5573](<https://github.com/catalyst-cooperative/pudl/pull/5573> "GitHub Pull Request: catalyst-cooperative/pudl #5573").

## v2026.9.0 (2026-09-11)

This is a regular monthly PUDL data release, primarily motivated by updating the EIA-860M monthly data through August 2026. The biggest change this month is that we've started publishing a [DuckDB](<https://duckdb.org>) version of the PUDL database! We will be deprecating the old `pudl.sqlite` database in **January, 2027**.

We also closed a gap where Pandera's Polars backend was silently skipping some of the schema validation checks declared in our metadata (thankfully they were being enforced independently elsewhere!). We've added several new tables (EIA-176 company characteristics, EIA-923 fuel stocks and energy storage, PHMSA distribution mains by install decade), and extended the new CEMS-derived operational characteristics analysis back to 2000. See below for all the details, and the linked PRs and issues for the full story.

### Output Formats & Distribution

- **Added a fully processed \`\`pudl.duckdb\`\` database.** After the ETL completes we now assemble all of the non-hourly PUDL tables into a single [DuckDB](<https://duckdb.org>) database named `pudl.duckdb` alongside `pudl.sqlite`, both built directly from the Parquet outputs. It preserves the full set of column checks and primary key constraints. Foreign key constraints are currently omitted due to a handful of column type conflicts outlined in issue [\#5552](<https://github.com/catalyst-cooperative/pudl/issues/5552> "GitHub Issue: catalyst-cooperative/pudl #5552") being addressed in PR [!5554](<https://github.com/catalyst-cooperative/pudl/pull/5554> "GitHub Pull Request: catalyst-cooperative/pudl #5554"). Both databases are published to S3, GCS, and Zenodo along with our other outputs. See [Data Access](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html>). See PR [!5538](<https://github.com/catalyst-cooperative/pudl/pull/5538> "GitHub Pull Request: catalyst-cooperative/pudl #5538").
- **The fully processed \`\`pudl.sqlite\`\` database is deprecated.** PUDL's ETL no longer writes SQLite directly; `pudl.sqlite` is now built from the Parquet outputs after the ETL purely for backwards compatibility. **We will stop producing SQLite versions of the fully processed PUDL data in 2027.** Please migrate to the Parquet outputs or the new `pudl.duckdb` database. This deprecation does not affect the minimally processed raw FERC data, which will continue to be distributed as SQLite for the time being, but will likely transition at some point in the near future as well. See PR [!5538](<https://github.com/catalyst-cooperative/pudl/pull/5538> "GitHub Pull Request: catalyst-cooperative/pudl #5538").

### New Data

#### EIA-176

- Added [`core_eia176__yearly_company_characteristics`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia176-yearly-company-characteristics>) with company operation type, ownership type, and company characteristic fields from EIA Form 176 Part 3 (Lines A-D). Includes `alternative_fleet_size`, `customer_choice_residential_eligible`, `customer_choice_residential_participating`, `has_sales_or_acquisitions`, and `natural_gas_pump_price_dollars_per_mcf` (2014-2016 only). National-level adjustment records (operating\_state FX, MX, BL, OO) are excluded. The raw `is_other_ownership` and `is_other_ownership_2` fields (which never co-occur) are merged into a single `is_other_ownership` boolean. See [\#4697](<https://github.com/catalyst-cooperative/pudl/issues/4697> "GitHub Issue: catalyst-cooperative/pudl #4697") and [!5412](<https://github.com/catalyst-cooperative/pudl/pull/5412> "GitHub Pull Request: catalyst-cooperative/pudl #5412"). Thank's to [@MeadBarrel](<https://github.com/MeadBarrel> "GitHub User: MeadBarrel") for all the work on getting natural gas data integrated into PUDL, and the ongoing support from [@switchbox-data](<https://github.com/switchbox-data> "GitHub User: switchbox-data").

#### EIA-923

- Added the [`_core_eia923__yearly_fuel_stocks`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-eia923-yearly-fuel-stocks>) table, which reports end-of-month coal, petroleum liquids, and petroleum coke stocks held at electric power sector generating facilities, aggregated by census division or state. The wide monthly source columns are reshaped into tall monthly records and the reported thousand-unit quantities are converted to base units. See issue [\#5081](<https://github.com/catalyst-cooperative/pudl/issues/5081> "GitHub Issue: catalyst-cooperative/pudl #5081") and PR [!5431](<https://github.com/catalyst-cooperative/pudl/pull/5431> "GitHub Pull Request: catalyst-cooperative/pudl #5431"). Thanks to [@lazizbekravshanov](<https://github.com/lazizbekravshanov> "GitHub User: lazizbekravshanov") for this contribution!
- Added [`out_eia923__energy_storage`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia923-energy-storage>) for reported EIA-923 energy storage operations, with [`out_eia923__monthly_energy_storage`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia923-monthly-energy-storage>) and [`out_eia923__yearly_energy_storage`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia923-yearly-energy-storage>) providing monthly and yearly aggregations. All three include plant and utility metadata. See issue [\#4311](<https://github.com/catalyst-cooperative/pudl/issues/4311> "GitHub Issue: catalyst-cooperative/pudl #4311") and PR [!5489](<https://github.com/catalyst-cooperative/pudl/pull/5489> "GitHub Pull Request: catalyst-cooperative/pudl #5489"). Shout out to [@giovannicozzolongo](<https://github.com/giovannicozzolongo> "GitHub User: giovannicozzolongo") for this.
- Extracted the unprocessed `raw_eia923__source_and_disposition` table for further future cleaning, see PR [!5546](<https://github.com/catalyst-cooperative/pudl/pull/5546> "GitHub Pull Request: catalyst-cooperative/pudl #5546"). Thanks to contributor [@giovannicozzolongo](<https://github.com/giovannicozzolongo> "GitHub User: giovannicozzolongo")!

#### EPA CEMS

- Added a new analysis output, [`out_epacems__yearly_operational_characteristics`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-epacems-yearly-operational-characteristics>), which estimates generator operational characteristics such as minimum stable operating level, minimum up/down times, ramp rates, and heat rates at maximum and minimum load, inferred from hourly [EPA CEMS](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) gross load and fuel heat content data over a rolling three-year window. This dagsterizes and vectorizes an analysis originally developed by [Sylvan Energy](<https://sylvan.energy/>), making it available for all reporting states rather than just California. The output is experimental and marked accordingly, since we are soliciting feedback from the community on the underlying methodology. See issue [\#5106](<https://github.com/catalyst-cooperative/pudl/issues/5106> "GitHub Issue: catalyst-cooperative/pudl #5106") and PR [!5190](<https://github.com/catalyst-cooperative/pudl/pull/5190> "GitHub Pull Request: catalyst-cooperative/pudl #5190").
- [`out_epacems__yearly_operational_characteristics`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-epacems-yearly-operational-characteristics>) now reports these estimates for every calendar year with a full three-year trailing window of usable EPA CEMS data, rather than only the most recent year, going back to 2000 (EPA CEMS's first three reporting years, 1995-1997, are excluded due to known poor unit coverage). Also recalibrated the associated dbt data validations against physically grounded bounds (e.g. the 3.412 MMBtu/MWh thermodynamic floor on heat rates, and the exact trailing window length as an upper bound on minimum up/down times) rather than thresholds fit to a single year of data. See PR [!5474](<https://github.com/catalyst-cooperative/pudl/pull/5474> "GitHub Pull Request: catalyst-cooperative/pudl #5474").

#### PHMSA

- Added the `core_phmsagas__yearly_distribution_by_install_decade` table, which reports [PHMSA](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/phmsagas.html>) gas distribution mains miles and services by installation decade. See issue [\#5266](<https://github.com/catalyst-cooperative/pudl/issues/5266> "GitHub Issue: catalyst-cooperative/pudl #5266") and PR [!5443](<https://github.com/catalyst-cooperative/pudl/pull/5443> "GitHub Pull Request: catalyst-cooperative/pudl #5443").

### Expanded Data Coverage

#### EIA-191

- Updated [EIA-191](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia191.html>) data to include additional records through June 2026. See PR [!5572](<https://github.com/catalyst-cooperative/pudl/pull/5572> "GitHub Pull Request: catalyst-cooperative/pudl #5572").

#### EIA-860M

- Added [EIA-860M](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) data through July 2026. See issue [\#5549](<https://github.com/catalyst-cooperative/pudl/issues/5549> "GitHub Issue: catalyst-cooperative/pudl #5549") and PR [!5547](<https://github.com/catalyst-cooperative/pudl/pull/5547> "GitHub Pull Request: catalyst-cooperative/pudl #5547").

#### EIA-861

- Added early release data from 2025 for [EIA-861](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia861.html>). See issue [\#5492](<https://github.com/catalyst-cooperative/pudl/issues/5492> "GitHub Issue: catalyst-cooperative/pudl #5492") and PR [!5493](<https://github.com/catalyst-cooperative/pudl/pull/5493> "GitHub Pull Request: catalyst-cooperative/pudl #5493").

#### EIA-930

- Updated [EIA-930](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia930.html>) data to include data published up through the beginning of September 2026. See PR [!5572](<https://github.com/catalyst-cooperative/pudl/pull/5572> "GitHub Pull Request: catalyst-cooperative/pudl #5572").

#### EIA API Bulk Electricity Data

- Updated the EIA Bulk Electricity data to include data published up through the beginning of June 2026. See PR [!5572](<https://github.com/catalyst-cooperative/pudl/pull/5572> "GitHub Pull Request: catalyst-cooperative/pudl #5572").

#### EPA CEMS

- Updated the [EPA CEMS](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) data with additional records through June 2026. See PR [!5572](<https://github.com/catalyst-cooperative/pudl/pull/5572> "GitHub Pull Request: catalyst-cooperative/pudl #5572").

#### EPA MATS

- Updated the raw EPA MATS archive with additional records through 2026 Q2 (June 2026). This data is not yet deeply integrated into PUDL. See PR [!5572](<https://github.com/catalyst-cooperative/pudl/pull/5572> "GitHub Pull Request: catalyst-cooperative/pudl #5572").

#### NREL ATB

- Updated the NREL ATB extractor and transformer to accommodate changes to the 2024 data and format. See issue [\#5467](<https://github.com/catalyst-cooperative/pudl/issues/5467> "GitHub Issue: catalyst-cooperative/pudl #5467") and PR [!5513](<https://github.com/catalyst-cooperative/pudl/pull/5513> "GitHub Pull Request: catalyst-cooperative/pudl #5513").
- Added NREL ATB 2025 data. See PR [!5569](<https://github.com/catalyst-cooperative/pudl/pull/5569> "GitHub Pull Request: catalyst-cooperative/pudl #5569").

#### PHMSA

- Added 2025 distribution and transmission data for [PHMSA](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/phmsagas.html>). See issue [\#5504](<https://github.com/catalyst-cooperative/pudl/issues/5504> "GitHub Issue: catalyst-cooperative/pudl #5504") and [!5548](<https://github.com/catalyst-cooperative/pudl/pull/5548> "GitHub Pull Request: catalyst-cooperative/pudl #5548").

#### FERC EQR

- Added full 2026Q2 data for [FERC EQR](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferceqr.html>). See PR [!5442](<https://github.com/catalyst-cooperative/pudl/pull/5442> "GitHub Pull Request: catalyst-cooperative/pudl #5442").

#### FERC Form 2

- Updated the raw FERC Form 2 archive to include additional 2025 data. This data is converted to SQLite, but not deeply integrated into PUDL. See PR [!5572](<https://github.com/catalyst-cooperative/pudl/pull/5572> "GitHub Pull Request: catalyst-cooperative/pudl #5572").

#### Vibrant Pattern Futures Resource Adequacy Renewable Energy (RARE) Power Dataset

- Added 2024 data for [RARE](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/vcerare.html>). See issue [\#5544](<https://github.com/catalyst-cooperative/pudl/issues/5544> "GitHub Issue: catalyst-cooperative/pudl #5544") and PR [!5570](<https://github.com/catalyst-cooperative/pudl/pull/5570> "GitHub Pull Request: catalyst-cooperative/pudl #5570").

### New Data Tests & Validations

- The `subcomponents_sum_to_total` dbt test can now identify subcomponents and totals by a combination of categorical columns (e.g. `(cost_group, cost_type)` tuples) rather than values from a single column, enabling validation of calculations that cross more than one categorical column. Used this to complete the totals validations for [`core_rus12__yearly_plant_costs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-plant-costs>) and [`out_rus12__yearly_plant_costs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus12-yearly-plant-costs>), adding maintenance, operations & maintenance, fixed cost, and total power cost checks, and fixing several existing checks that referenced non-existent cost categories. The test also gained an opt-in `minimum_total_coverage` argument that catches totals which silently match no records at all (e.g. a misspelled `total_label` or a category renamed in a future data update), enabled for all of the plant costs checks. See issues [\#5378](<https://github.com/catalyst-cooperative/pudl/issues/5378> "GitHub Issue: catalyst-cooperative/pudl #5378"), [\#5154](<https://github.com/catalyst-cooperative/pudl/issues/5154> "GitHub Issue: catalyst-cooperative/pudl #5154") and PR [!5510](<https://github.com/catalyst-cooperative/pudl/pull/5510> "GitHub Pull Request: catalyst-cooperative/pudl #5510").
- Calibrated per-year error thresholds for the heat-rate outlier checks on [`out_epacems__yearly_operational_characteristics`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-epacems-yearly-operational-characteristics>), since the multi-year extension in PR [!5474](<https://github.com/catalyst-cooperative/pudl/pull/5474> "GitHub Pull Request: catalyst-cooperative/pudl #5474") introduced report years whose data quality, and thus expected outlier rate, varies considerably over the 2000-2025 span. See PR [!5571](<https://github.com/catalyst-cooperative/pudl/pull/5571> "GitHub Pull Request: catalyst-cooperative/pudl #5571").

### Bug Fixes & Data Cleaning

- Fixed a bug in [`out_eia__yearly_generators_by_ownership`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-generators-by-ownership>) where every ownership record for a jointly owned generator reported the plant operator's `utility_id_pudl` and `utility_name_eia` instead of the owner's. When ownership slices are generated, the owner's PUDL utility ID and EIA utility name are now swapped in alongside the owner's `utility_id_eia`. See issue [\#5430](<https://github.com/catalyst-cooperative/pudl/issues/5430> "GitHub Issue: catalyst-cooperative/pudl #5430") and PR [!5506](<https://github.com/catalyst-cooperative/pudl/pull/5506> "GitHub Pull Request: catalyst-cooperative/pudl #5506").
- Fixed `set_gcs_temporary_hold` only protecting the top level of a versioned release path from deletion. It shelled out to `gcloud storage objects update gs://bucket/prefix/*`, and that glob only matches one path segment, so anything nested in a subdirectory was silently left unheld. Updated the function to use the `google-cloud-storage` API to recursively hold every object under the prefix and verify after the fact that none were missed. Manually re-applied the hold to 4,000+ previously published versioned release objects that had been missed by the original bug. See PR [!5477](<https://github.com/catalyst-cooperative/pudl/pull/5477> "GitHub Pull Request: catalyst-cooperative/pudl #5477").
- Fixed EIA-176 extraction bug where `raw_eia176__operation_types_and_sector_items` was always empty due to a mismatched page key. See [\#4697](<https://github.com/catalyst-cooperative/pudl/issues/4697> "GitHub Issue: catalyst-cooperative/pudl #4697") and [!5412](<https://github.com/catalyst-cooperative/pudl/pull/5412> "GitHub Pull Request: catalyst-cooperative/pudl #5412").
- Recovered dbt data validation tests that were being silently dropped from several tables as their source `schema.human.yml` files still used the deprecated `tests:` key instead of `data_tests:`, meaning `dbt_helper` silently discarded the tests they contained instead of merging them into the generated `schema.yml`. See PR [!5458](<https://github.com/catalyst-cooperative/pudl/pull/5458> "GitHub Pull Request: catalyst-cooperative/pudl #5458").
- Fixed several sources of non-deterministic row counts, where identical code and data produced different results on different machines (e.g. local macOS vs. nightly Linux builds) because several functions resolved ties among candidate values using incidental pandas/numpy sort or dedup behavior instead of an explicit, deterministic rule. Affected tables now use the standard, exact `check_row_counts_per_partition` dbt test in place of the looser row-count range checks previously used to work around the instability. See [\#4574](<https://github.com/catalyst-cooperative/pudl/issues/4574> "GitHub Issue: catalyst-cooperative/pudl #4574"), [\#4254](<https://github.com/catalyst-cooperative/pudl/issues/4254> "GitHub Issue: catalyst-cooperative/pudl #4254"), and [!5503](<https://github.com/catalyst-cooperative/pudl/pull/5503> "GitHub Pull Request: catalyst-cooperative/pudl #5503").
- Fixed `add_null_overrides()` in the FERC1-EIA record linkage nulling out the condensed `report_date`, `report_year`, `plant_id_pudl`, and `utility_id_pudl` columns for every known-unmatched FERC1 record, instead of only the EIA match columns. With the fix, 788 records in `out_pudl__yearly_assn_eia_ferc1_plant_parts` which used to have a NULL `report_date` now appear with correct date information. See issue [\#4130](<https://github.com/catalyst-cooperative/pudl/issues/4130> "GitHub Issue: catalyst-cooperative/pudl #4130") and PR [!5503](<https://github.com/catalyst-cooperative/pudl/pull/5503> "GitHub Pull Request: catalyst-cooperative/pudl #5503")
- Improved the robustness of [FERC EQR](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferceqr.html>) raw data extraction. Filings that are missing one or more of the expected CSV files, or whose company identity information is missing or unparsable, now have as much of their data extracted as possible instead of being dropped entirely. Parquet outputs for FERC EQR's constrained categorical columns also now preserve their full set of allowed values, matching the behavior of other PUDL categorical columns. See PR [!5442](<https://github.com/catalyst-cooperative/pudl/pull/5442> "GitHub Pull Request: catalyst-cooperative/pudl #5442").
- Disabled primary key uniqueness enforcement on [`core_ferceqr__quarterly_index_pub`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-quarterly-index-pub>), which was found to contain duplicate primary key values in FERC EQR filings from 2023 onward. See PR [!5442](<https://github.com/catalyst-cooperative/pudl/pull/5442> "GitHub Pull Request: catalyst-cooperative/pudl #5442").
- Fixed a race condition that intermittently failed the docs build due to the HTML and Markdown builds attempting to clean up the same dynamically generated output files at the end of their build. Fixed by setting `llms_txt_build_parallel = False`. See issue [\#5502](<https://github.com/catalyst-cooperative/pudl/issues/5502> "GitHub Issue: catalyst-cooperative/pudl #5502") and PR [!5516](<https://github.com/catalyst-cooperative/pudl/pull/5516> "GitHub Pull Request: catalyst-cooperative/pudl #5516").
- Changed `subplant_id` in [`core_epa__assn_eia_epacamd_subplant_ids`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epa-assn-eia-epacamd-subplant-ids>) to be 1-indexed instead of 0-indexed within each `plant_id_eia`, so the first subplant at a plant is now `1` rather than `0`. See issue [\#5499](<https://github.com/catalyst-cooperative/pudl/issues/5499> "GitHub Issue: catalyst-cooperative/pudl #5499") and PR [!5541](<https://github.com/catalyst-cooperative/pudl/pull/5541> "GitHub Pull Request: catalyst-cooperative/pudl #5541").
- Retired the interim output `_core_phmsagas__yearly_distribution_by_install_decade`, which was replaced by the cleaned and validated [`core_phmsagas__yearly_distribution_by_install_decade`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-phmsagas-yearly-distribution-by-install-decade>). See [\#5504](<https://github.com/catalyst-cooperative/pudl/issues/5504> "GitHub Issue: catalyst-cooperative/pudl #5504") and [!5548](<https://github.com/catalyst-cooperative/pudl/pull/5548> "GitHub Pull Request: catalyst-cooperative/pudl #5548").
- Fixed the DuckDB examples in [Data Access](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html>) and the per-table access snippets in the data dictionary. Because our S3 bucket name contains dots, DuckDB's default virtual-host addressing hit a TLS certificate mismatch; the examples now create an anonymous path-style S3 secret (`CREATE SECRET (TYPE s3, PROVIDER config, REGION 'us-west-2', URL_STYLE 'path')`) before querying. See PR [!5538](<https://github.com/catalyst-cooperative/pudl/pull/5538> "GitHub Pull Request: catalyst-cooperative/pudl #5538").
- Added a data validation test that checks `pudl.sqlite`, `pudl.duckdb`, and the Parquet outputs are mutually consistent: every table defined in `PUDL_PACKAGE` is present in both databases, neither database has extra tables, and every table has the same columns and the same row count in SQLite, DuckDB, and its source Parquet file. See PR [!5538](<https://github.com/catalyst-cooperative/pudl/pull/5538> "GitHub Pull Request: catalyst-cooperative/pudl #5538").
- Closed a long-standing gap in which Pandera's Polars backend only checked column presence and dtype for `pl.LazyFrame` assets, silently skipping every range, enum, nullability, regex, and uniqueness check declared in our metadata for the vast majority of PUDL tables. Content validation is now explicitly enabled for these assets, checked one column at a time to keep memory bounded even on PUDL's largest tables. Thankfully these schema checks were also being enforced through independent mechanisms, so no data quality issues resulted from this gap. See PR [!5432](<https://github.com/catalyst-cooperative/pudl/pull/5432> "GitHub Pull Request: catalyst-cooperative/pudl #5432").
- Corrected the `last_annual_meeting_date` field in [`core_rus7__yearly_meeting_and_board`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus7-yearly-meeting-and-board>) and [`core_rus12__yearly_meeting_and_board`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-meeting-and-board>) from a `datetime` to a `date` type. See PR [!5518](<https://github.com/catalyst-cooperative/pudl/pull/5518> "GitHub Pull Request: catalyst-cooperative/pudl #5518").

### Performance Improvements

- Fixed a performance regression resulting from the update to Numpy 2.5, which ended up using complex arithmetic in calculating eigenvalues due to floating point noise in the imaginary components of the matrix math we were doing in our timeseries imputations. See PR [!5503](<https://github.com/catalyst-cooperative/pudl/pull/5503> "GitHub Pull Request: catalyst-cooperative/pudl #5503").
- Sped up VCE RARE, EIA-930, and FERC EQR raw data extraction. VCE RARE's very wide CSVs no longer make DuckDB sniff column types on every read, cutting extraction time from about 5 to 1.5 minutes. EIA-930 and FERC EQR extraction switched back to DuckDB's native multi-threaded Parquet writer for untyped/ENUM-free tables, undoing a performance regression introduced in [!5570](<https://github.com/catalyst-cooperative/pudl/pull/5570> "GitHub Pull Request: catalyst-cooperative/pudl #5570") when we switched to the single-threaded Arrow writer to preserve Categorical types. This change cuts extraction time by \~25% on the largest tables. See PR [!5575](<https://github.com/catalyst-cooperative/pudl/pull/5575> "GitHub Pull Request: catalyst-cooperative/pudl #5575").

### Developer Experience

- Added `ferceqr_pipeline_diagnostics`, a metadata-only Dagster asset that compiles the extraction stats and schema-check results already recorded for every [FERC EQR](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferceqr.html>) quarter into one wide table, so anomalies like missing tables, rejected records, or primary-key violations are visible across the whole backfill without opening each quarter's materialization individually. See PR [!5457](<https://github.com/catalyst-cooperative/pudl/pull/5457> "GitHub Pull Request: catalyst-cooperative/pudl #5457").
- Reworked how the Google Batch jobs launched by the `build-pudl`, `deploy-pudl`, and `build-deploy-ferceqr` GitHub workflows are configured. The Batch config generator moved from `devtools/` into the package as the `batch_config` script ([`pudl.scripts.batch_config`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/scripts/batch_config.html#pudl.scripts.batch_config>)); the workflows now select an explicit VM machine type and boot disk rather than passing raw resource counts, and every VM and its logs are tagged with the pipeline that launched them so a shared Cloud Monitoring dashboard can filter resource-usage metrics by pipeline. VM sizes and the ETL's process and thread parallelism were tuned to match measured resource usage and stop oversubscribing the CPUs. See [!5545](<https://github.com/catalyst-cooperative/pudl/pull/5545> "GitHub Pull Request: catalyst-cooperative/pudl #5545").
- Branch builds (`build-pudl` runs triggered via `workflow_dispatch`) now skip the S3 deployment by default and only deploy to GCS. S3 egress fees cost more than a full ETL run, and the nightly build already exercises the real S3 deployment every night. The `build-pudl` and `deploy-pudl` workflow-dispatch forms expose `deploy_to_gcs` / `deploy_to_s3` checkboxes to override this per run, and when neither target is enabled `build-pudl` skips triggering `deploy-pudl` altogether (e.g. a build run only to regenerate row counts). Nightly and stable deployments are unchanged and still deploy to both. See issue [\#5557](<https://github.com/catalyst-cooperative/pudl/issues/5557> "GitHub Issue: catalyst-cooperative/pudl #5557") and PR [!5558](<https://github.com/catalyst-cooperative/pudl/pull/5558> "GitHub Pull Request: catalyst-cooperative/pudl #5558").
- Fixed several issues with how `dbt_helper update-tables` renders `schema.yml` ([`pudl.dbt_schema`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dbt_schema.html#pudl.dbt_schema>)): long `description:` fields are now wrapped into readable paragraph blocks and strings that need quoting prefer double quotes. This now matches Prettier's YAML conventions, minimizing the need for reformatting after generation. Standardized multi-line `description:` fields across all `schema.human.yml` inputs. `dbt_helper update-tables --schema --clobber all` is now idempotent across all tables. See PR [!5458](<https://github.com/catalyst-cooperative/pudl/pull/5458> "GitHub Pull Request: catalyst-cooperative/pudl #5458").
- Pydantic models representing `dbt` structures defined in [`pudl.dbt_schema`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dbt_schema.html#pudl.dbt_schema>) now reject any unrecognized keys (like stray `tests:` instead of `data_tests:`) at parse time instead of silently discarding them. Whitespace in description fields is also normalized at parse-time to avoid spurious diffs. See PR [!5458](<https://github.com/catalyst-cooperative/pudl/pull/5458> "GitHub Pull Request: catalyst-cooperative/pudl #5458").
- Reorganized `tests/` into four tiers by run-time: fast unit tests run as a pre-commit hook, slower integration tests run on every push, and slower ETL-dependent pipeline and data validation tests run in the merge queue. Previously `tests/integration` mixed ETL and integration tests together, so many lightweight tests weren't getting run until the merge queue, leading to unexpected late-stage failures. A pytest collection hook enforces the ETL/no-ETL split. Also fixed a live Zulip notification firing from the test suite and tightened the dbt `schema.yml` round-trip test. See issue [\#5508](<https://github.com/catalyst-cooperative/pudl/issues/5508> "GitHub Issue: catalyst-cooperative/pudl #5508") and PR [!5507](<https://github.com/catalyst-cooperative/pudl/pull/5507> "GitHub Pull Request: catalyst-cooperative/pudl #5507").
- Validate foreign key constraints with dbt instead of SQLite. Update our `dbt_helper` script to autogenerate FK constraint tests based on the PUDL metadata. Remove the SQLite based FK checking infrastructure. Also add sensible defaults for our row-count expectation checking test so we can remove boilerplate test specs. See issues [\#4564](<https://github.com/catalyst-cooperative/pudl/issues/4564> "GitHub Issue: catalyst-cooperative/pudl #4564"), [\#5208](<https://github.com/catalyst-cooperative/pudl/issues/5208> "GitHub Issue: catalyst-cooperative/pudl #5208") and PR [!5519](<https://github.com/catalyst-cooperative/pudl/pull/5519> "GitHub Pull Request: catalyst-cooperative/pudl #5519").
- Automated updating the Zenodo deposition metadata (creators, keywords, version, description, and structured resource links) for monthly PUDL data releases, which previously had to be hand-edited in the Zenodo web UI every month. Creators and keywords are now read from `.zenodo.json`, and the description is assembled from the built release notes for that version plus a footer of release-specific resource links (versioned docs, data dictionary, S3/GCS paths, the GitHub release, and the corresponding GitHub-repo Zenodo software archive), which are also populated as structured `related_identifiers` for better DataCite/OpenAIRE indexing. See issue [\#3326](<https://github.com/catalyst-cooperative/pudl/issues/3326> "GitHub Issue: catalyst-cooperative/pudl #3326") and PR [!5484](<https://github.com/catalyst-cooperative/pudl/pull/5484> "GitHub Pull Request: catalyst-cooperative/pudl #5484").
- Removed Alembic and the PUDL SQLite schema migrations. With PUDL's own tables no longer written to SQLite during the ETL, there is no schema for Alembic to manage, so `alembic.ini`, the `migrations/` directory, and the `alembic` dependency have been removed. See PR [!5538](<https://github.com/catalyst-cooperative/pudl/pull/5538> "GitHub Pull Request: catalyst-cooperative/pudl #5538").
- Replaced the `pudl_engine` pytest fixture (a SQLAlchemy engine) with `pudl_sqlite_connection` alongside a `pudl_duckdb_connection`. Both of which are DuckDB connections. One dedicated to reading `pudl.sqlite` via DuckDB's `sqlite` extension, so tests query both build outputs through one API as PUDL moves toward DuckDB. See PR [!5538](<https://github.com/catalyst-cooperative/pudl/pull/5538> "GitHub Pull Request: catalyst-cooperative/pudl #5538").

### New Data Tests & Validations

- Add validation tests for `core_rus12__yearly_sources_and_distribution` and `out_rus12__yearly_sources_and_distribution`. See issue [\#5368](<https://github.com/catalyst-cooperative/pudl/issues/5368> "GitHub Issue: catalyst-cooperative/pudl #5368"), PR [!5479](<https://github.com/catalyst-cooperative/pudl/pull/5479> "GitHub Pull Request: catalyst-cooperative/pudl #5479"), and PR [!5564](<https://github.com/catalyst-cooperative/pudl/pull/5564> "GitHub Pull Request: catalyst-cooperative/pudl #5564").

## v2026.8.0 (2026-08-07)

This is a regular quarterly PUDL release with a bunch of dataset updates. We've also added a new raw EPA MATS dataset, and Puerto Rico is now included in our EIA-860/860M data thanks to first-time contributor [@bsousa22](<https://github.com/bsousa22> "GitHub User: bsousa22"). We also tracked down and fixed a longstanding bug that had FERC Form 714 balancing authority data crossed between the Desert Southwest and Upper Great Plains West regions. See below for all the details.

### New Data

#### EIA-860M

- Added Puerto Rico [EIA-860M](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) data into EIA 860 tables. See issue [\#4352](<https://github.com/catalyst-cooperative/pudl/issues/4352> "GitHub Issue: catalyst-cooperative/pudl #4352") and PR [!5360](<https://github.com/catalyst-cooperative/pudl/pull/5360> "GitHub Pull Request: catalyst-cooperative/pudl #5360"). Shoutout to [@bsousa22](<https://github.com/bsousa22> "GitHub User: bsousa22") for making his first PUDL contribution!

#### EPA MATS

- Added the EPA Mercury and Air Toxics Standards (MATS) dataset, extracted into a raw table with additional records through end of June 2026. This data is not yet deeply integrated into PUDL. See issue [\#5358](<https://github.com/catalyst-cooperative/pudl/issues/5358> "GitHub Issue: catalyst-cooperative/pudl #5358") and PRs [!5389](<https://github.com/catalyst-cooperative/pudl/pull/5389> "GitHub Pull Request: catalyst-cooperative/pudl #5389"), [!5464](<https://github.com/catalyst-cooperative/pudl/pull/5464> "GitHub Pull Request: catalyst-cooperative/pudl #5464"). Also a contribution from [@bsousa22](<https://github.com/bsousa22> "GitHub User: bsousa22").

### Expanded Data Coverage

#### EIA-191

- Updated [EIA-191](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia191.html>) data. See PR [!5464](<https://github.com/catalyst-cooperative/pudl/pull/5464> "GitHub Pull Request: catalyst-cooperative/pudl #5464").

#### EIA-860M

- Added [EIA-860M](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) data through June 2026. See issue [\#5459](<https://github.com/catalyst-cooperative/pudl/issues/5459> "GitHub Issue: catalyst-cooperative/pudl #5459") and PR [!5468](<https://github.com/catalyst-cooperative/pudl/pull/5468> "GitHub Pull Request: catalyst-cooperative/pudl #5468").

#### EIA-923

- Added early release data for EIA-923 2025. See issue [\#5372](<https://github.com/catalyst-cooperative/pudl/issues/5372> "GitHub Issue: catalyst-cooperative/pudl #5372") and PR [!5391](<https://github.com/catalyst-cooperative/pudl/pull/5391> "GitHub Pull Request: catalyst-cooperative/pudl #5391").
- Added [EIA-923M](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia923.html>) data for April and May 2026. See issue [\#5460](<https://github.com/catalyst-cooperative/pudl/issues/5460> "GitHub Issue: catalyst-cooperative/pudl #5460") and PRs [!5391](<https://github.com/catalyst-cooperative/pudl/pull/5391> "GitHub Pull Request: catalyst-cooperative/pudl #5391"), [!5468](<https://github.com/catalyst-cooperative/pudl/pull/5468> "GitHub Pull Request: catalyst-cooperative/pudl #5468").

#### EIA-930

- Updated [EIA-930](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia930.html>) data. See PRs [!5445](<https://github.com/catalyst-cooperative/pudl/pull/5445> "GitHub Pull Request: catalyst-cooperative/pudl #5445"), [!5464](<https://github.com/catalyst-cooperative/pudl/pull/5464> "GitHub Pull Request: catalyst-cooperative/pudl #5464").

#### FERC-714

- Added 2025 XBRL data for [FERC-714](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc714.html>). See [\#5424](<https://github.com/catalyst-cooperative/pudl/issues/5424> "GitHub Issue: catalyst-cooperative/pudl #5424") and PRs [!5436](<https://github.com/catalyst-cooperative/pudl/pull/5436> "GitHub Pull Request: catalyst-cooperative/pudl #5436"), [!5464](<https://github.com/catalyst-cooperative/pudl/pull/5464> "GitHub Pull Request: catalyst-cooperative/pudl #5464").

#### EIA Electricity API

- Updated the [bulk EIA Electricity API](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eiaapi.html>) data used to fill in redacted fuel prices. See PRs [!5441](<https://github.com/catalyst-cooperative/pudl/pull/5441> "GitHub Pull Request: catalyst-cooperative/pudl #5441"), [!5464](<https://github.com/catalyst-cooperative/pudl/pull/5464> "GitHub Pull Request: catalyst-cooperative/pudl #5464").

#### EPA CEMS

- Updated the [EPA CEMS](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) data with additional records through end of June 2026. See PRs [!5441](<https://github.com/catalyst-cooperative/pudl/pull/5441> "GitHub Pull Request: catalyst-cooperative/pudl #5441"), [!5464](<https://github.com/catalyst-cooperative/pudl/pull/5464> "GitHub Pull Request: catalyst-cooperative/pudl #5464").

#### PHMSA Natural Gas data

- Updated the [PHMSA natural gas](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/phmsagas.html>) data. See PR [!5464](<https://github.com/catalyst-cooperative/pudl/pull/5464> "GitHub Pull Request: catalyst-cooperative/pudl #5464").

#### FERC Form 6

- Updated the raw FERC Form 6 archives to include additional 2025 data. This data is converted to SQLite, but not deeply integrated into PUDL. See PR [!5441](<https://github.com/catalyst-cooperative/pudl/pull/5441> "GitHub Pull Request: catalyst-cooperative/pudl #5441").

### Documentation

- Added LLM use guidelines and best practices to the [contributor guide](<https://docs.catalyst.coop/pudl/en/zensical-preview/CONTRIBUTING.html>) and [dev guide](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/llm_best_practices.html>). See PR [!5395](<https://github.com/catalyst-cooperative/pudl/pull/5395> "GitHub Pull Request: catalyst-cooperative/pudl #5395").
- Set up the [sphinx\_llm](<https://github.com/NVIDIA/sphinx-llm>) Sphinx extension to generate a Markdown version of the PUDL documentation, suitable for consumption by LLMs, based on the [llms.txt](<https://llmstxt.org/>) convention. Each page now advertises its Markdown counterpart via a `<link rel="alternate" type="text/markdown">` tag, and the site footer links directly to `llms.txt`, so that agents browsing the rendered HTML docs can discover and prefer the Markdown versions. See PRs [!5381](<https://github.com/catalyst-cooperative/pudl/pull/5381> "GitHub Pull Request: catalyst-cooperative/pudl #5381"), [!5393](<https://github.com/catalyst-cooperative/pudl/pull/5393> "GitHub Pull Request: catalyst-cooperative/pudl #5393").

### Bug Fixes & Data Cleaning

- Fixed incorrectly mapped Western Area Power Authority BA codes in FERC 714 data - previously, the Upper Great Plains West region FERC respondent was mapped to the Desert Southwest region EIA balancing authority information, and vice versa. See [\#4644](<https://github.com/catalyst-cooperative/pudl/issues/4644> "GitHub Issue: catalyst-cooperative/pudl #4644") and [!5408](<https://github.com/catalyst-cooperative/pudl/pull/5408> "GitHub Pull Request: catalyst-cooperative/pudl #5408").
- Fixed an exact-float merge bug in FERC1 "exploded tables" corrections. The [`add_sizable_minority_corrections`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/output/ferc1.html#pudl.output.ferc1.Exploder.add_sizable_minority_corrections>) method matched correction candidates by merging directly on floating point columns. Exact float equality is extremely brittle, and moving from 32- to 64-bit floats changed which utility/year pairs matched, producing extra rows and different `ending_balance` sums in [`out_ferc1__yearly_detailed_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-balance-sheet-assets>) and [`out_ferc1__yearly_rate_base`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-rate-base>). These were real matches being lost due to the limited precision of 32-bit floats, on top of the brittleness of of merging on floating point numbers. These are now being captured deterministically by merging on values within a fixed tolerance of $5. See PR [!5350](<https://github.com/catalyst-cooperative/pudl/pull/5350> "GitHub Pull Request: catalyst-cooperative/pudl #5350").
- Fixed the Dagster asset graph for [EIA-860](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) to correctly depend on [EIA-860M](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>), so selecting the `raw_eia860m` asset group and its downstream assets now also captures the EIA-860 assets that rely on it, instead of silently leaving them stale. See [\#4327](<https://github.com/catalyst-cooperative/pudl/issues/4327> "GitHub Issue: catalyst-cooperative/pudl #4327") and PR [!5409](<https://github.com/catalyst-cooperative/pudl/pull/5409> "GitHub Pull Request: catalyst-cooperative/pudl #5409").

### Performance Improvements

- Switched from using `pl.Enum` to unconstrained `pl.Categorical` types to preserve lazy execution in [`get_parquet_table_polars`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.get_parquet_table_polars>). This allows running schema checks on large tables, and Pandera's Polars backend never actually enforced data content checks on `pl.LazyFrame` assets (99% of assets in PUDL). See PR [!5434](<https://github.com/catalyst-cooperative/pudl/pull/5434> "GitHub Pull Request: catalyst-cooperative/pudl #5434"). Implementing efficient content validation for `pl.LazyFrame` assets is left to PR [!5432](<https://github.com/catalyst-cooperative/pudl/pull/5432> "GitHub Pull Request: catalyst-cooperative/pudl #5432").
- The fast ETL now processes only two representative [EIA-861](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia861.html>) years instead of the entire time series, bringing it in line with how every other dataset is already handled and speeding up both local development and CI. Processing all years was originally a workaround for discontinued columns and data validation tests that couldn't tolerate partial coverage; those limitations have since been resolved. This change surfaced an implicit assumption in the [FERC-714](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc714.html>) outputs that all EIA-861 years were always available, in the logic that repairs known-bad balancing authority/utility associations by copying data from a known-good year. That repair logic has been rewritten as an explicit, validated mapping of per-year fixes, so it degrades gracefully when only a subset of years is present, and is substantially easier to read, test, and extend than the compact form it replaces. See [\#2628](<https://github.com/catalyst-cooperative/pudl/issues/2628> "GitHub Issue: catalyst-cooperative/pudl #2628") and [!4568](<https://github.com/catalyst-cooperative/pudl/pull/4568> "GitHub Pull Request: catalyst-cooperative/pudl #4568").

### Developer Experience

- Standardized numeric dtypes to always use 64-bit values, and datetime types to use microsecond resolution in [`pudl.metadata.dtypes`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/dtypes.html#pudl.metadata.dtypes>). The unused `compact` argument to [`to_pandas_dtype`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.Field.to_pandas_dtype>) was retired. See PR [!5350](<https://github.com/catalyst-cooperative/pudl/pull/5350> "GitHub Pull Request: catalyst-cooperative/pudl #5350").
- Sanitized the batch job IDs used by the deploy and build workflows so they always meet Google Batch's naming requirements, fixing failures we had previously worked around by making the IDs more generic. See [\#5411](<https://github.com/catalyst-cooperative/pudl/issues/5411> "GitHub Issue: catalyst-cooperative/pudl #5411") and PR [!5429](<https://github.com/catalyst-cooperative/pudl/pull/5429> "GitHub Pull Request: catalyst-cooperative/pudl #5429").

## v2026.7.2 (2026-07-14)

This is a monthly PUDL data release, primarily motivated by updating the EIA-860M monthly data through May 2026. As usual, it also includes all of the other changes that have accumulated on `main` since our last release.

This month, we have new EIA-176 tables, the EIA-860 early release, Parquet outputs for DBF assets, improved units handling, GeoParquet bugfixes, and better signal:noise ratio in unit test logging outputs.

### Enhancements

- Added experimental Parquet outputs derived from the FERC DBF databases, and basic `datapackage.json` metadata describing their schemas to support querying and preview through the [PUDL Data Viewer](<https://data.catalyst.coop>). See PR [!5339](<https://github.com/catalyst-cooperative/pudl/pull/5339> "GitHub Pull Request: catalyst-cooperative/pudl #5339").
- Standardized all unit strings in [`pudl.metadata.fields`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/fields.html#pudl.metadata.fields>) to [Pint expression syntax](<https://pint.readthedocs.io/>), replacing ad-hoc abbreviations (`gpm`, `min`, `F`, `cfm`), underscore-separated compound units (`lb_per_MMBTU`, `USD_per_MWh`), and inconsistent capitalization. A new [`pudl.metadata.units`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/units.html#pudl.metadata.units>) module defines `PUDL_UNIT_REGISTRY`, a `pint.UnitRegistry` extended with energy-industry units (`MMBtu`, `Mcf`, `MMcf`, `TBtu`, `VAr`, `USD`). Added extensive new per-column units annotations. These changes should facilitate programmatic unit parsing, display, and conversion, and they are now surfaced in the PUDL metadata and datapackage outputs as machine-readable Pint-compatible unit definitions. See [\#5078](<https://github.com/catalyst-cooperative/pudl/issues/5078> "GitHub Issue: catalyst-cooperative/pudl #5078") and [!5361](<https://github.com/catalyst-cooperative/pudl/pull/5361> "GitHub Pull Request: catalyst-cooperative/pudl #5361").

### New Data

#### EIA-176

- Added detailed core [EIA-176](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia176.html>) continuation-line tables for natural gas imports, supplemental gaseous fuel supplies, gas exports, and other gas disposition. See [\#5240](<https://github.com/catalyst-cooperative/pudl/issues/5240> "GitHub Issue: catalyst-cooperative/pudl #5240") and [!5245](<https://github.com/catalyst-cooperative/pudl/pull/5245> "GitHub Pull Request: catalyst-cooperative/pudl #5245").

### Expanded Data Coverage

#### EIA-191

- Added [EIA-191](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia191.html>) data through end of March 2026. See PR [!5396](<https://github.com/catalyst-cooperative/pudl/pull/5396> "GitHub Pull Request: catalyst-cooperative/pudl #5396").

#### EIA-930

- Added [EIA-930](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia930.html>) data through end of June 2026. See PR [!5396](<https://github.com/catalyst-cooperative/pudl/pull/5396> "GitHub Pull Request: catalyst-cooperative/pudl #5396")

#### EIA Electricity API

- Updated the bulk [EIA Electricity API](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eiaapi.html>) data used to fill in redacted fuel prices. See PR [!5396](<https://github.com/catalyst-cooperative/pudl/pull/5396> "GitHub Pull Request: catalyst-cooperative/pudl #5396").

#### EPA CEMS

- Added [EPA CEMS](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) data through end of March 2026. See PR [!5396](<https://github.com/catalyst-cooperative/pudl/pull/5396> "GitHub Pull Request: catalyst-cooperative/pudl #5396")

#### EIA-860

- Added early release data for [EIA-860](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) 2025. See issue [\#5322](<https://github.com/catalyst-cooperative/pudl/issues/5322> "GitHub Issue: catalyst-cooperative/pudl #5322") and PR [!5324](<https://github.com/catalyst-cooperative/pudl/pull/5324> "GitHub Pull Request: catalyst-cooperative/pudl #5324").

#### EIA-860M

- Added [EIA-860M](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) data through May 2026. See issue [\#5369](<https://github.com/catalyst-cooperative/pudl/issues/5369> "GitHub Issue: catalyst-cooperative/pudl #5369") and PR [!5371](<https://github.com/catalyst-cooperative/pudl/pull/5371> "GitHub Pull Request: catalyst-cooperative/pudl #5371").

#### FERC Forms 2 and 6

- Updated the raw FERC Form 2 and 6 archives to include additional 2025 data. This data is converted to SQLite, but not deeply integrated into PUDL. See PR [!5396](<https://github.com/catalyst-cooperative/pudl/pull/5396> "GitHub Pull Request: catalyst-cooperative/pudl #5396").

#### FERC CID

- Updated the FERC company identifiers with data through end of June 2026. See PR [!5396](<https://github.com/catalyst-cooperative/pudl/pull/5396> "GitHub Pull Request: catalyst-cooperative/pudl #5396").

### Documentation

- Expanded the developer docs around metadata naming, typing, and updates to explain how unit annotations, field namespaces, and namespace/table-specific metadata overrides should be defined and maintained. See [!5361](<https://github.com/catalyst-cooperative/pudl/pull/5361> "GitHub Pull Request: catalyst-cooperative/pudl #5361").

### New Data Tests & Validations

- A new [`valid_datapackage_unit_strings_check`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/asset_checks.html#pudl.dagster.asset_checks.valid_datapackage_unit_strings_check>) asset check factory validates all unit strings in the PUDL datapackage descriptor against the registry after each ETL run. About a dozen fields in PHMSA gas and EIA-860 FGD data that were typed as `number` but contain integer counts have been corrected to `"type": "integer"`. A bug where `convert_cols_dtypes` and `get_parquet_table` overrides in `FIELD_METADATA_BY_RESOURCE`, were sometimes ignored has been fixed.
- Added `dbt` `expect_column_values_to_be_between` tests to codify range expectations for columns stated as percentages (0, 100) vs those that represent fractional values (0, 1). Column naming still needs to be standardized. FERC Form 1 fraction tests use `error_if` thresholds to accommodate a known small number of out-of-range values. See [!5361](<https://github.com/catalyst-cooperative/pudl/pull/5361> "GitHub Pull Request: catalyst-cooperative/pudl #5361").

### Bug Fixes & Data Cleaning

- Three EIA-860 columns that EIA reports as percentages but PUDL describes as fractions have been corrected. `standard_so2_percent_scrubbed` (boilers) was already stored as a fraction but misnamed; it is now renamed `standard_so2_fraction_scrubbed`. `max_oil_heat_input` (multi-fuel generators) and `dry_cooling_pct` (cooling equipment) were extracted as percentages; both are now divided by 100 in the transform step and the cooling column is renamed `dry_cooling_fraction`. Field descriptions for the FERC1 `*_fraction_cost` columns have been updated to say "fraction (0-1)" instead of "percentage". All true `_pct` columns now carry an explicit `"unit": "percent"` annotation. See [!5361](<https://github.com/catalyst-cooperative/pudl/pull/5361> "GitHub Pull Request: catalyst-cooperative/pudl #5361").
- Fixed several Click-based console scripts so shell callers now receive correct non-zero exit codes on failure. The script-entry conventions in [`pudl.scripts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/scripts/index.html#pudl.scripts>) now use Click-native exits and call `main()` directly in the module launcher, which fixes automation that branches on `pudl_check_for_build` success or failure. See PR [!5374](<https://github.com/catalyst-cooperative/pudl/pull/5374> "GitHub Pull Request: catalyst-cooperative/pudl #5374").
- Fixed a DuckDB \>= 1.5 incompatibility with PUDL's GeoParquet outputs. DuckDB 1.5 requires CRS metadata in PROJJSON format, but the old `PudlGeoParquetIOManager` wrote a WKT string, causing `"Geoparquet column 'geometry' has invalid CRS"` when the spatial extension was loaded. Switching to native [`geopandas.GeoDataFrame.to_parquet`](<https://geopandas.org/en/stable/docs/reference/api/geopandas.GeoDataFrame.to_parquet.html#geopandas.GeoDataFrame.to_parquet>) produces spec-compliant GeoParquet 1.0.0 metadata. See issues [\#4061](<https://github.com/catalyst-cooperative/pudl/issues/4061> "GitHub Issue: catalyst-cooperative/pudl #4061"), [\#5074](<https://github.com/catalyst-cooperative/pudl/issues/5074> "GitHub Issue: catalyst-cooperative/pudl #5074") and PR [!5347](<https://github.com/catalyst-cooperative/pudl/pull/5347> "GitHub Pull Request: catalyst-cooperative/pudl #5347").
- Dropped the uninformative `is_total` column from [`core_rus7__yearly_distribution_services`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus7-yearly-distribution-services>) and [`out_rus7__yearly_distribution_services`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus7-yearly-distribution-services>), renamed the `service_status` values to the self-explanatory `connected_this_year`, `retired_this_year`, `total_in_place` and `idle_in_place`, and documented why RUS Form 7 Part B subcomponents do not sum to the reported total within a year. See issue [\#5262](<https://github.com/catalyst-cooperative/pudl/issues/5262> "GitHub Issue: catalyst-cooperative/pudl #5262") and PR [!5323](<https://github.com/catalyst-cooperative/pudl/pull/5323> "GitHub Pull Request: catalyst-cooperative/pudl #5323").
- Fixed several nightly/stable/branch deployment flow-control bugs: nightly builds were silently landing in staging instead of production because `DEPLOYMENT_ENVIRONMENT` was never wired into the build container's Batch job, PUDL Viewer redeploys and Zenodo releases fired for every deploy type instead of being restricted to nightly builds and non-branch builds respectively, stale objects from earlier deployments were never cleared from the public GCS/S3 paths before new outputs were written, and a staging copy of a stable release tag was incorrectly treated as an immutable path that could never be cleared. See issue [\#5382](<https://github.com/catalyst-cooperative/pudl/issues/5382> "GitHub Issue: catalyst-cooperative/pudl #5382") and PR [!5384](<https://github.com/catalyst-cooperative/pudl/pull/5384> "GitHub Pull Request: catalyst-cooperative/pudl #5384").
- Added two new optional arguments to `get_pudl_dtypes` and `apply_pudl_dtypes`. `resource` (aka table) name will now return all of the authoritative resource-specific dtypes instead of the generic or source-specific types. `dtype_backend` will now return the types for the specific file type, which extends the previous behavior of returning pandas dtypes. The dtype management now lives in [`pudl.metadata.dtypes`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/dtypes.html#pudl.metadata.dtypes>). See [!5361](<https://github.com/catalyst-cooperative/pudl/pull/5361> "GitHub Pull Request: catalyst-cooperative/pudl #5361").
- Fixed `pudl_deploy` returning a plain integer exit code from its Click command, which Click's standalone mode silently discards, so shell callers previously saw exit code 0 even when a deployment stage failed. It now uses `ctx.exit()` like the other scripts fixed in [!5374](<https://github.com/catalyst-cooperative/pudl/pull/5374> "GitHub Pull Request: catalyst-cooperative/pudl #5374"). See [\#5382](<https://github.com/catalyst-cooperative/pudl/issues/5382> "GitHub Issue: catalyst-cooperative/pudl #5382") and PR [!5384](<https://github.com/catalyst-cooperative/pudl/pull/5384> "GitHub Pull Request: catalyst-cooperative/pudl #5384").
- Fixed the longstanding issue with `zenodo_data_release` sandbox release failures happening even when the publication actually succeeded, because a client-side timeout on the publish request triggered a retry that legitimately 404s once a deposit is already published, and that raw 404 body was then parsed as if it were a real deposition. Also fixed the build-ID provenance marker file being a zero-byte upload, which Zenodo rejects outright. See PR [!5384](<https://github.com/catalyst-cooperative/pudl/pull/5384> "GitHub Pull Request: catalyst-cooperative/pudl #5384").

### Performance Improvements

- Sped up PUDL deploys by compressing SQLite databases concurrently in a thread pool and uploading to all four GCS/S3 targets concurrently instead of one at a time. Also reduced the SQLite `compresslevel` from 9 to 6, trading a little archive size for much faster compression step. See [\#5382](<https://github.com/catalyst-cooperative/pudl/issues/5382> "GitHub Issue: catalyst-cooperative/pudl #5382") and PR [!5384](<https://github.com/catalyst-cooperative/pudl/pull/5384> "GitHub Pull Request: catalyst-cooperative/pudl #5384").

### Developer Experience

- Reduced spurious logging and error output from our unit tests. See PR [!5362](<https://github.com/catalyst-cooperative/pudl/pull/5362> "GitHub Pull Request: catalyst-cooperative/pudl #5362").
- Added two new optional arguments to `get_pudl_dtypes` and `apply_pudl_dtypes`: `resource` (aka table) name will now return all of the authoritative resource-specific dtypes instead of the generic or source-specific types. `dtype_backend` will now return the types for the specific file type, which extends the previous behavior of returning pandas dtypes. The dtype management now lives in [`pudl.metadata.dtypes`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/dtypes.html#pudl.metadata.dtypes>). See [!5361](<https://github.com/catalyst-cooperative/pudl/pull/5361> "GitHub Pull Request: catalyst-cooperative/pudl #5361").
- Reworked the nightly PUDL build and deployment automation to send start and status notifications to the `pudl-deployments` Zulip stream directly from GitHub Actions and the batch build script, with per-stage timing summaries and direct links to build logs and outputs. The nightly build container also no longer installs or bootstraps a local PostgreSQL cluster solely to initialize Dagster, and the batch script now refuses to trigger deployment unless all required stages, including output upload, completed successfully. See PR [!5374](<https://github.com/catalyst-cooperative/pudl/pull/5374> "GitHub Pull Request: catalyst-cooperative/pudl #5374").
- Merged `PudlGeoParquetIOManager` into [`PudlParquetIOManager`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/io_managers.html#pudl.dagster.io_managers.PudlParquetIOManager>) and retired the `geoparquet_io_manager` Dagster resource key. The four geo assets (`out_censusdp1tract__states/counties/tracts` and `out_ferc714__georeferenced_respondents`) now use `parquet_io_manager`. Updated the DuckDB dependency to `>=1.5,<1.6`. See issues [\#4061](<https://github.com/catalyst-cooperative/pudl/issues/4061> "GitHub Issue: catalyst-cooperative/pudl #4061"), [\#5074](<https://github.com/catalyst-cooperative/pudl/issues/5074> "GitHub Issue: catalyst-cooperative/pudl #5074") and PR [!5347](<https://github.com/catalyst-cooperative/pudl/pull/5347> "GitHub Pull Request: catalyst-cooperative/pudl #5347").
- Extended the nightly build's Zulip reporting and stage-tracking machinery (added in [!5374](<https://github.com/catalyst-cooperative/pudl/pull/5374> "GitHub Pull Request: catalyst-cooperative/pudl #5374")) to `pudl_deploy`. Deployments now save logs to `builds.catalyst.coop` and send a per-stage duration + outcome report to Zulip. Centralized deployment logic and validation in a `DeploymentPlan` Pydantic model in [`pudl.deploy.pudl`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/deploy/pudl.html#pudl.deploy.pudl>). Replaced some ad-hoc `curl`/JSON GitHub Actions dispatch with the `gh` CLI and a shared `dispatch_github_workflow()` helper. Added required-argument & duplicate-key validation to `devtools/generate_batch_config.py` Batch job config generator used by both the PUDL and FERC EQR build workflows. See issue [\#5382](<https://github.com/catalyst-cooperative/pudl/issues/5382> "GitHub Issue: catalyst-cooperative/pudl #5382") and PR [!5384](<https://github.com/catalyst-cooperative/pudl/pull/5384> "GitHub Pull Request: catalyst-cooperative/pudl #5384").
- Added a guard so that deploying to a permanent, version-tagged stable-release path that already has content raises immediately instead of silently uploading over it, and updated the Zenodo data release Zulip notification to state plainly whether a release was sandbox or production and publish or draft, with a link to the resulting record. See issue [\#5382](<https://github.com/catalyst-cooperative/pudl/issues/5382> "GitHub Issue: catalyst-cooperative/pudl #5382") and PR [!5384](<https://github.com/catalyst-cooperative/pudl/pull/5384> "GitHub Pull Request: catalyst-cooperative/pudl #5384").

## v2026.6.1 (2026-06-19)

This is a monthly PUDL data release, primarily motivated by updating the EIA-860M monthly data through February 2026. As usual, it also includes all of the other changes that have accumulated on `main` since our last release.

This month, we have the belated EPA CEMS update for 2026Q1, the annual update for FERC 1, some great community contributions for RUS7 and EIA-176, and an assortment of datapackage, Dagster, and deployment notification improvements.

### Enhancements

- Overhauled PUDL's [Frictionless Data Package](<https://datapackage.org/>) output to conform to the v2 spec. The `pudl_datapackage` Dagster asset now generates `datapackage.json` directly during the ETL, including full column types, constraints, and foreign key relationships for every Parquet table. The descriptor is distributed as `pudl_parquet_datapackage.json` at the top level of the S3 bucket and on Zenodo, allowing potential users to browse the PUDL schema without downloading any data. The `pudl_parquet.zip` archive also contains a `datapackage.json` descriptor so it can be used as a self-describing Frictionless package after extraction. A reusable [`valid_datapackage_check`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/asset_checks.html#pudl.dagster.asset_checks.valid_datapackage_check>) factory is now available in [`pudl.dagster.asset_checks`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/asset_checks.html#pudl.dagster.asset_checks>) to add frictionless v2 validation as an asset check on any datapackage output. See issues [\#5122](<https://github.com/catalyst-cooperative/pudl/issues/5122> "GitHub Issue: catalyst-cooperative/pudl #5122"), [\#5237](<https://github.com/catalyst-cooperative/pudl/issues/5237> "GitHub Issue: catalyst-cooperative/pudl #5237") and PR [!5270](<https://github.com/catalyst-cooperative/pudl/pull/5270> "GitHub Pull Request: catalyst-cooperative/pudl #5270"), [!5343](<https://github.com/catalyst-cooperative/pudl/pull/5343> "GitHub Pull Request: catalyst-cooperative/pudl #5343"). Also makes progress towards [catalyst-cooperative/agent-skills\#14](<https://github.com/catalyst-cooperative/agent-skills/issues/14>)
- Added a bare-bones datapackage for DBF SQLite outputs. See issue [\#5200](<https://github.com/catalyst-cooperative/pudl/issues/5200> "GitHub Issue: catalyst-cooperative/pudl #5200") and PR [!5275](<https://github.com/catalyst-cooperative/pudl/pull/5275> "GitHub Pull Request: catalyst-cooperative/pudl #5275").

### New Data

#### EIA-176

- Added [`core_eia176__yearly_gas_supply`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia176-yearly-gas-supply>), which contains cleaned company-level natural and supplemental gas supply data from Part 4 of the EIA-176 survey. See [\#4711](<https://github.com/catalyst-cooperative/pudl/issues/4711> "GitHub Issue: catalyst-cooperative/pudl #4711") and [!5227](<https://github.com/catalyst-cooperative/pudl/pull/5227> "GitHub Pull Request: catalyst-cooperative/pudl #5227").
- Added [`core_eia176__yearly_liquefied_natural_gas_inventory`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia176-yearly-liquefied-natural-gas-inventory>), a new table containing annual LNG storage volume and capacity reported by operators on EIA Form 176 Part 5. Data covers 2002-2024 and includes LNG terminal and marine terminal records. See issue [\#4695](<https://github.com/catalyst-cooperative/pudl/issues/4695> "GitHub Issue: catalyst-cooperative/pudl #4695") and PR [!5219](<https://github.com/catalyst-cooperative/pudl/pull/5219> "GitHub Pull Request: catalyst-cooperative/pudl #5219").

### Expanded Data Coverage

#### EIA-191

- Updated [EIA-191](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia191.html>) data to include additional 2026 data. See PR [!5292](<https://github.com/catalyst-cooperative/pudl/pull/5292> "GitHub Pull Request: catalyst-cooperative/pudl #5292").

#### EIA-860M

- Added [EIA-860M](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) data through April 2026. See issue [\#5277](<https://github.com/catalyst-cooperative/pudl/issues/5277> "GitHub Issue: catalyst-cooperative/pudl #5277") and PR [!5284](<https://github.com/catalyst-cooperative/pudl/pull/5284> "GitHub Pull Request: catalyst-cooperative/pudl #5284").

#### FERC 1

- Added 2025 data from [FERC form 1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc1.html>). This update includes several new renewable and energy storage fields in several tables. See issue [\#5214](<https://github.com/catalyst-cooperative/pudl/issues/5214> "GitHub Issue: catalyst-cooperative/pudl #5214") and PRs [!5236](<https://github.com/catalyst-cooperative/pudl/pull/5236> "GitHub Pull Request: catalyst-cooperative/pudl #5236"), [!5325](<https://github.com/catalyst-cooperative/pudl/pull/5325> "GitHub Pull Request: catalyst-cooperative/pudl #5325").

#### EIA Electricity API

- Updated the [bulk EIA Electricity API](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eiaapi.html>) data used to fill in redacted fuel prices. See PR [!5292](<https://github.com/catalyst-cooperative/pudl/pull/5292> "GitHub Pull Request: catalyst-cooperative/pudl #5292").

#### EPA CEMS

- Updated the [EPA CEMS](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) data to include 2026Q1. See PR [!5292](<https://github.com/catalyst-cooperative/pudl/pull/5292> "GitHub Pull Request: catalyst-cooperative/pudl #5292").

#### FERC Forms 2 & 6

- Updated the raw FERC Form 2 and 6 archives to include 2025 data. This data is converted to SQLite, but not deeply integrated into PUDL. See PR [!5292](<https://github.com/catalyst-cooperative/pudl/pull/5292> "GitHub Pull Request: catalyst-cooperative/pudl #5292").

### Documentation

- Added a data source page for [EIA-191](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia191.html>). See PR [!5267](<https://github.com/catalyst-cooperative/pudl/pull/5267> "GitHub Pull Request: catalyst-cooperative/pudl #5267") and issue [\#4756](<https://github.com/catalyst-cooperative/pudl/issues/4756> "GitHub Issue: catalyst-cooperative/pudl #4756").
- Updated the [EIA-930](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia930.html>) column descriptions to note that starting in 2024Q3 EIA began reporting more granular renewable energy source categories, differentiating wind and solar plants with and without energy storage, splitting pumped hydro from conventional hydro, and adding new battery storage and geothermal categories. See issue [\#5335](<https://github.com/catalyst-cooperative/pudl/issues/5335> "GitHub Issue: catalyst-cooperative/pudl #5335") and PR [!5336](<https://github.com/catalyst-cooperative/pudl/pull/5336> "GitHub Pull Request: catalyst-cooperative/pudl #5336").

### New Data Tests & Validations

- Added validations to [RUS7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/rus7.html>) service interruption tables to ensure subcomponents sum to the total for annual observation periods. See issue [\#5285](<https://github.com/catalyst-cooperative/pudl/issues/5285> "GitHub Issue: catalyst-cooperative/pudl #5285") and PR [!5286](<https://github.com/catalyst-cooperative/pudl/pull/5286> "GitHub Pull Request: catalyst-cooperative/pudl #5286").
- Validate that sub-components in [`core_rus7__yearly_transmission_and_distribution_mileage`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus7-yearly-transmission-and-distribution-mileage>) and [`out_rus7__yearly_transmission_and_distribution_mileage`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-rus7-yearly-transmission-and-distribution-mileage>) sum to their reported totals. See issue [\#5314](<https://github.com/catalyst-cooperative/pudl/issues/5314> "GitHub Issue: catalyst-cooperative/pudl #5314") and PR [!5342](<https://github.com/catalyst-cooperative/pudl/pull/5342> "GitHub Pull Request: catalyst-cooperative/pudl #5342").

### Bug Fixes & Data Cleaning

- Renamed the `fuel_consumed_mmbtu` column in the `out_eia923__fuel_receipts_costs`, `out_eia923__monthly_fuel_receipts_costs`, and `out_eia923__yearly_fuel_receipts_costs` tables. This column is the result of dividing `total_fuel_cost` by `fuel_received_mmbtu`. The name `fuel_consumed_mmbtu` was misleading because the fuel received in these tables is not necessarily consumed in the same month, and the fuel cost is not necessarily associated with fuel received in the same month. The new name, `fuel_received_mmbtu`, more accurately reflects what the column actually contains. See PR [!5294](<https://github.com/catalyst-cooperative/pudl/pull/5294> "GitHub Pull Request: catalyst-cooperative/pudl #5294").
- Fixed a bug in the Zenodo Data Release script which was not actually skipping top-level directories when deciding what to upload to Zenodo, which caused release failures once we started leaving the `ferc*_xbrl` directories on the filesystem. See PR [!5254](<https://github.com/catalyst-cooperative/pudl/pull/5254> "GitHub Pull Request: catalyst-cooperative/pudl #5254").

### Performance Improvements

### Quality of Life Improvements

- Refactored Dagster-managed path handling to use a dedicated `pudl_paths` resource instead of constructing [`pudl.workspace.setup.PudlPaths`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/workspace/setup.html#pudl.workspace.setup.PudlPaths>) directly throughout assets, IO managers, and tests. This makes path resolution more explicit in Dagster contexts and allows interactive definitions to override `pudl_input` and `pudl_output` directly when calling [`pudl.dagster.build.build_interactive_defs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/build.html#pudl.dagster.build.build_interactive_defs>). See PR [!5261](<https://github.com/catalyst-cooperative/pudl/pull/5261> "GitHub Pull Request: catalyst-cooperative/pudl #5261"), [!5288](<https://github.com/catalyst-cooperative/pudl/pull/5288> "GitHub Pull Request: catalyst-cooperative/pudl #5288").
- Added a PUDL devcontainer configuration to make it easier for contributors to get up and running, and to enable the safe use of coding agents in YOLO mode. See PRs [!5260](<https://github.com/catalyst-cooperative/pudl/pull/5260> "GitHub Pull Request: catalyst-cooperative/pudl #5260"), [!5287](<https://github.com/catalyst-cooperative/pudl/pull/5287> "GitHub Pull Request: catalyst-cooperative/pudl #5287").
- Cleaned up PUDL's default Dagster wiring by separating default resources from IO managers, giving shared data-config resources clearer defaults, and simplifying the FERC SQLite IO manager and provenance stack. Consolidated the FERC EQR deployment helper assets with the rest of the Dagster package layout. Created a new Dagster definition builder for use in notebooks and other interactive environments outside of a `dg`-spawned environment: [`pudl.dagster.build.build_interactive_defs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/build.html#pudl.dagster.build.build_interactive_defs>). See issue [\#5118](<https://github.com/catalyst-cooperative/pudl/issues/5118> "GitHub Issue: catalyst-cooperative/pudl #5118") and PR [!5242](<https://github.com/catalyst-cooperative/pudl/pull/5242> "GitHub Pull Request: catalyst-cooperative/pudl #5242").
- Migrated build and deployment notifications from Slack to Zulip. All GitHub Actions workflows that previously posted to Slack now send notifications to the Catalyst Cooperative Zulip instance via the `zulip/github-actions-zulip` action. A new [`ZulipNotificationResource`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/resources.html#pudl.dagster.resources.ZulipNotificationResource>) Dagster resource was added to send Zulip stream messages from within assets, with best-effort error handling. The FERC EQR deployment helpers in [`pudl.dagster.assets.deploy.ferceqr`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/assets/deploy/ferceqr.html#pudl.dagster.assets.deploy.ferceqr>) were updated to use it. Notification coverage was also expanded to include community activity (issues, discussions, comments, and pull requests from non-Catalyst contributors). See PRs [!5298](<https://github.com/catalyst-cooperative/pudl/pull/5298> "GitHub Pull Request: catalyst-cooperative/pudl #5298"), [!5328](<https://github.com/catalyst-cooperative/pudl/pull/5328> "GitHub Pull Request: catalyst-cooperative/pudl #5328"), [!5331](<https://github.com/catalyst-cooperative/pudl/pull/5331> "GitHub Pull Request: catalyst-cooperative/pudl #5331").
- FERC provenance metadata (Zenodo DOIs, data years, XBRL extractor version) is now stored in the FERC SQLite datapackage files rather than only in Dagster asset metadata. The `ferc_to_sqlite` asset can now optionally download and reuse pre-built FERC SQLite outputs from the most recent nightly build, skipping expensive re-extraction when the inputs haven't changed. Set `PUDL_FERC_FORCE_EXTRACT=true` to force re-extraction regardless. See issue [\#5220](<https://github.com/catalyst-cooperative/pudl/issues/5220> "GitHub Issue: catalyst-cooperative/pudl #5220") and PR [!5264](<https://github.com/catalyst-cooperative/pudl/pull/5264> "GitHub Pull Request: catalyst-cooperative/pudl #5264").
- Migrated hashtag-prefixed comments from soon-to-be-machine-generated dbt schema files into their corresponding human-editable schema input files (`dbt/schema_inputs/**/schema.human.yml`) to preserve their content, since any regenerated schemas will forcibly strip out hashtag comments. See PR [!5310](<https://github.com/catalyst-cooperative/pudl/pull/5310> "GitHub Pull Request: catalyst-cooperative/pudl #5310").

## v2026.5.0 (2026-05-17)

This is a quarterly PUDL data release, updating datasets that are released on a monthly or quarterly basis, including the EIA-860M, year-to-date EIA-923, EIA-930, and EIA-191. It also includes an annual update for the EIA Annual Energy Outlook (AEO).

Normally this release would also update the EPA CEMS hourly emissions dataset. Unfortunately, the bulk CEMS data product that we archive and process was not published as usual. We are exploring other ways of integrating the updated data.

### Enhancements

- Started distributing the raw XBRL-derived data for FERC Forms 1, 2, 6, 60, and 714 as collections of parquet files, alongside existing SQLite and DuckDB outputs. See PR [!5232](<https://github.com/catalyst-cooperative/pudl/pull/5232> "GitHub Pull Request: catalyst-cooperative/pudl #5232"). This change is primarily in support of making these data available through the [PUDL Data Viewer](<https://data.catalyst.coop>).

#### FERC 1

- Added new [`out_ferc1__yearly_depreciation_factors_sched336`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-depreciation-factors-sched336>) table. See issue [\#5103](<https://github.com/catalyst-cooperative/pudl/issues/5103> "GitHub Issue: catalyst-cooperative/pudl #5103") and PR [!5112](<https://github.com/catalyst-cooperative/pudl/pull/5112> "GitHub Pull Request: catalyst-cooperative/pudl #5112").
- Added FERC Form 1 respondents' identification and certification information as [`core_ferc1__yearly_identification_certification`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-identification-certification>). See [\#5150](<https://github.com/catalyst-cooperative/pudl/issues/5150> "GitHub Issue: catalyst-cooperative/pudl #5150") and [!5008](<https://github.com/catalyst-cooperative/pudl/pull/5008> "GitHub Pull Request: catalyst-cooperative/pudl #5008").
- Added new [`out_ferc1__yearly_other_regulatory_assets_sched232`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-other-regulatory-assets-sched232>) table. See issue [\#5104](<https://github.com/catalyst-cooperative/pudl/issues/5104> "GitHub Issue: catalyst-cooperative/pudl #5104") and PR [!5170](<https://github.com/catalyst-cooperative/pudl/pull/5170> "GitHub Pull Request: catalyst-cooperative/pudl #5170").

### Expanded Data Coverage

#### EIA AEO

- Added 2026 Projections from EIA AEO. See issue [\#5182](<https://github.com/catalyst-cooperative/pudl/issues/5182> "GitHub Issue: catalyst-cooperative/pudl #5182") and PR [!5198](<https://github.com/catalyst-cooperative/pudl/pull/5198> "GitHub Pull Request: catalyst-cooperative/pudl #5198").

#### EIA-860M

- Added EIA-860M data through March 2026. See issue [\#5225](<https://github.com/catalyst-cooperative/pudl/issues/5225> "GitHub Issue: catalyst-cooperative/pudl #5225") and PR [!5230](<https://github.com/catalyst-cooperative/pudl/pull/5230> "GitHub Pull Request: catalyst-cooperative/pudl #5230").

#### EIA-923

- Added year-to-date updates for EIA-923 data through December 2025. See issue [\#5226](<https://github.com/catalyst-cooperative/pudl/issues/5226> "GitHub Issue: catalyst-cooperative/pudl #5226") and PR [!5230](<https://github.com/catalyst-cooperative/pudl/pull/5230> "GitHub Pull Request: catalyst-cooperative/pudl #5230").

#### EIA-930

- Updated EIA-930 data through April 2026. See [\#5209](<https://github.com/catalyst-cooperative/pudl/issues/5209> "GitHub Issue: catalyst-cooperative/pudl #5209") and [!5216](<https://github.com/catalyst-cooperative/pudl/pull/5216> "GitHub Pull Request: catalyst-cooperative/pudl #5216"). In the process made accommodations for BA changes resulting from the [Southwest Power Pool RTO Expansion](<https://www.spp.org/documents/75997/2026 rtoe swpw transition plan – market participant.pdf>)

#### EIA-191

- Added [`core_eia191__monthly_gas_storage`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia191-monthly-gas-storage>), a new table containing monthly underground natural gas storage activity reported by operators to EIA on Form 191. Data covers 2014-present, is updated through April 2026, and includes working gas, base gas, and total capacity by storage field. See issue [\#5209](<https://github.com/catalyst-cooperative/pudl/issues/5209> "GitHub Issue: catalyst-cooperative/pudl #5209") and PRs [!5058](<https://github.com/catalyst-cooperative/pudl/pull/5058> "GitHub Pull Request: catalyst-cooperative/pudl #5058") and [!5216](<https://github.com/catalyst-cooperative/pudl/pull/5216> "GitHub Pull Request: catalyst-cooperative/pudl #5216"). Thanks to [@irubey](<https://github.com/irubey> "GitHub User: irubey") for this contribution!

### Documentation

- Added new component to table descriptions showing the most recent data available. See issue [\#4586](<https://github.com/catalyst-cooperative/pudl/issues/4586> "GitHub Issue: catalyst-cooperative/pudl #4586") and PR [!4632](<https://github.com/catalyst-cooperative/pudl/pull/4632> "GitHub Pull Request: catalyst-cooperative/pudl #4632").
- Added new `forensics` tables which can be used to see all input values before PUDL chooses canonical values/golden records in the [entity resolution process](<https://docs.catalyst.coop/pudl/en/zensical-preview/methodology/entity_resolution.html>). See issue [\#4265](<https://github.com/catalyst-cooperative/pudl/issues/4265> "GitHub Issue: catalyst-cooperative/pudl #4265") and PR [!5157](<https://github.com/catalyst-cooperative/pudl/pull/5157> "GitHub Pull Request: catalyst-cooperative/pudl #5157").

### Bug Fixes & Data Cleaning

- Removed the already deprecated `pudl.extract.ferc1.extract_dbf`, `pudl.extract.ferc1.extract_xbrl`, `pudl.extract.ferc1.extract_xbrl_generic`, and `pudl.extract.ferc1.extract_dbf_generic` functions. The extraction logic is now covered by the [`pudl.dagster.io_managers.ferc1_xbrl_sqlite_io_manager`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/io_managers.html#pudl.dagster.io_managers.ferc1_xbrl_sqlite_io_manager>) and [`pudl.dagster.io_managers.ferc1_dbf_sqlite_io_manager`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/io_managers.html#pudl.dagster.io_managers.ferc1_dbf_sqlite_io_manager>) IO Managers.
- Fixed a [`TypeError`](<https://docs.python.org/3/builtins/exceptions.html#TypeError>) in MCOE asset checks where `sum(exc.null_rows)` iterated over a DataFrame's column names as strings instead of counting rows. Replaced with `len(exc.null_rows)`. See PR [!5124](<https://github.com/catalyst-cooperative/pudl/pull/5124> "GitHub Pull Request: catalyst-cooperative/pudl #5124").
- Fixed a data integrity bug in the FERC SQLite IO manager where SQLite silently auto-incremented `NULL` values in single-column `INTEGER PRIMARY KEY` columns (ROWID aliases) rather than raising an `IntegrityError`. An explicit null check now catches this case before writing. The bug affected 11 production entity and association tables (e.g. `core_eia__entity_plants`, `core_pudl__entity_utilities_pudl`); composite PKs and non-INTEGER single PKs are enforced normally by SQLite and were unaffected. See PR [!5124](<https://github.com/catalyst-cooperative/pudl/pull/5124> "GitHub Pull Request: catalyst-cooperative/pudl #5124").
- Updated FERC XBRL extraction to handle a new upstream behavior in which empty instant or duration tables are omitted from published filings. See PR [!5239](<https://github.com/catalyst-cooperative/pudl/pull/5239> "GitHub Pull Request: catalyst-cooperative/pudl #5239").

### Quality of Life Improvements

- **Reorganized the test suite from** `test/` **to** `tests/` with a three-tier layout that matches the existing Pixi tasks: `unit/` (fast, no data), `integration/` (software correctness against ETL outputs), and `validate/` (data quality on prebuilt outputs). The old `integration/etl_test.py` was dissolved into per-extractor files and a `dagster/pipeline_test.py`. New unit tests were added for MCOE asset checks, `no_null_rows`, `weighted_quantile`, and IO manager null-PK behavior. See PR [!5124](<https://github.com/catalyst-cooperative/pudl/pull/5124> "GitHub Pull Request: catalyst-cooperative/pudl #5124").
- **Separated dbt row count checks into a distinct** `pytest-validate-row-counts-nightly` *Pixi stage.*\* `check_row_counts_per_partition` is the most frequently failing dbt test; running it in its own stage produces a clearly labelled line in nightly Slack reports instead of failing the broader data validation stage, making failures easier to triage. The stage is automatically skipped outside of full ETL builds. See PR [!5124](<https://github.com/catalyst-cooperative/pudl/pull/5124> "GitHub Pull Request: catalyst-cooperative/pudl #5124").
- **Renamed the** `docker/` **directory to** `builds/` to better reflect that it contains all production build scripts and infrastructure, not just Docker-related files. See PR [!5124](<https://github.com/catalyst-cooperative/pudl/pull/5124> "GitHub Pull Request: catalyst-cooperative/pudl #5124").
- Updated `dbt_helper update-tables --schema` to ingest "human schema input files" (at `dbt/schema_inputs/**/schema.human.yml`) and generate the actual dbt-visible schema files automatically. This gives us clear separation between human and machine-generated schemas and allows us to add more machine-generated checks. See issue [\#5208](<https://github.com/catalyst-cooperative/pudl/issues/5208> "GitHub Issue: catalyst-cooperative/pudl #5208") and PRs [!5207](<https://github.com/catalyst-cooperative/pudl/pull/5207> "GitHub Pull Request: catalyst-cooperative/pudl #5207") and [!5228](<https://github.com/catalyst-cooperative/pudl/pull/5228> "GitHub Pull Request: catalyst-cooperative/pudl #5228").

### Major Dagster Project Refactor

We did a major overhaul of our Dagster configuration to bring it closer to the framework's current best-practice recommendations, and also to experiment with the new `dg` CLI and [Dagster agent skills](<https://github.com/dagster-io/skills>).

See issue [\#5066](<https://github.com/catalyst-cooperative/pudl/issues/5066> "GitHub Issue: catalyst-cooperative/pudl #5066") for an overview of the issues involved, including issues [\#5120](<https://github.com/catalyst-cooperative/pudl/issues/5120> "GitHub Issue: catalyst-cooperative/pudl #5120"), [\#5123](<https://github.com/catalyst-cooperative/pudl/issues/5123> "GitHub Issue: catalyst-cooperative/pudl #5123") and PRs [!5071](<https://github.com/catalyst-cooperative/pudl/pull/5071> "GitHub Pull Request: catalyst-cooperative/pudl #5071"), [!5124](<https://github.com/catalyst-cooperative/pudl/pull/5124> "GitHub Pull Request: catalyst-cooperative/pudl #5124"), [!5153](<https://github.com/catalyst-cooperative/pudl/pull/5153> "GitHub Pull Request: catalyst-cooperative/pudl #5153"). This refactor includes the following changes:

- **Replaced the custom \`\`pudl\_etl\`\` and \`\`ferc\_to\_sqlite\`\` CLI entry points** with Dagster's official `dg launch` tool. The old entry points assembled hand-crafted Dagster `run_config` dicts at runtime; `dg launch` reads YAML config files that are version-controlled alongside the code. Four packaged config files are provided: `dg_fast.yml`, `dg_full.yml`, `dg_pytest.yml`, and `dg_nightly.yml`. Pixi convenience tasks (`pudl-with-ferc-to-sqlite`, `pudl-with-ferc-to-sqlite-nightly`, `ferc-to-sqlite`) wrap the most common invocations. The integration test suite now runs the ETL via `dg launch` as a subprocess, so tests exercise exactly the same code path as production.
- **Consolidated the PUDL job graph.** The previous `etl_fast` and `etl_full` jobs were thin wrappers assembled at import time. These are replaced by three top-level jobs defined directly in `pudl.etl`: `ferc_to_sqlite` (raw FERC prerequisite databases only), `pudl` (the main PUDL ETL assuming those raw FERC databases already exist), and `pudl_with_ferc_to_sqlite` (end-to-end build in a single job). The FERC EQR pipeline is now the `ferceqr` job. Job selection and asset scoping is handled by `dg launch` config files rather than by code.
- **Switched to Dagster config YAML files** for all run configuration (what years to process, which datasets to include, resource settings). The settings flow is now: `dg launch --config some_dg.yml` → `pudl.resources.PudlEtlSettingsResource` loads a `pudl.settings.EtlSettings` object from a path declared in that YAML → individual assets and IO managers read from the injected `EtlSettings`. This replaces the old pattern of serializing Pydantic models to raw `run_config` dicts, which required keeping Dagster config schemas manually in sync with the Pydantic models.
- **Updated Dagster resources and IO managers to use Pydantic-native** [`dagster.ConfigurableResource`](<https://docs.dagster.io/api/dagster/resources/#dagster.ConfigurableResource>) **and** [`dagster.ConfigurableIOManager`](<https://docs.dagster.io/api/dagster/io-managers/#dagster.ConfigurableIOManager>) **base classes.** `pudl.workspace.datastore.DatastoreResource` and `pudl.workspace.datastore.ZenodoDoiSettingsResource` replace the legacy `@resource`-decorated functions; `pudl.io_managers.PudlMixedFormatIOManager`, `pudl.io_managers.FercDbfSqliteIOManager`, and `pudl.io_managers.FercXbrlSqliteIOManager` replace the legacy `@io_manager` wrappers. Resources now receive settings via Pydantic field injection rather than via [`dagster.build_init_resource_context`](<https://docs.dagster.io/api/dagster/resources/#dagster.build_init_resource_context>) config dicts.
- **Added FERC SQLite provenance tracking** via the new `pudl.ferc_sqlite_provenance` module. Each time a FERC SQLite asset materializes, it records a fingerprint as [`dagster.MaterializeResult`](<https://docs.dagster.io/api/dagster/assets/#dagster.MaterializeResult>) metadata: the Zenodo DOI of the source archive, the years included, and a hash of the ETL settings. When a downstream PUDL asset subsequently loads from that SQLite file, the IO manager checks the stored fingerprint against the current run's settings and raises a descriptive error if the DOIs, years, or settings are incompatible. This eliminates a class of silent correctness failures that occurred when stale FERC SQLite databases from a previous run were silently reused.
- **Replaced the \`\`disabled: true\`\` flag** in FERC-to-SQLite settings with `years: []` (empty list). An empty `years` list is unambiguous — "process zero years" — and eliminates the need for a separate boolean field that had to be checked in addition to the years list. The `disabled` flag has been removed from all settings classes and YAML config files; FERC 2, 6, and 60 DBF/XBRL configs that previously used `disabled: true` now use `years: []`.
- **Reorganized the integration test infrastructure** in `tests/conftest.py`. The old approach ran the PUDL ETL in-process using `execute_in_process`, which bypassed the standard `dg launch` entry point and required each test fixture to hand-assemble Dagster `run_config` dicts. All three FERC extraction fixtures and the `pudl_io_manager` fixture are replaced by a single `prebuilt_outputs` fixture that runs the full `pudl_with_ferc_to_sqlite` job via `dg launch` as a subprocess, with coverage collection appended to the existing test coverage report. A persistent [`dagster.DagsterInstance`](<https://docs.dagster.io/api/dagster/internals/#dagster.DagsterInstance>) fixture allows test code to read asset materialisation metadata written by that subprocess. Pytest CLI flags are renamed for clarity: `--live-dbs` → `--live-pudl-output`, `--tmp-data` → `--temp-pudl-input`, `--etl-settings` → `--dg-config`.
- Made [`pudl.dagster`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/index.html#pudl.dagster>) the canonical Dagster orchestration package while keeping [`pudl.definitions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/definitions.html#pudl.definitions>) as the stable `dg` code location entrypoint. As part of this boundary cleanup, Dagster-specific resources (including the FERC EQR deployment sensor and the FERC EQR partition definition) were consolidated under [`pudl.dagster`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/index.html#pudl.dagster>), older top-level Dagster compatibility exposure was removed, and internal imports and documentation were updated to use [`pudl.dagster`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/dagster/index.html#pudl.dagster>). See issue [\#5123](<https://github.com/catalyst-cooperative/pudl/issues/5123> "GitHub Issue: catalyst-cooperative/pudl #5123") and PR [!5124](<https://github.com/catalyst-cooperative/pudl/pull/5124> "GitHub Pull Request: catalyst-cooperative/pudl #5124").
- **Cleaned up several legacy package boundaries** that had accumulated over time. The `pudl.etl` package was removed after the Dagster refactor had already moved its substantive content elsewhere — what remained was foreign key validation and a continuity check helper that now live with the validation and asset-check code that actually uses them. The `pudl.convert` subpackage was an arbitrary grouping of two unrelated utilities; each was moved to the package that reflects what it actually does (extraction vs. documentation generation). The `pudl.validate` module grew into a subpackage to keep dbt orchestration, database integrity checks, and data quality utilities from being lumped together in a single file. See [\#5123](<https://github.com/catalyst-cooperative/pudl/issues/5123> "GitHub Issue: catalyst-cooperative/pudl #5123") and PR [!5124](<https://github.com/catalyst-cooperative/pudl/pull/5124> "GitHub Pull Request: catalyst-cooperative/pudl #5124").
- **Consolidated all CLI entry points under** `src/pudl/scripts/`. Previously, `pudl_datastore` lived inside the datastore module and `pudl_service_territories` lived inside the analysis module — logical homes for the underlying logic, but inconvenient for anyone trying to find all the command-line tools in one place. All scripts are now thin wrappers in `src/pudl/scripts/`, with heavy imports deferred so `--help` is fast (or... will be, once we thin out the monstrous top-level PUDL imports). `pudl_datastore` also gained a new `--all` flag to download every known dataset without having to enumerate them explicitly. A unit test enforces many of these CLI conventions going forward. See [\#5123](<https://github.com/catalyst-cooperative/pudl/issues/5123> "GitHub Issue: catalyst-cooperative/pudl #5123") and PR [!5124](<https://github.com/catalyst-cooperative/pudl/pull/5124> "GitHub Pull Request: catalyst-cooperative/pudl #5124").
- **Renamed the \`\`eia\_bulk\_elec\`\` module to \`\`eiaapi\_electricity\`\`** to match the naming of the underlying source. See [\#5123](<https://github.com/catalyst-cooperative/pudl/issues/5123> "GitHub Issue: catalyst-cooperative/pudl #5123") and PR [!5124](<https://github.com/catalyst-cooperative/pudl/pull/5124> "GitHub Pull Request: catalyst-cooperative/pudl #5124").
- **Standardized acronym capitalization in compound class names.** Classes that combined two acronyms (e.g. `FERC` + `SQLite`) were inconsistently named. They now follow the Python convention of treating each acronym as a single title-cased word, so `SQLite` becomes `Sqlite` when it appears mid-name (e.g. `FercDbfSqliteIOManager`). See [\#5123](<https://github.com/catalyst-cooperative/pudl/issues/5123> "GitHub Issue: catalyst-cooperative/pudl #5123") and PR [!5124](<https://github.com/catalyst-cooperative/pudl/pull/5124> "GitHub Pull Request: catalyst-cooperative/pudl #5124").
- **Renamed Pydantic settings classes from** `*Settings` **to** `*DataConfig` **and tightened container field names.** The old names were too vague — these classes define *which data gets processed*, not general application settings. The new names make that explicit and align with Dagster's own `Config` naming convention. The top-level `EtlSettings` is now `GlobalDataConfig`; `DatasetsSettings` (the PUDL job) is now `PudlDataConfig`; and field names on the container classes drop redundant suffixes (e.g. `ferc_to_sqlite_settings` → `ferc_to_sqlite`, `datasets` → `pudl`). The data config and Dagster config YAML files are updated to match. See PR [!5153](<https://github.com/catalyst-cooperative/pudl/pull/5153> "GitHub Pull Request: catalyst-cooperative/pudl #5153").

## v2026.4.0 (2026-04-09)

This is a monthly PUDL data release, primarily motivated by updating the EIA-860M monthly data through February 2026. As usual, it also includes all of the other changes that have accumulated on `main` since our last release.

This month, that means a substantial expansion of our USDA Rural Utilities Service (RUS) Forms 7 and 12 coverage, and additional validations and metadata cleanup as those tables stabilized. We addressed a few data quality issues, including fixes for FERC EQR, EIA-757A extraction, EIA-861 column naming, and duplicate utility ID mappings.

On the tooling and documentation side, PUDL now has a refreshed PyData-based docs theme, a new entity-resolution methodology page with Mermaid diagrams, an experimental standalone data deployment workflow, and several improvements to developer tooling and automation, including automated Zenodo DOI updates, more resilient docs checks, and new secret-scanning hooks. See below for all the details.

### New Data

#### RUS 7 & RUS 12

- Added de-normalized output tables for RUS 7 and RUS 12 as a follow up from [!5040](<https://github.com/catalyst-cooperative/pudl/pull/5040> "GitHub Pull Request: catalyst-cooperative/pudl #5040"). See [!5077](<https://github.com/catalyst-cooperative/pudl/pull/5077> "GitHub Pull Request: catalyst-cooperative/pudl #5077").
- Added last rounds of core and output tables from RUS Form 7 and 12. See [!5087](<https://github.com/catalyst-cooperative/pudl/pull/5087> "GitHub Pull Request: catalyst-cooperative/pudl #5087"), [!5091](<https://github.com/catalyst-cooperative/pudl/pull/5091> "GitHub Pull Request: catalyst-cooperative/pudl #5091") and [!5145](<https://github.com/catalyst-cooperative/pudl/pull/5145> "GitHub Pull Request: catalyst-cooperative/pudl #5145").

### Expanded Data Coverage

#### EIA-860M

- Updated EIA-860M with monthly data through February 2026. See [\#5148](<https://github.com/catalyst-cooperative/pudl/issues/5148> "GitHub Issue: catalyst-cooperative/pudl #5148") and [!5161](<https://github.com/catalyst-cooperative/pudl/pull/5161> "GitHub Pull Request: catalyst-cooperative/pudl #5161").

### Documentation

- We have a new look! As part of preparing to move our documentation from RTD to our own GitHub Pages site, we needed to switch our Sphinx theme from Furo to PyData, in order to take advantage of their version switcher feature. All pages are still there, no URLs have changed, but you may find familiar links in a different spot on the page than you are used to. The top nav bar has limited real estate so we have collected our docs into two groups:

  - Data Documentation now houses the data access, data dictionary, data source, and methodology pages
  - Development now houses the API reference, developer guide, contributing guide, and code of conduct

  See issue [\#4822](<https://github.com/catalyst-cooperative/pudl/issues/4822> "GitHub Issue: catalyst-cooperative/pudl #4822") and PR [!5057](<https://github.com/catalyst-cooperative/pudl/pull/5057> "GitHub Pull Request: catalyst-cooperative/pudl #5057") for more details.
- Added a [methodology page](<https://docs.catalyst.coop/pudl/en/zensical-preview/methodology/entity_resolution.html>) explaining how EIA entity harvesting reconciles inconsistently reported plant, utility, boiler, and generator attributes into normalized entity and yearly SCD tables. The docs now also support [Mermaid diagrams](<https://sphinxcontrib-mermaid-demo.readthedocs.io>) for illustrating pipeline behavior. See [!5108](<https://github.com/catalyst-cooperative/pudl/pull/5108> "GitHub Pull Request: catalyst-cooperative/pudl #5108").
- Fixed the data dictionary's Polars examples for public AWS-hosted Parquet access so they work without AWS credentials. See [!5171](<https://github.com/catalyst-cooperative/pudl/pull/5171> "GitHub Pull Request: catalyst-cooperative/pudl #5171").

### New Data Tests & Validations

- Validate that sub-components in [`core_rus7__yearly_energy_efficiency`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus7-yearly-energy-efficiency>), [`core_rus7__yearly_patronage_capital`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus7-yearly-patronage-capital>), [`core_rus7__yearly_power_requirements_electric_customers`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus7-yearly-power-requirements-electric-customers>), [`core_rus7__yearly_power_requirements_electric_sales`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus7-yearly-power-requirements-electric-sales>), [`core_rus7__yearly_statement_of_operations`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus7-yearly-statement-of-operations>) and [`core_rus12__yearly_statement_of_operations`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-yearly-statement-of-operations>) and their corresponding output tables sum to their reported totals. See [\#5039](<https://github.com/catalyst-cooperative/pudl/issues/5039> "GitHub Issue: catalyst-cooperative/pudl #5039") and [!5073](<https://github.com/catalyst-cooperative/pudl/pull/5073> "GitHub Pull Request: catalyst-cooperative/pudl #5073").
- Expanded validation coverage for newly added RUS Form 7 and 12 tables as the tables and their metadata stabilized. See [!5125](<https://github.com/catalyst-cooperative/pudl/pull/5125> "GitHub Pull Request: catalyst-cooperative/pudl #5125"), [!5131](<https://github.com/catalyst-cooperative/pudl/pull/5131> "GitHub Pull Request: catalyst-cooperative/pudl #5131"), and [!5138](<https://github.com/catalyst-cooperative/pudl/pull/5138> "GitHub Pull Request: catalyst-cooperative/pudl #5138").
- Modified schema checks so they can be applied to the largest tables, which have typically been excluded from these checks. See Issue [\#5022](<https://github.com/catalyst-cooperative/pudl/issues/5022> "GitHub Issue: catalyst-cooperative/pudl #5022") and PR [!5043](<https://github.com/catalyst-cooperative/pudl/pull/5043> "GitHub Pull Request: catalyst-cooperative/pudl #5043").

### Bug Fixes & Data Cleaning

- Fixed a bug in [`pudl.analysis.allocate_gen_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/allocate_gen_fuel.html#pudl.analysis.allocate_gen_fuel>) that caused [`out_eia923__monthly_generation_fuel_by_generator_energy_source`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia923-monthly-generation-fuel-by-generator-energy-source>) to incorrectly allocate generation and fuel consumption to retired generators. The previous logic identified "retiring" generators by checking whether any generation or fuel columns were non-null after the generation fuel table was merged in on prime mover and energy source code (not generator ID), so a retired generator sharing a PM/ESC combo with active generators at the same plant was incorrectly kept as active. The fix narrows the retiring-generator check to only the generator-level generation table column and also preserves retired generators whose PM/ESC combination is unique to them at the plant, enabling generator-level attribution of the reported fuel/generation. See [!4789](<https://github.com/catalyst-cooperative/pudl/pull/4789> "GitHub Pull Request: catalyst-cooperative/pudl #4789"). Thanks to [@grgmiller](<https://github.com/grgmiller> "GitHub User: grgmiller") for identifying this issue and making a PR!
- Fixed a FERC EQR transform bug that was incorrectly parsing non-date contract fields as datetimes, which caused several output columns to become entirely `NULL`. Also clarified and separated the `product_name` metadata descriptions and allowed values for [`core_ferceqr__contracts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-contracts>) and [`core_ferceqr__transactions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-transactions>) so their constraints match their distinct ENUM constraints as documented in [v3.5 of the FERC EQR data dictionary](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferceqr/ferceqr_data_dictionary_v35_2020-11-23.pdf>). See [!5085](<https://github.com/catalyst-cooperative/pudl/pull/5085> "GitHub Pull Request: catalyst-cooperative/pudl #5085").
- Fixed EIA-757A extraction so raw columns are renamed correctly into PUDL's standard naming conventions. See [\#4722](<https://github.com/catalyst-cooperative/pudl/issues/4722> "GitHub Issue: catalyst-cooperative/pudl #4722") and [!5107](<https://github.com/catalyst-cooperative/pudl/pull/5107> "GitHub Pull Request: catalyst-cooperative/pudl #5107").
- Removed approximately 200 duplicate PUDL utility IDs from `src/pudl/package_data/glue/utility_id_pudl.csv`, where a FERC or EIA utility was mapped to more than one PUDL ID. See [\#4988](<https://github.com/catalyst-cooperative/pudl/issues/4988> "GitHub Issue: catalyst-cooperative/pudl #4988") and [!5117](<https://github.com/catalyst-cooperative/pudl/pull/5117> "GitHub Pull Request: catalyst-cooperative/pudl #5117").
- Fixed some wonky column names in the EIA-861 `core_eia861__yearly_demand_side_management_ee_dr` table. See issue [\#5132](<https://github.com/catalyst-cooperative/pudl/issues/5132> "GitHub Issue: catalyst-cooperative/pudl #5132") and PR [!5135](<https://github.com/catalyst-cooperative/pudl/pull/5135> "GitHub Pull Request: catalyst-cooperative/pudl #5135").

### Quality of Life Improvements

- Added a new standalone data deployment workflow, `deploy-pudl.yml`. This is still in testing, but will allow us to separate deployment from builds, enabling deployment from an existing build and creating more modular and reusable infrastructure. See issue [\#5003](<https://github.com/catalyst-cooperative/pudl/issues/5003> "GitHub Issue: catalyst-cooperative/pudl #5003") and PR [!5016](<https://github.com/catalyst-cooperative/pudl/pull/5016> "GitHub Pull Request: catalyst-cooperative/pudl #5016").
- Moved large FERC1 category dicts to .yaml files to reduce LOC. See [\#4989](<https://github.com/catalyst-cooperative/pudl/issues/4989> "GitHub Issue: catalyst-cooperative/pudl #4989") and PR [!5023](<https://github.com/catalyst-cooperative/pudl/pull/5023> "GitHub Pull Request: catalyst-cooperative/pudl #5023"). Thanks to [@andbusch](<https://github.com/andbusch> "GitHub User: andbusch") for getting this in!
- Added a script and GitHub Actions workflow to automatically update Zenodo DOIs in package data for straightforward data-source refreshes. See [!5051](<https://github.com/catalyst-cooperative/pudl/pull/5051> "GitHub Pull Request: catalyst-cooperative/pudl #5051").
- Added environment variable controls for Sphinx docs builds: `PUDL_DOCS_KEEP_GENERATED_FILES` now preserves generated docs artifacts for debugging, and `PUDL_DOCS_DISABLE_INTERSPHINX` disables intersphinx lookups when needed (for example in CI docs checks to avoid external docs outages). See PR [!5095](<https://github.com/catalyst-cooperative/pudl/pull/5095> "GitHub Pull Request: catalyst-cooperative/pudl #5095").
- Added a fast `docs-check` Pixi task for validation-only Sphinx runs and updated the `pytest` GitHub Actions docs check job to use it, while leaving Read the Docs and GitHub Pages HTML builds unchanged. See PR [!5128](<https://github.com/catalyst-cooperative/pudl/pull/5128> "GitHub Pull Request: catalyst-cooperative/pudl #5128").
- Added a `docs-linkcheck` Pixi task and a separate manually triggered GitHub Actions workflow for experimenting with automated documentation link checking. See PR [!5128](<https://github.com/catalyst-cooperative/pudl/pull/5128> "GitHub Pull Request: catalyst-cooperative/pudl #5128").
- Switched repository tooling from `pre-commit` to `prek` and added `trufflehog` and `detect-secrets` hooks to help prevent secrets from being committed to the repository. See [!5141](<https://github.com/catalyst-cooperative/pudl/pull/5141> "GitHub Pull Request: catalyst-cooperative/pudl #5141").

## v2026.3.0 (2026-03-12)

This is a monthly PUDL data release, nominally aimed at updating the EIA-860M monthly data, but this month there's a lot of other brand new data along for the ride!

With the addition of the [`_core_eia923__yearly_emissions_control`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-eia923-yearly-emissions-control>) which describes installed emissions control equipment and its operation we've completed our initial coverage of EIA-923 Schedule 8. We've continued expanding our coverage of USDA Rural Utilities Service (RUS) Forms 7 and 12, and now have data source documentation pages for both forms.

On the tooling side, PUDL is now compatible with Dagster's official `dg` CLI, and a new DuckDB helper script makes it easy to compare local, nightly, and stable data builds during development. Data quality improvements include standardizing emissions control efficiency values from percentages to decimals, cleaning up missing measurement codes in EPA CEMS data, and uniformly adopting `report_date` across several EIA environmental equipment tables.

### Enhancements

- Renamed `core_eia923__monthly_fuel_receipts_costs` to [`core_eia923__fuel_receipts_costs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-fuel-receipts-costs>) as it is not aggregated monthly and does not belong with our other timeseries tables. Updated table description details for this and related tables to explain why receipts are not aggregated in this table, and how aggregation in the associated monthly and yearly tables affects the columns available and missingness handling. See [!5029](<https://github.com/catalyst-cooperative/pudl/pull/5029> "GitHub Pull Request: catalyst-cooperative/pudl #5029").

### New Data

#### EIA-923

- Added a new table derived from EIA-923 Schedule 8C describing installed emissions control equipment and its operation: [`_core_eia923__yearly_emissions_control`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-eia923-yearly-emissions-control>). With this table, we now have preliminary versions of all of EIA-923 Schedule 8. See issue [\#4081](<https://github.com/catalyst-cooperative/pudl/issues/4081> "GitHub Issue: catalyst-cooperative/pudl #4081") and PRs [!4668](<https://github.com/catalyst-cooperative/pudl/pull/4668> "GitHub Pull Request: catalyst-cooperative/pudl #4668"), [!5048](<https://github.com/catalyst-cooperative/pudl/pull/5048> "GitHub Pull Request: catalyst-cooperative/pudl #5048"). Thanks to [@alexclippinger](<https://github.com/alexclippinger> "GitHub User: alexclippinger") for working on this!

#### RUS 7

- Extracted the remaining RUS Form 7 tables, completing initial extraction of all RUS Form 7 data. Also standardized the extraction method across RUS Forms 7 and 12. See [\#5030](<https://github.com/catalyst-cooperative/pudl/issues/5030> "GitHub Issue: catalyst-cooperative/pudl #5030") and [!5031](<https://github.com/catalyst-cooperative/pudl/pull/5031> "GitHub Pull Request: catalyst-cooperative/pudl #5031").
- Transformed more RUS 7 tables. See PR [!5034](<https://github.com/catalyst-cooperative/pudl/pull/5034> "GitHub Pull Request: catalyst-cooperative/pudl #5034").

#### RUS 12

- Extracted the remaining RUS Form 12 tables, completing initial extraction of all RUS Form 12 data. See [\#4959](<https://github.com/catalyst-cooperative/pudl/issues/4959> "GitHub Issue: catalyst-cooperative/pudl #4959") and [!5031](<https://github.com/catalyst-cooperative/pudl/pull/5031> "GitHub Pull Request: catalyst-cooperative/pudl #5031").
- Transformed more RUS 12 tables. See [\#4886](<https://github.com/catalyst-cooperative/pudl/issues/4886> "GitHub Issue: catalyst-cooperative/pudl #4886"), PR [!5018](<https://github.com/catalyst-cooperative/pudl/pull/5018> "GitHub Pull Request: catalyst-cooperative/pudl #5018") and PR [!5034](<https://github.com/catalyst-cooperative/pudl/pull/5034> "GitHub Pull Request: catalyst-cooperative/pudl #5034").

### Expanded Data Coverage

#### EIA-860M

- Updated EIA-860M with monthly data through January 2026. See [\#5042](<https://github.com/catalyst-cooperative/pudl/issues/5042> "GitHub Issue: catalyst-cooperative/pudl #5042") and [!5044](<https://github.com/catalyst-cooperative/pudl/pull/5044> "GitHub Pull Request: catalyst-cooperative/pudl #5044").

### Documentation

- Fixed remaining tables with malformed summaries so they render starting with a complete sentence. Added checks to prevent future regressions. See [!5029](<https://github.com/catalyst-cooperative/pudl/pull/5029> "GitHub Pull Request: catalyst-cooperative/pudl #5029").
- Added data source documentation pages for [RUS Form 7](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/rus7.html>) and [RUS Form 12](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/rus12.html>). See [\#4889](<https://github.com/catalyst-cooperative/pudl/issues/4889> "GitHub Issue: catalyst-cooperative/pudl #4889") and [!5028](<https://github.com/catalyst-cooperative/pudl/pull/5028> "GitHub Pull Request: catalyst-cooperative/pudl #5028").
- Added direct links to table previews on the [PUDL Data Viewer](<https://data.catalyst.coop>) from PUDL data dictionary and data source documentation pages. See [!5047](<https://github.com/catalyst-cooperative/pudl/pull/5047> "GitHub Pull Request: catalyst-cooperative/pudl #5047").
- Replaced stale references to our use of `make` with current `pixi run` task commands. See PR [!5075](<https://github.com/catalyst-cooperative/pudl/pull/5075> "GitHub Pull Request: catalyst-cooperative/pudl #5075")

### New Data Tests & Validations

- Added an initial set of dbt data validations for the new RUS Form 7 and Form 12 tables. See [\#4887](<https://github.com/catalyst-cooperative/pudl/issues/4887> "GitHub Issue: catalyst-cooperative/pudl #4887"), [\#4888](<https://github.com/catalyst-cooperative/pudl/issues/4888> "GitHub Issue: catalyst-cooperative/pudl #4888") and [!5017](<https://github.com/catalyst-cooperative/pudl/pull/5017> "GitHub Pull Request: catalyst-cooperative/pudl #5017").
- Add dbt data validations that will flag emissions removal efficiencies outside the valid range 0.0-1.0 and emissions control equipment test dates from before 1950 or after the current year. See PR [!5048](<https://github.com/catalyst-cooperative/pudl/pull/5048> "GitHub Pull Request: catalyst-cooperative/pudl #5048").
- Normalized RUS-7 and RUS-12 borrower ID's, names and state in [`core_rus7__entity_borrowers`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus7-entity-borrowers>) and [`core_rus12__entity_borrowers`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-rus12-entity-borrowers>). See [\#5040](<https://github.com/catalyst-cooperative/pudl/issues/5040> "GitHub Issue: catalyst-cooperative/pudl #5040") and PR [!5056](<https://github.com/catalyst-cooperative/pudl/pull/5056> "GitHub Pull Request: catalyst-cooperative/pudl #5056").
- Added row count and data validation tests for the new RUS Form 12 tables introduced in [!5018](<https://github.com/catalyst-cooperative/pudl/pull/5018> "GitHub Pull Request: catalyst-cooperative/pudl #5018"). See [!5060](<https://github.com/catalyst-cooperative/pudl/pull/5060> "GitHub Pull Request: catalyst-cooperative/pudl #5060").

### Bug Fixes & Data Cleaning

- Set unknown `mass_measurement_code` values to `NULL` in [`core_epacems__hourly_emissions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epacems-hourly-emissions>) so the data conforms to the expected ENUM constraint. See [!5041](<https://github.com/catalyst-cooperative/pudl/pull/5041> "GitHub Pull Request: catalyst-cooperative/pudl #5041").
- Improved parsing of the poorly formatted `so2_test_date` column found in [`_core_eia923__yearly_fgd_operation_maintenance`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-eia923-yearly-fgd-operation-maintenance>). See PR [!5048](<https://github.com/catalyst-cooperative/pudl/pull/5048> "GitHub Pull Request: catalyst-cooperative/pudl #5048").
- Standardized emissions control equipment efficiencies to be stated as a decimal number between 0.0-1.0, rather than a percentage between 0-100. Removed misleading `_pct` column name suffixes on efficiency columns that had values between 0.0-1.0. See PR [!5048](<https://github.com/catalyst-cooperative/pudl/pull/5048> "GitHub Pull Request: catalyst-cooperative/pudl #5048").
- Standardized a few new environmental equipment tables from EIA to use `report_date` rather than `report_year` as their time dimension in anticipation of more deeply integrating them into PUDL. See issue [\#4741](<https://github.com/catalyst-cooperative/pudl/issues/4741> "GitHub Issue: catalyst-cooperative/pudl #4741") and PR [!5063](<https://github.com/catalyst-cooperative/pudl/pull/5063> "GitHub Pull Request: catalyst-cooperative/pudl #5063"). Affected tables include:

  - [`_core_eia923__yearly_byproduct_disposition`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-eia923-yearly-byproduct-disposition>)
  - [`_core_eia923__yearly_byproduct_expenses_and_revenues`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-eia923-yearly-byproduct-expenses-and-revenues>)
  - [`core_eia860__scd_emissions_control_equipment`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-emissions-control-equipment>)
  - [`out_eia860__yearly_emissions_control_equipment`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia860-yearly-emissions-control-equipment>)

### Quality of Life Improvements

- Added a DuckDB helper script (`devtools/duckdb/`) that generates a DuckDB file with views pointing at local, nightly, and stable PUDL Parquet outputs. This makes it easy to compare data versions during development and to use the [DuckDB UI](<https://duckdb.org/docs/stable/core_extensions/ui>) for column-level statistics and data inspection. See [!5015](<https://github.com/catalyst-cooperative/pudl/pull/5015> "GitHub Pull Request: catalyst-cooperative/pudl #5015").
- Improved schema enforcement for tables created with DuckDB by updating `Resource.to_duckdb_dtypes` to handle ENUM types, enabling FERC EQR tables produced with DuckDB to properly conform to their defined schema. See [!5027](<https://github.com/catalyst-cooperative/pudl/pull/5027> "GitHub Pull Request: catalyst-cooperative/pudl #5027").
- Made our raw spreadsheet extraction multi-assets and static table multi-assets subsettable for better ergonomics when selecting upstream asset dependencies using Dagster's `dg` CLI. See issue [\#5061](<https://github.com/catalyst-cooperative/pudl/issues/5061> "GitHub Issue: catalyst-cooperative/pudl #5061") and PR [!5062](<https://github.com/catalyst-cooperative/pudl/pull/5062> "GitHub Pull Request: catalyst-cooperative/pudl #5062").
- Adapted the PUDL project layout and configuration slightly in order to allow us to start using [dg: Dagster's official CLI tool](<https://docs.dagster.io/api/clis/dg-cli/dg-cli-reference>). See PR [!5075](<https://github.com/catalyst-cooperative/pudl/pull/5075> "GitHub Pull Request: catalyst-cooperative/pudl #5075").

## v2026.2.0 (2026-02-12)

This is a quarterly PUDL data release, and includes quarterly updates to data sources that are released continuously, like EIA-930, bulk EIA electricity API data, EPA CEMS hourly emissions and EIA-860M. This is also our first release of the FERC EQR company identifiers table, and tables from USDA's Rural Utility Service (RUS) forms 7 and 12, which collect financial and operational information about rural utilities in a manner similar to EIA Form 861 and FERC Form 1. FERC EQR data is now available for download, though in a slightly different location due to its scale. Along for the ride are improvements to accuracy, memory performance, and Zenodo handling. See below for all the details.

### New Data

#### RUS 7

- Extracted data for ten USDA RUS tables. See [\#4897](<https://github.com/catalyst-cooperative/pudl/issues/4897> "GitHub Issue: catalyst-cooperative/pudl #4897") and PR [!4906](<https://github.com/catalyst-cooperative/pudl/pull/4906> "GitHub Pull Request: catalyst-cooperative/pudl #4906").
- Transformed and published USDA RUS tables. See [\#4885](<https://github.com/catalyst-cooperative/pudl/issues/4885> "GitHub Issue: catalyst-cooperative/pudl #4885"), PR [!4939](<https://github.com/catalyst-cooperative/pudl/pull/4939> "GitHub Pull Request: catalyst-cooperative/pudl #4939"), PR [!4971](<https://github.com/catalyst-cooperative/pudl/pull/4971> "GitHub Pull Request: catalyst-cooperative/pudl #4971") and PR [!4974](<https://github.com/catalyst-cooperative/pudl/pull/4974> "GitHub Pull Request: catalyst-cooperative/pudl #4974").

#### RUS-12

- Extracted data for twelve USDA RUS tables. See [\#4900](<https://github.com/catalyst-cooperative/pudl/issues/4900> "GitHub Issue: catalyst-cooperative/pudl #4900") and PR [!4916](<https://github.com/catalyst-cooperative/pudl/pull/4916> "GitHub Pull Request: catalyst-cooperative/pudl #4916").
- Transformed and published USDA RUS tables. See [\#4901](<https://github.com/catalyst-cooperative/pudl/issues/4901> "GitHub Issue: catalyst-cooperative/pudl #4901"), PR [!4970](<https://github.com/catalyst-cooperative/pudl/pull/4970> "GitHub Pull Request: catalyst-cooperative/pudl #4970") and PR [!4979](<https://github.com/catalyst-cooperative/pudl/pull/4979> "GitHub Pull Request: catalyst-cooperative/pudl #4979").

#### FERC EQR

- Added the company identifiers (CID) table from EQR. See [\#4851](<https://github.com/catalyst-cooperative/pudl/issues/4851> "GitHub Issue: catalyst-cooperative/pudl #4851") and [!4967](<https://github.com/catalyst-cooperative/pudl/pull/4967> "GitHub Pull Request: catalyst-cooperative/pudl #4967"). Also, note that the actual FERC EQR data is available on [PUDL Viewer](<https://data.catalyst.coop/search?q=ferceqr>) as well as [on S3 for direct download](<https://docs.catalyst.coop/pudl/en/nightly/data_access.html#ferc-eqr-experimental>)

### Expanded Data Coverage

- Updated DOIs for the EIA-191 and EIA-757a (they pertain to natural gas) since we extract them, even though we don't process the data yet. This added 2 more years to the EIA-191 data. See PR [!4879](<https://github.com/catalyst-cooperative/pudl/pull/4879> "GitHub Pull Request: catalyst-cooperative/pudl #4879").

#### EPA CEMS

- Updated EPA CEMS hourly emissions data through December 2025. See [\#4986](<https://github.com/catalyst-cooperative/pudl/issues/4986> "GitHub Issue: catalyst-cooperative/pudl #4986") and [!4990](<https://github.com/catalyst-cooperative/pudl/pull/4990> "GitHub Pull Request: catalyst-cooperative/pudl #4990").

#### EIA-860M

- Updated EIA-860M with monthly data through December 2025. See [\#4983](<https://github.com/catalyst-cooperative/pudl/issues/4983> "GitHub Issue: catalyst-cooperative/pudl #4983") and [!4993](<https://github.com/catalyst-cooperative/pudl/pull/4993> "GitHub Pull Request: catalyst-cooperative/pudl #4993").

#### EIA-923

- Updated EIA-923 with monthly data through November 2025. See [\#4984](<https://github.com/catalyst-cooperative/pudl/issues/4984> "GitHub Issue: catalyst-cooperative/pudl #4984") and [!4993](<https://github.com/catalyst-cooperative/pudl/pull/4993> "GitHub Pull Request: catalyst-cooperative/pudl #4993").

#### EIA-930

- Updated EIA-930 data through December 2025. See [\#4985](<https://github.com/catalyst-cooperative/pudl/issues/4985> "GitHub Issue: catalyst-cooperative/pudl #4985") and [!4995](<https://github.com/catalyst-cooperative/pudl/pull/4995> "GitHub Pull Request: catalyst-cooperative/pudl #4995").

#### EIA Bulk Electricity API

- Updated the EIA Bulk Electricity data through November 2025. See [\#4987](<https://github.com/catalyst-cooperative/pudl/issues/4987> "GitHub Issue: catalyst-cooperative/pudl #4987") and PR [!5001](<https://github.com/catalyst-cooperative/pudl/pull/5001> "GitHub Pull Request: catalyst-cooperative/pudl #5001").

#### EIA-176

- Updated EIA-176 data through 2024. See [\#5000](<https://github.com/catalyst-cooperative/pudl/issues/5000> "GitHub Issue: catalyst-cooperative/pudl #5000") and [!5005](<https://github.com/catalyst-cooperative/pudl/pull/5005> "GitHub Pull Request: catalyst-cooperative/pudl #5005").

### Documentation

- Added a data source documentation page for the [FERC EQR](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferceqr.html>). See [\#4852](<https://github.com/catalyst-cooperative/pudl/issues/4852> "GitHub Issue: catalyst-cooperative/pudl #4852") and PR [!4879](<https://github.com/catalyst-cooperative/pudl/pull/4879> "GitHub Pull Request: catalyst-cooperative/pudl #4879").
- Added data access instructions for the [FERC EQR](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferceqr.html>) and created examples specific to our larger (\>1GB) and partitioned tables in the [PUDL Data Dictionary](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html>). See issues [\#4869](<https://github.com/catalyst-cooperative/pudl/issues/4869> "GitHub Issue: catalyst-cooperative/pudl #4869"), [\#4951](<https://github.com/catalyst-cooperative/pudl/issues/4951> "GitHub Issue: catalyst-cooperative/pudl #4951") and PR [!4958](<https://github.com/catalyst-cooperative/pudl/pull/4958> "GitHub Pull Request: catalyst-cooperative/pudl #4958"). Affected tables include:

  - [`core_epacems__hourly_emissions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epacems-hourly-emissions>)
  - [`core_ferceqr__contracts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-contracts>)
  - [`core_ferceqr__quarterly_identity`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-quarterly-identity>)
  - [`core_ferceqr__quarterly_index_pub`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-quarterly-index-pub>)
  - [`core_ferceqr__transactions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-transactions>)
  - [`out_vcerare__hourly_available_capacity_factor`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-vcerare-hourly-available-capacity-factor>)

### Bug Fixes & Data Cleaning

- We added an automatic script to help match FERC and EIA utilities with near-identical utility names as part of our ongoing data updates. As a result, we have matched an additional 115 utilities and resolved a small handful of cases where a FERC utility was mapped to more than one PUDL ID. Through this process, we also identified a bug that was resulting in us assigning the least common utility name and prime mover code to records to harvested EIA records when there were inconsistent values reported. Fixing this resulted in overall improved accuracy of the data. 3,650 utilities were reassigned names, resulting in approximately 150 additional matches to SEC 10K filings. 86 generators were reassigned prime mover codes, resulting in re-allocated net generation. See [\#1317](<https://github.com/catalyst-cooperative/pudl/issues/1317> "GitHub Issue: catalyst-cooperative/pudl #1317"), [\#4934](<https://github.com/catalyst-cooperative/pudl/issues/4934> "GitHub Issue: catalyst-cooperative/pudl #4934") and [\#4913](<https://github.com/catalyst-cooperative/pudl/issues/4913> "GitHub Issue: catalyst-cooperative/pudl #4913"), as well as PR [!4975](<https://github.com/catalyst-cooperative/pudl/pull/4975> "GitHub Pull Request: catalyst-cooperative/pudl #4975").

### Performance Improvements

- Improved memory performance of EIA-930 by translating transforms to use `duckdb`.

### Quality of Life Improvements

- Consolidated local and remote Zenodo cache management under a single API that uses the high-level abstraction of the `upath.UPath` class. See issue [\#4860](<https://github.com/catalyst-cooperative/pudl/issues/4860> "GitHub Issue: catalyst-cooperative/pudl #4860") and PR [!4870](<https://github.com/catalyst-cooperative/pudl/pull/4870> "GitHub Pull Request: catalyst-cooperative/pudl #4870").
- Pulled the list of Zenodo DOIs that define the raw input data used by PUDL out into a stand-alone settings file, rather than hard-coding them in the PUDL Datastore module. This makes the DOIs more easily accessible for use in other contexts, such as when calculating the GitHub Actions cache hash. Also made the GitHub Actions cache more lenient, so that if it misses on an exact cache key, it will just download the most recent cache of inputs. This should reduce the amount of data we need to download to run the CI on GitHub and speed things up slightly. It also means we can be more selective about when the `zenodo-cache-sync` workflow is run. Now it is only triggered when the `zenodo_dois.yml` file is changed, not any time the Datastore module is changed. See issue [\#4494](<https://github.com/catalyst-cooperative/pudl/issues/4494> "GitHub Issue: catalyst-cooperative/pudl #4494") and PR [!4870](<https://github.com/catalyst-cooperative/pudl/pull/4870> "GitHub Pull Request: catalyst-cooperative/pudl #4870").
- Modernized the `datapackage.json` metadata stored on Zenodo for the [Census DP1](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/censusdp1tract.html>) data source, enabling the removal of a special case in the Datastore that only existed to deal with very old archive metadata. See PR [!4879](<https://github.com/catalyst-cooperative/pudl/pull/4879> "GitHub Pull Request: catalyst-cooperative/pudl #4879").
- Data source documentation pages now display the source data concept DOI with a link to the archive on Zenodo. See PR [!4879](<https://github.com/catalyst-cooperative/pudl/pull/4879> "GitHub Pull Request: catalyst-cooperative/pudl #4879").
- Made a change to the Datastore that allows it to obtain metadata from a `datapackage.json` file stored on Zenodo, even if the data referenced by the data package is stored on GCS, as is the case with FERC EQR. See the [FERC EQR archive on Zenodo](<https://doi.org/10.5281/zenodo.18251901>) as an example. See PR [!4879](<https://github.com/catalyst-cooperative/pudl/pull/4879> "GitHub Pull Request: catalyst-cooperative/pudl #4879").
- Added handling to [`pudl.transform.classes.StringCategories`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/transform/classes.html#pudl.transform.classes.StringCategories>) so that the `categories` key of transform params can be specified as a Path to a YAML file. This will make it possible to include large categorization sets without the params Python files becoming unwieldy. See PR [!4978](<https://github.com/catalyst-cooperative/pudl/pull/4978> "GitHub Pull Request: catalyst-cooperative/pudl #4978").

## v2026.1.0 (2026-01-14)

This is a regular monthly data release, primarily intended to ensure that PUDL has the most up-to-date EIA-860M data. Along for the ride are the initial ETL for FERC EQR data, changes to the build system, and nicer units on a few columns.

### Application, not Library

From now on we will treat PUDL like an application rather than a library that other projects are expected to install as a package and depend on. There's no change in the licensing or openness of the project -- this is just a technical evolution. Explicitly treating PUDL like a standalone application will make it easier for us to do releases and ensure that we have a reproducible environment. The packages which we've been distributing on PyPI and `conda-forge` have also had major dependency resolution issues for a while now.

It's also been our experience that almost all users want the data, not the pipeline. The backend is primarily of interest to Catalyst developers and open source contributors, who will continue to work within the development environment. See [Development Setup](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/dev_setup.html>) for instructions on how to set it up. See PR [!4871](<https://github.com/catalyst-cooperative/pudl/pull/4871> "GitHub Pull Request: catalyst-cooperative/pudl #4871") for where many of these changes were made.

- We are no longer publishing PUDL releases as packages on [PyPI](<https://pypi.org/project/catalystcoop.pudl/>) or [conda-forge](<https://anaconda.org/channels/conda-forge/packages/catalystcoop.pudl/overview>).
- Instead, PUDL will need to be installed from source, and is expected to be run in a locked environment, and not specified as a normal dependency in other projects.
- Tagged PUDL releases (corresponding to each of our data releases) will still be archived automatically on [Zenodo](<https://doi.org/10.5281/zenodo.3404014>) as well as on our [GitHub Releases page](<https://github.com/catalyst-cooperative/pudl/releases>).
- PUDL data releases will continue to be distributed through a variety of channels. See [Data Access](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html>) for the details.

### Enhancements

### New Data

- Added a new ETL for FERC EQR data, as well as associated infrastructure for running the job and publishing outputs, which can be found at `s3://pudl.catalyst.coop/ferceqr`. There are 4 new tables which are produced by this ETL including, [`core_ferceqr__quarterly_identity`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-quarterly-identity>), [`core_ferceqr__contracts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-contracts>), [`core_ferceqr__quarterly_index_pub`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-quarterly-index-pub>), and [`core_ferceqr__transactions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferceqr-transactions>). Due to the size of this data, the tables are split into a set of parquet files partitioned by year-quarter, and cannot be downloaded as a single file like other PUDL tables.

### Expanded Data Coverage

#### EIA-860M

- Updated EIA-860M with monthly data through November 2025. See [!4903](<https://github.com/catalyst-cooperative/pudl/pull/4903> "GitHub Pull Request: catalyst-cooperative/pudl #4903").

### New Data Tests & Validations

### Bug Fixes & Data Cleaning

- Standardized `max_steam_flow_1000_lbs_per_hour` to `max_steam_flow_lbs_per_hour`. Units changed to "lbs\_per\_hour" and rounded to nearest 100 lbs in the [`core_eia860__scd_boilers`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-boilers>) and [`out_eia__yearly_boilers`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-boilers>) tables. See issue [\#4301](<https://github.com/catalyst-cooperative/pudl/issues/4301> "GitHub Issue: catalyst-cooperative/pudl #4301") and PR [!4810](<https://github.com/catalyst-cooperative/pudl/pull/4810> "GitHub Pull Request: catalyst-cooperative/pudl #4810").
- Standardized `steam_load_1000_lbs` to `steam_load_lbs`. Units changed to "lbs" in the [`core_epacems__hourly_emissions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epacems-hourly-emissions>) table. See issue [\#4301](<https://github.com/catalyst-cooperative/pudl/issues/4301> "GitHub Issue: catalyst-cooperative/pudl #4301") and PR [!4810](<https://github.com/catalyst-cooperative/pudl/pull/4810> "GitHub Pull Request: catalyst-cooperative/pudl #4810").
- Corrected incorrect column mappings in [`core_eia861__yearly_reliability`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-reliability>) and `raw_eia861__frame` that were introduced for 2024 data during the EIA-861 2024 data update. See [\#4907](<https://github.com/catalyst-cooperative/pudl/issues/4907> "GitHub Issue: catalyst-cooperative/pudl #4907") and [!4908](<https://github.com/catalyst-cooperative/pudl/pull/4908> "GitHub Pull Request: catalyst-cooperative/pudl #4908").

### Performance Improvements

### Quality of Life Improvements

- Switched from caching Zenodo archives in GCS to AWS S3, using our free and public AWS Open Data Registry bucket at `s3://pudl.catalyst.coop/zenodo`. This will make it easier for open source contributors to run continuous integration tests, since no cloud credentials are required to download the raw data from S3, and they will not be subject to the flakiness of the Zenodo API. It will also allow us to access the raw PUDL inputs and associated metadata in environments where we may not easily be able to authenticate to GCS, such as Read The Docs. This was partly an attempt to mitigate the Error 429 "too many requests" responses we have started getting from Zenodo, described in [\#4856](<https://github.com/catalyst-cooperative/pudl/issues/4856> "GitHub Issue: catalyst-cooperative/pudl #4856"). See PR [!4857](<https://github.com/catalyst-cooperative/pudl/pull/4857> "GitHub Pull Request: catalyst-cooperative/pudl #4857"). This should also address the timeouts and new data download failures that came up in issue [\#4675](<https://github.com/catalyst-cooperative/pudl/issues/4675> "GitHub Issue: catalyst-cooperative/pudl #4675").
- We've overhauled some of our tooling:

  - Instead of using `conda` or `mamba` / `micromamba` to manage dependencies we've switched to [Pixi](<https://pixi.prefix.dev/>)
  - The venerable `setuptools` has been replaced with [Hatch](<https://hatch.pypa.io/latest/>)
  - `setuptools_scm` has been replaced with [hatch-vcs](<https://github.com/ofek/hatch-vcs>)
  - Our `make` targets have been converted into [Pixi tasks](<https://pixi.prefix.dev/latest/workspace/advanced_tasks/>)

  See issues [\#4604](<https://github.com/catalyst-cooperative/pudl/issues/4604> "GitHub Issue: catalyst-cooperative/pudl #4604"), [\#4872](<https://github.com/catalyst-cooperative/pudl/issues/4872> "GitHub Issue: catalyst-cooperative/pudl #4872") and PR [!4871](<https://github.com/catalyst-cooperative/pudl/pull/4871> "GitHub Pull Request: catalyst-cooperative/pudl #4871") for more details.

## v2025.12.1 (2025-12-13)

This is a monthly release primarily intended to update the generators reporting in EIA-860M, with some other minor improvements coming along for the ride. These include another new EIA Form 176 natural gas disposition table, and experimental access to the FERC XBRL derived databases using DuckDB. Details below.

> [!NOTE]
>
> There was a misconfiguration in the build for `v2025.12.0` that prevented it from deploying.

### Enhancements

- We are experimenting with distributing the XBRL-derived databases for FERC Forms 1, 2, 6, 60, and 714 using [DuckDB](<https://duckdb.org/docs/stable/>), which (unlike SQLite) can be queried remotely when stored in a cloud bucket. This will also let us provide access to this relatively raw but complete FERC data through the [PUDL Data Viewer](<https://data.catalyst.coop>). Note that the XBRL data only covers 2021 to the present. For links and an access example, see [Querying the raw FERC DuckDB files](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html#access-raw-ferc-duckdb>). See PR [!4782](<https://github.com/catalyst-cooperative/pudl/pull/4782> "GitHub Pull Request: catalyst-cooperative/pudl #4782") for this change, which is mostly implemented in the 1.7.x releases of our [FERC XBRL Extractor](<https://github.com/catalyst-cooperative/ferc-xbrl-extractor/releases>).

### New Data

#### EIA-176

Thanks to open source contributions from [SwitchBox](<https://switch.box>) and funding from the [NSF POSE program](<https://new.nsf.gov/funding/opportunities/pose-pathways-enable-open-source-ecosystems>) we continue to bring in more EIA natural gas data.

- Added [`core_eia176__yearly_gas_disposition`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia176-yearly-gas-disposition>), which contains cleaned company-wide natural gas disposition data from Part 6B of the EIA-176 survey. See [\#4708](<https://github.com/catalyst-cooperative/pudl/issues/4708> "GitHub Issue: catalyst-cooperative/pudl #4708") and [!4765](<https://github.com/catalyst-cooperative/pudl/pull/4765> "GitHub Pull Request: catalyst-cooperative/pudl #4765"). Thanks to [@MeadBarrel](<https://github.com/MeadBarrel> "GitHub User: MeadBarrel")!

### Expanded Data Coverage

#### EIA-860M

- Updated EIA-860M with monthly data through October 2025. See [!4788](<https://github.com/catalyst-cooperative/pudl/pull/4788> "GitHub Pull Request: catalyst-cooperative/pudl #4788").

#### EIA-861

- Added EIA-861 re-released final release data from 2024. See [\#4826](<https://github.com/catalyst-cooperative/pudl/issues/4826> "GitHub Issue: catalyst-cooperative/pudl #4826") and PR [!4827](<https://github.com/catalyst-cooperative/pudl/pull/4827> "GitHub Pull Request: catalyst-cooperative/pudl #4827").

#### FERC Form 6

- Updated to using the [latest archive of FERC Form 6](<https://zenodo.org/records/17119798>) to capture a few late revisions. See PR [!4784](<https://github.com/catalyst-cooperative/pudl/pull/4784> "GitHub Pull Request: catalyst-cooperative/pudl #4784").

### New Data Tests & Validations

- Added dbt data validations to check the uniqueness of natural primary keys in tables where some elements of the primary key contain `NULL` values, preventing them from being used explicitly as primary keys in SQLite. This only covers tables where we had already explicitly identified the natural primary key in our metadata notes. See PR [!4811](<https://github.com/catalyst-cooperative/pudl/pull/4811> "GitHub Pull Request: catalyst-cooperative/pudl #4811").

### Bug Fixes

- Improve the retry logic we use when uploading a PUDL data release to Zenodo: Catch common transient error status codes and retry the upload instead of continuing as if nothing had gone wrong. When retrying, restart the upload from the beginning of the file rather than uploading a zero-length file. Previously both types of errors (missing files and zero-length files) were only caught through manual inspection of draft data releases. See issue [\#4290](<https://github.com/catalyst-cooperative/pudl/issues/4290> "GitHub Issue: catalyst-cooperative/pudl #4290") and PR [!4778](<https://github.com/catalyst-cooperative/pudl/pull/4778> "GitHub Pull Request: catalyst-cooperative/pudl #4778").
- Remove row with plant ID 68815 and generator ID `GAPPV` that was erroneously included in the 2024 from the EIA-860 generators data. See [\#4769](<https://github.com/catalyst-cooperative/pudl/issues/4769> "GitHub Issue: catalyst-cooperative/pudl #4769") and PR [!4824](<https://github.com/catalyst-cooperative/pudl/pull/4824> "GitHub Pull Request: catalyst-cooperative/pudl #4824").

### Performance Improvements

- Reduced peak memory usage for [`core_eia860m__changelog_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860m-changelog-generators>) from 22GB to 16GB. See issue [\#4686](<https://github.com/catalyst-cooperative/pudl/issues/4686> "GitHub Issue: catalyst-cooperative/pudl #4686") and PR [!4707](<https://github.com/catalyst-cooperative/pudl/pull/4707> "GitHub Pull Request: catalyst-cooperative/pudl #4707").

### Quality of Life Improvements

- Added `balancing_authority_code_eia` and `balancing_authority_name_eia` to the set of plant-level attributes that are merged into the denormalized [`out_eia__monthly_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-monthly-generators>) and [`out_eia__yearly_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-generators>) tables, as multiple users have requested them. Most recently [@sam-hostetter](<https://github.com/sam-hostetter> "GitHub User: sam-hostetter") in issue [\#4772](<https://github.com/catalyst-cooperative/pudl/issues/4772> "GitHub Issue: catalyst-cooperative/pudl #4772"). See [!4776](<https://github.com/catalyst-cooperative/pudl/pull/4776> "GitHub Pull Request: catalyst-cooperative/pudl #4776").
- Decouple the publication of Zenodo data releases from the nightly and release builds by creating a `zenodo-data-release` GitHub Actions workflow that can create a new archive of a PUDL data release from nightly or stable build outputs. This should reduce the idle capacity and runtime of our nightly build VM significantly, and also allow us to retry Zenodo release uploads when Zenodo flakes out. The nightly and release builds will now trigger the `zenodo-data-release` workflow using `curl` and the GitHub API. See issue [\#4775](<https://github.com/catalyst-cooperative/pudl/issues/4775> "GitHub Issue: catalyst-cooperative/pudl #4775") and PR [!4778](<https://github.com/catalyst-cooperative/pudl/pull/4778> "GitHub Pull Request: catalyst-cooperative/pudl #4778").
- Disabled the distribution of build outputs to S3/GCS during `workflow_dispatch` builds since these uploads are pretty robust, they slow down the build, we delete the outputs right after uploading them, and there are egress fees associated with sending the data to S3. Build artifacts are still uploaded to `gs://builds.catalyst.coop`. See PR [!4778](<https://github.com/catalyst-cooperative/pudl/pull/4778> "GitHub Pull Request: catalyst-cooperative/pudl #4778").
- Reduced the size of our nightly build VM to 8 CPUs & 64GB RAM since that configuration works again after our performance improvements, and it's cheaper and not that much slower than the bigger VM. See [!4778](<https://github.com/catalyst-cooperative/pudl/pull/4778> "GitHub Pull Request: catalyst-cooperative/pudl #4778").
- Replaced `fgd_sorbent_consumption_1000_tons` with `fgd_sorbent_consumption_tons` and changed units, consumption tons, to be rounded to nearest 100 tons in the [`_core_eia923__yearly_fgd_operation_maintenance`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-eia923-yearly-fgd-operation-maintenance>) table. See issue [\#4301](<https://github.com/catalyst-cooperative/pudl/issues/4301> "GitHub Issue: catalyst-cooperative/pudl #4301") and PR [!4426](<https://github.com/catalyst-cooperative/pudl/pull/4426> "GitHub Pull Request: catalyst-cooperative/pudl #4426").

## v2025.11.0 (2025-11-13)

This is a quarterly PUDL data release, and includes final 2024 data for a number of annually reported EIA forms, as well as quarterly updates to data sources that are released more continuously, like EIA-930, bulk EIA electricity API data, EPA CEMS hourly emissions and EIA-860M. We're also beginning to integrate natural gas data, and have made some performance improvements that will hopefully make it easier for contributors run the full ETL locally. See below for all the details.

### New Data

#### EIA-176

Thanks to open source contributions from [SwitchBox](<https://switch.box>) and funding from the [NSF POSE program](<https://new.nsf.gov/funding/opportunities/pose-pathways-enable-open-source-ecosystems>) that helps us support outside contributors, we're beginning to integrate natural gas data into PUDL, starting with the [EIA Form 176](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia176.html>). Follow the sub-issues listed in issue [\#4693](<https://github.com/catalyst-cooperative/pudl/issues/4693> "GitHub Issue: catalyst-cooperative/pudl #4693") to track our progress.

- Added [`core_eia176__yearly_gas_disposition_by_consumer`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia176-yearly-gas-disposition-by-consumer>), which contains cleaned natural gas disposition data from Part 6 of EIA-176. Thanks to [@MeadBarrel](<https://github.com/MeadBarrel> "GitHub User: MeadBarrel") for all your work on this. See issues [\#4694](<https://github.com/catalyst-cooperative/pudl/issues/4694> "GitHub Issue: catalyst-cooperative/pudl #4694"), [\#4709](<https://github.com/catalyst-cooperative/pudl/issues/4709> "GitHub Issue: catalyst-cooperative/pudl #4709") and PRs [!4737](<https://github.com/catalyst-cooperative/pudl/pull/4737> "GitHub Pull Request: catalyst-cooperative/pudl #4737"), [!4721](<https://github.com/catalyst-cooperative/pudl/pull/4721> "GitHub Pull Request: catalyst-cooperative/pudl #4721"), [!4728](<https://github.com/catalyst-cooperative/pudl/pull/4728> "GitHub Pull Request: catalyst-cooperative/pudl #4728").

### Discontinued Data

#### NREL ATB for Electricity

Sadly, no update to [NREL's Annual Technology Baseline for Electricity](<https://atb.nlr.gov/electricity/2024/index>) has been published for 2025. Historically this dataset has been updated in the summer, and would be integrated into PUDL's Q3 release. It seems as if it may have been quietly discontinued or at least deprioritized. We will continue to check for updates and integrate them if they become available. If you know of alternative public sources for this kind of forward-looking electricity sector cost projections, please let us know!

### Expanded Data Coverage

#### Census PEP

- Expanded geocodes to include vintages for each year from 2011-2024. See issue [\#4637](<https://github.com/catalyst-cooperative/pudl/issues/4637> "GitHub Issue: catalyst-cooperative/pudl #4637") and PR [!4665](<https://github.com/catalyst-cooperative/pudl/pull/4665> "GitHub Pull Request: catalyst-cooperative/pudl #4665").

#### EIA AEO

- Added economic projections from the 2025 AEO. See issue [\#4591](<https://github.com/catalyst-cooperative/pudl/issues/4591> "GitHub Issue: catalyst-cooperative/pudl #4591") and PR [!4631](<https://github.com/catalyst-cooperative/pudl/pull/4631> "GitHub Pull Request: catalyst-cooperative/pudl #4631").

#### EIA-860M

- Updated EIA-860M with monthly data through September 2025. See [\#4698](<https://github.com/catalyst-cooperative/pudl/issues/4698> "GitHub Issue: catalyst-cooperative/pudl #4698") and [!4706](<https://github.com/catalyst-cooperative/pudl/pull/4706> "GitHub Pull Request: catalyst-cooperative/pudl #4706").

#### EIA-861

- Added EIA-861 final release data from 2024. See [\#4648](<https://github.com/catalyst-cooperative/pudl/issues/4648> "GitHub Issue: catalyst-cooperative/pudl #4648") and PR [!4672](<https://github.com/catalyst-cooperative/pudl/pull/4672> "GitHub Pull Request: catalyst-cooperative/pudl #4672").

#### EIA-923

- Updated EIA-923 with final release data from 2024 and 2025 data through August. See PR [!4641](<https://github.com/catalyst-cooperative/pudl/pull/4641> "GitHub Pull Request: catalyst-cooperative/pudl #4641"), [\#4699](<https://github.com/catalyst-cooperative/pudl/issues/4699> "GitHub Issue: catalyst-cooperative/pudl #4699") and [!4706](<https://github.com/catalyst-cooperative/pudl/pull/4706> "GitHub Pull Request: catalyst-cooperative/pudl #4706").

#### EIA-930

- Updated EIA-930 with data published through the end of October 2025. See [\#4719](<https://github.com/catalyst-cooperative/pudl/issues/4719> "GitHub Issue: catalyst-cooperative/pudl #4719") and PR [!4743](<https://github.com/catalyst-cooperative/pudl/pull/4743> "GitHub Pull Request: catalyst-cooperative/pudl #4743").

#### EIA Bulk Electricity API

- Updated the EIA Bulk Electricity API data to include data published through the beginning of November 2025. See [\#4724](<https://github.com/catalyst-cooperative/pudl/issues/4724> "GitHub Issue: catalyst-cooperative/pudl #4724") and PR [!4725](<https://github.com/catalyst-cooperative/pudl/pull/4725> "GitHub Pull Request: catalyst-cooperative/pudl #4725").

#### EPA/CAMD-EIA Crosswalk

- Updated EPA/CAMD-EIA crosswalk through 2024. See PR [!4749](<https://github.com/catalyst-cooperative/pudl/pull/4749> "GitHub Pull Request: catalyst-cooperative/pudl #4749").

#### EPA CEMS

- Updated EPA CEMS hourly emissions data through September 2025. See [\#4723](<https://github.com/catalyst-cooperative/pudl/issues/4723> "GitHub Issue: catalyst-cooperative/pudl #4723") and [!4733](<https://github.com/catalyst-cooperative/pudl/pull/4733> "GitHub Pull Request: catalyst-cooperative/pudl #4733").

#### FERC Form 1

- Updated FERC Form 1 2024 data to include late respondents. See [!4747](<https://github.com/catalyst-cooperative/pudl/pull/4747> "GitHub Pull Request: catalyst-cooperative/pudl #4747").

### Documentation

- Added data source pages for:

  - [EIA Annual Energy Outlook (AEO)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eiaaeo.html>); see issue [\#4371](<https://github.com/catalyst-cooperative/pudl/issues/4371> "GitHub Issue: catalyst-cooperative/pudl #4371") and PR [!4660](<https://github.com/catalyst-cooperative/pudl/pull/4660> "GitHub Pull Request: catalyst-cooperative/pudl #4660").
  - [EIA Form 176 – Annual Report of Natural and Supplemental Gas Supply and Disposition](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia176.html>); see issue [\#4696](<https://github.com/catalyst-cooperative/pudl/issues/4696> "GitHub Issue: catalyst-cooperative/pudl #4696") and PR [!4746](<https://github.com/catalyst-cooperative/pudl/pull/4746> "GitHub Pull Request: catalyst-cooperative/pudl #4746").

### Bug Fixes

- Fixed a bug where the EIA-930 subregion data from 2018-07-01 to 2019-01-01 was being dropped. See PR [!4731](<https://github.com/catalyst-cooperative/pudl/pull/4731> "GitHub Pull Request: catalyst-cooperative/pudl #4731").

### Dev Tooling

- As part of a performance push, we added some tools for quick memory profiling of asset materialization. See issue [\#4619](<https://github.com/catalyst-cooperative/pudl/issues/4619> "GitHub Issue: catalyst-cooperative/pudl #4619") and PR [!4655](<https://github.com/catalyst-cooperative/pudl/pull/4655> "GitHub Pull Request: catalyst-cooperative/pudl #4655").
- We are no longer relying on Dask dataframes for processing data larger than memory. We've started using [Polars](<https://pola.rs>) and [DuckDB](<https://duckdb.org>) instead. For now this primarily affects the very large [EPA Hourly Continuous Emission Monitoring System (CEMS)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) dataset, but we anticipate using these tools in other contexts to address performance bottlenecks. See issue [\#4663](<https://github.com/catalyst-cooperative/pudl/issues/4663> "GitHub Issue: catalyst-cooperative/pudl #4663") and PR [!4676](<https://github.com/catalyst-cooperative/pudl/pull/4676> "GitHub Pull Request: catalyst-cooperative/pudl #4676") for the conversion of EPA CEMS from Dask to Polars.
- We also added `devtools/check_against_nightly.py` to quickly compare local Parquet outputs with those from the nightly builds.

## v2025.10.0 (2025-10-14)

This is a regular monthly data release, primarily intended to ensure that PUDL has the most up-to-date EIA-860M data. It also happens to include final EIA-860 data for 2024, and some newly integrated EIA-923 financial data and PHMSA natural gas data. See below for details.

### Expanded Data Coverage

#### EIA-860

- Updated EIA-860 with final release data from 2024. See issue [\#4616](<https://github.com/catalyst-cooperative/pudl/issues/4616> "GitHub Issue: catalyst-cooperative/pudl #4616") and PR [!4617](<https://github.com/catalyst-cooperative/pudl/pull/4617> "GitHub Pull Request: catalyst-cooperative/pudl #4617").

#### EIA-860M

- Updated EIA-860M monthly generator report with newly published data for August of 2025. See issue [\#4639](<https://github.com/catalyst-cooperative/pudl/issues/4639> "GitHub Issue: catalyst-cooperative/pudl #4639") and PR [!4638](<https://github.com/catalyst-cooperative/pudl/pull/4638> "GitHub Pull Request: catalyst-cooperative/pudl #4638").

#### Re-introduce 88888 and 99999 utility\_id\_eia

These values, representing redacted values and state aggregates, were intentionally dropped from eia923 and eia861 due to primary key and data inconsistency issues. We're adding them back in! See [\#808](<https://github.com/catalyst-cooperative/pudl/issues/808> "GitHub Issue: catalyst-cooperative/pudl #808") and PR [!4291](<https://github.com/catalyst-cooperative/pudl/pull/4291> "GitHub Pull Request: catalyst-cooperative/pudl #4291").

### New Data

#### PHMSA

- Added eight transformed table containing annual data from PHMSA natural gas distributors from 1970 to the present. Note that these containing mostly numeric values are named as `_core` - indicating that these tables have not been fully cleaned and validated. We've published these tables to make the 50+ years of PHMSA data we've extracted and mapped available for others to use and for contributors to more easily improve incrementally. See [\#3770](<https://github.com/catalyst-cooperative/pudl/issues/3770> "GitHub Issue: catalyst-cooperative/pudl #3770") and [!4005](<https://github.com/catalyst-cooperative/pudl/pull/4005> "GitHub Pull Request: catalyst-cooperative/pudl #4005").
- The first cleaned table, `core_phmsagas__distribution_operators` has been added to our PUDL database. Thanks to [@seeess1](<https://github.com/seeess1> "GitHub User: seeess1") for all of your work on this!

#### EIA-923

- Thanks to contributions from [@alexclippinger](<https://github.com/alexclippinger> "GitHub User: alexclippinger"), we've added cleaned EIA923 Schedule 8B Financial Information to the PUDL database as [`_core_eia923__yearly_byproduct_expenses_and_revenues`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-eia923-yearly-byproduct-expenses-and-revenues>). Once harvested, this table will be replaced with a well-normalized version of the same data, but it is being published in this form until then. See [\#4099](<https://github.com/catalyst-cooperative/pudl/issues/4099> "GitHub Issue: catalyst-cooperative/pudl #4099") and [\#2448](<https://github.com/catalyst-cooperative/pudl/issues/2448> "GitHub Issue: catalyst-cooperative/pudl #2448"), and [!4636](<https://github.com/catalyst-cooperative/pudl/pull/4636> "GitHub Pull Request: catalyst-cooperative/pudl #4636").

### Documentation

- Added data source pages for:

  - [Population Estimates Program's (PEP) Federal Information Processing Series (FIPS) Codes](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/censuspep.html>); see issue [\#4375](<https://github.com/catalyst-cooperative/pudl/issues/4375> "GitHub Issue: catalyst-cooperative/pudl #4375") and PR [!4622](<https://github.com/catalyst-cooperative/pudl/pull/4622> "GitHub Pull Request: catalyst-cooperative/pudl #4622").
  - [U.S. Securities and Exchange Commission (SEC) Form 10-K](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/sec10k.html>); see issue [\#4329](<https://github.com/catalyst-cooperative/pudl/issues/4329> "GitHub Issue: catalyst-cooperative/pudl #4329"), [\#4347](<https://github.com/catalyst-cooperative/pudl/issues/4347> "GitHub Issue: catalyst-cooperative/pudl #4347") and PR [!4562](<https://github.com/catalyst-cooperative/pudl/pull/4562> "GitHub Pull Request: catalyst-cooperative/pudl #4562").

### New Data Tests & Data Validations

- After investigating some modest discrepancies between our imputed hourly electricity demand and prior work by [@truggles](<https://github.com/truggles> "GitHub User: truggles") & [@awongel](<https://github.com/awongel> "GitHub User: awongel"), we're removing the "EXPERIMENTAL" warning label that we had on those tables. See [our discussion about the imputation results in the PUDL Examples repo](<https://github.com/catalyst-cooperative/pudl-examples/pull/10>). The [associated notebook is available on Kaggle](<https://www.kaggle.com/code/catalystcooperative/06-pudl-imputed-electricity-demand>)

  This relates to the PUDL imputed demand values in following tables:

  - [`out_eia930__hourly_operations`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia930-hourly-operations>)
  - [`out_eia930__hourly_subregion_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia930-hourly-subregion-demand>)
  - [`out_eia930__hourly_aggregated_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia930-hourly-aggregated-demand>)

### Deprecations

- We have finally shut down our long-suffering [Datasette](<https://datasette.io>) deployment, but are still working on achieiving feature parity in the new [PUDL Data Viewer](<https://data.catalyst.coop>). We have [an epic tracking our progress](<https://github.com/catalyst-cooperative/eel-hole/issues/36>). See issue [\#4481](<https://github.com/catalyst-cooperative/pudl/issues/4481> "GitHub Issue: catalyst-cooperative/pudl #4481") and PR [!4605](<https://github.com/catalyst-cooperative/pudl/pull/4605> "GitHub Pull Request: catalyst-cooperative/pudl #4605") for the removal of Datasette references within the main PUDL repo.

## v2025.9.1 (2025-09-05)

> [!NOTE]
>
> There was an issue with the `v2025.9.0` release process and that tag was deleted.

This is a monthly release primarily focused on updating the EIA-860M, with other incremental changes coming along for the ride. A couple of things to be aware of:

- [@mfripp](<https://github.com/mfripp> "GitHub User: mfripp") identified a bug in how we were constructing detailed utility asset/liability and income/expense tables from FERC Form 1. This has been partially addressed, but the fix needs to be applied to a couple of additional tables. See [\#4593](<https://github.com/catalyst-cooperative/pudl/issues/4593> "GitHub Issue: catalyst-cooperative/pudl #4593") to track our progress.
- We are now producing GeoParquet outputs for tables that contain spatial data. This is a great new feature! But also potentially a breaking change, depending on what tools you've been using to read our Parquet outputs. [GeoPandas](<https://geopandas.org/>) and [DuckDB's spatial extension](<https://duckdb.org/docs/stable/core_extensions/spatial/overview.html>) both work well.

### Enhancements

#### Geospatial outputs with GeoParquet

We've started producing [GeoParquet](<https://geoparquet.org/>) outputs that include explicit geometries for use with [GeoPandas](<https://geopandas.org/>) and other mapping and geospatial analysis packages. See [`geopandas.read_parquet`](<https://geopandas.org/en/stable/docs/reference/api/geopandas.read_parquet.html#geopandas.read_parquet>) for documentation on how to read them. We've also tested it with the [DuckDB Spatial extension](<https://duckdb.org/docs/stable/core_extensions/spatial/overview.html>). This is still experimental and there are only a handful of tables that currently include geometries, but we hope to apply it more widely in the future for any tables with geospatial information. See PR [!4546](<https://github.com/catalyst-cooperative/pudl/pull/4546> "GitHub Pull Request: catalyst-cooperative/pudl #4546").

We've started by writing the [Census DP1 – Profile of General Demographic Characteristics](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/censusdp1tract.html>) state, county, and tract level data out as GeoParquet files, so they can be used alongside the other Parquet data without needing to read the Census DP1 SQLite DB. This will allow us to point our [Kaggle (and other) notebooks](<https://www.kaggle.com/catalystcooperative/code>) that make maps directly at the Parquet files in S3 rather than depending on the (somewhat chonky) [Kaggle PUDL dataset](<https://www.kaggle.com/datasets/catalystcooperative/pudl-project>). For now the only tables with a valid `geometry` column are:

- [`out_censusdp1tract__states`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-censusdp1tract-states>)
- [`out_censusdp1tract__counties`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-censusdp1tract-counties>)
- [`out_censusdp1tract__tracts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-censusdp1tract-tracts>)
- [`out_ferc714__georeferenced_respondents`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-georeferenced-respondents>)

### Expanded Data Coverage

#### EIA-860M

- Updated EIA-860M monthly generator report with newly published data for July of 2025. See issue [\#4590](<https://github.com/catalyst-cooperative/pudl/issues/4590> "GitHub Issue: catalyst-cooperative/pudl #4590") and PR [!4594](<https://github.com/catalyst-cooperative/pudl/pull/4594> "GitHub Pull Request: catalyst-cooperative/pudl #4594").

#### FERC Form 1

- Updated FERC Form 1 2024 data to include late respondents. See [!4630](<https://github.com/catalyst-cooperative/pudl/pull/4630> "GitHub Pull Request: catalyst-cooperative/pudl #4630").

#### FERC Forms 2, 6 and 60

- Updated our extraction of FERC Forms 2, 6, and 60 to raw SQLite databases to include late respondents. See [!4630](<https://github.com/catalyst-cooperative/pudl/pull/4630> "GitHub Pull Request: catalyst-cooperative/pudl #4630").

### Quality of Life Improvements

- We updated [our Kaggle notebooks](<https://www.kaggle.com/catalystcooperative/code>) to read PUDL data from our [AWS Open Data Registry](<https://registry.opendata.aws/catalyst-cooperative-pudl/>) S3 bucket instead of relying on the [PUDL Kaggle Dataset](<https://www.kaggle.com/datasets/catalystcooperative/pudl-project>), since copying all of the PUDL data into the notebook workspace was taking more than 5 minutes, which made it frustrating for users to get started working with the data. This also means it should be easier to run the notebooks locally (in an appropriate Python environment) since the data doesn't need to be present locally. The notebooks are also pushed to our [PUDL Examples GitHub repo](<https://github.com/catalyst-cooperative/pudl-examples/>). See issue [\#4381](<https://github.com/catalyst-cooperative/pudl/issues/4381> "GitHub Issue: catalyst-cooperative/pudl #4381").
- When running `dbt_helper update-tables` without the `--clobber` flag, existing schema tests, descriptions and other metadata are now preserved. Furthermore, the `--update` flag has been removed, with the default schema update logic behaving as follows: if columns are added or removed, updates are allowed to pass. However, if any metadata is removed, such as tests or descriptions, the update fails unless `--clobber` is used. See issue [\#4466](<https://github.com/catalyst-cooperative/pudl/issues/4466> "GitHub Issue: catalyst-cooperative/pudl #4466") and PR [!4525](<https://github.com/catalyst-cooperative/pudl/pull/4525> "GitHub Pull Request: catalyst-cooperative/pudl #4525").

### Bug Fixes

- Stopped nulling values in columns with ENUM constraints when the value was not found in the ENUM. Previously we logged a warning, and now it will raise an error. There were a couple of trivial cases in which we were losing values that violated the constraints, but nothing serious. See PR [!4548](<https://github.com/catalyst-cooperative/pudl/pull/4548> "GitHub Pull Request: catalyst-cooperative/pudl #4548").
- Fixed a user identified bug within the [`out_ferc1__yearly_detailed_income_statements`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-income-statements>) table unnecessarily dropping records. See PR [!4580](<https://github.com/catalyst-cooperative/pudl/pull/4580> "GitHub Pull Request: catalyst-cooperative/pudl #4580").

### Documentation

- Added data source pages for:

  - [EIA Bulk API Data](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eiaapi.html>); see issue [\#4372](<https://github.com/catalyst-cooperative/pudl/issues/4372> "GitHub Issue: catalyst-cooperative/pudl #4372") and PR [!4567](<https://github.com/catalyst-cooperative/pudl/pull/4567> "GitHub Pull Request: catalyst-cooperative/pudl #4567").

## v2025.8.0 (2025-08-14)

This is a regular quarterly release of PUDL. It includes new 2024 annual updates for a number of datasets (FERC Forms 2, 6, 60, & 714), and a minor update to the 2024 FERC Form 1 data that includes late filings & revisions. It also includes year-to-date updates for the monthly and quarterly datasets, including EIA-860M, EIA-923, EIA-930, and the EPA CEMS hourly emissions. There were also a number of data processing bug fixes and data usability improvements. See the full notes below for details.

### New Data

- Thanks to contributions from [@alexclippinger](<https://github.com/alexclippinger> "GitHub User: alexclippinger"), we've added cleaned EIA923 Schedule 8A Byproduct Disposition to the PUDL database as [`_core_eia923__yearly_byproduct_disposition`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-eia923-yearly-byproduct-disposition>). Once harvested, this table will be replaced with a well-normalized version of the same data, but it is being published in this form until then. See [\#4100](<https://github.com/catalyst-cooperative/pudl/issues/4100> "GitHub Issue: catalyst-cooperative/pudl #4100") and [\#2448](<https://github.com/catalyst-cooperative/pudl/issues/2448> "GitHub Issue: catalyst-cooperative/pudl #2448"), and [!4502](<https://github.com/catalyst-cooperative/pudl/pull/4502> "GitHub Pull Request: catalyst-cooperative/pudl #4502").

### Expanded Data Coverage

#### EIA-860M

- Updated EIA-860M monthly generator report with newly published data for May and June of 2025. See issue [\#4379](<https://github.com/catalyst-cooperative/pudl/issues/4379> "GitHub Issue: catalyst-cooperative/pudl #4379") and PR [!4536](<https://github.com/catalyst-cooperative/pudl/pull/4536> "GitHub Pull Request: catalyst-cooperative/pudl #4536").

#### EIA-923

- Added EIA-923 data through May 2025. See [\#4516](<https://github.com/catalyst-cooperative/pudl/issues/4516> "GitHub Issue: catalyst-cooperative/pudl #4516") and [!4538](<https://github.com/catalyst-cooperative/pudl/pull/4538> "GitHub Pull Request: catalyst-cooperative/pudl #4538").

#### EIA-930

- Updated EIA-930 data published up through the beginning of August 2025. See [\#4517](<https://github.com/catalyst-cooperative/pudl/issues/4517> "GitHub Issue: catalyst-cooperative/pudl #4517") and PR [!4523](<https://github.com/catalyst-cooperative/pudl/pull/4523> "GitHub Pull Request: catalyst-cooperative/pudl #4523").

#### EIA Bulk Electricity API

- Updated the EIA Bulk Electricity data to include data published up through the beginning of August 2025. See [\#4519](<https://github.com/catalyst-cooperative/pudl/issues/4519> "GitHub Issue: catalyst-cooperative/pudl #4519") and PR [!4523](<https://github.com/catalyst-cooperative/pudl/pull/4523> "GitHub Pull Request: catalyst-cooperative/pudl #4523").

#### EPA CEMS

- Added EPA CEMS data through June 2025. See [\#4518](<https://github.com/catalyst-cooperative/pudl/issues/4518> "GitHub Issue: catalyst-cooperative/pudl #4518") and [!4531](<https://github.com/catalyst-cooperative/pudl/pull/4531> "GitHub Pull Request: catalyst-cooperative/pudl #4531").

#### FERC Form 1

- Updated FERC Form 1 2024 data to include late respondents. See [\#4493](<https://github.com/catalyst-cooperative/pudl/issues/4493> "GitHub Issue: catalyst-cooperative/pudl #4493") and [!4507](<https://github.com/catalyst-cooperative/pudl/pull/4507> "GitHub Pull Request: catalyst-cooperative/pudl #4507").

#### FERC Forms 2, 6 and 60

- Updated our extraction of FERC Forms 2, 6, and 60 to raw SQLite databases to include 2024 data. See [\#4418](<https://github.com/catalyst-cooperative/pudl/issues/4418> "GitHub Issue: catalyst-cooperative/pudl #4418") and [!4433](<https://github.com/catalyst-cooperative/pudl/pull/4433> "GitHub Pull Request: catalyst-cooperative/pudl #4433").

#### FERC Form 714

- Integrated 2024 data for FERC Form 714. See issue [\#4409](<https://github.com/catalyst-cooperative/pudl/issues/4409> "GitHub Issue: catalyst-cooperative/pudl #4409") and PR [!4530](<https://github.com/catalyst-cooperative/pudl/pull/4530> "GitHub Pull Request: catalyst-cooperative/pudl #4530").

#### PHMSA Gas Data

- Extracted 2023 and 2024 PHMSA distribution and transmission data to raw assets. This data is not currently published to the PUDL database. See [\#4449](<https://github.com/catalyst-cooperative/pudl/issues/4449> "GitHub Issue: catalyst-cooperative/pudl #4449") and [!4470](<https://github.com/catalyst-cooperative/pudl/pull/4470> "GitHub Pull Request: catalyst-cooperative/pudl #4470").
- Extracted 1970 through 1989 PHMSA transmission data to raw assets. This data is not currently published to the PUDL database. See [\#3290](<https://github.com/catalyst-cooperative/pudl/issues/3290> "GitHub Issue: catalyst-cooperative/pudl #3290") and [!4500](<https://github.com/catalyst-cooperative/pudl/pull/4500> "GitHub Pull Request: catalyst-cooperative/pudl #4500").

### Quality of Life Improvements

- The output of `dbt_helper update-tables` now conforms to the format that our pre-commit hooks expect, reducing annoying back-and-forth and diffs. See [\#4119](<https://github.com/catalyst-cooperative/pudl/issues/4119> "GitHub Issue: catalyst-cooperative/pudl #4119") and [!4401](<https://github.com/catalyst-cooperative/pudl/pull/4401> "GitHub Pull Request: catalyst-cooperative/pudl #4401").
- Improved behavior of `dbt_helper` when interacting with row count test definitions as well as updating the row counts stored in dbt seed tables: the logic for writing a new table dbt schema no longer includes automatically adding a row count test. Also, the logic for updating row counts now depends on whether a test has been defined in the dbt schema, whether any existing row counts for that table are present in the seed table, as well as user provided settings such as `--clobber`.
- Stopped running code checks in CI when only the documentation has changed. See issue [\#4410](<https://github.com/catalyst-cooperative/pudl/issues/4410> "GitHub Issue: catalyst-cooperative/pudl #4410") and PR [!4429](<https://github.com/catalyst-cooperative/pudl/pull/4429> "GitHub Pull Request: catalyst-cooperative/pudl #4429").
- Added `utility_id_ferc1_dbf` and `utility_id_ferc1_xbrl` columns into all ferc1 output tables. See [\#4365](<https://github.com/catalyst-cooperative/pudl/issues/4365> "GitHub Issue: catalyst-cooperative/pudl #4365") and PR [!4528](<https://github.com/catalyst-cooperative/pudl/pull/4528> "GitHub Pull Request: catalyst-cooperative/pudl #4528").

### Bug Fixes

- Fixed bug in how we were labeling the `data_maturity` of EIA-923. See issue [\#4328](<https://github.com/catalyst-cooperative/pudl/issues/4328> "GitHub Issue: catalyst-cooperative/pudl #4328") and PR [!4392](<https://github.com/catalyst-cooperative/pudl/pull/4392> "GitHub Pull Request: catalyst-cooperative/pudl #4392").
- Fixed bug in how we were repairing a misfiled EIA code in [`core_ferc714__respondent_id`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-respondent-id>). See issue [\#4439](<https://github.com/catalyst-cooperative/pudl/issues/4439> "GitHub Issue: catalyst-cooperative/pudl #4439") and PR [!4497](<https://github.com/catalyst-cooperative/pudl/pull/4497> "GitHub Pull Request: catalyst-cooperative/pudl #4497").
- Fixed bug in how we were removing duplicates in [`core_eia923__monthly_generation`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation>) resulting in \~400 more records in this table over several years. See details in PR [!4538](<https://github.com/catalyst-cooperative/pudl/pull/4538> "GitHub Pull Request: catalyst-cooperative/pudl #4538")

### Documentation

- Migrated table description metadata into new format; see epic [\#4358](<https://github.com/catalyst-cooperative/pudl/issues/4358> "GitHub Issue: catalyst-cooperative/pudl #4358") for issues & PRs for all source groups.

  - This included renaming two of the preliminarily published `_core` tables to better conform with our table naming conventions. Table `_core_eia923__cooling_system_information` is now [`_core_eia923__monthly_cooling_system_information`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-eia923-monthly-cooling-system-information>) and `_core_eia923__fgd_operation_maintenance` is now [`_core_eia923__yearly_fgd_operation_maintenance`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-eia923-yearly-fgd-operation-maintenance>). See [!4422](<https://github.com/catalyst-cooperative/pudl/pull/4422> "GitHub Pull Request: catalyst-cooperative/pudl #4422").
- Added data source pages for:

  - [EPA CAMD to EIA Power Sector Data Crosswalk](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacamd_eia.html>); see issue [\#4376](<https://github.com/catalyst-cooperative/pudl/issues/4376> "GitHub Issue: catalyst-cooperative/pudl #4376") and PR [!4403](<https://github.com/catalyst-cooperative/pudl/pull/4403> "GitHub Pull Request: catalyst-cooperative/pudl #4403")

### New Tests and Data Validations

#### EIA-930 and FERC-714 Hourly Imputed Demand

Added checks which ensure that *only* hourly electricity demand values which are flagged for imputation change significantly from their reported values before and after the imputation. Check that the missingness of various columns in the hourly reported demand and imputed demand are within expected ranges. Explicitly flag years of which are dropped due to insufficient data for meaningful imputation with `BAD_YEAR`. Affected tables include [`out_eia930__hourly_operations`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia930-hourly-operations>), [`out_eia930__hourly_subregion_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia930-hourly-subregion-demand>), and [`out_ferc714__hourly_planning_area_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-hourly-planning-area-demand>). See PR [!4334](<https://github.com/catalyst-cooperative/pudl/pull/4334> "GitHub Pull Request: catalyst-cooperative/pudl #4334").

#### Check for entirely null column-years

Previously we had a data validation check that ensured there were no entirely null columns applied to a handful of tables. Such columns were typically the result of typos or failures to update column names, or application of an incompatible dtype, e.g. casting an uncleaned column containing Y or N to `boolean`. A similar check has been implemented in our dbt data validation checks and is now applied to all tables. See issue [\#4105](<https://github.com/catalyst-cooperative/pudl/issues/4105> "GitHub Issue: catalyst-cooperative/pudl #4105") and PR [!4382](<https://github.com/catalyst-cooperative/pudl/pull/4382> "GitHub Pull Request: catalyst-cooperative/pudl #4382"). As a result of more broadly applying this check, we found and fixed a few data quality and column naming issues resulting in minor changes to the database schema:

- `id_dc_coupled_tightly` was renamed to `is_dc_coupled_tightly` (typo).
- `switch_operating` was consolidated with the existing `can_switch_when_operating` column found in the multi-fuel generator tables.
- The `model_tax_credit_case_nrelatb` column had its allowable enumerated values corrected, resulting in real non-null contents. See PR [!4384](<https://github.com/catalyst-cooperative/pudl/pull/4384> "GitHub Pull Request: catalyst-cooperative/pudl #4384").
- Three previously entirely null `boolean` columns in the multifuel generator table now contain real values, they are: `can_fuel_switch`, `has_regulatory_limits`, and `can_cofire_oil_and_gas`.

Unusual patterns of null values were identified and investigated in issue [\#4407](<https://github.com/catalyst-cooperative/pudl/issues/4407> "GitHub Issue: catalyst-cooperative/pudl #4407") with some additional explanations added in PR [!4442](<https://github.com/catalyst-cooperative/pudl/pull/4442> "GitHub Pull Request: catalyst-cooperative/pudl #4442").

## v2025.7.0 (2025-07-03)

This release integrates early release annual 2024 data for the EIA Forms 860 and 923, as well as fresh EIA-860M monthly data. It also includes a few small bug-fixes, some of which result in minor changes to the database schema. It also removes the deprecated `PudlTabl` output management class.

We are experimenting a new **monthly** release schedule for PUDL, to keep the EIA-860M data as fresh as possible. This is the first of those monthly releases.

### New Data

#### EIA AEO

- Extracted table 2 from the EIA Annual Energy Outlook 2023, which includes future projections for energy use through the year 2050 across a variety of scenarios. Integrated a subset of available table 2 series as a new core table:

  - `core_eiaaeo__yearly_projected_energy_use_by_sector_and_type` contains projected energy use for the commercial, electric power, industrial, residential, and transportation sectors across different fuels and electricity modes. See [\#4228](<https://github.com/catalyst-cooperative/pudl/issues/4228> "GitHub Issue: catalyst-cooperative/pudl #4228") and [!4273](<https://github.com/catalyst-cooperative/pudl/pull/4273> "GitHub Pull Request: catalyst-cooperative/pudl #4273").

### Expanded Data Coverage

#### EIA-860

- Added EIA-860 early release data from 2024. See [\#4323](<https://github.com/catalyst-cooperative/pudl/issues/4323> "GitHub Issue: catalyst-cooperative/pudl #4323") and PR [!4332](<https://github.com/catalyst-cooperative/pudl/pull/4332> "GitHub Pull Request: catalyst-cooperative/pudl #4332").

#### EIA-860M

- Added EIA-860M data from April 2025. See [\#4324](<https://github.com/catalyst-cooperative/pudl/issues/4324> "GitHub Issue: catalyst-cooperative/pudl #4324") and PR [!4332](<https://github.com/catalyst-cooperative/pudl/pull/4332> "GitHub Pull Request: catalyst-cooperative/pudl #4332").

#### EIA-923

- Added EIA-923 early release data from 2024 and monthly data from March 2025. See [\#4325](<https://github.com/catalyst-cooperative/pudl/issues/4325> "GitHub Issue: catalyst-cooperative/pudl #4325") and PR [!4332](<https://github.com/catalyst-cooperative/pudl/pull/4332> "GitHub Pull Request: catalyst-cooperative/pudl #4332").

### Bug Fixes

- Fixed a number of typos in our documentation and codebase, which resulted in renaming `synchronized_transmission_grid` in [`core_eia860__scd_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators>), [`out_eia__monthly_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-monthly-generators>), and [`out_eia__yearly_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-generators>). See issue [\#3783](<https://github.com/catalyst-cooperative/pudl/issues/3783> "GitHub Issue: catalyst-cooperative/pudl #3783") and [!4355](<https://github.com/catalyst-cooperative/pudl/pull/4355> "GitHub Pull Request: catalyst-cooperative/pudl #4355").

#### VCE RARE

- Standardized `place_name` using data from the latest Census PEP vintage, found in `_core_censuspep__yearly_geocodes`. See issue [\#3914](<https://github.com/catalyst-cooperative/pudl/issues/3914> "GitHub Issue: catalyst-cooperative/pudl #3914") and PR [!4319](<https://github.com/catalyst-cooperative/pudl/pull/4319> "GitHub Pull Request: catalyst-cooperative/pudl #4319").

### Deprecations

- After more than a year of deprecation warnings, we've removed the `PudlTabl` output management class, and have stopped distributing a handful of tables that were only around to allow the behavior of that class to be maintained. See issues [\#3215](<https://github.com/catalyst-cooperative/pudl/issues/3215> "GitHub Issue: catalyst-cooperative/pudl #3215"), [\#2911](<https://github.com/catalyst-cooperative/pudl/issues/2911> "GitHub Issue: catalyst-cooperative/pudl #2911") and PR [!4316](<https://github.com/catalyst-cooperative/pudl/pull/4316> "GitHub Pull Request: catalyst-cooperative/pudl #4316").
- Undeploy superset, given that we are going with Marimo for our usage metrics dashboards, and the Eel Hole for publicly facing data access. See PR [!4353](<https://github.com/catalyst-cooperative/pudl/pull/4353> "GitHub Pull Request: catalyst-cooperative/pudl #4353").

### Quality of Life Improvements

- We've added a new sub-command to `dbt_helper` - `dbt_helper validate`. This lets you run validation tests for a selection of DBT models and also see what the failing outputs are, instead of doing a bunch of digging after the fact.
- We've added a new devtool in `devtools/materialize_to_parquet.py` - this lets you export and share assets that were previously not persisted to Parquet, such as `raw` assets that have been extracted but not cleaned. Run `./materialize_to_parquet --help` from within the `devtools` directory for details. See [!4320](<https://github.com/catalyst-cooperative/pudl/pull/4320> "GitHub Pull Request: catalyst-cooperative/pudl #4320").

### New Tests

- Added a validation pipeline for our EIA-930 hourly demand imputation. This pipeline will perform imputation on a set of values which did not require imputation, so there is ground truth data to compare against. It will then compute the percent error for all of these imputed values against the reported data. This metric is checked during nightly builds and will result in an error if it ever drifts too high.

## v2025.5.0 (2025-05-20)

This is our regular quarterly PUDL data release for 2025Q2. It includes sub-annual updates to the EIA-860M, EIA-923, EIA-930, EIA bulk electricity API, and EPA CEMS datasets. It also includes preliminary 2024 data for FERC Form 1 (integrated into PUDL) and FERC Forms 2, 6, and 60 (as stand-alone SQLite databases). The VCE RARE hourly county-level renewable energy generation curves have been extended back to cover 2014-2018.

This release also includes new imputed versions of the FERC-714 and EIA-930 hourly demand curves with missing values filled in and a better organized version of the SEC 10-K company ownership data. Note that work on the demand imputations and SEC 10-K data is ongoing.

All federal data was archived from the publishing agencies on May 1st, 2025.

### Upcoming Deprecations

- Due to the growing size of PUDL database, we are no longer updating our [Datasette deployment](<https://data.catalyst.coop>) and that URL will soon begin redirecting users to the [PUDL Data Viewer](<https://data.catalyst.coop>). You can track our progress toward feature parity with the old Datasette deployment in [this issue](<https://github.com/catalyst-cooperative/eel-hole/issues/36>).
- When we complete the migration of our data validation tests to the `dbt` framework, we will remove the deprecated `pudl.output.pudltabl.PudlTabl` output class. This will also happen before our next quarterly release.

### New Data

#### FERC 714

- We refactored our timseries imputation functions to be more generalized and reusable, so they can be applied to electricity demand curves from both FERC-714 and EIA-930, as well as other time series data in the future. This resulted in some minor changes to the imputation results. See issue [\#4112](<https://github.com/catalyst-cooperative/pudl/issues/4112> "GitHub Issue: catalyst-cooperative/pudl #4112") and PR [!4113](<https://github.com/catalyst-cooperative/pudl/pull/4113> "GitHub Pull Request: catalyst-cooperative/pudl #4113").
- Added the table [`out_ferc714__hourly_planning_area_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-hourly-planning-area-demand>), which contains an imputed version of demand. Previously these imputed values were not being distributed directly, and fed into the [`out_ferc714__hourly_estimated_state_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-hourly-estimated-state-demand>) table.

#### EIA-930

Work on producing EIA-930 demand curves suitable for use in electricity system modeling is being done in collaboration with [@awongel](<https://github.com/awongel> "GitHub User: awongel") at [Carnegie Science](<https://carnegiescience.edu>), with support from [GridLab](<https://gridlab.org>). See issue [\#4083](<https://github.com/catalyst-cooperative/pudl/issues/4083> "GitHub Issue: catalyst-cooperative/pudl #4083") for a list of related issues.

- Added the table [`out_eia930__hourly_subregion_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia930-hourly-subregion-demand>), which contains an imputed version of subregion demand. See issues [\#4124](<https://github.com/catalyst-cooperative/pudl/issues/4124> "GitHub Issue: catalyst-cooperative/pudl #4124"), [\#4136](<https://github.com/catalyst-cooperative/pudl/issues/4136> "GitHub Issue: catalyst-cooperative/pudl #4136") and PR [!4149](<https://github.com/catalyst-cooperative/pudl/pull/4149> "GitHub Pull Request: catalyst-cooperative/pudl #4149")
- Added the table [`out_eia930__hourly_operations`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia930-hourly-operations>), which contains an imputed version of BA level demand. See issue [\#4138](<https://github.com/catalyst-cooperative/pudl/issues/4138> "GitHub Issue: catalyst-cooperative/pudl #4138") and PR [!4162](<https://github.com/catalyst-cooperative/pudl/pull/4162> "GitHub Pull Request: catalyst-cooperative/pudl #4162")

#### SEC 10-K

- Reorganized the preliminary SEC 10-K data that was integrated into our last release. See issue [\#4078](<https://github.com/catalyst-cooperative/pudl/issues/4078> "GitHub Issue: catalyst-cooperative/pudl #4078") and PR [!4134](<https://github.com/catalyst-cooperative/pudl/pull/4134> "GitHub Pull Request: catalyst-cooperative/pudl #4134"). The SEC 10-K tables are now more fully normalized and better conform to existing PUDL naming conventions. Overall revision of the SEC 10-K data is being tracked in issue [\#4085](<https://github.com/catalyst-cooperative/pudl/issues/4085> "GitHub Issue: catalyst-cooperative/pudl #4085").

  Note that the SEC 10-K data is still a work in progress, and there are known issues that remain to be resolved in the [upstream repository](<https://github.com/catalyst-cooperative/mozilla-sec-eia>) that generates this data.

  The new tables include:

  - [`core_sec10k__quarterly_filings`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-sec10k-quarterly-filings>)
  - [`core_sec10k__quarterly_company_information`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-sec10k-quarterly-company-information>)
  - [`core_sec10k__changelog_company_name`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-sec10k-changelog-company-name>)
  - [`core_sec10k__quarterly_exhibit_21_company_ownership`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-sec10k-quarterly-exhibit-21-company-ownership>)
  - [`core_sec10k__assn_sec10k_filers_and_eia_utilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-sec10k-assn-sec10k-filers-and-eia-utilities>)
  - [`out_sec10k__quarterly_filings`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-sec10k-quarterly-filings>)
  - [`out_sec10k__changelog_company_name`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-sec10k-changelog-company-name>)

### Expanded Data Coverage

#### FERC Form 1

- Integrated FERC Form 1 data from 2024 into the main PUDL SQLite DB. See issue [\#4207](<https://github.com/catalyst-cooperative/pudl/issues/4207> "GitHub Issue: catalyst-cooperative/pudl #4207") and PR [!4215](<https://github.com/catalyst-cooperative/pudl/pull/4215> "GitHub Pull Request: catalyst-cooperative/pudl #4215"). FERC Form 1 has a filing deadline of [April 18th](<https://www.ferc.gov/general-information-0/electric-industry-forms>) for utility respondents, but late filings may come throughout the year. This update includes \~95% of the expected utility responses for 2024.

#### FERC Forms 2, 6, & 60

- Updated the FERC archive DOIs and `ferc_to_sqlite` settings to extract 2024 XBRL data for FERC Forms 2, 6, and 60 and add them to their respective SQLite databases. Note that this data is not yet being processed beyond the conversion from XBRL to SQLite. See PR [!4250](<https://github.com/catalyst-cooperative/pudl/pull/4250> "GitHub Pull Request: catalyst-cooperative/pudl #4250"). The reporting deadline for these forms was April 18th, 2025 so they should include the vast bulk of the expected data, however there may be some late filings which will be added in the next quarterly release.

#### EIA Bulk Electricity

- Updated the EIA Bulk Electricity data to include data published up through 2025-05-01. Also adapted the extractor to handle changes in formatting for the EIA Bulk API archive. See [\#4237](<https://github.com/catalyst-cooperative/pudl/issues/4237> "GitHub Issue: catalyst-cooperative/pudl #4237") and PR [!4246](<https://github.com/catalyst-cooperative/pudl/pull/4246> "GitHub Pull Request: catalyst-cooperative/pudl #4246").

#### EPA CEMS

- Added 2025 Q1 of CEMS data. See [\#4236](<https://github.com/catalyst-cooperative/pudl/issues/4236> "GitHub Issue: catalyst-cooperative/pudl #4236") and [!4238](<https://github.com/catalyst-cooperative/pudl/pull/4238> "GitHub Pull Request: catalyst-cooperative/pudl #4238").

#### EIA-930

- Updated EIA-930 to include data published up through the beginning of May 2025. See [\#4235](<https://github.com/catalyst-cooperative/pudl/issues/4235> "GitHub Issue: catalyst-cooperative/pudl #4235") and [!4242](<https://github.com/catalyst-cooperative/pudl/pull/4242> "GitHub Pull Request: catalyst-cooperative/pudl #4242"). Raw data now includes adjusted and imputed values for the `unknown` fuel source, making it behave like other fuel sources; see [Changes in energy source granularity over time](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia930.html#data-sources-eia930-changes-in-energy-source-granularity-over-time>) for more information.

#### EIA-860M

- Added EIA-860M data from January, February, and March 2025. See [\#4233](<https://github.com/catalyst-cooperative/pudl/issues/4233> "GitHub Issue: catalyst-cooperative/pudl #4233") and PR [!4242](<https://github.com/catalyst-cooperative/pudl/pull/4242> "GitHub Pull Request: catalyst-cooperative/pudl #4242").

#### EIA-923

- Added EIA-923 from January and February 2025. See [\#4234](<https://github.com/catalyst-cooperative/pudl/issues/4234> "GitHub Issue: catalyst-cooperative/pudl #4234") and PR [!4242](<https://github.com/catalyst-cooperative/pudl/pull/4242> "GitHub Pull Request: catalyst-cooperative/pudl #4242").

#### VCE RARE

- Integrated 2014-2018 RARE data into PUDL. Also fixed misleading latitude and longitude field descriptions, and renamed the field `county_or_lake_name` to `place_name`. See issue [\#4226](<https://github.com/catalyst-cooperative/pudl/issues/4226> "GitHub Issue: catalyst-cooperative/pudl #4226") and PR [!4239](<https://github.com/catalyst-cooperative/pudl/pull/4239> "GitHub Pull Request: catalyst-cooperative/pudl #4239").

### Bug Fixes

- Fixed a bug in FERC XBRL extraction that led to quietly skipping tables with names that didn't conform to expected format. The only known table affected was in the FERC Form 6. See issue [\#4203](<https://github.com/catalyst-cooperative/pudl/issues/4203> "GitHub Issue: catalyst-cooperative/pudl #4203") and PRs [!4224](<https://github.com/catalyst-cooperative/pudl/pull/4224> "GitHub Pull Request: catalyst-cooperative/pudl #4224") and [catalyst-cooperative/ferc-xbrl-extractor \#320](<https://github.com/catalyst-cooperative/ferc-xbrl-extractor/pull/320>).
- As part of [!4215](<https://github.com/catalyst-cooperative/pudl/pull/4215> "GitHub Pull Request: catalyst-cooperative/pudl #4215") we fixed a bug introduced in the last release that was causing most values in the `out_ferc1__yearly_rate_base` table to be dropped. See [this commit](<https://github.com/catalyst-cooperative/pudl/pull/4215/commits/65b36e3121bdfb792ae59c0b94b0ed473307bd78>).

### Quality of Life Improvements

- We now publish a [Frictionless data package](<https://datapackage.org/standard/data-package/>) describing our Parquet outputs, with the name `pudl_datapackage.json`. See [\#4069](<https://github.com/catalyst-cooperative/pudl/issues/4069> "GitHub Issue: catalyst-cooperative/pudl #4069") and [!4070](<https://github.com/catalyst-cooperative/pudl/pull/4070> "GitHub Pull Request: catalyst-cooperative/pudl #4070").
- We renamed `eia_bulk_elec` to `eiaapi` to conform to our dataset naming protocols and reflect the expansion of the EIA Bulk API archive to include all datasets published through the EIA API, not just the bulk electricity data. See [this PUDL archiver issue](<https://github.com/catalyst-cooperative/pudl-archiver/issues/628>) and PR [!4212](<https://github.com/catalyst-cooperative/pudl/pull/4212> "GitHub Pull Request: catalyst-cooperative/pudl #4212").
- To improve human readability, we added `utility_id_pudl` and `utility_name_ferc1` columns to a number of derived FERC 1 output tables including:

  - [`out_ferc1__yearly_rate_base`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-rate-base>)
  - [`out_ferc1__yearly_detailed_income_statements`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-income-statements>)
  - [`out_ferc1__yearly_detailed_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-balance-sheet-assets>)
  - [`out_ferc1__yearly_detailed_balance_sheet_liabilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-balance-sheet-liabilities>)

  See PR [!4260](<https://github.com/catalyst-cooperative/pudl/pull/4260> "GitHub Pull Request: catalyst-cooperative/pudl #4260").

### New Tests

We're in the process of migrating hundrds of data validation tests to use the [dbt](<https://docs.getdbt.com/docs/introduction>) framework. We have converted at least the following classes of tests:

- `check_column_correlation` – a more generic replacement for the old `test_fbp_ferc1_mmbtu_cost_correlation` pytest. See [\#4094](<https://github.com/catalyst-cooperative/pudl/issues/4094> "GitHub Issue: catalyst-cooperative/pudl #4094"), [!4117](<https://github.com/catalyst-cooperative/pudl/pull/4117> "GitHub Pull Request: catalyst-cooperative/pudl #4117"). You can find the implementation in the [check\_column\_correlation.sql](<https://docs.catalyst.coop/pudl/dbt/tests/data_tests/generic_tests/check_column_correlation.sql>) file.
- `expect_includes_all_value_combinations_from` - a more generic replacement for the old `ensure_all_ppe_ids_are_in_assn` pytest. See [\#4096](<https://github.com/catalyst-cooperative/pudl/issues/4096> "GitHub Issue: catalyst-cooperative/pudl #4096"), [!9123](<https://github.com/catalyst-cooperative/pudl/pull/9123> "GitHub Pull Request: catalyst-cooperative/pudl #9123"). You can find the implementation in the [expect\_includes\_all\_value\_combinations\_from.sql](<https://docs.catalyst.coop/pudl/dbt/tests/data_tests/generic_tests/expect_includes_all_value_combinations_from.sql>) file.
- `expect_quantile_constraints` - a more generic replacement for the old `vs_bounds` pytest. See [\#4106](<https://github.com/catalyst-cooperative/pudl/issues/4106> "GitHub Issue: catalyst-cooperative/pudl #4106"), [!4090](<https://github.com/catalyst-cooperative/pudl/pull/4090> "GitHub Pull Request: catalyst-cooperative/pudl #4090"), and [!4171](<https://github.com/catalyst-cooperative/pudl/pull/4171> "GitHub Pull Request: catalyst-cooperative/pudl #4171"). You can find the implementation in the [expect\_quantile\_constraints.sql](<https://docs.catalyst.coop/pudl/dbt/tests/data_tests/generic_tests/expect_quantile_constraints.sql>) file.
- 19 tests which required special handling; see [\#4093](<https://github.com/catalyst-cooperative/pudl/issues/4093> "GitHub Issue: catalyst-cooperative/pudl #4093"), [!4114](<https://github.com/catalyst-cooperative/pudl/pull/4114> "GitHub Pull Request: catalyst-cooperative/pudl #4114"), [!4151](<https://github.com/catalyst-cooperative/pudl/pull/4151> "GitHub Pull Request: catalyst-cooperative/pudl #4151").

## v2025.2.0 (2025-02-13)

This is our regular quarterly release for 2025Q1. It includes updates to all the datasets that are published with quarterly or higher frequency, plus initial versions of a few new data sources that have been in the works for a while.

One major change this quarter is that we are now publishing all processed PUDL data as Apache Parquet files, alongside our existing SQLite databases. See [Data Access](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_access.html>) for more on how to access these outputs.

Some potentially breaking changes to be aware of:

- In the [EIA Form 930 – Hourly and Daily Balancing Authority Operations Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia930.html>) a number of new energy sources have been added, and some old energy sources have been split into more granular categories. See [Changes in energy source granularity over time](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia930.html#data-sources-eia930-changes-in-energy-source-granularity-over-time>).
- We are now running the EPA's CAMD to EIA unit crosswalk code for each individual year starting from 2018, rather than just 2018 and 2021, resulting in more connections between these two datasets and changes to some sub-plant IDs. See the note below for more details.

Many thanks to the organizations who make these regular updates possible! Especially [GridLab](<https://gridlab.org>), and [RMI](<https://rmi.org>). If you rely on PUDL and would like to help ensure that the data keeps flowing, please consider joining them as a [PUDL Sustainer](<https://opencollective.com/pudl>), as we are still fundraising for 2025.

### New Data

#### EIA-176

- Add a couple of semi-transformed interim EIA-176 (natural gas sources and dispositions) tables. They aren't yet being written to the database, but are one step closer. See [\#3555](<https://github.com/catalyst-cooperative/pudl/issues/3555> "GitHub Issue: catalyst-cooperative/pudl #3555") and PRs [!3590](<https://github.com/catalyst-cooperative/pudl/pull/3590> "GitHub Pull Request: catalyst-cooperative/pudl #3590"), [!3978](<https://github.com/catalyst-cooperative/pudl/pull/3978> "GitHub Pull Request: catalyst-cooperative/pudl #3978"). Thanks to [@davidmudrauskas](<https://github.com/davidmudrauskas> "GitHub User: davidmudrauskas") for moving this dataset forward.
- Extracted these interim tables up through the latest 2023 data release. See [\#4002](<https://github.com/catalyst-cooperative/pudl/issues/4002> "GitHub Issue: catalyst-cooperative/pudl #4002") and [!4004](<https://github.com/catalyst-cooperative/pudl/pull/4004> "GitHub Pull Request: catalyst-cooperative/pudl #4004").

#### EIA-860

- Added EIA-860 Multifuel table. See [\#3438](<https://github.com/catalyst-cooperative/pudl/issues/3438> "GitHub Issue: catalyst-cooperative/pudl #3438") and [!3988](<https://github.com/catalyst-cooperative/pudl/pull/3988> "GitHub Pull Request: catalyst-cooperative/pudl #3988"). Thanks to [@jmelot](<https://github.com/jmelot> "GitHub User: jmelot") for working on adding this new table.

#### FERC 1

- Added three new output tables containing granular utility accounting data. See [!4057](<https://github.com/catalyst-cooperative/pudl/pull/4057> "GitHub Pull Request: catalyst-cooperative/pudl #4057"), [\#3642](<https://github.com/catalyst-cooperative/pudl/issues/3642> "GitHub Issue: catalyst-cooperative/pudl #3642") and the table descriptions in the data dictionary:

  - [`out_ferc1__yearly_detailed_income_statements`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-income-statements>)
  - [`out_ferc1__yearly_detailed_balance_sheet_assets`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-balance-sheet-assets>)
  - [`out_ferc1__yearly_detailed_balance_sheet_liabilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-detailed-balance-sheet-liabilities>)

#### SEC Form 10-K Parent-Subsidiary Ownership

- We have added some new tables describing the parent-subsidiary company ownership relationships reported in the [SEC's Form 10-K](<https://en.wikipedia.org/wiki/Form_10-K>), Exhibit 21 "Subsidiaries of the Registrant". Where possible these tables link the SEC filers or their subsidiary companies to the corresponding EIA utilities. This work was funded by [a grant from the Mozilla Foundation](<https://catalyst.coop/2024/02/15/beating-utility-ownership-shell-game/>). Most of the ML models and data preparation took place in the [mozilla-sec-eia repository](<https://github.com/catalyst-cooperative/mozilla-sec-eia>) separate from the main PUDL ETL, as it requires processing hundreds of thousands of PDFs and the deployment of some ML experiment tracking infrastructure. The new tables are handed off as nearly finished products to the PUDL ETL pipeline. **Note that these are preliminary, experimental data products and are known to be incomplete and to contain errors.** Extracting data tables from unstructured PDFs and the SEC to EIA record linkage are necessarily probabilistic processes.
- See PRs [!4026](<https://github.com/catalyst-cooperative/pudl/pull/4026> "GitHub Pull Request: catalyst-cooperative/pudl #4026"), [!4031](<https://github.com/catalyst-cooperative/pudl/pull/4031> "GitHub Pull Request: catalyst-cooperative/pudl #4031"), [!4035](<https://github.com/catalyst-cooperative/pudl/pull/4035> "GitHub Pull Request: catalyst-cooperative/pudl #4035"), [!4046](<https://github.com/catalyst-cooperative/pudl/pull/4046> "GitHub Pull Request: catalyst-cooperative/pudl #4046"), [!4048](<https://github.com/catalyst-cooperative/pudl/pull/4048> "GitHub Pull Request: catalyst-cooperative/pudl #4048"), [!4050](<https://github.com/catalyst-cooperative/pudl/pull/4050> "GitHub Pull Request: catalyst-cooperative/pudl #4050"), [!4079](<https://github.com/catalyst-cooperative/pudl/pull/4079> "GitHub Pull Request: catalyst-cooperative/pudl #4079") and check out the table descriptions in the PUDL data dictionary:

  - [`core_sec10k__quarterly_filings`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-sec10k-quarterly-filings>)
  - [`core_sec10k__quarterly_exhibit_21_company_ownership`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-sec10k-quarterly-exhibit-21-company-ownership>)
  - [`core_sec10k__quarterly_company_information`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-sec10k-quarterly-company-information>)
  - [`core_sec10k__changelog_company_name`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-sec10k-changelog-company-name>)

### Expanded Data Coverage

#### EPA CEMS

- Added 2024 Q4 of CEMS data. See [\#4041](<https://github.com/catalyst-cooperative/pudl/issues/4041> "GitHub Issue: catalyst-cooperative/pudl #4041") and [!4052](<https://github.com/catalyst-cooperative/pudl/pull/4052> "GitHub Pull Request: catalyst-cooperative/pudl #4052").

#### EPA CAMD EIA Crosswalk

- In the past, the crosswalk in PUDL has used the EPA's published crosswalk (run with 2018 data), and an additional crosswalk we ran with 2021 EIA-860 data. To ensure that the crosswalk reflects updates in both EIA and EPA data, we re-ran the EPA R code which generates the EPA CAMD EIA crosswalk with 4 new years of data: 2019, 2020, 2022 and 2023. Re-running the crosswalk pulls the latest data from the CAMD FACT API, which results in some changes to the generator and unit IDs reported on the EPA side of the crosswalk, which feeds into the creation of [`core_epa__assn_eia_epacamd`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epa-assn-eia-epacamd>).
- The changes only result in the addition of new units and generators in the EPA data, with no changes to matches at the plant level. However, the updates to generator and unit IDs have resulted in changes to the subplant IDs - some EIA boilers and generators which previously had no matches to EPA data have now been matched to EPA unit data, resulting in an overall **reduction** in the number of rows in the [`core_epa__assn_eia_epacamd_subplant_ids`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epa-assn-eia-epacamd-subplant-ids>) table. See issues [\#4039](<https://github.com/catalyst-cooperative/pudl/issues/4039> "GitHub Issue: catalyst-cooperative/pudl #4039") and PR [!4056](<https://github.com/catalyst-cooperative/pudl/pull/4056> "GitHub Pull Request: catalyst-cooperative/pudl #4056") for a discussion of the changes observed in the course of this update.

#### EIA-860M

- Added EIA-860m through December 2024. See [\#4038](<https://github.com/catalyst-cooperative/pudl/issues/4038> "GitHub Issue: catalyst-cooperative/pudl #4038") and [!4047](<https://github.com/catalyst-cooperative/pudl/pull/4047> "GitHub Pull Request: catalyst-cooperative/pudl #4047").

#### EIA-923

- Added EIA-923 monthly data through September 2024. See [\#4038](<https://github.com/catalyst-cooperative/pudl/issues/4038> "GitHub Issue: catalyst-cooperative/pudl #4038") and [!4047](<https://github.com/catalyst-cooperative/pudl/pull/4047> "GitHub Pull Request: catalyst-cooperative/pudl #4047").

#### EIA Bulk Electricity Data

- Updated the EIA Bulk Electricity data to include data published up through 2024-11-01. See [\#4042](<https://github.com/catalyst-cooperative/pudl/issues/4042> "GitHub Issue: catalyst-cooperative/pudl #4042") and PR [!4051](<https://github.com/catalyst-cooperative/pudl/pull/4051> "GitHub Pull Request: catalyst-cooperative/pudl #4051").

#### EIA-930

- Updated the EIA-930 data to include data published up through the beginning of February 2025. See [\#4040](<https://github.com/catalyst-cooperative/pudl/issues/4040> "GitHub Issue: catalyst-cooperative/pudl #4040") and PR [!4054](<https://github.com/catalyst-cooperative/pudl/pull/4054> "GitHub Pull Request: catalyst-cooperative/pudl #4054"). 10 new energy sources were added and 3 were retired; see [Changes in energy source granularity over time](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia930.html#data-sources-eia930-changes-in-energy-source-granularity-over-time>) for more information.

### Bug Fixes

- Fix an accidentally swapped set of starting balance / ending balance column rename parameters in the pre-2021 DBF derived data that feeds into [`core_ferc1__yearly_other_regulatory_liabilities_sched278`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-other-regulatory-liabilities-sched278>). See issue [\#3952](<https://github.com/catalyst-cooperative/pudl/issues/3952> "GitHub Issue: catalyst-cooperative/pudl #3952") and PRs [!3969](<https://github.com/catalyst-cooperative/pudl/pull/3969> "GitHub Pull Request: catalyst-cooperative/pudl #3969"), [!3979](<https://github.com/catalyst-cooperative/pudl/pull/3979> "GitHub Pull Request: catalyst-cooperative/pudl #3979"). Thanks to [@yolandazzz13](<https://github.com/yolandazzz13> "GitHub User: yolandazzz13") for making this fix.
- Added preliminary data validation checks for several FERC 1 tables that were missing it [!3860](<https://github.com/catalyst-cooperative/pudl/pull/3860> "GitHub Pull Request: catalyst-cooperative/pudl #3860").
- Fix spelling of Lake Huron and Lake Saint Clair in [`out_vcerare__hourly_available_capacity_factor`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-vcerare-hourly-available-capacity-factor>) and related tables. See issue [\#4007](<https://github.com/catalyst-cooperative/pudl/issues/4007> "GitHub Issue: catalyst-cooperative/pudl #4007") and PR [!4029](<https://github.com/catalyst-cooperative/pudl/pull/4029> "GitHub Pull Request: catalyst-cooperative/pudl #4029").

### Quality of Life Improvements

- We added a `sources` parameter to `pudl.metadata.classes.DataSource.from_id()` in order to make it possible to use the [pudl-archiver](<https://www.github.com/catalyst-cooperative/pudl-archiver>) repository to archive datasets that won't necessarily be ingested into PUDL. See [this PUDL archiver issue](<https://github.com/catalyst-cooperative/pudl-archiver/pull/506>) and PRs [!4003](<https://github.com/catalyst-cooperative/pudl/pull/4003> "GitHub Pull Request: catalyst-cooperative/pudl #4003") and [!4013](<https://github.com/catalyst-cooperative/pudl/pull/4013> "GitHub Pull Request: catalyst-cooperative/pudl #4013").

## v2024.11.0 (2024-11-14)

PUDL v2024.11.0 is a regularly scheduled quarterly release, incorporating a few updates to the following datasets that have come out since the special release we did in October.

### New Data Coverage

#### EIA-930

- Added EIA-930 hourly data through the end of October as part of the Q3 quarterly release. See [\#3942](<https://github.com/catalyst-cooperative/pudl/issues/3942> "GitHub Issue: catalyst-cooperative/pudl #3942") and [!3946](<https://github.com/catalyst-cooperative/pudl/pull/3946> "GitHub Pull Request: catalyst-cooperative/pudl #3946").

#### EIA-923

- Added EIA-923 data from August 2024 as part of the Q3 quarterly release. See [\#3941](<https://github.com/catalyst-cooperative/pudl/issues/3941> "GitHub Issue: catalyst-cooperative/pudl #3941") and PR [!3950](<https://github.com/catalyst-cooperative/pudl/pull/3950> "GitHub Pull Request: catalyst-cooperative/pudl #3950").

#### EIA-860M

- Added 2024 EIA-860m data from August, September, and October as part of the Q3 quarterly release. See [\#3940](<https://github.com/catalyst-cooperative/pudl/issues/3940> "GitHub Issue: catalyst-cooperative/pudl #3940") and PR [!3949](<https://github.com/catalyst-cooperative/pudl/pull/3949> "GitHub Pull Request: catalyst-cooperative/pudl #3949").

#### EIA-861

- Added final release EIA-861 data. See [\#3905](<https://github.com/catalyst-cooperative/pudl/issues/3905> "GitHub Issue: catalyst-cooperative/pudl #3905") and PR [!3911](<https://github.com/catalyst-cooperative/pudl/pull/3911> "GitHub Pull Request: catalyst-cooperative/pudl #3911").

#### EIA Bulk Electricity Data

- Updated the EIA Bulk Electricity data to include data published up through 2024-08-01. See [\#3944](<https://github.com/catalyst-cooperative/pudl/issues/3944> "GitHub Issue: catalyst-cooperative/pudl #3944") and PR [!3951](<https://github.com/catalyst-cooperative/pudl/pull/3951> "GitHub Pull Request: catalyst-cooperative/pudl #3951").

#### EPA CEMS

- Added 2024 Q3 of CEMS data. See [\#3943](<https://github.com/catalyst-cooperative/pudl/issues/3943> "GitHub Issue: catalyst-cooperative/pudl #3943") and [!3948](<https://github.com/catalyst-cooperative/pudl/pull/3948> "GitHub Pull Request: catalyst-cooperative/pudl #3948").

### Record Linkage

- Updated the `splink` FERC to EIA development notebook to be compatible with the latest version of `splink`. This notebook is not run in production but is helpful for visualizing model weights and what is happening under the hood.
- Updated `pudl.analysis.record_linkage.name_cleaner` company name cleaning module to be more efficient by removing all `.apply` and instead use `pd.Series.replace` to make regex replacement rules vectorized. Also removed some of the allowed replacement rules to make the cleaner simpler and more effective. This module runs approximately 3x faster now when cleaning a string Series.

## v2024.10.0 (2024-10-20)

This is a special early release to publish the new VCE Resource Adequacy Renewable Energy (RARE) dataset. It also includes final releases of EIA-860 and 923 data for 2023 and the FERC Form 714 data for 2021-2023, which had previously been integrated from the XBRL data published by FERC. See details below

### New Data

#### Vibrant Clean Energy Resource Adequacy Renewable Energy (RARE) Power Dataset

- Integrate the VCE hourly capacity factor data for solar PV, onshore wind, and offshore wind from 2019 through 2023. The data in this table were produced by Vibrant Clean Energy, and are licensed to the public under the Creative Commons Attribution 4.0 International license (CC-BY-4.0). This data complements the WECC-wide GridPath RA Toolkit data currently incorporated into PUDL, providing capacity factor data nation-wide with a different set of modeling assumptions and a different granularity for the aggregation of outputs. See [GridPath Resource Adequacy Toolkit Data](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/gridpathratoolkit.html>) and [Vibrant Clean Energy Resource Adequacy Renewable Energy (RARE) Power Dataset](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/vcerare.html>) for more information. See [\#3872](<https://github.com/catalyst-cooperative/pudl/issues/3872> "GitHub Issue: catalyst-cooperative/pudl #3872").

### New Data Coverage

#### EIA-860

- Added EIA-860 final release data from 2023. See [\#3684](<https://github.com/catalyst-cooperative/pudl/issues/3684> "GitHub Issue: catalyst-cooperative/pudl #3684") and PR [!3871](<https://github.com/catalyst-cooperative/pudl/pull/3871> "GitHub Pull Request: catalyst-cooperative/pudl #3871").

#### EIA-861

- Added EIA-861 final release data from 2023. See [\#3905](<https://github.com/catalyst-cooperative/pudl/issues/3905> "GitHub Issue: catalyst-cooperative/pudl #3905") and PR [!3911](<https://github.com/catalyst-cooperative/pudl/pull/3911> "GitHub Pull Request: catalyst-cooperative/pudl #3911"). This includes a new `energy_capacity_mwh` field for battery storage in [`core_eia861__yearly_net_metering_customer_fuel_class`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-net-metering-customer-fuel-class>) and [`core_eia861__yearly_non_net_metering_customer_fuel_class`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-non-net-metering-customer-fuel-class>).

#### EIA-923

- Added EIA-923 final release data from 2023 and revised data from 2022. See [\#3902](<https://github.com/catalyst-cooperative/pudl/issues/3902> "GitHub Issue: catalyst-cooperative/pudl #3902") and PR [!3903](<https://github.com/catalyst-cooperative/pudl/pull/3903> "GitHub Pull Request: catalyst-cooperative/pudl #3903").

#### FERC Form 714

- Integrated 2021-2023 years of the FERC Form 714 data. FERC updated its reporting format for 2021 from a CSV files to XBRL files. This update integrates the two raw data sources and extends the data coverage through 2023. See [\#3809](<https://github.com/catalyst-cooperative/pudl/issues/3809> "GitHub Issue: catalyst-cooperative/pudl #3809") and [!3842](<https://github.com/catalyst-cooperative/pudl/pull/3842> "GitHub Pull Request: catalyst-cooperative/pudl #3842").

### Schema Changes

- Added [`out_eia__yearly_assn_plant_parts_plant_gen`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-assn-plant-parts-plant-gen>) table. This table associates records from the [`out_eia__yearly_plant_parts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-plant-parts>) with `plant_gen` records from that same plant parts table. See issue [\#3773](<https://github.com/catalyst-cooperative/pudl/issues/3773> "GitHub Issue: catalyst-cooperative/pudl #3773") and PR [!3774](<https://github.com/catalyst-cooperative/pudl/pull/3774> "GitHub Pull Request: catalyst-cooperative/pudl #3774").

### Bug Fixes

- Included more retiring generators in the net generation and fuel consumption allocation. Thanks to [@grgmiller](<https://github.com/grgmiller> "GitHub User: grgmiller") for this contribution [!3690](<https://github.com/catalyst-cooperative/pudl/pull/3690> "GitHub Pull Request: catalyst-cooperative/pudl #3690").
- Fixed a bug found in the rolling averages used to impute missing values in `fuel_cost_per_mmbtu` and to calculate `capex_annual_addition_rolling`. Thanks to RMI for identifying this bug! See issue [\#3889](<https://github.com/catalyst-cooperative/pudl/issues/3889> "GitHub Issue: catalyst-cooperative/pudl #3889") and PR [!3892](<https://github.com/catalyst-cooperative/pudl/pull/3892> "GitHub Pull Request: catalyst-cooperative/pudl #3892").

### Major Dependency Updates

- Updated to use [Numpy v2.0](<https://numpy.org/doc/stable/release/2.0.0-notes.html>) and [Splink v4.0](<https://moj-analytical-services.github.io/splink/blog/2024/07/24/splink-400-released.html>). See issues [\#3736](<https://github.com/catalyst-cooperative/pudl/issues/3736> "GitHub Issue: catalyst-cooperative/pudl #3736"), [\#3735](<https://github.com/catalyst-cooperative/pudl/issues/3735> "GitHub Issue: catalyst-cooperative/pudl #3735") and PRs [!3547](<https://github.com/catalyst-cooperative/pudl/pull/3547> "GitHub Pull Request: catalyst-cooperative/pudl #3547"), [!3834](<https://github.com/catalyst-cooperative/pudl/pull/3834> "GitHub Pull Request: catalyst-cooperative/pudl #3834").

### Quality of Life Improvements

- We now use an asset factory to generate Dagster assets for near-identical FERC1 output tables. See [\#3147](<https://github.com/catalyst-cooperative/pudl/issues/3147> "GitHub Issue: catalyst-cooperative/pudl #3147") and [!3883](<https://github.com/catalyst-cooperative/pudl/pull/3883> "GitHub Pull Request: catalyst-cooperative/pudl #3883"). Thanks to [@hfireborn](<https://github.com/hfireborn> "GitHub User: hfireborn") and [@denimalpaca](<https://github.com/denimalpaca> "GitHub User: denimalpaca") for their work on this one!

## v2024.8.0 (2024-08-19)

This is our regular quarterly release for 2024Q3. It includes quarterly updates to all datasets that are updated with quarterly or higher frequency by their publishers, including EIA-860M, EIA-923 (YTD data), EIA-930, the EIA's bulk electricity API data (used to fill in missing fuel prices), and the EPA CEMS hourly emissions data.

Annual datasets which have been published since our last quarterly release have also been integrated. These include FERC Forms 1, 2, 6, 60, and 714, and the NREL ATB.

This release also includes provisional versions of the annual 2023 EIA-860 and EIA-923 datasets, whose final release will not happen until the fall.

### New Data Coverage

#### FERC Form 1

- Integrated FERC Form 1 data from 2023 into the main PUDL SQLite DB. See issue [\#3700](<https://github.com/catalyst-cooperative/pudl/issues/3700> "GitHub Issue: catalyst-cooperative/pudl #3700") and PR [!3701](<https://github.com/catalyst-cooperative/pudl/pull/3701> "GitHub Pull Request: catalyst-cooperative/pudl #3701"). This required updating to a new version of the `catalystcoop.ferc_xbrl_extractor` package because there are now multiple XBRL taxonomies in use by FERC in different years, or even within the same year. See [this PR](<https://github.com/catalyst-cooperative/ferc-xbrl-extractor/pull/242>) for more details, as well as issue [\#3544](<https://github.com/catalyst-cooperative/pudl/issues/3544> "GitHub Issue: catalyst-cooperative/pudl #3544") and PR [!3710](<https://github.com/catalyst-cooperative/pudl/pull/3710> "GitHub Pull Request: catalyst-cooperative/pudl #3710").

#### FERC Forms 2, 6, 60, & 714

- Updated the `ferc_to_sqlite` settings to extract 2023 XBRL data for FERC Forms 2, 6 60, and 714 and add them to their respective SQLite databases. Note that this data is not yet being processed beyond the conversion from XBRL to SQLite. See PR [!3710](<https://github.com/catalyst-cooperative/pudl/pull/3710> "GitHub Pull Request: catalyst-cooperative/pudl #3710")

#### EIA AEO

- Added new tables from EIA AEO table 54:

  - [`core_eiaaeo__yearly_projected_fuel_cost_in_electric_sector_by_type`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eiaaeo-yearly-projected-fuel-cost-in-electric-sector-by-type>) contains fuel costs for the electric power sector. These are broken out by fuel type, and include both nominal USD per MMBtu as well as real 2022 USD per MMBtu. See issue [\#3649](<https://github.com/catalyst-cooperative/pudl/issues/3649> "GitHub Issue: catalyst-cooperative/pudl #3649") and PR [!3656](<https://github.com/catalyst-cooperative/pudl/pull/3656> "GitHub Pull Request: catalyst-cooperative/pudl #3656").

#### EIA-860

- Added EIA-860 early release data from 2023. This included adding a new tab with proposed energy storage generators as well as adding a number of new columns regarding energy storage and solar generators. See issue [\#3676](<https://github.com/catalyst-cooperative/pudl/issues/3676> "GitHub Issue: catalyst-cooperative/pudl #3676") and PR [!3681](<https://github.com/catalyst-cooperative/pudl/pull/3681> "GitHub Pull Request: catalyst-cooperative/pudl #3681").
- Added EIA-860m data through June 2024. See issue [\#3759](<https://github.com/catalyst-cooperative/pudl/issues/3759> "GitHub Issue: catalyst-cooperative/pudl #3759") and PR [!3767](<https://github.com/catalyst-cooperative/pudl/pull/3767> "GitHub Pull Request: catalyst-cooperative/pudl #3767").

#### EIA-923

- Added EIA-923 early release data from 2023. See [\#3719](<https://github.com/catalyst-cooperative/pudl/issues/3719> "GitHub Issue: catalyst-cooperative/pudl #3719") and PR [!3721](<https://github.com/catalyst-cooperative/pudl/pull/3721> "GitHub Pull Request: catalyst-cooperative/pudl #3721").
- Added EIA-923 monthly data through May as part of the Q2 quarterly release. See [\#3760](<https://github.com/catalyst-cooperative/pudl/issues/3760> "GitHub Issue: catalyst-cooperative/pudl #3760") and [!3768](<https://github.com/catalyst-cooperative/pudl/pull/3768> "GitHub Pull Request: catalyst-cooperative/pudl #3768").

#### EIA-930

- Added EIA-930 hourly data through the end of July as part of the Q2 quarterly release. See [\#3761](<https://github.com/catalyst-cooperative/pudl/issues/3761> "GitHub Issue: catalyst-cooperative/pudl #3761") and [!3789](<https://github.com/catalyst-cooperative/pudl/pull/3789> "GitHub Pull Request: catalyst-cooperative/pudl #3789").

#### EPA CEMS

- Added 2024 Q2 of CEMS data. See [\#3762](<https://github.com/catalyst-cooperative/pudl/issues/3762> "GitHub Issue: catalyst-cooperative/pudl #3762") and [!3769](<https://github.com/catalyst-cooperative/pudl/pull/3769> "GitHub Pull Request: catalyst-cooperative/pudl #3769").

#### EIA Bulk Electricity Data

- Updated the EIA Bulk Electricity data archive to include data that was available as of 2024-08-01, which covers up through 2024-05-01 (3 months more than the previously used archive). See [\#3763](<https://github.com/catalyst-cooperative/pudl/issues/3763> "GitHub Issue: catalyst-cooperative/pudl #3763") and PR [!3785](<https://github.com/catalyst-cooperative/pudl/pull/3785> "GitHub Pull Request: catalyst-cooperative/pudl #3785").

#### FERC 714

- Added [`core_ferc714__yearly_planning_area_demand_forecast`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-yearly-planning-area-demand-forecast>) based on FERC Form 714, Part III, Schedule 2b. Data includes forecasted demand and net energy load. See issue [\#3519](<https://github.com/catalyst-cooperative/pudl/issues/3519> "GitHub Issue: catalyst-cooperative/pudl #3519") and PR [!3670](<https://github.com/catalyst-cooperative/pudl/pull/3670> "GitHub Pull Request: catalyst-cooperative/pudl #3670").
- WIP: Adding XBRL(2021+) data for FERC 714 tables. Track progress in [\#3822](<https://github.com/catalyst-cooperative/pudl/issues/3822> "GitHub Issue: catalyst-cooperative/pudl #3822").

#### NREL ATB

- Added 2024 NREL ATB data. This includes adding a new tax credit case, `model_tax_credit_case_nrelatb`, a breakout of `capex_grid_connection_per_kw` for all technologies, and more detailed nuclear breakdowns of `fuel_cost_per_mwh`. Simultaneously, updated the `docs.dev.existing_data_updates` documentation to make it easier to add future years of data. See [\#3706](<https://github.com/catalyst-cooperative/pudl/issues/3706> "GitHub Issue: catalyst-cooperative/pudl #3706") and [!3719](<https://github.com/catalyst-cooperative/pudl/pull/3719> "GitHub Pull Request: catalyst-cooperative/pudl #3719").
- Updated NREL ATB data to include [error corrections in the 2024 data](<https://atb.nlr.gov/electricity/2024/errata>). See [\#3777](<https://github.com/catalyst-cooperative/pudl/issues/3777> "GitHub Issue: catalyst-cooperative/pudl #3777") and PR [!3778](<https://github.com/catalyst-cooperative/pudl/pull/3778> "GitHub Pull Request: catalyst-cooperative/pudl #3778").

### Data Cleaning

- When `generator_operating_date` values are too inconsistent to be harvested successfully, we now take the last reported date in EIA-860 and 860M. See [\#423](<https://github.com/catalyst-cooperative/pudl/issues/423> "GitHub Issue: catalyst-cooperative/pudl #423") and PR [!3967](<https://github.com/catalyst-cooperative/pudl/pull/3967> "GitHub Pull Request: catalyst-cooperative/pudl #3967").
- Added the `generator_operating_date` field into [`core_eia860m__changelog_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860m-changelog-generators>), adding 860M reported generator operating dates into the changelog table. This table is not harvested, and thus does not affect the `generator_operating_date` values reported in other core EIA tables. See [\#3722](<https://github.com/catalyst-cooperative/pudl/issues/3722> "GitHub Issue: catalyst-cooperative/pudl #3722") and PR [!3751](<https://github.com/catalyst-cooperative/pudl/pull/3751> "GitHub Pull Request: catalyst-cooperative/pudl #3751").

### Bug Fixes

- Disabled filling of missing values using rolling averages for the `fuel_cost_per_mmbtu` column in the [`out_eia923__fuel_receipts_costs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia923-fuel-receipts-costs>) table, as it was resulting in some anomlously high fuel prices. See [!3716](<https://github.com/catalyst-cooperative/pudl/pull/3716> "GitHub Pull Request: catalyst-cooperative/pudl #3716"). This results in about 2% more records in the table being left `NA` after filling with the average prices for that fuel type for the state and month found in the bulk EIA API data.

### Quality of Life Improvements

- The full ETL settings are now read directly from `etl_full.yml` instead of using default values defined in the settings classes. This also results in the settings showing up in the Dagster UI Launchpad, which previously they didn't, leading to confusion when trying to re-run the FERC to SQLite conversions. See [!3710](<https://github.com/catalyst-cooperative/pudl/pull/3710> "GitHub Pull Request: catalyst-cooperative/pudl #3710").
- `mlflow` experiment tracking has been disabled by default when running the DAG, since it is only really helpful during development of new record linkage or other ML workflows. See [!3710](<https://github.com/catalyst-cooperative/pudl/pull/3710> "GitHub Pull Request: catalyst-cooperative/pudl #3710").

## v2024.5.0 (2024-05-24)

We've just completed our quarterly integration of EIA data sources for 2024Q2 (in support of RMI's Utility Transition Hub) and have also added a bunch of new tables over the last few months in an effort to better support energy system modelers (with support from GridLab). Details below.

### New Data Coverage

#### EIA-860 & EIA-923

- Added cleaned EIA860 Schedule 8E FGD Equipment and EIA923 Schedule 8C FGD Operation and Maintenance data to the PUDL database as [`_core_eia923__yearly_fgd_operation_maintenance`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-eia923-yearly-fgd-operation-maintenance>) and [`_core_eia860__fgd_equipment`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#i-core-eia860-fgd-equipment>). Once harvested, these tables will eventually be removed from the database, but they are being published until then. See [\#3394](<https://github.com/catalyst-cooperative/pudl/issues/3394> "GitHub Issue: catalyst-cooperative/pudl #3394") and [\#3392](<https://github.com/catalyst-cooperative/pudl/issues/3392> "GitHub Issue: catalyst-cooperative/pudl #3392"), and [!3403](<https://github.com/catalyst-cooperative/pudl/pull/3403> "GitHub Pull Request: catalyst-cooperative/pudl #3403").
- Added new [`core_eia860__scd_generators_wind`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators-wind>) table from EIA860 Schedule 3.2 which contains wind generator attributes. See [!3522](<https://github.com/catalyst-cooperative/pudl/pull/3522> "GitHub Pull Request: catalyst-cooperative/pudl #3522") and [!3494](<https://github.com/catalyst-cooperative/pudl/pull/3494> "GitHub Pull Request: catalyst-cooperative/pudl #3494").
- Added new [`core_eia860__scd_generators_solar`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators-solar>) table from EIA860 Schedule 3.3 which contains solar generator attributes. See [!3524](<https://github.com/catalyst-cooperative/pudl/pull/3524> "GitHub Pull Request: catalyst-cooperative/pudl #3524") and [!3482](<https://github.com/catalyst-cooperative/pudl/pull/3482> "GitHub Pull Request: catalyst-cooperative/pudl #3482").
- Added new [`core_eia860__scd_generators_energy_storage`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators-energy-storage>) table from EIA860 Schedule 3.4 which contains energy storage generator attributes. See [!3488](<https://github.com/catalyst-cooperative/pudl/pull/3488> "GitHub Pull Request: catalyst-cooperative/pudl #3488") and [!3526](<https://github.com/catalyst-cooperative/pudl/pull/3526> "GitHub Pull Request: catalyst-cooperative/pudl #3526"). which contains solar generator attributes. See [!3524](<https://github.com/catalyst-cooperative/pudl/pull/3524> "GitHub Pull Request: catalyst-cooperative/pudl #3524") and [!3482](<https://github.com/catalyst-cooperative/pudl/pull/3482> "GitHub Pull Request: catalyst-cooperative/pudl #3482")
- Added new [`core_eia923__monthly_energy_storage`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-energy-storage>) table from EIA923 which contains monthly energy and fuel consumption metrics. See [!3516](<https://github.com/catalyst-cooperative/pudl/pull/3516> "GitHub Pull Request: catalyst-cooperative/pudl #3516") and [!3546](<https://github.com/catalyst-cooperative/pudl/pull/3546> "GitHub Pull Request: catalyst-cooperative/pudl #3546").
- Added 2024 Q1 EIA923 and EIA860m data. See issues [\#3617](<https://github.com/catalyst-cooperative/pudl/issues/3617> "GitHub Issue: catalyst-cooperative/pudl #3617"), [\#3618](<https://github.com/catalyst-cooperative/pudl/issues/3618> "GitHub Issue: catalyst-cooperative/pudl #3618"), and PR [!3625](<https://github.com/catalyst-cooperative/pudl/pull/3625> "GitHub Pull Request: catalyst-cooperative/pudl #3625").

#### GridPath RA Toolkit

- Added a new `gridpathratoolkit` data source containing hourly wind and solar generation profiles from the [GridPath Resource Adequacy Toolkit](<https://gridlab.org/gridpathratoolkit>). See [GridPath Resource Adequacy Toolkit Data](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/gridpathratoolkit.html>) and the [new Zenodo archive](<https://zenodo.org/records/10844662>), PR [!3489](<https://github.com/catalyst-cooperative/pudl/pull/3489> "GitHub Pull Request: catalyst-cooperative/pudl #3489") and [this PUDL archiver issue](<https://github.com/catalyst-cooperative/pudl-archiver/issues/296>).
- Integrated the most processed version of the GridPath RA Toolkit wind and solar generation profiles, as well as the tables describing how individual generators were aggregated together to create the profiles. See issues [\#3509](<https://github.com/catalyst-cooperative/pudl/issues/3509> "GitHub Issue: catalyst-cooperative/pudl #3509"), [\#3510](<https://github.com/catalyst-cooperative/pudl/issues/3510> "GitHub Issue: catalyst-cooperative/pudl #3510"), [\#3511](<https://github.com/catalyst-cooperative/pudl/issues/3511> "GitHub Issue: catalyst-cooperative/pudl #3511"), [\#3515](<https://github.com/catalyst-cooperative/pudl/issues/3515> "GitHub Issue: catalyst-cooperative/pudl #3515") and PR [!3514](<https://github.com/catalyst-cooperative/pudl/pull/3514> "GitHub Pull Request: catalyst-cooperative/pudl #3514"). The new tables include: [`out_gridpathratoolkit__hourly_available_capacity_factor`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-gridpathratoolkit-hourly-available-capacity-factor>) and [`core_gridpathratoolkit__assn_generator_aggregation_group`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-gridpathratoolkit-assn-generator-aggregation-group>).

#### EIA AEO

- Extracted tables 13, 15, 20, and 54 from the [EIA Annual Energy Outlook 2023](<https://www.eia.gov/outlooks/aeo/tables_ref.php>), which include future projections related to electric power and renewable energy through the year 2050, across a variety of scenarios. See [\#3368](<https://github.com/catalyst-cooperative/pudl/issues/3368> "GitHub Issue: catalyst-cooperative/pudl #3368") and [!3538](<https://github.com/catalyst-cooperative/pudl/pull/3538> "GitHub Pull Request: catalyst-cooperative/pudl #3538").
- Added new [`core_eia861__yearly_short_form`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-short-form>) table from EIA861 which contains the shorter version of EIA861. See issues [\#3540](<https://github.com/catalyst-cooperative/pudl/issues/3540> "GitHub Issue: catalyst-cooperative/pudl #3540") and PR [!3565](<https://github.com/catalyst-cooperative/pudl/pull/3565> "GitHub Pull Request: catalyst-cooperative/pudl #3565").
- Added new tables from EIA AEO table 54:

  - [`core_eiaaeo__yearly_projected_generation_in_electric_sector_by_technology`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eiaaeo-yearly-projected-generation-in-electric-sector-by-technology>) contains generation capacity & generation projections for the electric sector, broken out by technology type. See [\#3581](<https://github.com/catalyst-cooperative/pudl/issues/3581> "GitHub Issue: catalyst-cooperative/pudl #3581") and [!3582](<https://github.com/catalyst-cooperative/pudl/pull/3582> "GitHub Pull Request: catalyst-cooperative/pudl #3582").
  - [`core_eiaaeo__yearly_projected_generation_in_end_use_sectors_by_fuel_type`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eiaaeo-yearly-projected-generation-in-end-use-sectors-by-fuel-type>) contains generation capacity & generation projections for the electric sector, broken out by technology type. See [\#3581](<https://github.com/catalyst-cooperative/pudl/issues/3581> "GitHub Issue: catalyst-cooperative/pudl #3581") and [!3598](<https://github.com/catalyst-cooperative/pudl/pull/3598> "GitHub Pull Request: catalyst-cooperative/pudl #3598").
  - [`core_eiaaeo__yearly_projected_electric_sales`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eiaaeo-yearly-projected-electric-sales>) contains electric sales projections until 2050, broken out by customer type. See [\#3581](<https://github.com/catalyst-cooperative/pudl/issues/3581> "GitHub Issue: catalyst-cooperative/pudl #3581") and [!3617](<https://github.com/catalyst-cooperative/pudl/pull/3617> "GitHub Pull Request: catalyst-cooperative/pudl #3617").

#### NREL ATB

- Added new NREL ATB tables with annual technology cost and performance projections. See issue [\#3465](<https://github.com/catalyst-cooperative/pudl/issues/3465> "GitHub Issue: catalyst-cooperative/pudl #3465") and PRs [!3498](<https://github.com/catalyst-cooperative/pudl/pull/3498> "GitHub Pull Request: catalyst-cooperative/pudl #3498"), [!3570](<https://github.com/catalyst-cooperative/pudl/pull/3570> "GitHub Pull Request: catalyst-cooperative/pudl #3570").

#### EIA-930

- Added hourly generation, demand, and interchange tables from the EIA-930. See issues [\#3486](<https://github.com/catalyst-cooperative/pudl/issues/3486> "GitHub Issue: catalyst-cooperative/pudl #3486"), [\#3505](<https://github.com/catalyst-cooperative/pudl/issues/3505> "GitHub Issue: catalyst-cooperative/pudl #3505") PR [!3584](<https://github.com/catalyst-cooperative/pudl/pull/3584> "GitHub Pull Request: catalyst-cooperative/pudl #3584") and [this issue in the PUDL archiver repo](<https://github.com/catalyst-cooperative/pudl-archiver/issues/295>). See the data source documentation [EIA Form 930 – Hourly and Daily Balancing Authority Operations Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia930.html>) for more information.

#### EPA CEMS

- Added 2024 Q1 of CEMS data. See [\#3620](<https://github.com/catalyst-cooperative/pudl/issues/3620> "GitHub Issue: catalyst-cooperative/pudl #3620") and [!3624](<https://github.com/catalyst-cooperative/pudl/pull/3624> "GitHub Pull Request: catalyst-cooperative/pudl #3624")

#### EIA Bulk Electricity Data

- Updated the EIA Bulk Electricity data archive to include data that was available as of 2024-05-01, which covers up through 2024-02-01 (3 months more than the previously used archive). See PR [!3615](<https://github.com/catalyst-cooperative/pudl/pull/3615> "GitHub Pull Request: catalyst-cooperative/pudl #3615").

#### FERC Form 1

- Added new [`out_ferc1__yearly_rate_base`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-rate-base>) table which includes granular financial data regarding what utilities include in their rate bases. See epic [\#2016](<https://github.com/catalyst-cooperative/pudl/issues/2016> "GitHub Issue: catalyst-cooperative/pudl #2016").

### Data Cleaning

- When `generator_operating_date` values are too inconsistent to be harvested successfully, we now take the max date within a year and attempt to harvest again, to rescue records lost because of inconsistent month reporting in EIA-860 and 860M. See [\#3340](<https://github.com/catalyst-cooperative/pudl/issues/3340> "GitHub Issue: catalyst-cooperative/pudl #3340") and PR [!3419](<https://github.com/catalyst-cooperative/pudl/pull/3419> "GitHub Pull Request: catalyst-cooperative/pudl #3419"). This change also fixed a bug that was preventing other columns harvested with a special process from being saved.
- When ingesting FERC 1 XBRL filings, we now take the most recent non-null value instead of the value from the latest filing that applies for a specific row. This means that we no longer lose data if a utility posts a FERC filing with only a small number of updated values.

### EIA - FERC1 Record Linkage Model Update

We merged in a refactor of the EIA plant parts to FERC1 plants record linkage model, which was generously supported by a [CCAI Innovation Grant](<https://www.climatechange.ai/calls/innovation_grants>). This replaced the linear regression model with a model built with the Python package [Splink](<https://moj-analytical-services.github.io/splink/index.html>). Splink provides helpful visualizations to understand model performance and parameter tuning, which can be generated with `devtools/splink-ferc1-eia-match.ipynb`. We measured model performance with precision - a measure of accuracy when the model makes a prediction, recall - a measure of coverage of FERC records model predicted a match for, and accuracy - a measure of overall correctness of the predictions. Model performance improved and now has a precision of .94, recall of .9, and overall accuracy of .85.

### Schema Changes

- Added `balancing_authority_code_eia` and `sector_id_eia` into the [`core_eia860m__changelog_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860m-changelog-generators>) table. The BA codes reported in the raw data contained a lot of non-standard values, which have now been standardized. See issue [\#3437](<https://github.com/catalyst-cooperative/pudl/issues/3437> "GitHub Issue: catalyst-cooperative/pudl #3437") and PR [!3442](<https://github.com/catalyst-cooperative/pudl/pull/3442> "GitHub Pull Request: catalyst-cooperative/pudl #3442").
- Renamed the `utc_datetime` column found in the FERC-714 tables to `datetime_utc` in order to be consistent with `operating_datetime_utc` in the EPA CEMS data, and the new hourly renewable generation profiles in the GridPath RA Toolkit. See PR [!3514](<https://github.com/catalyst-cooperative/pudl/pull/3514> "GitHub Pull Request: catalyst-cooperative/pudl #3514").
- Renamed the utility and balancing authority service territory tables to better conform to our naming conventions: `out_eia861__compiled_geometry_utilities` is now [`out_eia861__yearly_utility_service_territory`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia861-yearly-utility-service-territory>) and `out_eia861__compiled_geometry_balancing_authorities` is now [`out_eia861__yearly_balancing_authority_service_territory`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia861-yearly-balancing-authority-service-territory>). See PR [!3552](<https://github.com/catalyst-cooperative/pudl/pull/3552> "GitHub Pull Request: catalyst-cooperative/pudl #3552").
- All hourly tables are now published only as Apache Parquet files, rather than being written to the main PUDL SQLite database. This reduces the size of the PUDL DB, and also makes accessing these large table much faster both during data processing and for end users. See PR [!3584](<https://github.com/catalyst-cooperative/pudl/pull/3584> "GitHub Pull Request: catalyst-cooperative/pudl #3584"). Affected tables include:

  - [`core_eia930__hourly_interchange`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia930-hourly-interchange>)
  - [`core_eia930__hourly_net_generation_by_energy_source`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia930-hourly-net-generation-by-energy-source>)
  - [`core_eia930__hourly_operations`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia930-hourly-operations>)
  - [`core_eia930__hourly_subregion_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia930-hourly-subregion-demand>)
  - [`core_epacems__hourly_emissions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epacems-hourly-emissions>)
  - [`out_ferc714__hourly_estimated_state_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-hourly-estimated-state-demand>)
  - [`out_ferc714__hourly_planning_area_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-hourly-planning-area-demand>)
  - [`out_gridpathratoolkit__hourly_available_capacity_factor`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-gridpathratoolkit-hourly-available-capacity-factor>)

  The FERC-714 hourly demand tables have been removed from the `pudl.output.pudltabl.PudlTabl` class, which has been deprecated.
- The long derelict `core_ferc__codes_accounts` table has been removed from the PUDL database. This table contained descriptions of the FERC accounts that were found in the Electric Plant in Service table, but only pertained to a single year, and was not being referenced or maintained elsewhere. See PR [!3584](<https://github.com/catalyst-cooperative/pudl/pull/3584> "GitHub Pull Request: catalyst-cooperative/pudl #3584").
- Additional columns were added to the [`core_eia__codes_balancing_authorities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia-codes-balancing-authorities>) table, indicating the timezone associated with each BA's reporting, whether it is a generation only BA, and its date of retirement, and what region it is part of. See PR [!3584](<https://github.com/catalyst-cooperative/pudl/pull/3584> "GitHub Pull Request: catalyst-cooperative/pudl #3584").
- A new [`core_eia__codes_balancing_authority_subregions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia-codes-balancing-authority-subregions>) table was added to describe the relationships between BAs and their subregions. See PR [!3584](<https://github.com/catalyst-cooperative/pudl/pull/3584> "GitHub Pull Request: catalyst-cooperative/pudl #3584").

### Bug Fixes

- Ensure that all columns fed into the harvesting / reconciliation process are encoded before harvesting takes place, improving the consistency of harvested fields. See issue [\#3542](<https://github.com/catalyst-cooperative/pudl/issues/3542> "GitHub Issue: catalyst-cooperative/pudl #3542") and PR [!3558](<https://github.com/catalyst-cooperative/pudl/pull/3558> "GitHub Pull Request: catalyst-cooperative/pudl #3558"). This change also simplifies the encoding process in the vast majority of cases, since the same global set of encoders can be used on any dataframe, with every column encoded based on the field definitions and FK constraints associated with the column name.

### CLI Changes

- Removed the `--clobber` option from the `ferc_to_sqlite` command and associated assets. We rebuild these databases infrequently, and needing to either edit the runtime parameters in Dagster's Launchpad or remove the existing databases from the filesystem manually are brittle. Partly in response to issue [\#3612](<https://github.com/catalyst-cooperative/pudl/issues/3612> "GitHub Issue: catalyst-cooperative/pudl #3612"); see PR [!3622](<https://github.com/catalyst-cooperative/pudl/pull/3622> "GitHub Pull Request: catalyst-cooperative/pudl #3622").

## v2024.2.6 (2024-02-25)

The main impetus behind this release is the quarterly update of some of our core datasets with preliminary data for 2023Q4. The [EIA Form 860 – Annual Electric Generator Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>), [EPA Hourly Continuous Emission Monitoring System (CEMS)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>), and bulk EIA API data are all up to date through the end of 2023, while the [EIA Form 923 – Power Plant Operations Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia923.html>) lags a month behind and is currently only available through November, 2023. We also addressed several issues we found in our initial release automation process that will make it easier for us to do more frequent releases, like this one!

We're also for the first time publishing the full historical time series of of generator data available in the EIA860M, rather than just using the most recent release to update the EIA860 outputs. This enables tracking of how planned fossil plant retirement dates have evolved over time.

There are also updates to our data validation system, a new version of Pandas, and experimental Parquet outputs. See below for the details.

### New Data Coverage

- Add EIA860M data through December 2023 [\#3313](<https://github.com/catalyst-cooperative/pudl/issues/3313> "GitHub Issue: catalyst-cooperative/pudl #3313"), [!3367](<https://github.com/catalyst-cooperative/pudl/pull/3367> "GitHub Pull Request: catalyst-cooperative/pudl #3367").
- Add 2023 Q4 of CEMS data. See [\#3315](<https://github.com/catalyst-cooperative/pudl/issues/3315> "GitHub Issue: catalyst-cooperative/pudl #3315"), [!3379](<https://github.com/catalyst-cooperative/pudl/pull/3379> "GitHub Pull Request: catalyst-cooperative/pudl #3379").
- Add EIA923 monthly data through November 2023 [\#3314](<https://github.com/catalyst-cooperative/pudl/issues/3314> "GitHub Issue: catalyst-cooperative/pudl #3314"), [!3398](<https://github.com/catalyst-cooperative/pudl/pull/3398> "GitHub Pull Request: catalyst-cooperative/pudl #3398"), [!3422](<https://github.com/catalyst-cooperative/pudl/pull/3422> "GitHub Pull Request: catalyst-cooperative/pudl #3422").
- Create a new table [`core_eia860m__changelog_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860m-changelog-generators>) which tracks the evolution of all generator data reported in the EIA860M, in particular the stated retirement dates. see issue [\#3330](<https://github.com/catalyst-cooperative/pudl/issues/3330> "GitHub Issue: catalyst-cooperative/pudl #3330") and PR [!3331](<https://github.com/catalyst-cooperative/pudl/pull/3331> "GitHub Pull Request: catalyst-cooperative/pudl #3331"). Previously only the most recent month of reported EIA860M data was available within the PUDL DB.

### Release Infrastructure

- Use the same logic to merge version tags into the `stable` branch as we are using to merge the nightly build tags into the `nightly` branch. See PR [!3347](<https://github.com/catalyst-cooperative/pudl/pull/3347> "GitHub Pull Request: catalyst-cooperative/pudl #3347")
- Automatically place a [temporary object hold](<https://cloud.google.com/storage/docs/holding-objects#use-object-holds>) on all versioned data releases that we publish to GCS, to ensure that they can't be accidentally deleted. See issue [\#3400](<https://github.com/catalyst-cooperative/pudl/issues/3400> "GitHub Issue: catalyst-cooperative/pudl #3400") and PR [!3421](<https://github.com/catalyst-cooperative/pudl/pull/3421> "GitHub Pull Request: catalyst-cooperative/pudl #3421").

### Schema Changes

- Restored the individual FERC Form 1 plant output tables, providing direct access to denormalized versions of the specific plant types via:

  - [`out_ferc1__yearly_steam_plants_sched402`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-steam-plants-sched402>)
  - [`out_ferc1__yearly_small_plants_sched410`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-small-plants-sched410>)
  - [`out_ferc1__yearly_hydroelectric_plants_sched406`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-hydroelectric-plants-sched406>)
  - [`out_ferc1__yearly_pumped_storage_plants_sched408`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-pumped-storage-plants-sched408>)

  See issue [\#3416](<https://github.com/catalyst-cooperative/pudl/issues/3416> "GitHub Issue: catalyst-cooperative/pudl #3416") & PR [!3417](<https://github.com/catalyst-cooperative/pudl/pull/3417> "GitHub Pull Request: catalyst-cooperative/pudl #3417")

### Data Validation with Pandera

We've started integrating `pandera` dataframe schemas and checks with `dagster` [asset checks](<https://docs.dagster.io/concepts/assets/asset-checks>) to validate data while our ETL pipeline is running instead of only after all the data has been produced. Initially we are using the various database schema checks that are generated by our metadata, but the goal is to migrate all of our data validation tests into this framework over time, and to start using it to encode any new data validations immediately. See issues [\#941](<https://github.com/catalyst-cooperative/pudl/issues/941> "GitHub Issue: catalyst-cooperative/pudl #941"), [\#1572](<https://github.com/catalyst-cooperative/pudl/issues/1572> "GitHub Issue: catalyst-cooperative/pudl #1572"), [\#3318](<https://github.com/catalyst-cooperative/pudl/issues/3318> "GitHub Issue: catalyst-cooperative/pudl #3318"), [\#3412](<https://github.com/catalyst-cooperative/pudl/issues/3412> "GitHub Issue: catalyst-cooperative/pudl #3412") and PR [!3282](<https://github.com/catalyst-cooperative/pudl/pull/3282> "GitHub Pull Request: catalyst-cooperative/pudl #3282").

### Pandas 2.2

We've updated to Pandas 2.2, which has a number of changes and deprecations. See PRs [!3272](<https://github.com/catalyst-cooperative/pudl/pull/3272> "GitHub Pull Request: catalyst-cooperative/pudl #3272"), [!3410](<https://github.com/catalyst-cooperative/pudl/pull/3410> "GitHub Pull Request: catalyst-cooperative/pudl #3410").

- Changes in [how merge results are sorted](<https://pandas.pydata.org/pandas-docs/stable/whatsnew/v2.2.0.html#merge-and-dataframe-join-now-consistently-follow-documented-sort-behavior>) impacted the assignment of `unit_id_pudl` values, so any hard-coded values that dependent on the previous assignments will likely be incorrect now. We had to update a number of tests and FERC1-EIA record linkage training data to account for this change.
- Pandas is also deprecating the use of the `AS` frequency alias, in favor of `YS`, so many references to the old alias have been updated.
- We've switched to using the `calamine` engine for reading Excel files, which is much faster than the old `openpyxl` library.

### Parquet Outputs

The ETL now outputs PyArrow Parquet files for all tables that are written to the PUDL DB. The Parquet outputs are used as the interim storage for the ETL, rather than reading all tables out of the SQLite DB. We aren't publicly distributing the Parquet outputs yet, but are giving them a test run with some existing users. See [\#3102](<https://github.com/catalyst-cooperative/pudl/issues/3102> "GitHub Issue: catalyst-cooperative/pudl #3102") [!3296](<https://github.com/catalyst-cooperative/pudl/pull/3296> "GitHub Pull Request: catalyst-cooperative/pudl #3296"), [!3399](<https://github.com/catalyst-cooperative/pudl/pull/3399> "GitHub Pull Request: catalyst-cooperative/pudl #3399").

### Dependencies

- Update PUDL to use Python 3.12. See issue [\#3327](<https://github.com/catalyst-cooperative/pudl/issues/3327> "GitHub Issue: catalyst-cooperative/pudl #3327") and PR [!3413](<https://github.com/catalyst-cooperative/pudl/pull/3413> "GitHub Pull Request: catalyst-cooperative/pudl #3413").

## v2024.02.05

This release contains only minor data updates compared to what we put out in December, however the database naming conventions and release process has changed pretty dramatically. We are confident these changes will make the data we publish more accessible, and allow us to push out updates much more frequently going forward.

We also finally merged in improvements and generalizations to our record linkage processes, which were generously supported by a [CCAI Innovation Grant](<https://www.climatechange.ai/calls/innovation_grants>). Connecting disparate public datasets that describe the same physical infrastructure and corporate entities is one of the most valuable improvements we make to the data, and we are excited to be able to be able to do it in a more general, reproducible way so we can easily apply it to other datasets. We've already started work on a Mozilla Foundation grant to link SEC data to the FERC and EIA data we already have, allowing us to track ownership relationships between utility holding companies and their many subsidiaries. We expect the same kind of process will be useful for linking the PHMSA gas pipeline data to natural gas utilities that report to EIA and FERC.

### Database Naming Conventions

Our main focus with this release was to overhaul the naming system for our nearly 200 database tables. This will hopefully make it easier to find what you're looking for, especially if you are a new PUDL user. We think it will also make it easier for us to keep the database organized as we continue to expand its scope. For an explanation of the new naming conventions, see [Naming Conventions](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/naming_conventions.html>), and to see the full list of all available tables, see the [PUDL Data Dictionary](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html>).

This is a major breaking change for anybody is accessing the database directly. Stick with the [v2023.12.01](<#release-v2023-12-01>) release until you're ready to update your references to the old database table names. For the time being we have patched the old `pudl.output.pudltabl.PudlTabl` class so that it behaves as similarly as possible to before. However, we plan to remove this output class in the near future, and no new database tables will be made accessible through it. Going forward we expect users to use the database directly, freeing them from the need to install all of the software and dependencies which we use to produce it, hopefully improving the data's technical accessibility and platform independence.

For more development details see [\#2765](<https://github.com/catalyst-cooperative/pudl/issues/2765> "GitHub Issue: catalyst-cooperative/pudl #2765") which was the main epic tracking this process (with many sub-issues: [\#2777](<https://github.com/catalyst-cooperative/pudl/issues/2777> "GitHub Issue: catalyst-cooperative/pudl #2777"), [\#2788](<https://github.com/catalyst-cooperative/pudl/issues/2788> "GitHub Issue: catalyst-cooperative/pudl #2788"), [\#2812](<https://github.com/catalyst-cooperative/pudl/issues/2812> "GitHub Issue: catalyst-cooperative/pudl #2812"), [\#2868](<https://github.com/catalyst-cooperative/pudl/issues/2868> "GitHub Issue: catalyst-cooperative/pudl #2868"), [\#2992](<https://github.com/catalyst-cooperative/pudl/issues/2992> "GitHub Issue: catalyst-cooperative/pudl #2992"), [\#3030](<https://github.com/catalyst-cooperative/pudl/issues/3030> "GitHub Issue: catalyst-cooperative/pudl #3030"), [\#3173](<https://github.com/catalyst-cooperative/pudl/issues/3173> "GitHub Issue: catalyst-cooperative/pudl #3173"), [\#3174](<https://github.com/catalyst-cooperative/pudl/issues/3174> "GitHub Issue: catalyst-cooperative/pudl #3174"), [\#3223](<https://github.com/catalyst-cooperative/pudl/issues/3223> "GitHub Issue: catalyst-cooperative/pudl #3223")) and PR [!2818](<https://github.com/catalyst-cooperative/pudl/pull/2818> "GitHub Pull Request: catalyst-cooperative/pudl #2818").

### Changes to CLI Tools

- The `epacems_to_parquet` and `state_demand` scripts have been retired in favor of using the Dagster UI. See [\#3107](<https://github.com/catalyst-cooperative/pudl/issues/3107> "GitHub Issue: catalyst-cooperative/pudl #3107") and [!3086](<https://github.com/catalyst-cooperative/pudl/pull/3086> "GitHub Pull Request: catalyst-cooperative/pudl #3086"). Visualizations of hourly state-level electricity demand have been moved into our example notebooks which can be found both [on Kaggle](<https://www.kaggle.com/code/catalystcooperative/02-state-hourly-electricity-demand>) and [on GitHub](<https://github.com/catalyst-cooperative/pudl-examples/>)
- The `pudl_setup` script has been retired. All input/output locations are now set using the `$PUDL_INPUT` and `$PUDL_OUTPUT` environment variables. See [\#3107](<https://github.com/catalyst-cooperative/pudl/issues/3107> "GitHub Issue: catalyst-cooperative/pudl #3107") and [!3086](<https://github.com/catalyst-cooperative/pudl/pull/3086> "GitHub Pull Request: catalyst-cooperative/pudl #3086").
- The `pudl.analysis.service_territory.pudl_service_territories` script has been fixed, and can be used to generate [GeoParquet](<https://geoparquet.org/>) outputs describing historical utility and balancing authority service territories. See [\#1174](<https://github.com/catalyst-cooperative/pudl/issues/1174> "GitHub Issue: catalyst-cooperative/pudl #1174") and [!3086](<https://github.com/catalyst-cooperative/pudl/pull/3086> "GitHub Pull Request: catalyst-cooperative/pudl #3086").

### Development Infrastructure

- Automate the process of doing software and data releases when a new version tag is pushed to facilitate continuous deployment. See [!3127](<https://github.com/catalyst-cooperative/pudl/pull/3127> "GitHub Pull Request: catalyst-cooperative/pudl #3127"), [!3158](<https://github.com/catalyst-cooperative/pudl/pull/3158> "GitHub Pull Request: catalyst-cooperative/pudl #3158")
- To make development more convenient given our long-running integration tests, the PUDL repository now uses a [merge queue](<https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue>).
- Switch to using Google Batch for our data builds. See [!3211](<https://github.com/catalyst-cooperative/pudl/pull/3211> "GitHub Pull Request: catalyst-cooperative/pudl #3211").
- Deprecated the `dev` branch and updated our nightly builds and GitHub workflow to use three persistent branches: `main` for bleeding edge changes, `nightly` for the most recent commit to have a successful nightly build output, and `stable` for the most recently released version of PUDL. The `nightly` and `stable` branches are protected and automatically updated. Build outputs are now written to `gs://builds.catalyst.coop` and retained for 30 days. See issues [\#3140](<https://github.com/catalyst-cooperative/pudl/issues/3140> "GitHub Issue: catalyst-cooperative/pudl #3140"), [\#3179](<https://github.com/catalyst-cooperative/pudl/issues/3179> "GitHub Issue: catalyst-cooperative/pudl #3179") and PRs [!3195](<https://github.com/catalyst-cooperative/pudl/pull/3195> "GitHub Pull Request: catalyst-cooperative/pudl #3195"), [!3206](<https://github.com/catalyst-cooperative/pudl/pull/3206> "GitHub Pull Request: catalyst-cooperative/pudl #3206"), [!3212](<https://github.com/catalyst-cooperative/pudl/pull/3212> "GitHub Pull Request: catalyst-cooperative/pudl #3212"), [!3188](<https://github.com/catalyst-cooperative/pudl/pull/3188> "GitHub Pull Request: catalyst-cooperative/pudl #3188"), [!3164](<https://github.com/catalyst-cooperative/pudl/pull/3164> "GitHub Pull Request: catalyst-cooperative/pudl #3164")

### Record Linkage Improvements

- The [`pudl.analysis.record_linkage.eia_ferc1_record_linkage`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/record_linkage/eia_ferc1_record_linkage.html#pudl.analysis.record_linkage.eia_ferc1_record_linkage>) module has been refactored substantially to make use of more generic PUDL record linkage infrastructure and include extra cleaning steps. This resulted in around 500 or 2% of matches changing. See [catalyst-cooperative/ccai-entity-matching\#108](<http://github.com/catalyst-cooperative/ccai-entity-matching/issues/108>) and [!3184](<https://github.com/catalyst-cooperative/pudl/pull/3184> "GitHub Pull Request: catalyst-cooperative/pudl #3184").
- Update the FERC Form 1 plant ID assignment (Identifying related plant records from different years within the FERC Form 1 data) to use the new record linkage infrastructure. See [!3007](<https://github.com/catalyst-cooperative/pudl/pull/3007> "GitHub Pull Request: catalyst-cooperative/pudl #3007"), [!3137](<https://github.com/catalyst-cooperative/pudl/pull/3137> "GitHub Pull Request: catalyst-cooperative/pudl #3137")

### New Data Coverage

- Updated [EPA Hourly Continuous Emission Monitoring System (CEMS)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) to switch to pulling the quarterly updates of CEMS instead of the annual files. Integrates CEMS through 2023Q3. See issue [\#2973](<https://github.com/catalyst-cooperative/pudl/issues/2973> "GitHub Issue: catalyst-cooperative/pudl #2973") & PR [!3096](<https://github.com/catalyst-cooperative/pudl/pull/3096> "GitHub Pull Request: catalyst-cooperative/pudl #3096"), [!3139](<https://github.com/catalyst-cooperative/pudl/pull/3139> "GitHub Pull Request: catalyst-cooperative/pudl #3139").
- Began integration of PHMSA gas distribution and transmission tables into PUDL, extracting raw data from 1990-present. Note that these tables are not yet being written to the database as they are still raw. See epic [\#2848](<https://github.com/catalyst-cooperative/pudl/issues/2848> "GitHub Issue: catalyst-cooperative/pudl #2848"), and constituent PRs: [!2932](<https://github.com/catalyst-cooperative/pudl/pull/2932> "GitHub Pull Request: catalyst-cooperative/pudl #2932"), [!3242](<https://github.com/catalyst-cooperative/pudl/pull/3242> "GitHub Pull Request: catalyst-cooperative/pudl #3242"), [!3254](<https://github.com/catalyst-cooperative/pudl/pull/3254> "GitHub Pull Request: catalyst-cooperative/pudl #3254"), [!3260](<https://github.com/catalyst-cooperative/pudl/pull/3260> "GitHub Pull Request: catalyst-cooperative/pudl #3260"), [!3262](<https://github.com/catalyst-cooperative/pudl/pull/3262> "GitHub Pull Request: catalyst-cooperative/pudl #3262"), [!3266](<https://github.com/catalyst-cooperative/pudl/pull/3266> "GitHub Pull Request: catalyst-cooperative/pudl #3266"), [!3267](<https://github.com/catalyst-cooperative/pudl/pull/3267> "GitHub Pull Request: catalyst-cooperative/pudl #3267"), [!3269](<https://github.com/catalyst-cooperative/pudl/pull/3269> "GitHub Pull Request: catalyst-cooperative/pudl #3269"), [!3270](<https://github.com/catalyst-cooperative/pudl/pull/3270> "GitHub Pull Request: catalyst-cooperative/pudl #3270"), [!3279](<https://github.com/catalyst-cooperative/pudl/pull/3279> "GitHub Pull Request: catalyst-cooperative/pudl #3279"), [!3280](<https://github.com/catalyst-cooperative/pudl/pull/3280> "GitHub Pull Request: catalyst-cooperative/pudl #3280").
- We began integration of data from EIA Forms 176, 191, and 757, describing natural gas sources, storage, transportation, and disposition. Note this data is still in its raw extracted form and is not yet being written to the PUDL DB. See [!3304](<https://github.com/catalyst-cooperative/pudl/pull/3304> "GitHub Pull Request: catalyst-cooperative/pudl #3304"), [!3227](<https://github.com/catalyst-cooperative/pudl/pull/3227> "GitHub Pull Request: catalyst-cooperative/pudl #3227")
- Updated the EIA Bulk Electricity data archive so that the available data now to runs through 2023-10-01. See [!3252](<https://github.com/catalyst-cooperative/pudl/pull/3252> "GitHub Pull Request: catalyst-cooperative/pudl #3252"). Also added this dataset to the set of data that will automatically generate archives each month. See [This PUDL Archiver PR](<https://github.com/catalyst-cooperative/pudl-archiver/pull/257>) and [this Zenodo archive](<https://doi.org/10.5281/zenodo.10525348>)

### Data Cleaning

- Filled in null annual balances with fourth-quarter quarterly balances in [`core_ferc1__yearly_balance_sheet_liabilities_sched110`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-balance-sheet-liabilities-sched110>). [\#3233](<https://github.com/catalyst-cooperative/pudl/issues/3233> "GitHub Issue: catalyst-cooperative/pudl #3233") and [!3234](<https://github.com/catalyst-cooperative/pudl/pull/3234> "GitHub Pull Request: catalyst-cooperative/pudl #3234").
- Added a notebook `devtools/debug-column-mapping.ipynb` to make debugging manual column maps for new datasets simpler and faster.

### Metadata Cleaning

- Fix metadata structures and pyarrow schema generation process so that all tables can now be output as Parquet files. See issue [\#3102](<https://github.com/catalyst-cooperative/pudl/issues/3102> "GitHub Issue: catalyst-cooperative/pudl #3102") and PR [!3222](<https://github.com/catalyst-cooperative/pudl/pull/3222> "GitHub Pull Request: catalyst-cooperative/pudl #3222").
- Made a description field mandatory for all instances of `Field` and `Resource`. Updated the [`pudl.metadata.fields.FIELD_METADATA`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/fields.html#pudl.metadata.fields.FIELD_METADATA>) and [`pudl.metadata.resources.RESOURCE_METADATA`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/resources/index.html#pudl.metadata.resources.RESOURCE_METADATA>) so that all of them have a description. This primarily affected [EIA Form 861 -- Annual Electric Power Industry Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia861.html>) tables. See [\#3224](<https://github.com/catalyst-cooperative/pudl/issues/3224> "GitHub Issue: catalyst-cooperative/pudl #3224"), [!3283](<https://github.com/catalyst-cooperative/pudl/pull/3283> "GitHub Pull Request: catalyst-cooperative/pudl #3283").
- Removed fields that are not used in any tables and removed the xfail from the `test_defined_fields_are_used` test. [\#3224](<https://github.com/catalyst-cooperative/pudl/issues/3224> "GitHub Issue: catalyst-cooperative/pudl #3224"), [!3283](<https://github.com/catalyst-cooperative/pudl/pull/3283> "GitHub Pull Request: catalyst-cooperative/pudl #3283").

## v2023.12.01

### Dagster Adoption

- After comparing comparing python orchestration tools [\#1487](<https://github.com/catalyst-cooperative/pudl/issues/1487> "GitHub Issue: catalyst-cooperative/pudl #1487"), we decided to adopt [Dagster](<https://dagster.io/>). Dagster will allow us to parallelize the ETL, persist datafarmes at any step in the data cleaning process, visualize data dependencies and run subsets of the ETL from upstream caches.
- We are converting PUDL code to use dagster concepts in two phases. The first phase converts the ETL portion of the code base to use [software defined assets](<https://docs.dagster.io/concepts/assets/software-defined-assets>) [\#1570](<https://github.com/catalyst-cooperative/pudl/issues/1570> "GitHub Issue: catalyst-cooperative/pudl #1570"). The second phase converts the output and analysis tables in the `pudl.output.pudltabl.PudlTabl` class to use software defined assets, replacing the existing `pudl_out` output functions.
- General changes:

  - `pudl.etl` is now a subpackage that collects all pudl assets into a dagster [Definition](<https://docs.dagster.io/concepts/code-locations>).
  - The `pudl_settings`, `Datastore` and `DatasetSettings` are now dagster resources. See `pudl.resources`.
  - The `pudl_etl` and `ferc_to_sqlite` commands no longer support loading specific tables. The commands run all of the tables. Use dagster assets to run subsets of the tables.
  - The `--clobber` argument has been removed from the `pudl_etl` command.
  - New static method [`pudl.metadata.classes.Package.get_etl_group_tables`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.Package.get_etl_group_tables>) returns the resources ids for a given etl group.
  - `pudl.settings.FercToSqliteSettings` class now loads all FERC datasources if no datasets are specified.
  - The Excel extractor in `pudl.extract.excel` has been updated to parallelize Excel spreadsheet extraction using Dagster `@multi_asset` functionality, thanks to [@dstansby](<https://github.com/dstansby> "GitHub User: dstansby"). This is currently being used for EIA-860, 861 and 923 data. See [\#2385](<https://github.com/catalyst-cooperative/pudl/issues/2385> "GitHub Issue: catalyst-cooperative/pudl #2385") and PRs [!2644](<https://github.com/catalyst-cooperative/pudl/pull/2644> "GitHub Pull Request: catalyst-cooperative/pudl #2644"), [!2943](<https://github.com/catalyst-cooperative/pudl/pull/2943> "GitHub Pull Request: catalyst-cooperative/pudl #2943").
- EIA ETL changes:

  - The EIA table level cleaning functions are now dagster assets. The table level cleaning assets now have a "clean\_" prefix and a "\_{datasource}" suffix to distinguish them from the final harvested tables.
  - `pudl.transform.eia.transform()` is now a `@multi_asset` that depends on all of the EIA table level cleaning functions / assets.
- EPA CEMS ETL changes:

  - `pudl.transform.epacems.transform` now loads the `epacamd_eia` and `plants_entity_eia` tables as dataframes using the `pudl.io_manager.pudl_sqlite_io_manager` instead of reading the tables using a `pudl_engine`.
  - Adds a Ohio plant that is in 2021 CEMS but missing from EIA since 2018 to the `additional_epacems_plants.csv` sheet.
- FERC ETL changes:

  - `pudl.extract.ferc1.dbf2sqlite()` and `pudl.extract.xbrl.xbrl2sqlite()` are now configurable dagster ops. These ops make up the `ferc_to_sqlite` dagster graph in `pudl.ferc_to_sqlite.defs`.
  - FERC 714 extraction methods are now subsettable by year, with 2019 and 2020 data included in the `etl_fast.yml` by default. See [\#2628](<https://github.com/catalyst-cooperative/pudl/issues/2628> "GitHub Issue: catalyst-cooperative/pudl #2628") and PR [!2649](<https://github.com/catalyst-cooperative/pudl/pull/2649> "GitHub Pull Request: catalyst-cooperative/pudl #2649").
- Census DP1 ETL changes:

  - `pudl.convert.censusdp1tract_to_sqlite` and [`pudl.output.censusdp1tract`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/output/censusdp1tract.html#pudl.output.censusdp1tract>) are now integrated into dagster. See [\#1973](<https://github.com/catalyst-cooperative/pudl/issues/1973> "GitHub Issue: catalyst-cooperative/pudl #1973") and [!2621](<https://github.com/catalyst-cooperative/pudl/pull/2621> "GitHub Pull Request: catalyst-cooperative/pudl #2621").

### New Asset Naming Convention

There are hundreds of new tables in `pudl.sqlite` now that the methods in `PudlTabl` have been converted to Dagster assets. This significant increase in tables and diversity of table types prompted us to create a new naming convention to make the table names more descriptive and organized. You can read about the new naming convention in the [docs](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/naming_conventions.html#asset-naming>).

To help users migrate away from using `PudlTabl` and our temporary table names, we've created a [google sheet](<https://docs.google.com/spreadsheets/d/1RBuKl_xKzRSLgRM7GIZbc5zUYieWFE20cXumWuv5njo/edit?usp=sharing>) that maps the old table names and `PudlTabl` methods to the new table names.

We've added deprecation warnings to the `PudlTabl` class. We plan to remove `PudlTabl` from the `pudl` package once our known users have successfully migrated to pulling data directly from `pudl.sqlite`.

### Data Coverage

- Updated [EIA Form 860 – Annual Electric Generator Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) to include final release data from 2022, see [\#3008](<https://github.com/catalyst-cooperative/pudl/issues/3008> "GitHub Issue: catalyst-cooperative/pudl #3008") & PR [!3040](<https://github.com/catalyst-cooperative/pudl/pull/3040> "GitHub Pull Request: catalyst-cooperative/pudl #3040").
- Updated [EIA Form 861 – Annual Electric Power Industry Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia861.html>) to include final release data from 2022, see [\#3034](<https://github.com/catalyst-cooperative/pudl/issues/3034> "GitHub Issue: catalyst-cooperative/pudl #3034") & PR [!3048](<https://github.com/catalyst-cooperative/pudl/pull/3048> "GitHub Pull Request: catalyst-cooperative/pudl #3048").
- Updated [EIA Form 923 – Power Plant Operations Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia923.html>) to include final release data from 2022 and monthly YTD data as of October 2023, see [\#3009](<https://github.com/catalyst-cooperative/pudl/issues/3009> "GitHub Issue: catalyst-cooperative/pudl #3009") & PR [!3073](<https://github.com/catalyst-cooperative/pudl/pull/3073> "GitHub Pull Request: catalyst-cooperative/pudl #3073").
- Extracted the raw `raw_eia923__emissions_control` table, see PR [!3100](<https://github.com/catalyst-cooperative/pudl/pull/3100> "GitHub Pull Request: catalyst-cooperative/pudl #3100").
- Updated [EPA Hourly Continuous Emission Monitoring System (CEMS)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) to switch from the old FTP server to the new CAMPD API, and to include 2022 data. Due to changes in the ETL, Alaska, Puerto Rico and Hawaii are now included in CEMS processing. See issue [\#1264](<https://github.com/catalyst-cooperative/pudl/issues/1264> "GitHub Issue: catalyst-cooperative/pudl #1264") & PRs [!2779](<https://github.com/catalyst-cooperative/pudl/pull/2779> "GitHub Pull Request: catalyst-cooperative/pudl #2779"), [!2816](<https://github.com/catalyst-cooperative/pudl/pull/2816> "GitHub Pull Request: catalyst-cooperative/pudl #2816").
- New [`core_epa__assn_eia_epacamd`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epa-assn-eia-epacamd>) crosswalk version v0.3, see issue [\#2317](<https://github.com/catalyst-cooperative/pudl/issues/2317> "GitHub Issue: catalyst-cooperative/pudl #2317") and PR [!2316](<https://github.com/catalyst-cooperative/pudl/pull/2316> "GitHub Pull Request: catalyst-cooperative/pudl #2316"). EPA's updates add manual matches and exclusions focusing on operating units with a generator ID as of 2018.
- New PUDL tables from [FERC Form 1 – Annual Report of Major Electric Utilities](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc1.html>), integrating older DBF and newer XBRL data. See [\#1574](<https://github.com/catalyst-cooperative/pudl/issues/1574> "GitHub Issue: catalyst-cooperative/pudl #1574") for an overview of our progress integrating FERC's XBRL data. To see which DBF and XBRL tables the following PUDL tables are derived from, refer to `pudl.extract.ferc1.TABLE_NAME_MAP`

  - [`core_ferc1__yearly_energy_sources_sched401`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-energy-sources-sched401>), see issue [\#1819](<https://github.com/catalyst-cooperative/pudl/issues/1819> "GitHub Issue: catalyst-cooperative/pudl #1819") & PR [!2094](<https://github.com/catalyst-cooperative/pudl/pull/2094> "GitHub Pull Request: catalyst-cooperative/pudl #2094").
  - [`core_ferc1__yearly_energy_dispositions_sched401`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-energy-dispositions-sched401>), see issue [\#1819](<https://github.com/catalyst-cooperative/pudl/issues/1819> "GitHub Issue: catalyst-cooperative/pudl #1819") & PR [!2100](<https://github.com/catalyst-cooperative/pudl/pull/2100> "GitHub Pull Request: catalyst-cooperative/pudl #2100").
  - [`core_ferc1__yearly_transmission_lines_sched422`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-transmission-lines-sched422>), see issue [\#1822](<https://github.com/catalyst-cooperative/pudl/issues/1822> "GitHub Issue: catalyst-cooperative/pudl #1822") & PR [!2103](<https://github.com/catalyst-cooperative/pudl/pull/2103> "GitHub Pull Request: catalyst-cooperative/pudl #2103")
  - [`core_ferc1__yearly_utility_plant_summary_sched200`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-utility-plant-summary-sched200>), see issue [\#1806](<https://github.com/catalyst-cooperative/pudl/issues/1806> "GitHub Issue: catalyst-cooperative/pudl #1806") & PR [!2105](<https://github.com/catalyst-cooperative/pudl/pull/2105> "GitHub Pull Request: catalyst-cooperative/pudl #2105").
  - [`core_ferc1__yearly_balance_sheet_assets_sched110`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-balance-sheet-assets-sched110>), see issue [\#1805](<https://github.com/catalyst-cooperative/pudl/issues/1805> "GitHub Issue: catalyst-cooperative/pudl #1805") & PRs [!2112](<https://github.com/catalyst-cooperative/pudl/pull/2112> "GitHub Pull Request: catalyst-cooperative/pudl #2112"), [!2127](<https://github.com/catalyst-cooperative/pudl/pull/2127> "GitHub Pull Request: catalyst-cooperative/pudl #2127").
  - [`core_ferc1__yearly_balance_sheet_liabilities_sched110`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-balance-sheet-liabilities-sched110>), see issue [\#1810](<https://github.com/catalyst-cooperative/pudl/issues/1810> "GitHub Issue: catalyst-cooperative/pudl #1810") & PR [!2134](<https://github.com/catalyst-cooperative/pudl/pull/2134> "GitHub Pull Request: catalyst-cooperative/pudl #2134").
  - [`core_ferc1__yearly_depreciation_summary_sched336`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-depreciation-summary-sched336>), see issue [\#1816](<https://github.com/catalyst-cooperative/pudl/issues/1816> "GitHub Issue: catalyst-cooperative/pudl #1816") & PR [!2143](<https://github.com/catalyst-cooperative/pudl/pull/2143> "GitHub Pull Request: catalyst-cooperative/pudl #2143").
  - [`core_ferc1__yearly_income_statements_sched114`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-income-statements-sched114>), see issue [\#1813](<https://github.com/catalyst-cooperative/pudl/issues/1813> "GitHub Issue: catalyst-cooperative/pudl #1813") & PR [!2147](<https://github.com/catalyst-cooperative/pudl/pull/2147> "GitHub Pull Request: catalyst-cooperative/pudl #2147").
  - [`core_ferc1__yearly_depreciation_changes_sched219`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-depreciation-changes-sched219>) see issue [\#1808](<https://github.com/catalyst-cooperative/pudl/issues/1808> "GitHub Issue: catalyst-cooperative/pudl #1808") & [!2119](<https://github.com/catalyst-cooperative/pudl/pull/2119> "GitHub Pull Request: catalyst-cooperative/pudl #2119").
  - [`core_ferc1__yearly_depreciation_by_function_sched219`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-depreciation-by-function-sched219>) see issue [\#1808](<https://github.com/catalyst-cooperative/pudl/issues/1808> "GitHub Issue: catalyst-cooperative/pudl #1808") & PR [!2183](<https://github.com/catalyst-cooperative/pudl/pull/2183> "GitHub Pull Request: catalyst-cooperative/pudl #2183").
  - [`core_ferc1__yearly_operating_expenses_sched320`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-operating-expenses-sched320>), see issue [\#1817](<https://github.com/catalyst-cooperative/pudl/issues/1817> "GitHub Issue: catalyst-cooperative/pudl #1817") & PR [!2162](<https://github.com/catalyst-cooperative/pudl/pull/2162> "GitHub Pull Request: catalyst-cooperative/pudl #2162").
  - [`core_ferc1__yearly_retained_earnings_sched118`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-retained-earnings-sched118>), see issue [\#1811](<https://github.com/catalyst-cooperative/pudl/issues/1811> "GitHub Issue: catalyst-cooperative/pudl #1811") & PR [!2155](<https://github.com/catalyst-cooperative/pudl/pull/2155> "GitHub Pull Request: catalyst-cooperative/pudl #2155").
  - [`core_ferc1__yearly_cash_flows_sched120`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-cash-flows-sched120>), see issue [\#1821](<https://github.com/catalyst-cooperative/pudl/issues/1821> "GitHub Issue: catalyst-cooperative/pudl #1821") & PR [!2184](<https://github.com/catalyst-cooperative/pudl/pull/2184> "GitHub Pull Request: catalyst-cooperative/pudl #2184").
  - [`core_ferc1__yearly_sales_by_rate_schedules_sched304`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-sales-by-rate-schedules-sched304>), see issue [\#1823](<https://github.com/catalyst-cooperative/pudl/issues/1823> "GitHub Issue: catalyst-cooperative/pudl #1823") & PR [!2205](<https://github.com/catalyst-cooperative/pudl/pull/2205> "GitHub Pull Request: catalyst-cooperative/pudl #2205").
- Harvested owner utilities from the EIA-860 ownership table which are now included in the [`core_eia__entity_utilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia-entity-utilities>) and [`core_pudl__assn_eia_pudl_utilities`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-pudl-assn-eia-pudl-utilities>) tables. See [!2714](<https://github.com/catalyst-cooperative/pudl/pull/2714> "GitHub Pull Request: catalyst-cooperative/pudl #2714"). Renamed columns with owner or operator suffix to differentiate between owner and operator utility columns in [`core_eia860__scd_ownership`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-ownership>) and [`out_eia860__yearly_ownership`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia860-yearly-ownership>). See [!2903](<https://github.com/catalyst-cooperative/pudl/pull/2903> "GitHub Pull Request: catalyst-cooperative/pudl #2903").
- New PUDL tables from [EIA Form 860 – Annual Electric Generator Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>):

  - [`core_eia860__scd_emissions_control_equipment`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-emissions-control-equipment>), see issue [\#2338](<https://github.com/catalyst-cooperative/pudl/issues/2338> "GitHub Issue: catalyst-cooperative/pudl #2338") & PR [!2561](<https://github.com/catalyst-cooperative/pudl/pull/2561> "GitHub Pull Request: catalyst-cooperative/pudl #2561").
  - [`out_eia860__yearly_emissions_control_equipment`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia860-yearly-emissions-control-equipment>), see issue [\#2338](<https://github.com/catalyst-cooperative/pudl/issues/2338> "GitHub Issue: catalyst-cooperative/pudl #2338") & PR [!2561](<https://github.com/catalyst-cooperative/pudl/pull/2561> "GitHub Pull Request: catalyst-cooperative/pudl #2561").
  - [`core_eia860__assn_yearly_boiler_emissions_control_equipment`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-assn-yearly-boiler-emissions-control-equipment>), see [\#2338](<https://github.com/catalyst-cooperative/pudl/issues/2338> "GitHub Issue: catalyst-cooperative/pudl #2338") & PR [!2561](<https://github.com/catalyst-cooperative/pudl/pull/2561> "GitHub Pull Request: catalyst-cooperative/pudl #2561").
  - [`core_eia860__assn_boiler_cooling`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-assn-boiler-cooling>), see [\#2586](<https://github.com/catalyst-cooperative/pudl/issues/2586> "GitHub Issue: catalyst-cooperative/pudl #2586") & PR [!2587](<https://github.com/catalyst-cooperative/pudl/pull/2587> "GitHub Pull Request: catalyst-cooperative/pudl #2587")
  - [`core_eia860__assn_boiler_stack_flue`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-assn-boiler-stack-flue>), see [\#2586](<https://github.com/catalyst-cooperative/pudl/issues/2586> "GitHub Issue: catalyst-cooperative/pudl #2586") & PR [!2587](<https://github.com/catalyst-cooperative/pudl/pull/2587> "GitHub Pull Request: catalyst-cooperative/pudl #2587")
- The [`core_eia860__scd_boilers`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-boilers>) table now includes annual boiler attributes from [EIA Form 860 – Annual Electric Generator Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) Schedule 6.2 Environmental Equipment data, and the new [`core_eia__entity_boilers`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia-entity-boilers>) table now includes static boiler attributes. See issue [\#1162](<https://github.com/catalyst-cooperative/pudl/issues/1162> "GitHub Issue: catalyst-cooperative/pudl #1162") & PR [!2319](<https://github.com/catalyst-cooperative/pudl/pull/2319> "GitHub Pull Request: catalyst-cooperative/pudl #2319").
- All [EIA Form 861 – Annual Electric Power Industry Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia861.html>) tables are now being loaded into the PUDL DB, rather than only being available via an ad-hoc ETL process that was only accessible through the `pudl.output.pudltabl.PudlTabl` class. Note that most of these tables have not been normalized, and the `utility_id_eia` and `balancing_authority_id_eia` values in them haven't been harvested, so these tables have very few valid foreign key relationships with the rest of the database right now -- but at least the data is available in the database! Existing methods for accessing these tables have been preserved. The `PudlTabl` methods just read directly from the DB and apply uniform data types, rather than actually doing the ETL. See [\#2265](<https://github.com/catalyst-cooperative/pudl/issues/2265> "GitHub Issue: catalyst-cooperative/pudl #2265") & [!2403](<https://github.com/catalyst-cooperative/pudl/pull/2403> "GitHub Pull Request: catalyst-cooperative/pudl #2403"). The newly accessible tables contain data from 2001-2021 and include:

  - [`core_eia861__yearly_advanced_metering_infrastructure`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-advanced-metering-infrastructure>)
  - [`core_eia861__yearly_balancing_authority`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-balancing-authority>)
  - [`core_eia861__assn_balancing_authority`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-assn-balancing-authority>)
  - [`core_eia861__yearly_demand_response`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-demand-response>)
  - [`core_eia861__yearly_demand_response_water_heater`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-demand-response-water-heater>)
  - [`core_eia861__yearly_demand_side_management_sales`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-demand-side-management-sales>)
  - [`core_eia861__yearly_demand_side_management_ee_dr`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-demand-side-management-ee-dr>)
  - [`core_eia861__yearly_demand_side_management_misc`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-demand-side-management-misc>)
  - [`core_eia861__yearly_distributed_generation_tech`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-distributed-generation-tech>)
  - [`core_eia861__yearly_distributed_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-distributed-generation-fuel>)
  - [`core_eia861__yearly_distributed_generation_misc`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-distributed-generation-misc>)
  - [`core_eia861__yearly_distribution_systems`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-distribution-systems>)
  - [`core_eia861__yearly_dynamic_pricing`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-dynamic-pricing>)
  - [`core_eia861__yearly_energy_efficiency`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-energy-efficiency>)
  - [`core_eia861__yearly_green_pricing`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-green-pricing>)
  - [`core_eia861__yearly_mergers`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-mergers>)
  - [`core_eia861__yearly_net_metering_customer_fuel_class`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-net-metering-customer-fuel-class>)
  - [`core_eia861__yearly_net_metering_misc`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-net-metering-misc>)
  - [`core_eia861__yearly_non_net_metering_customer_fuel_class`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-non-net-metering-customer-fuel-class>)
  - [`core_eia861__yearly_non_net_metering_misc`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-non-net-metering-misc>)
  - [`core_eia861__yearly_operational_data_revenue`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-operational-data-revenue>)
  - [`core_eia861__yearly_operational_data_misc`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-operational-data-misc>)
  - [`core_eia861__yearly_reliability`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-reliability>)
  - [`core_eia861__yearly_sales`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-sales>)
  - [`core_eia861__yearly_service_territory`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-service-territory>)
  - [`core_eia861__assn_utility`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-assn-utility>)
  - [`core_eia861__yearly_utility_data_nerc`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-utility-data-nerc>)
  - [`core_eia861__yearly_utility_data_rto`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-utility-data-rto>)
  - [`core_eia861__yearly_utility_data_misc`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia861-yearly-utility-data-misc>)
- A couple of tables from [FERC Form 714 – Annual Electric Balancing Authority Area and Planning Area Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc714.html>) have been added to the PUDL DB. These tables contain data from 2006-2020 (2021 is distributed by FERC in XBRL format and we have not yet integrated it). See [\#2266](<https://github.com/catalyst-cooperative/pudl/issues/2266> "GitHub Issue: catalyst-cooperative/pudl #2266"), [!2421](<https://github.com/catalyst-cooperative/pudl/pull/2421> "GitHub Pull Request: catalyst-cooperative/pudl #2421") and [!2550](<https://github.com/catalyst-cooperative/pudl/pull/2550> "GitHub Pull Request: catalyst-cooperative/pudl #2550"). The newly accessible tables include:

  - [`core_ferc714__respondent_id`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc714-respondent-id>) (linking FERC-714 respondents to EIA utilities)
  - [`out_ferc714__hourly_planning_area_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-hourly-planning-area-demand>) (hourly electricity demand by planning area)
  - [`out_ferc714__respondents_with_fips`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-respondents-with-fips>) (annual respondents with county FIPS IDs)
  - [`out_ferc714__summarized_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-summarized-demand>) (annual demand for FERC-714 respondents)
- Added new table [`core_epa__assn_eia_epacamd_subplant_ids`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epa-assn-eia-epacamd-subplant-ids>), which arguments the [`core_epa__assn_eia_epacamd`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epa-assn-eia-epacamd>) glue table. This table incorporates all [`core_eia__entity_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia-entity-generators>) and all [`core_epacems__hourly_emissions`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epacems-hourly-emissions>) ID's and uses these complete IDs to develop a full-coverage `subplant_id` column which granularly connects EPA CAMD with EIA. Thanks to [@grgmiller](<https://github.com/grgmiller> "GitHub User: grgmiller") for his contribution to this process. See [\#2456](<https://github.com/catalyst-cooperative/pudl/issues/2456> "GitHub Issue: catalyst-cooperative/pudl #2456") & [!2491](<https://github.com/catalyst-cooperative/pudl/pull/2491> "GitHub Pull Request: catalyst-cooperative/pudl #2491").
- Added new table [`out_pudl__yearly_assn_eia_ferc1_plant_parts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-pudl-yearly-assn-eia-ferc1-plant-parts>) which links FERC1 records from [`out_ferc1__yearly_all_plants`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc1-yearly-all-plants>) and [`out_eia__yearly_plant_parts`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia-yearly-plant-parts>).
- Thanks to contributions from [@rousik](<https://github.com/rousik> "GitHub User: rousik") we've generalized the code we use to convert FERC's old annual Visual FoxPro databases into multi-year SQLite databases.

  - We have started extracting the FERC Form 2 (natural gas utility financial reports). See issues [\#1984](<https://github.com/catalyst-cooperative/pudl/issues/1984> "GitHub Issue: catalyst-cooperative/pudl #1984"), [\#2642](<https://github.com/catalyst-cooperative/pudl/issues/2642> "GitHub Issue: catalyst-cooperative/pudl #2642") and PRs [!2536](<https://github.com/catalyst-cooperative/pudl/pull/2536> "GitHub Pull Request: catalyst-cooperative/pudl #2536"), [!2564](<https://github.com/catalyst-cooperative/pudl/pull/2564> "GitHub Pull Request: catalyst-cooperative/pudl #2564"), [!2652](<https://github.com/catalyst-cooperative/pudl/pull/2652> "GitHub Pull Request: catalyst-cooperative/pudl #2652"). We haven't yet done any integration of the Form 2 into the cleaned and normalized PUDL DB, but the converted [FERC Form 2 is available on Datasette](<https://data.catalyst.coop>) covering 1996-2020. Earlier years (1991-1995) were distributed using a different binary format and we don't currently have plans to extract them. From 2021 onward we are extracting the [FERC 2 from XBRL](<https://data.catalyst.coop>).
  - Similarly [!2595](<https://github.com/catalyst-cooperative/pudl/pull/2595> "GitHub Pull Request: catalyst-cooperative/pudl #2595") converts the earlier years of FERC Form 6 (2000-2020) from DBF to SQLite, describing the finances of oil pipeline companies. When the nightly builds succeed, [FERC Form 6 will be available on Datasette](<https://data.catalyst.coop>) as well.
  - [!2734](<https://github.com/catalyst-cooperative/pudl/pull/2734> "GitHub Pull Request: catalyst-cooperative/pudl #2734") converts the earlier years of FERC Form 60 (2006-2020) from DBF to SQLite. Form 60 is a comprehensive financial and operating report submitted for centralized service companies. [FERC Form 60 will also be available on Datasette](<https://data.catalyst.coop>).

### Data Cleaning

- Removed inconsistently reported leading zeroes from numeric `boiler_id` values. This affected a small number of records in any table referring to boilers, including [`core_eia__entity_boilers`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia-entity-boilers>), [`core_eia860__scd_boilers`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-boilers>), [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>), [`core_eia860__assn_boiler_generator`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-assn-boiler-generator>) and the [`core_epa__assn_eia_epacamd`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-epa-assn-eia-epacamd>) crosswalk. It also had some minor downstream effects on the MCOE outputs. See [\#2366](<https://github.com/catalyst-cooperative/pudl/issues/2366> "GitHub Issue: catalyst-cooperative/pudl #2366") and [!2367](<https://github.com/catalyst-cooperative/pudl/pull/2367> "GitHub Pull Request: catalyst-cooperative/pudl #2367").
- The [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>) table now includes the `prime_mover_code` column. This column was previously incorrectly being associated with boilers in the [`core_eia__entity_boilers`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia-entity-boilers>) table. See issue [\#2349](<https://github.com/catalyst-cooperative/pudl/issues/2349> "GitHub Issue: catalyst-cooperative/pudl #2349") & PR [!2362](<https://github.com/catalyst-cooperative/pudl/pull/2362> "GitHub Pull Request: catalyst-cooperative/pudl #2362").
- Fixed column naming issues in the [`core_ferc1__yearly_operating_revenues_sched300`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-operating-revenues-sched300>) table.
- Made minor calculation fixes in the metadata for [`core_ferc1__yearly_income_statements_sched114`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-income-statements-sched114>), [`core_ferc1__yearly_utility_plant_summary_sched200`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-utility-plant-summary-sched200>), [`core_ferc1__yearly_operating_revenues_sched300`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-operating-revenues-sched300>), [`core_ferc1__yearly_balance_sheet_assets_sched110`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-balance-sheet-assets-sched110>), [`core_ferc1__yearly_balance_sheet_liabilities_sched110`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-balance-sheet-liabilities-sched110>), and [`core_ferc1__yearly_operating_expenses_sched320`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-operating-expenses-sched320>), [`core_ferc1__yearly_depreciation_changes_sched219`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-depreciation-changes-sched219>) and [`core_ferc1__yearly_depreciation_by_function_sched219`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-depreciation-by-function-sched219>). See [\#2016](<https://github.com/catalyst-cooperative/pudl/issues/2016> "GitHub Issue: catalyst-cooperative/pudl #2016"), [!2563](<https://github.com/catalyst-cooperative/pudl/pull/2563> "GitHub Pull Request: catalyst-cooperative/pudl #2563"), [!2662](<https://github.com/catalyst-cooperative/pudl/pull/2662> "GitHub Pull Request: catalyst-cooperative/pudl #2662") and [!2687](<https://github.com/catalyst-cooperative/pudl/pull/2687> "GitHub Pull Request: catalyst-cooperative/pudl #2687").
- Changed the [`core_ferc1__yearly_retained_earnings_sched118`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-retained-earnings-sched118>) table transform to restore factoids for previous year balances, and added calculation metadata. See [\#1811](<https://github.com/catalyst-cooperative/pudl/issues/1811> "GitHub Issue: catalyst-cooperative/pudl #1811"), [\#2016](<https://github.com/catalyst-cooperative/pudl/issues/2016> "GitHub Issue: catalyst-cooperative/pudl #2016"), and [!2645](<https://github.com/catalyst-cooperative/pudl/pull/2645> "GitHub Pull Request: catalyst-cooperative/pudl #2645").
- Added "correction" records to many FERC Form 1 tables where the reported totals do not match the outcomes of calculations specified in XBRL metadata (even after cleaning up the often incorrect calculation specifications!). See [\#2957](<https://github.com/catalyst-cooperative/pudl/issues/2957> "GitHub Issue: catalyst-cooperative/pudl #2957") and [!2620](<https://github.com/catalyst-cooperative/pudl/pull/2620> "GitHub Pull Request: catalyst-cooperative/pudl #2620").
- Flip the sign of some erroneous negative values in the [`core_ferc1__yearly_plant_in_service_sched204`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-plant-in-service-sched204>) and [`core_ferc1__yearly_utility_plant_summary_sched200`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-ferc1-yearly-utility-plant-summary-sched200>) tables. See [\#2599](<https://github.com/catalyst-cooperative/pudl/issues/2599> "GitHub Issue: catalyst-cooperative/pudl #2599"), and [!2647](<https://github.com/catalyst-cooperative/pudl/pull/2647> "GitHub Pull Request: catalyst-cooperative/pudl #2647").

### Analysis

- Added a method for attributing fuel consumption reported on the basis of boiler ID and fuel to individual generators, analogous to the existing method for attributing net generation reported on the basis of prime mover & fuel. This should allow much more complete estimates of generator heat rates and thus fuel costs and emissions. Thanks to [@grgmiller](<https://github.com/grgmiller> "GitHub User: grgmiller") for his contribution, which was integrated by [@cmgosnell](<https://github.com/cmgosnell> "GitHub User: cmgosnell")! See PRs [!1096](<https://github.com/catalyst-cooperative/pudl/pull/1096> "GitHub Pull Request: catalyst-cooperative/pudl #1096"), [!1608](<https://github.com/catalyst-cooperative/pudl/pull/1608> "GitHub Pull Request: catalyst-cooperative/pudl #1608") and issues [\#1468](<https://github.com/catalyst-cooperative/pudl/issues/1468> "GitHub Issue: catalyst-cooperative/pudl #1468"), [\#1478](<https://github.com/catalyst-cooperative/pudl/issues/1478> "GitHub Issue: catalyst-cooperative/pudl #1478").
- Integrated `pudl.analysis.eia_ferc1_record_linkage` from our RMI collaboration repo, which uses logistic regression to match FERC1 plants data to EIA-860 records. While far from perfect, this baseline model utilizes the manually created training data and plant IDs to perform record linkage on the FERC1 data and EIA plant parts list created in [`pudl.analysis.plant_parts_eia`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/plant_parts_eia.html#pudl.analysis.plant_parts_eia>). See issue [\#1064](<https://github.com/catalyst-cooperative/pudl/issues/1064> "GitHub Issue: catalyst-cooperative/pudl #1064") & PR [!2224](<https://github.com/catalyst-cooperative/pudl/pull/2224> "GitHub Pull Request: catalyst-cooperative/pudl #2224"). To account for 1:m matches in the manual data, we added `plant_match_ferc1` as a plant part in [`pudl.analysis.plant_parts_eia`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/plant_parts_eia.html#pudl.analysis.plant_parts_eia>).
- Refined how we are associating generation and fuel data in [`pudl.analysis.allocate_gen_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/allocate_gen_fuel.html#pudl.analysis.allocate_gen_fuel>), which was renamed from `allocate_net_gen`. Energy source codes that show up in the [`core_eia923__monthly_generation_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-generation-fuel>) or the [`core_eia923__monthly_boiler_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-monthly-boiler-fuel>) are now added into the [`core_eia860__scd_generators`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia860-scd-generators>) table so associating those gf and bf records are more cleanly associated with generators. Thanks to [@grgmiller](<https://github.com/grgmiller> "GitHub User: grgmiller") for his contribution, which was integrated by [@cmgosnell](<https://github.com/cmgosnell> "GitHub User: cmgosnell")! See PRs [!2235](<https://github.com/catalyst-cooperative/pudl/pull/2235> "GitHub Pull Request: catalyst-cooperative/pudl #2235"), [!2446](<https://github.com/catalyst-cooperative/pudl/pull/2446> "GitHub Pull Request: catalyst-cooperative/pudl #2446").
- The [`pudl.analysis.mcoe`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/mcoe.html#pudl.analysis.mcoe>) table now uses the allocated estimates for per-generator net generation and fuel consumption. See PR [!2553](<https://github.com/catalyst-cooperative/pudl/pull/2553> "GitHub Pull Request: catalyst-cooperative/pudl #2553").
- Additionally, the [`pudl.analysis.mcoe`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/mcoe.html#pudl.analysis.mcoe>) table now only includes attributes pertaining to the generator capacity, heat rate, and fuel cost. No additional generator attributes are included in this table. The full table with generator attributes merged on is now provided by `pudl.analysis.mcoe_generators`. See PR [!2553](<https://github.com/catalyst-cooperative/pudl/pull/2553> "GitHub Pull Request: catalyst-cooperative/pudl #2553").
- Added outputs from [`pudl.analysis.service_territory`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/service_territory.html#pudl.analysis.service_territory>) and [`pudl.analysis.state_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/state_demand.html#pudl.analysis.state_demand>) into PUDL. These outputs include the US Census geometries associated with balancing authority and utility data from EIA-861 ([`out_eia861__yearly_balancing_authority_service_territory`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia861-yearly-balancing-authority-service-territory>) and [`out_eia861__yearly_utility_service_territory`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-eia861-yearly-utility-service-territory>)), and the estimated total hourly electricity demand for each US state in [`out_ferc714__hourly_estimated_state_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#out-ferc714-hourly-estimated-state-demand>). See [\#1973](<https://github.com/catalyst-cooperative/pudl/issues/1973> "GitHub Issue: catalyst-cooperative/pudl #1973") and [!2550](<https://github.com/catalyst-cooperative/pudl/pull/2550> "GitHub Pull Request: catalyst-cooperative/pudl #2550").

### Deprecations

- Replace references to deprecated `pudl-scrapers` and `pudl-zenodo-datastore` repositories with references to [pudl-archiver](<https://www.github.com/catalyst-cooperative/pudl-archiver>) repository in [Working with the Datastore](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/datastore.html>), and [Existing Data Updates](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/existing_data_updates.html>). See [!2190](<https://github.com/catalyst-cooperative/pudl/pull/2190> "GitHub Pull Request: catalyst-cooperative/pudl #2190").
- `pudl.etl` is now a subpackage that collects all pudl assets into a dagster [Definition](<https://docs.dagster.io/concepts/code-locations>). All `pudl.etl._etl_{datasource}` functions have been deprecated. The coordination of ETL steps is being handled by dagster.
- The `pudl.load` module has been removed in favor of using the `pudl.io_managers.pudl_sqlite_io_manager`.
- The `pudl_etl` and `ferc_to_sqlite` commands no longer support loading specific tables. The commands run all of the tables. Use dagster assets to run subsets of the tables.
- The `--clobber` argument has been removed from the `pudl_etl` command.
- `pudl.transform.eia860.transform()` and `pudl.transform.eia923.transform()` functions have been deprecated. The table level EIA cleaning functions are now coordinated using dagster.
- `pudl.transform.ferc1.transform()` has been removed. The ferc1 table : transformations are now being orchestrated with Dagster.
- `pudl.transform.ferc1.transform` can no longer be executed as a script. Use dagster-webserver to execute just the FERC Form 1 pipeline.
- `pudl.extract.ferc1.extract_dbf`, `pudl.extract.ferc1.extract_xbrl` `pudl.extract.ferc1.extract_xbrl_single`, `pudl.extract.ferc1.extract_dbf_single`, `pudl.extract.ferc1.extract_xbrl_generic`, `pudl.extract.ferc1.extract_dbf_generic` have all been deprecated. The extraction logic is now covered by the `pudl.io_managers.ferc1_xbrl_sqlite_io_manager` and `pudl.io_managers.ferc1_dbf_sqlite_io_manager` IO Managers.
- `pudl.ferc1.extract_xbrl_metadata` has been replaced by the `pudl.extract.ferc1.xbrl_metadata_json` asset.
- All sub classes of `pudl.settings.GenericDatasetSettings` in [`pudl.settings`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/settings.html#pudl.settings>) no longer have table attributes because the ETL no longer supports loading specific tables via settings. Use dagster to select subsets of tables to process.

### Miscellaneous

- Updated PUDL to use Python 3.11. See [!2408](<https://github.com/catalyst-cooperative/pudl/pull/2408> "GitHub Pull Request: catalyst-cooperative/pudl #2408") & [\#2383](<https://github.com/catalyst-cooperative/pudl/issues/2383> "GitHub Issue: catalyst-cooperative/pudl #2383")
- Apply start and end dates to ferc1 data in `pudl.output.pudltabl.PudlTabl`. See [!2238](<https://github.com/catalyst-cooperative/pudl/pull/2238> "GitHub Pull Request: catalyst-cooperative/pudl #2238") & [\#274](<https://github.com/catalyst-cooperative/pudl/issues/274> "GitHub Issue: catalyst-cooperative/pudl #274").
- Add generic spot fix method to transform process, to manually rescue FERC1 records. See [!2254](<https://github.com/catalyst-cooperative/pudl/pull/2254> "GitHub Pull Request: catalyst-cooperative/pudl #2254") & [\#1980](<https://github.com/catalyst-cooperative/pudl/issues/1980> "GitHub Issue: catalyst-cooperative/pudl #1980").
- Reverted a fix made in [!1909](<https://github.com/catalyst-cooperative/pudl/pull/1909> "GitHub Pull Request: catalyst-cooperative/pudl #1909"), which mapped all plants located in NY state that reported a balancing authority code of "ISONE" to "NYISO". These plants now retain their original EIA codes. Plants with manual re-mapping of BA codes have also been fixed to have correctly updated BA names. See [!2312](<https://github.com/catalyst-cooperative/pudl/pull/2312> "GitHub Pull Request: catalyst-cooperative/pudl #2312") and [\#2255](<https://github.com/catalyst-cooperative/pudl/issues/2255> "GitHub Issue: catalyst-cooperative/pudl #2255").
- Fixed a column naming bug that was causing EIA860 monthly retirement dates to get nulled out. See [\#2834](<https://github.com/catalyst-cooperative/pudl/issues/2834> "GitHub Issue: catalyst-cooperative/pudl #2834") and [!2835](<https://github.com/catalyst-cooperative/pudl/pull/2835> "GitHub Pull Request: catalyst-cooperative/pudl #2835")
- Switched to using `conda-lock` and `Makefile` to manage testing and python environment. Moved away from packaging PUDL for distribution via PyPI and `conda-forge` and toward treating it as an application. See [!2968](<https://github.com/catalyst-cooperative/pudl/pull/2968> "GitHub Pull Request: catalyst-cooperative/pudl #2968")
- The two-point-ohening: We now require Pandas v2 (see [!2320](<https://github.com/catalyst-cooperative/pudl/pull/2320> "GitHub Pull Request: catalyst-cooperative/pudl #2320")), SQLAlchemy v2 (see [!2267](<https://github.com/catalyst-cooperative/pudl/pull/2267> "GitHub Pull Request: catalyst-cooperative/pudl #2267")) and Pydantic v2 (see [!3051](<https://github.com/catalyst-cooperative/pudl/pull/3051> "GitHub Pull Request: catalyst-cooperative/pudl #3051")).
- Update the names of our FERC SQLite DBs to indicate what source data they come from. See issue [\#3079](<https://github.com/catalyst-cooperative/pudl/issues/3079> "GitHub Issue: catalyst-cooperative/pudl #3079") and\` [!3094](<https://github.com/catalyst-cooperative/pudl/pull/3094> "GitHub Pull Request: catalyst-cooperative/pudl #3094").

## v2022.11.30

### Data Coverage

- Added archives of the bulk EIA electricity API data to our datastore, since the API itself is too unreliable for production use. This is part of [\#1763](<https://github.com/catalyst-cooperative/pudl/issues/1763> "GitHub Issue: catalyst-cooperative/pudl #1763"). The code for this new data is `eia_bulk_elec` and the data comes as a single 200MB zipped JSON file. [!1922](<https://github.com/catalyst-cooperative/pudl/pull/1922> "GitHub Pull Request: catalyst-cooperative/pudl #1922") updates the datastore to include [this archive on Zenodo](<https://zenodo.org/record/7067367>) but most of the work happened in the [pudl-scrapers](<https://github.com/catalyst-cooperative/pudl-scrapers>) and [pudl-zenodo-storage](<https://github.com/catalyst-cooperative/pudl-zenodo-storage>) repositories. See issue [pudl-zenodo-storage\#29](<https://github.com/catalyst-cooperative/pudl-zenodo-storage/issues/29> "GitHub Issue: catalyst-cooperative/pudl-zenodo-storage #29").
- Incorporated 2021 data from the [EPA Hourly Continuous Emission Monitoring System (CEMS)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) dataset. See [!1778](<https://github.com/catalyst-cooperative/pudl/pull/1778> "GitHub Pull Request: catalyst-cooperative/pudl #1778")
- Incorporated Final Release 2021 data from the [EIA Form 860 – Annual Electric Generator Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>), [EIA Form 861 – Annual Electric Power Industry Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia861.html>), and [EIA Form 923 – Power Plant Operations Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia923.html>). We also integrated a `data_maturity` column and related `data_maturities` table into most of the EIA data tables in order to alter users to the level of finality of the data. See [!1834](<https://github.com/catalyst-cooperative/pudl/pull/1834> "GitHub Pull Request: catalyst-cooperative/pudl #1834"), [!1855](<https://github.com/catalyst-cooperative/pudl/pull/1855> "GitHub Pull Request: catalyst-cooperative/pudl #1855"), [!1915](<https://github.com/catalyst-cooperative/pudl/pull/1915> "GitHub Pull Request: catalyst-cooperative/pudl #1915"), [!1921](<https://github.com/catalyst-cooperative/pudl/pull/1921> "GitHub Pull Request: catalyst-cooperative/pudl #1921").
- Incorporated 2022 data from the [EIA Form 860 – Annual Electric Generator Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) monthly update from September 2022. See [!2079](<https://github.com/catalyst-cooperative/pudl/pull/2079> "GitHub Pull Request: catalyst-cooperative/pudl #2079"). A June 2022 eia860m update included adding new `energy_storage_capacity_mwh` (for batteries) and `net_capacity_mwdc` (for behind-the-meter solar PV) attributes to the `generators_eia860` table, as they appear in the [EIA Form 860 – Annual Electric Generator Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) monthly updates for 2022. See [!1834](<https://github.com/catalyst-cooperative/pudl/pull/1834> "GitHub Pull Request: catalyst-cooperative/pudl #1834").
- Added new `datasources` table, which includes partitions used to generate the database. See [!2079](<https://github.com/catalyst-cooperative/pudl/pull/2079> "GitHub Pull Request: catalyst-cooperative/pudl #2079").
- Integrated several new columns into the EIA-860 and EIA-923 including several codes with coding tables (See [PUDL Code Metadata](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/codes_and_labels.html>)). [!1836](<https://github.com/catalyst-cooperative/pudl/pull/1836> "GitHub Pull Request: catalyst-cooperative/pudl #1836")
- Added the [EPACAMD-EIA Crosswalk](<https://github.com/USEPA/camd-eia-crosswalk>) to the database. Previously, the crosswalk was a csv stored in `package_data/glue`, but now it has its own scraper [pudl-scrapers!20](<https://github.com/catalyst-cooperative/pudl-scrapers/pull/20> "GitHub Pull Request: catalyst-cooperative/pudl-scrapers #20"), archiver, [pudl-zenodo-storage!20](<https://github.com/catalyst-cooperative/pudl-zenodo-storage/pull/20> "GitHub Pull Request: catalyst-cooperative/pudl-zenodo-storage #20") and place in the PUDL db. For now there's a `epacamd_eia` output table you can use to merge CEMS and EIA data yourself [!1692](<https://github.com/catalyst-cooperative/pudl/pull/1692> "GitHub Pull Request: catalyst-cooperative/pudl #1692"). Eventually we'll work these crosswalk values into an output table combining CEMS and EIA.
- Integrated 2021 from the [FERC Form 1 – Annual Report of Major Electric Utilities](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc1.html>) data. FERC updated its reporting format for 2021 from a DBF file to a XBRL files. This required a major overhaul of the extract and transform step. The updates were accumulated in [!1665](<https://github.com/catalyst-cooperative/pudl/pull/1665> "GitHub Pull Request: catalyst-cooperative/pudl #1665"). The raw XBRL data is being extracted through a [FERC XBRL Extractor](<https://github.com/catalyst-cooperative/ferc-xbrl-extractor>). This work is ongoing with additional tasks being tracked in [\#1574](<https://github.com/catalyst-cooperative/pudl/issues/1574> "GitHub Issue: catalyst-cooperative/pudl #1574"). Specific updates in this release include:

  - Convert XBRL into raw sqlite database [!1831](<https://github.com/catalyst-cooperative/pudl/pull/1831> "GitHub Pull Request: catalyst-cooperative/pudl #1831")
  - Build transformer infrastructure & Add `fuel_ferc1` table [!1721](<https://github.com/catalyst-cooperative/pudl/pull/1721> "GitHub Pull Request: catalyst-cooperative/pudl #1721")
  - Map utility XBRL and DBF utility IDs [!1931](<https://github.com/catalyst-cooperative/pudl/pull/1931> "GitHub Pull Request: catalyst-cooperative/pudl #1931")
  - Add `plants_steam_ferc1` table [!1881](<https://github.com/catalyst-cooperative/pudl/pull/1881> "GitHub Pull Request: catalyst-cooperative/pudl #1881")
  - Add `plants_hydro_ferc1` [!1992](<https://github.com/catalyst-cooperative/pudl/pull/1992> "GitHub Pull Request: catalyst-cooperative/pudl #1992")
  - Add `plants_pumped_storage_ferc1` [!2005](<https://github.com/catalyst-cooperative/pudl/pull/2005> "GitHub Pull Request: catalyst-cooperative/pudl #2005")
  - Add `purchased_power_ferc1` [!2011](<https://github.com/catalyst-cooperative/pudl/pull/2011> "GitHub Pull Request: catalyst-cooperative/pudl #2011")
  - Add `plants_small_ferc1` table [!2035](<https://github.com/catalyst-cooperative/pudl/pull/2035> "GitHub Pull Request: catalyst-cooperative/pudl #2035")
  - Add `plant_in_service_ferc1` table [!2025](<https://github.com/catalyst-cooperative/pudl/pull/2025> "GitHub Pull Request: catalyst-cooperative/pudl #2025") & [!2058](<https://github.com/catalyst-cooperative/pudl/pull/2058> "GitHub Pull Request: catalyst-cooperative/pudl #2058")
- Added all of the SQLite databases which we build from FERC's raw XBRL filings to our Datasette deployment. See [!2095](<https://github.com/catalyst-cooperative/pudl/pull/2095> "GitHub Pull Request: catalyst-cooperative/pudl #2095") & [\#2080](<https://github.com/catalyst-cooperative/pudl/issues/2080> "GitHub Issue: catalyst-cooperative/pudl #2080"). Browse the published data [here](<https://data.catalyst.coop>):

  - FERC Form 1
  - FERC Form 2
  - FERC Form 6
  - FERC Form 60
  - FERC Form 714

### Data Analysis

- Instead of relying on the EIA API to fill in redacted fuel prices with aggregate values for individual states and plants, use the archived `eia_bulk_elec` data. This means we no longer have any reliance on the API, which should make the fuel price filling faster and more reliable. Coverage is still only about 90%. See [\#1764](<https://github.com/catalyst-cooperative/pudl/issues/1764> "GitHub Issue: catalyst-cooperative/pudl #1764") and [!1998](<https://github.com/catalyst-cooperative/pudl/pull/1998> "GitHub Pull Request: catalyst-cooperative/pudl #1998"). Additional filling with aggregate and/or imputed values is still on the workplan. You can follow the progress in [\#1708](<https://github.com/catalyst-cooperative/pudl/issues/1708> "GitHub Issue: catalyst-cooperative/pudl #1708").

### Nightly Data Builds

- We added infrastructure to run the entire ETL and all tests nightly so we can catch data errors when they are merged into `dev`. This allows us to automatically update the [PUDL Intake data catalogs](<https://github.com/catalyst-cooperative/pudl-catalog>) when there are new code releases. See [\#1177](<https://github.com/catalyst-cooperative/pudl/issues/1177> "GitHub Issue: catalyst-cooperative/pudl #1177") for more details.
- Created a [docker image](<https://hub.docker.com/r/catalystcoop/pudl-etl>) that installs PUDL and its dependencies. The `build-deploy-pudl.yaml` GitHub Action builds and pushes the image to Docker Hub and deploys the image on a Google Compute Engine instance. The ETL outputs are then loaded to Google Cloud buckets for the data catalogs to access.
- Added `GoogleCloudStorageCache` support to `ferc1_to_sqlite` and `censusdp1tract_to_sqlite` commands and pytest.
- Allow users to create monolithic and partitioned EPA CEMS outputs without having to clobber or move any existing CEMS outputs.
- `GoogleCloudStorageCache` now supports accessing requester pays buckets.
- Added a `--loglevel` arg to the package entrypoint commands.

### Database Schema Changes

- After learning that generators' prime movers do very occasionally change over time, we recategorized the `prime_mover_code` column in our entity resolution process to enable the rare but real variability over time. We moved the `prime_mover_code` column from the statically harvested/normalized data column to an annually harvested data column (i.e. from `generators_entity_eia` to `generators_eia860`) [!1600](<https://github.com/catalyst-cooperative/pudl/pull/1600> "GitHub Pull Request: catalyst-cooperative/pudl #1600"). See [\#1585](<https://github.com/catalyst-cooperative/pudl/issues/1585> "GitHub Issue: catalyst-cooperative/pudl #1585") for more details.
- Created `operational_status_eia` into our static metadata tables (See [PUDL Code Metadata](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/codes_and_labels.html>)). Used these standard codes and code fixes to clean `operational_status_code` in the `generators_entity_eia` table. [!1624](<https://github.com/catalyst-cooperative/pudl/pull/1624> "GitHub Pull Request: catalyst-cooperative/pudl #1624")
- Moved a number of slowly changing plant attributes from the `plants_entity_eia` table to the annual `plants_eia860` table. See [\#1748](<https://github.com/catalyst-cooperative/pudl/issues/1748> "GitHub Issue: catalyst-cooperative/pudl #1748") and [!1749](<https://github.com/catalyst-cooperative/pudl/pull/1749> "GitHub Pull Request: catalyst-cooperative/pudl #1749"). This was initially inspired by the desire to more accurately reproduce the aggregated fuel prices which are available in the EIA's API. Along with state, census region, month, year, and fuel type, those prices are broken down by industrial sector. Previously `sector_id_eia` (an aggregation of several `primary_purpose_naics_id` values) had been assumed to be static over a plant's lifetime, when in fact it can change if e.g. a plant is sold to an IPP by a regulated utility. Other plant attributes which are now allowed to vary annually include:

  - `balancing_authority_code_eia`
  - `balancing_authority_name_eia`
  - `ferc_cogen_status`
  - `ferc_exempt_wholesale_generator`
  - `ferc_small_power_producer`
  - `grid_voltage_1_kv`
  - `grid_voltage_2_kv`
  - `grid_voltage_3_kv`
  - `iso_rto_code`
  - `primary_purpose_id_naics`
- Renamed `grid_voltage_kv` to `grid_voltage_1_kv` in the `plants_eia860` table, to follow the pattern of many other multiply reported values.
- Added a `balancing_authorities_eia` coding table mapping BA codes found in the [EIA Form 860 – Annual Electric Generator Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) and [EIA Form 923 – Power Plant Operations Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia923.html>) to their names, cleaning up non-standard codes, and fixing some reporting errors for `PACW` vs. `PACE` (PacifiCorp West vs. East) based on the state associated with the plant reporting the code. Also added backfilling for codes in years before 2013 when BA Codes first started being reported, but only in the output tables. See: [!1906](<https://github.com/catalyst-cooperative/pudl/pull/1906> "GitHub Pull Request: catalyst-cooperative/pudl #1906"), [!1911](<https://github.com/catalyst-cooperative/pudl/pull/1911> "GitHub Pull Request: catalyst-cooperative/pudl #1911")
- Renamed and removed some columns in the [EPA Hourly Continuous Emission Monitoring System (CEMS)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) dataset. `unitid` was changed to `emissions_unit_id_epa` to clarify the type of unit it represents. `unit_id_epa` was removed because it is a unique identifier for `emissions_unit_id_epa` and not otherwise useful or transferable to other datasets. `facility_id` was removed because it is specific to EPA's internal database and does not aid in connection with other data. [!1692](<https://github.com/catalyst-cooperative/pudl/pull/1692> "GitHub Pull Request: catalyst-cooperative/pudl #1692")
- Added a new table `political_subdivisions` which consolidated various bits of information about states, territories, provinces etc. that had previously been scattered across constants stored in the codebase. The `ownership_eia860` table had a mix of state and country information stored in the same column, and to retain all of it we added a new `owner_country_code` column. [!1966](<https://github.com/catalyst-cooperative/pudl/pull/1966> "GitHub Pull Request: catalyst-cooperative/pudl #1966")

### Data Accuracy

- Retain NA values for [EPA Hourly Continuous Emission Monitoring System (CEMS)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) fields `gross_load_mw` and `heat_content_mmbtu`. Previously, these fields converted NA to 0, but this is not accurate, so we removed this step.
- Update the `plant_id_eia` field from [EPA Hourly Continuous Emission Monitoring System (CEMS)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) with values from the newly integrated `epacamd_eia` crosswalk as not all EPA's ORISPL codes are correct.

### Helper Function Updates

- Replaced the PUDL helper function `clean_merge_asof` that merged two dataframes reported on different temporal granularities, for example monthly vs yearly data. The reworked function, [`pudl.helpers.date_merge`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.date_merge>), is more encapsulating and faster and replaces `clean_merge_asof` in the MCOE table and EIA-923 tables. See [!1103](<https://github.com/catalyst-cooperative/pudl/pull/1103> "GitHub Pull Request: catalyst-cooperative/pudl #1103"), [!1550](<https://github.com/catalyst-cooperative/pudl/pull/1550> "GitHub Pull Request: catalyst-cooperative/pudl #1550")
- The helper function [`pudl.helpers.expand_timeseries`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.expand_timeseries>) was also added, which expands a dataframe to include a full timeseries of data at a certain frequency. The coordinating function [`pudl.helpers.full_timeseries_date_merge`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.full_timeseries_date_merge>) first calls [`pudl.helpers.date_merge`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.date_merge>) to merge two dataframes of different temporal granularities, and then calls [`pudl.helpers.expand_timeseries`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.expand_timeseries>) to expand the merged dataframe to a full timeseries. The added `timeseries_filling` argument, makes this function optionally used to generate the MCOE table that includes a full monthly timeseries even in years when annually reported generators don't have matching monthly data. See [!1550](<https://github.com/catalyst-cooperative/pudl/pull/1550> "GitHub Pull Request: catalyst-cooperative/pudl #1550")
- Updated the `fix_leading_zero_gen_ids` function by changing the name to `remove_leading_zeros_from_numeric_strings` because it's used to fix more than just the `generator_id` column. Included a new argument to specify which column you'd like to fix.

### Plant Parts List Module Changes

- We refactored a couple components of the Plant Parts List module in preparation for the next round of entity matching of EIA and FERC Form 1 records with the Panda model developed by the [Chu Data Lab at Georgia Tech](<https://chu-data-lab.cc.gatech.edu/>), through work funded by a [CCAI Innovation Grant](<https://www.climatechange.ai/calls/innovation_grants>). The labeling of different aggregations of EIA generators as the true granularity was sped up, resulting in faster generation of the final plant parts list. In addition, the generation of the `installation_year` column in the plant parts list was fixed and a `construction_year` column was also added. Finally, `operating_year` was added as a level that the EIA generators are now aggregated to.
- The mega generators table and in turn the plant parts list requires the MCOE table to generate. The MCOE table is now created with the new [`pudl.helpers.date_merge`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.date_merge>) helper function (described above). As a result, now by default only columns from the EIA-860 generators table that are necessary for the creation of the plant parts list will be included in the MCOE table. This list of columns is defined by the global [`pudl.analysis.mcoe.DEFAULT_GENS_COLS`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/mcoe.html#pudl.analysis.mcoe.DEFAULT_GENS_COLS>). If additional columns that are not part of the default list are needed from the EIA-860 generators table, these columns can be passed in with the `gens_cols` argument. See [!1550](<https://github.com/catalyst-cooperative/pudl/pull/1550> "GitHub Pull Request: catalyst-cooperative/pudl #1550")
- For memory efficiency, appropriate columns are now cast to string and categorical types when the full plant parts list is created. The resource and field metadata is now included in the PUDL metadata. See [!1865](<https://github.com/catalyst-cooperative/pudl/pull/1865> "GitHub Pull Request: catalyst-cooperative/pudl #1865")
- For clarity and specificity, the `plant_name_new` column was renamed `plant_name_ppe` and the `ownership` column was renamed `ownership_record_type`. See [!1865](<https://github.com/catalyst-cooperative/pudl/pull/1865> "GitHub Pull Request: catalyst-cooperative/pudl #1865")
- The `PLANT_PARTS_ORDERED` list was removed and `PLANT_PARTS` is now an `OrderedDict` that establishes the plant parts hierarchy in its keys. All references to `PLANT_PARTS_ORDERED` were replaced with the `PLANT_PARTS` keys. See [!1865](<https://github.com/catalyst-cooperative/pudl/pull/1865> "GitHub Pull Request: catalyst-cooperative/pudl #1865")

### Metadata

- Used the data source metadata class added in release 0.6.0 to dynamically generate the data source documentation (See [Data Sources](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/index.html>)). [!1532](<https://github.com/catalyst-cooperative/pudl/pull/1532> "GitHub Pull Request: catalyst-cooperative/pudl #1532")
- The EIA plant parts list was added to the resource and field metadata. This is the first output table to be included in the metadata. See [!1865](<https://github.com/catalyst-cooperative/pudl/pull/1865> "GitHub Pull Request: catalyst-cooperative/pudl #1865")

### Documentation

- Fixed broken links in the documentation since the Air Markets Program Data (AMPD) changed to Clean Air Markets Data (CAMD).
- Added graphics and clearer descriptions of EPA data and reporting requirements to the [EPA Hourly Continuous Emission Monitoring System (CEMS)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) page. Also included information about the `epacamd_eia` crosswalk.

### Bug Fixes

- [Dask v2022.4.2](<https://docs.dask.org/en/stable/changelog.html#v2022-04-2>) introduced breaking changes into `dask.dataframe.read_parquet`. However, we didn't catch this when it happened because it's only a problem when there's more than one row-group. Now we're processing 2019-2020 data for both ID and ME (two of the smallest states) in the tests. Also restricted the allowed Dask versions in our `setup.py` so that we get notified by the dependabot any time even a minor update. happens to any of the packages we depend on that use calendar versioning. See [!1618](<https://github.com/catalyst-cooperative/pudl/pull/1618> "GitHub Pull Request: catalyst-cooperative/pudl #1618").
- Fixed a testing bug where the partitioned EPA CEMS outputs generated using parallel processing were getting output in the same output directory as the real ETL, which should never happen. See [!1618](<https://github.com/catalyst-cooperative/pudl/pull/1618> "GitHub Pull Request: catalyst-cooperative/pudl #1618").
- Changed the way fixes to the EIA-861 balancing authority names and IDs are applied, so that they still work when only some years of data are being processed. See [!1671](<https://github.com/catalyst-cooperative/pudl/pull/1671> "GitHub Pull Request: catalyst-cooperative/pudl #1671") and [\#828](<https://github.com/catalyst-cooperative/pudl/issues/828> "GitHub Issue: catalyst-cooperative/pudl #828").

### Dependencies / Environment

- In conjunction with getting the [@dependabot](<https://github.com/dependabot> "GitHub User: dependabot") set up to merge its own PRs if CI passes, we tightened the version constraints on a lot of our dependencies. This should reduce the frequency with which we get surprised by changes breaking things after release. See [!1655](<https://github.com/catalyst-cooperative/pudl/pull/1655> "GitHub Pull Request: catalyst-cooperative/pudl #1655")
- We've switched to using [mambaforge](<https://github.com/conda-forge/miniforge>) to manage our environments internally, and are recommending that users use it as well.
- We're moving toward treating PUDL like an application rather than a library, and part of that is no longer trying to be compatible with a wide range of versions of our dependencies, instead focusing on a single reproducible environment that is associated with each release, using lockfiles, etc. See [\#1669](<https://github.com/catalyst-cooperative/pudl/issues/1669> "GitHub Issue: catalyst-cooperative/pudl #1669")
- As an "application" PUDL is now only supporting the most recent major version of Python (currently 3.10). We used [pyupgrade](<https://github.com/asottile/pyupgrade>) and [pep585-upgrade](<https://github.com/snok/pep585-upgrade>) to update the syntax of to use Python 3.10 norms, and are now using those packages as pre-commit hooks as well. See [!1685](<https://github.com/catalyst-cooperative/pudl/pull/1685> "GitHub Pull Request: catalyst-cooperative/pudl #1685")

## 0.6.0 (2022-03-11)

### Data Coverage

- [EIA Form 860 – Annual Electric Generator Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) monthly updates (`eia860m`) up to the end of 2021. [!1510](<https://github.com/catalyst-cooperative/pudl/pull/1510> "GitHub Pull Request: catalyst-cooperative/pudl #1510")

### New Analyses

- For the purposes of linking EIA and FERC Form 1 records, we (mostly [@cmgosnell](<https://github.com/cmgosnell> "GitHub User: cmgosnell")) have created a new output called the Plant Parts List in [`pudl.analysis.plant_parts_eia`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/plant_parts_eia.html#pudl.analysis.plant_parts_eia>) which combines many different sub-parts of the EIA generators based on their fuel type, prime movers, ownership, etc. This allows a huge range of hypothiecally possible FERC Form 1 plant records to be synthesized, so that we can identify exactly what data in EIA should be associated with what data in FERC using a variety of record linkage & entity matching techniques. This is still a work in progress, both with our partners at RMI, and in collaboration with the [Chu Data Lab at Georgia Tech](<https://chu-data-lab.cc.gatech.edu/>), through work funded by a [CCAI Innovation Grant](<https://www.climatechange.ai/calls/innovation_grants>). [!1157](<https://github.com/catalyst-cooperative/pudl/pull/1157> "GitHub Pull Request: catalyst-cooperative/pudl #1157")

### Metadata

- Column data types for our database and Apache Parquet outputs, as well as pandas dataframes are all based on the same underlying schemas, and should be much more consistent. [!1370](<https://github.com/catalyst-cooperative/pudl/pull/1370> "GitHub Pull Request: catalyst-cooperative/pudl #1370"), [!1377](<https://github.com/catalyst-cooperative/pudl/pull/1377> "GitHub Pull Request: catalyst-cooperative/pudl #1377"), [!1408](<https://github.com/catalyst-cooperative/pudl/pull/1408> "GitHub Pull Request: catalyst-cooperative/pudl #1408")
- Defined a data source metadata class [`pudl.metadata.classes.DataSource`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/classes.html#pudl.metadata.classes.DataSource>) using Pydantic to store information and procedures specific to each data source (e.g. [FERC Form 1 – Annual Report of Major Electric Utilities](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc1.html>), [EIA Form 923 – Power Plant Operations Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia923.html>)). [!1446](<https://github.com/catalyst-cooperative/pudl/pull/1446> "GitHub Pull Request: catalyst-cooperative/pudl #1446")
- Use the data source metadata classes to automatically export rich metadata for use with our Datasette deployment. [!1479](<https://github.com/catalyst-cooperative/pudl/pull/1479> "GitHub Pull Request: catalyst-cooperative/pudl #1479")
- Use the data source metadata classes to store rich metadata for use with our [Zenodo raw data archives](<https://github.com/catalyst-cooperative/pudl-zenodo-storage/>) so that information is no longer duplicated and liable to get out of sync. [!1475](<https://github.com/catalyst-cooperative/pudl/pull/1475> "GitHub Pull Request: catalyst-cooperative/pudl #1475")
- Added static tables and metadata structures that store definitions and additional information related to the many coded categorical columns in the database. These tables are exported directly into the documentation (See [PUDL Code Metadata](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/codes_and_labels.html>)). The metadata structures also document all of the non-standard values that we've identified in the raw data, and the standard codes that they are mapped to. [!1388](<https://github.com/catalyst-cooperative/pudl/pull/1388> "GitHub Pull Request: catalyst-cooperative/pudl #1388")
- As a result of all these metadata improvements we were finally able to close [\#52](<https://github.com/catalyst-cooperative/pudl/issues/52> "GitHub Issue: catalyst-cooperative/pudl #52") and delete the `pudl.constants` junk-drawer module... after 5 years.

### Data Cleaning

- Fixed a few inaccurately hand-mapped PUDL Plant & Utility IDs. [!1458](<https://github.com/catalyst-cooperative/pudl/pull/1458> "GitHub Pull Request: catalyst-cooperative/pudl #1458"), [!1480](<https://github.com/catalyst-cooperative/pudl/pull/1480> "GitHub Pull Request: catalyst-cooperative/pudl #1480")
- We are now using the coding table metadata mentioned above and the foreign key relationships that are part of the database schema to automatically recode any column that refers to the codes defined in the coding table. This results in much more uniformity across the whole database, especially in the EIA `energy_source_code` columns. [!1416](<https://github.com/catalyst-cooperative/pudl/pull/1416> "GitHub Pull Request: catalyst-cooperative/pudl #1416")
- In the raw input data, often NULL values will be represented by the empty string or other not really NULL values. We went through and cleaned these up in all of the categorical / coded columns so that their values can be validated based on either an ENUM constraint in the database, or a foreign key constraint linking them to the static coding tables. Now they should primarily use the pandas NA value, or numpy.nan in the case of floats. [!1376](<https://github.com/catalyst-cooperative/pudl/pull/1376> "GitHub Pull Request: catalyst-cooperative/pudl #1376")
- Many FIPS and ZIP codes that appear in the raw data are stored as integers rather than strings, meaning that they lose their leading zeros, rendering them invalid in many contexts. We use the same method to clean them all up now, and enforce a uniform field width with leading zero padding. This also allows us to enforce a regex pattern constraint on these fields in the database outputs. [!1405](<https://github.com/catalyst-cooperative/pudl/pull/1405> "GitHub Pull Request: catalyst-cooperative/pudl #1405"), [!1476](<https://github.com/catalyst-cooperative/pudl/pull/1476> "GitHub Pull Request: catalyst-cooperative/pudl #1476")
- We're now able to fill in missing values in the very useful `generators_eia860` `technology_description` field. Currently this is optionally available in the output layer, but we want to put more of this kind of data repair into the core database gong forward. [!1075](<https://github.com/catalyst-cooperative/pudl/pull/1075> "GitHub Pull Request: catalyst-cooperative/pudl #1075")

### Miscellaneous

- Created a simple script that allows our SQLite DB to be loaded into Google's CloudSQL hosted PostgreSQL service [pgloader](<https://pgloader.io/>) and [pg\_dump](<https://www.postgresql.org/docs/14/app-pgdump.html>). [!1361](<https://github.com/catalyst-cooperative/pudl/pull/1361> "GitHub Pull Request: catalyst-cooperative/pudl #1361")
- Made better use of our [Pydantic settings classes](<https://pydantic-docs.helpmanual.io/usage/settings/>) to validate and manage the ETL settings that are read in from YAML files and passed around throughout the functions that orchestrate the ETL process. [!1506](<https://github.com/catalyst-cooperative/pudl/pull/1506> "GitHub Pull Request: catalyst-cooperative/pudl #1506")
- PUDL now works with pandas 1.4 ([!1421](<https://github.com/catalyst-cooperative/pudl/pull/1421> "GitHub Pull Request: catalyst-cooperative/pudl #1421")) and Python 3.10 ([!1373](<https://github.com/catalyst-cooperative/pudl/pull/1373> "GitHub Pull Request: catalyst-cooperative/pudl #1373")).
- Addressed a bunch of deprecation warnings being raised by `geopandas`. [!1444](<https://github.com/catalyst-cooperative/pudl/pull/1444> "GitHub Pull Request: catalyst-cooperative/pudl #1444")
- Integrated the [pre-commit.ci](<https://pre-commit.ci>) service into our GitHub CI in order to automatically apply a variety of code formatting & checks to all commits. [!1482](<https://github.com/catalyst-cooperative/pudl/pull/1482> "GitHub Pull Request: catalyst-cooperative/pudl #1482")
- Fixed random seeds to avoid stochastic test coverage changes in the [`pudl.analysis.timeseries_cleaning`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/timeseries_cleaning.html#pudl.analysis.timeseries_cleaning>) module. [!1483](<https://github.com/catalyst-cooperative/pudl/pull/1483> "GitHub Pull Request: catalyst-cooperative/pudl #1483")
- Silenced a bunch of 3rd party module warnings in the tests. See [!1476](<https://github.com/catalyst-cooperative/pudl/pull/1476> "GitHub Pull Request: catalyst-cooperative/pudl #1476")

### Bug Fixes

- In addressing [\#851](<https://github.com/catalyst-cooperative/pudl/issues/851> "GitHub Issue: catalyst-cooperative/pudl #851"), [\#1296](<https://github.com/catalyst-cooperative/pudl/issues/1296> "GitHub Issue: catalyst-cooperative/pudl #1296"), [\#1325](<https://github.com/catalyst-cooperative/pudl/issues/1325> "GitHub Issue: catalyst-cooperative/pudl #1325") the `generation_fuel_eia923` table was split to create a `generation_fuel_nuclear_eia923` table since they have different primary keys. This meant that the `pudl.output.pudltabl.PudlTabl.gf_eia923` method no longer included nuclear generation. This impacted the net generation allocation process and MCOE calculations downstream, which were expecting to have all the reported nuclear generation. This has now been fixed, and the generation fuel output includes both the nuclear and non-nuclear generation, with nuclear generation aggregated across nuclear unit IDs so that it has the same primary key as the rest of the generation fuel table. [!1518](<https://github.com/catalyst-cooperative/pudl/pull/1518> "GitHub Pull Request: catalyst-cooperative/pudl #1518")
- EIA changed the URL of their API to only accept connections over HTTPS, but we had a hard-coded HTTP URL, meaning the historical fuel price filling that uses the API broke. This has been fixed.

### Known Issues

- Everything is fiiiiiine.

## 0.5.0 (2021-11-11)

### Data Coverage Changes

- Integration of 2020 data for all our core datasets (See [\#1255](<https://github.com/catalyst-cooperative/pudl/issues/1255> "GitHub Issue: catalyst-cooperative/pudl #1255")):

  - [EIA Form 860 – Annual Electric Generator Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) for 2020 as well as 2001-2003 (see [\#1122](<https://github.com/catalyst-cooperative/pudl/issues/1122> "GitHub Issue: catalyst-cooperative/pudl #1122")).
  - EIA Form 860m through 2021-08.
  - [EIA Form 923 – Power Plant Operations Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia923.html>) for 2020.
  - [FERC Form 1 – Annual Report of Major Electric Utilities](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc1.html>) for 2020.
  - [EIA Form 861 – Annual Electric Power Industry Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia861.html>) data for 2020.
  - [FERC Form 714 – Annual Electric Balancing Authority Area and Planning Area Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc714.html>) for 2020.
  - Note: the 2020 [EPA Hourly Continuous Emission Monitoring System (CEMS)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) data was already available in v0.4.0.
- **EPA IPM / NEEDS** data has been removed from PUDL as we didn't have the internal resources to maintain it, and it was no longer working. Apologies to [@gschivley](<https://github.com/gschivley> "GitHub User: gschivley")!

### SQLite and Parquet Outputs

- The ETL pipeline now outputs SQLite databases and Apache Parquet datasets directly, rather than generating tabular data packages. This is much faster and simpler, and also takes up less space on disk. Running the full ETL including all EPA CEMS data should now take around 2 hours if you have all the data downloaded.
- The new `pudl.load.sqlite` and `pudl.load.parquet` modules contain this logic. The `pudl.load.csv` and `pudl.load.metadata` modules have been removed along with other remaining datapackage infrastructure. See [\#1211](<https://github.com/catalyst-cooperative/pudl/issues/1211> "GitHub Issue: catalyst-cooperative/pudl #1211")
- Many more tables now have natural primary keys explicitly specified within the database schema.
- The `datapkg_to_sqlite` script has been removed and the `epacems_to_parquet` script can now be used to process the original EPA CEMS CSV data directly to Parquet using an existing PUDL database to source plant timezones. See [\#1176](<https://github.com/catalyst-cooperative/pudl/issues/1176> "GitHub Issue: catalyst-cooperative/pudl #1176"), [\#806](<https://github.com/catalyst-cooperative/pudl/issues/806> "GitHub Issue: catalyst-cooperative/pudl #806").
- Data types, specified value constraints, and the uniqueness / non-null constraints on primary keys are validated during insertion into the SQLite DB.
- The PUDL ETL CLI `pudl.etl.cli` now has flags to toggle various constraint checks including `--ignore-foreign-key-constraints` `--ignore-type-constraints` and `--ignore-value-constraints`.

### New Metadata System

With the deprecation of tabular data package outputs, we've adopted a more modular metadata management system that uses [Pydantic](<https://pydantic-docs.helpmanual.io/>). This setup will allow us to easily validate the metadata schema and export to a variety of formats to support data distribution via [Datasette](<https://datasette.io>) and [Intake catalogs](<https://intake.readthedocs.io>), and automatic generation of data dictionaries and documentation. See [\#806](<https://github.com/catalyst-cooperative/pudl/issues/806> "GitHub Issue: catalyst-cooperative/pudl #806"), [\#1271](<https://github.com/catalyst-cooperative/pudl/issues/1271> "GitHub Issue: catalyst-cooperative/pudl #1271"), [\#1272](<https://github.com/catalyst-cooperative/pudl/issues/1272> "GitHub Issue: catalyst-cooperative/pudl #1272") and the [`pudl.metadata`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/index.html#pudl.metadata>) subpackage. Many thanks to [@ezwelty](<https://github.com/ezwelty> "GitHub User: ezwelty") for most of this work.

### ETL Settings File Format Changed

We are also using [Pydantic](<https://pydantic-docs.helpmanual.io/>) to parse and validate the YAML settings files that tell PUDL what data to include in an ETL run. If you have any old settings files of your own lying around they'll need to be updated. Examples of the new format will be deployed to your system if you re-run the `pudl_setup` script. Or you can make a copy of the `etl_full.yml` or `etl_fast.yml` files that are stored under `src/pudl/package_data/settings` and edit them to reflect your needs.

### Database Schema Changes

With the direct database output and the new metadata system, it's much easier for us to create foreign key relationships automatically. Updates that are in progress to the database normalization and entity resolution process also benefit from using natural primary keys when possible. As a result we've made some changes to the PUDL database schema, which will probably affect some users.

- We have split out a new `generation_fuel_nuclear_eia923` table from the existing `generation_fuel_eia923` table, as nuclear generation and fuel consumption are reported at the generation unit level, rather than the plant level, requiring a different natural primary key. See [\#851](<https://github.com/catalyst-cooperative/pudl/issues/851> "GitHub Issue: catalyst-cooperative/pudl #851"), [\#1296](<https://github.com/catalyst-cooperative/pudl/issues/1296> "GitHub Issue: catalyst-cooperative/pudl #1296"), [\#1325](<https://github.com/catalyst-cooperative/pudl/issues/1325> "GitHub Issue: catalyst-cooperative/pudl #1325").
- Implementing a natural primary key for the `boiler_fuel_eia923` table required the aggregation of a small number of records that didn't have well-defined `prime_mover_code` values. See [\#852](<https://github.com/catalyst-cooperative/pudl/issues/852> "GitHub Issue: catalyst-cooperative/pudl #852"), [\#1306](<https://github.com/catalyst-cooperative/pudl/issues/1306> "GitHub Issue: catalyst-cooperative/pudl #1306"), [\#1311](<https://github.com/catalyst-cooperative/pudl/issues/1311> "GitHub Issue: catalyst-cooperative/pudl #1311").
- We repaired, aggregated, or dropped a small number of records in the `generation_eia923` (See [\#1208](<https://github.com/catalyst-cooperative/pudl/issues/1208> "GitHub Issue: catalyst-cooperative/pudl #1208"), [\#1248](<https://github.com/catalyst-cooperative/pudl/issues/1248> "GitHub Issue: catalyst-cooperative/pudl #1248")) and `ownership_eia860` (See [\#1207](<https://github.com/catalyst-cooperative/pudl/issues/1207> "GitHub Issue: catalyst-cooperative/pudl #1207"), [\#1258](<https://github.com/catalyst-cooperative/pudl/issues/1258> "GitHub Issue: catalyst-cooperative/pudl #1258")) tables due to null values in their primary key columns.
- Many new foreign key constraints are being enforced between the EIA data tables, entity tables, and coding tables. See [\#1196](<https://github.com/catalyst-cooperative/pudl/issues/1196> "GitHub Issue: catalyst-cooperative/pudl #1196").
- Fuel types and energy sources reported to EIA are now defined in / constrained by the static `energy_sources_eia` table.
- The columns that indicate the mode of transport for various fuels now contain short codes rather than longer labels, and are defined in / constrained by the static `fuel_transportation_modes_eia` table.
- In the simplified FERC 1 fuel type categories, we're now using `other` instead of `unknown`.
- Several columns have been renamed to harmonize meanings between different tables and datasets, including:

  - In `generation_fuel_eia923` and `boiler_fuel_eia923` the `fuel_type` and `fuel_type_code` columns have been replaced with `energy_source_code`, which appears in various forms in `generators_eia860` and `fuel_receipts_costs_eia923`.
  - `fuel_qty_burned` is now `fuel_consumed_units`
  - `fuel_qty_units` is now `fuel_received_units`
  - `heat_content_mmbtu_per_unit` is now `fuel_mmbtu_per_unit`
  - `sector_name` and `sector_id` are now `sector_name_eia` and `sector_id_eia`
  - `primary_purpose_naics_id` is now `primary_purpose_id_naics`
  - `mine_type_code` is now `mine_type` (a human readable label, not a code).

### New Analyses

- Added a deployed console script for running the state-level hourly electricity demand allocation, using FERC 714 and EIA-861 data, simply called `state_demand` and implemented in [`pudl.analysis.state_demand`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/state_demand.html#pudl.analysis.state_demand>). This script existed in the v0.4.0 release, but was not deployed on the user's system.

### Known Issues

- The `pudl_territories` script has been disabled temporarily due to a memory issue. See [\#1174](<https://github.com/catalyst-cooperative/pudl/issues/1174> "GitHub Issue: catalyst-cooperative/pudl #1174")
- Utility and Balancing Authority service territories for 2020 have not been vetted, and may contain errors or omissions. In particular there seems to be some missing demand in ND, SD, NE, KS, and OK. See [\#1310](<https://github.com/catalyst-cooperative/pudl/issues/1310> "GitHub Issue: catalyst-cooperative/pudl #1310")

### Updated Dependencies

- **SQLAlchemy 1.4.x:** Addressed all deprecation warnings associated with API changes coming in SQLAlchemy 2.0, and bumped current requirement to 1.4.x
- **Pandas 1.3.x:** Addressed many data type issues resulting from changes in how Pandas preserves and propagates ExtensionArray / nullable data types.
- **PyArrow v5.0.0** Updated to the most recent version
- **PyGEOS v0.10.x** Updated to the most recent version
- **contextily** has been removed, since we only used it optionally for making a single visualization and it has substantial dependencies itself.
- **goodtables-pandas-py** has been removed since we're no longer producing or validating datapackages.
- **SQLite 3.32.0** The type checks that we've implemented currently only work with SQLite version 3.32.0 or later, as we discovered in debugging build failures on PR [\#1228](<https://github.com/catalyst-cooperative/pudl/issues/1228> "GitHub Issue: catalyst-cooperative/pudl #1228"). Unfortunately Ubuntu 20.04 LTS shipped with SQLite 3.31.1. Using `conda` to manage your Python environment avoids this issue.

## 0.4.0 (2021-08-16)

This is a ridiculously large update including more than a year and a half's worth of work.

### New Data Coverage

- [EIA Form 860 – Annual Electric Generator Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia860.html>) for 2004-2008 + 2019, plus eia860m through 2020
- [EIA Form 923 – Power Plant Operations Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia923.html>) for 2001-2008 + 2019
- [EPA Hourly Continuous Emission Monitoring System (CEMS)](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/epacems.html>) for 2019-2020
- [FERC Form 1 – Annual Report of Major Electric Utilities](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc1.html>) for 2019
- [Census DP1 – Profile of General Demographic Characteristics](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/censusdp1tract.html>) for 2010
- [FERC Form 714 – Annual Electric Balancing Authority Area and Planning Area Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/ferc714.html>) for 2006-2019 (experimental)
- [EIA Form 861 – Annual Electric Power Industry Report](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_sources/eia861.html>) for 2001-2019 (experimental)

### Documentation & Data Accessibility

We've updated and (hopefully) clarified the documentation, and no longer expect most users to perform the data processing on their own. Instead, we are offering several methods of directly accessing already processed data:

- Processed data archives on Zenodo that include a Docker container preserving the required software environment for working with the data.
- [A repository of PUDL example notebooks](<https://github.com/catalyst-cooperative/pudl-examples>)
- A JupyterHub instance hosted in collaboration with [2i2c](<https://2i2c.org>)
- Browsable database access via [Datasette](<https://datasette.io>) at [https://data.catalyst.coop](<https://data.catalyst.coop>)

Users who still want to run the ETL themselves will need to set up the [set up the PUDL development environment](<https://docs.catalyst.coop/pudl/en/zensical-preview/dev/dev_setup.html>)

### Data Cleaning & Integration

- We now inject placeholder utilities in the cloned FERC Form 1 database when respondent IDs appear in the data tables, but not in the respondent table. This addresses a bunch of unsatisfied foreign key constraints in the original databases published by FERC.
- We're doing much more software testing and data validation, and so hopefully we're catching more issues early on.

### Hourly Electricity Demand and Historical Utility Territories

With support from [GridLab](<https://gridlab.org>) and in collaboration with researchers at Berkeley's Center for Environmental Public Policy, we did a bunch of work on spatially attributing hourly historical electricity demand. This work was largely done by [@ezwelty](<https://github.com/ezwelty> "GitHub User: ezwelty") and [@yashkumar1803](<https://github.com/yashkumar1803> "GitHub User: yashkumar1803") and included:

- Semi-programmatic compilation of historical utility and balancing authority service territory geometries based on the counties associated with utilities, and the utilities associated with balancing authorities in the EIA-861 (2001-2019). See e.g. [!670](<https://github.com/catalyst-cooperative/pudl/pull/670> "GitHub Pull Request: catalyst-cooperative/pudl #670") but also many others.
- A method for spatially allocating hourly electricity demand from FERC 714 to US states based on the overlapping historical utility service territories described above. See [!741](<https://github.com/catalyst-cooperative/pudl/pull/741> "GitHub Pull Request: catalyst-cooperative/pudl #741")
- A fast timeseries outlier detection routine for cleaning up the FERC 714 hourly data using correlations between the time series reported by all of the different entities. See [!871](<https://github.com/catalyst-cooperative/pudl/pull/871> "GitHub Pull Request: catalyst-cooperative/pudl #871")

### Net Generation and Fuel Consumption for All Generators

We have developed an experimental methodology to produce net generation and fuel consumption for all generators. The process has known issues and is being actively developed. See [!989](<https://github.com/catalyst-cooperative/pudl/pull/989> "GitHub Pull Request: catalyst-cooperative/pudl #989")

Net electricity generation and fuel consumption are reported in multiple ways in the EIA-923. The `generation_fuel_eia923` table reports both generation and fuel consumption, and breaks them down by plant, prime mover, and fuel. In parallel, the `generation_eia923` table reports generation by generator, and the `boiler_fuel_eia923` table reports fuel consumption by boiler.

The `generation_fuel_eia923` table is more complete, but the `generation_eia923` + `boiler_fuel_eia923` tables are more granular. The `generation_eia923` table includes only \~55% of the total MWhs reported in the `generation_fuel_eia923` table.

The [`pudl.analysis.allocate_gen_fuel`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/analysis/allocate_gen_fuel.html#pudl.analysis.allocate_gen_fuel>) module estimates the net electricity generation and fuel consumption attributable to individual generators based on the more expansive reporting of the data in the `generation_fuel_eia923` table.

### Data Management and Archiving

- We now use a series of web scrapers to collect snapshots of the raw input data that is processed by PUDL. These original data are archived as [Frictionless Data Packages](<https://specs.frictionlessdata.io/data-package/>) on [Zenodo](<https://zenodo.org>), so that they can be accessed reproducibly and programmatically via a REST API. This addresses the problems we were having with the v0.3.x releases, in which the original data on the agency websites was liable to be modified long after its "final" release, rendering it incompatible with our software. These scrapers and the Zenodo archiving scripts can be found in our [pudl-scrapers](<https://github.com/catalyst-cooperative/pudl-scrapers>) and [pudl-zenodo-storage](<https://github.com/catalyst-cooperative/pudl-zenodo-storage>) repositories. The archives themselves can be found within the [Catalyst Cooperative community on Zenodo](<https://zenodo.org/communities/catalyst-cooperative/>)
- There's an experimental caching system that allows these Zenodo archives to work as long-term "cold storage" for citation and reproducibility, with cloud object storage acting as a much faster way to access the same data for day to day non-local use, implemented by [@rousik](<https://github.com/rousik> "GitHub User: rousik")
- We've decided to shift to producing a combination of relational databases (SQLite files) and columnar data stores (Apache Parquet files) as the primary outputs of PUDL. [Tabular Data Packages](<https://specs.frictionlessdata.io/tabular-data-package/>) didn't end up serving either database or spreadsheet users very well. The CSV file were often too large to access via spreadsheets, and users missed out on the relationships between data tables. Needing to separately load the data packages into SQLite and Parquet was a hassle and generated a lot of overly complicated and fragile code.

### Known Issues

- The EIA-861 and FERC 714 data are not yet integrated into the SQLite database outputs, because we need to overhaul our entity resolution process to accommodate them in the database structure. That work is ongoing, see [\#639](<https://github.com/catalyst-cooperative/pudl/issues/639> "GitHub Issue: catalyst-cooperative/pudl #639")
- The EIA-860 and EIA-923 data don't cover exactly the same rage of years. EIA 860 only goes back to 2004, while EIA-923 goes back to 2001. This is because the pre-2004 EIA-860 data is stored in the DBF file format, and we need to update our extraction code to deal with the different format. This means some analyses that require both EIA-860 and EIA-923 data (like the calculation of heat rates) can only be performed as far back as 2004 at the moment. See [\#848](<https://github.com/catalyst-cooperative/pudl/issues/848> "GitHub Issue: catalyst-cooperative/pudl #848")
- There are 387 EIA utilities and 228 EIA palnts which appear in the EIA-923, but which haven't yet been assigned PUDL IDs and associated with the corresponding utilities and plants reported in the FERC Form 1. These entities show up in the 2001-2008 EIA-923 data that was just integrated. These older plants and utilities can't yet be used in conjunction with FERC data. When the EIA-860 data for 2001-2003 has been integrated, we will finish this manual ID assignment process. See [\#848](<https://github.com/catalyst-cooperative/pudl/issues/848> "GitHub Issue: catalyst-cooperative/pudl #848"), [\#1069](<https://github.com/catalyst-cooperative/pudl/issues/1069> "GitHub Issue: catalyst-cooperative/pudl #1069")
- 52 of the algorithmically assigned `plant_id_ferc1` values found in the `plants_steam_ferc1` table are currently associated with more than one `plant_id_pudl` value (99 PUDL plant IDs are involved), indicating either that the algorithm is making poor assignments, or that the manually assigned `plant_id_pudl` values are incorrect. This is out of several thousand distinct `plant_id_ferc1` values. See [\#954](<https://github.com/catalyst-cooperative/pudl/issues/954> "GitHub Issue: catalyst-cooperative/pudl #954")
- The county FIPS codes associated with coal mines reported in the Fuel Receipts and Costs table are being treated inconsistently in terms of their data types, especially in the output functions, so they are currently being output as floating point numbers that have been cast to strings, rather than zero-padded integers that are strings. See [\#1119](<https://github.com/catalyst-cooperative/pudl/issues/1119> "GitHub Issue: catalyst-cooperative/pudl #1119")

## 0.3.2 (2020-02-17)

The primary changes in this release:

- The 2009-2010 data for EIA-860 have been integrated, including updates to the data validation test cases.
- Output tables are more uniform and less restrictive in what they include, no longer requiring PUDL Plant & Utility IDs in some tables. This release was used to compile v1.1.0 of the PUDL Data Release, which is archived at Zenodo under this DOI: [https://doi.org/10.5281/zenodo.3672068](<https://doi.org/10.5281/zenodo.3672068>)

  With this release, the EIA-860 & 923 data now (finally!) cover the same span of time. We do not anticipate integrating any older EIA-860 or 923 data at this time.

## 0.3.1 (2020-02-05)

A couple of minor bugs were found in the preparation of the first PUDL data release:

- No maximum version of Python was being specified in setup.py. PUDL currently only works on Python 3.7, not 3.8.
- `epacems_to_parquet` conversion script was erroneously attempting to verify the availability of raw input data files, despite the fact that it now relies on the packaged post-ETL epacems data. Didn't catch this before since it was always being run in a context where the original data was lying around... but that's not the case when someone just downloads the released data packages and tries to load them.

## 0.3.0 (2020-01-30)

This release is mostly about getting the infrastructure in place to do regular data releases via Zenodo, and updating ETL with 2018 data.

Added lots of data validation / quality assurance test cases in anticipation of archiving data. See the pudl.validate module for more details.

New data since v0.2.0 of PUDL:

- EIA Form 860 for 2018
- EIA Form 923 for 2018
- FERC Form 1 for 1994-2003 and 2018 (select tables)

We removed the FERC Form 1 accumulated depreciation table from PUDL because it requires detailed row-mapping in order to be accurate across all the years. It and many other FERC tables will be integrated soon, using new row-mapping methods.

Lots of new plants and utilities integrated into the PUDL ID mapping process, for the earlier years (1994-2003). All years of FERC 1 data should be integrated for all future ferc1 tables.

Command line interfaces of some of the ETL scripts have changed, see their help messages for details.

## 0.2.0 (2019-09-17)

This is the first release of PUDL to generate data packages as the canonical output, rather than loading data into a local PostgreSQL database. The data packages can then be used to generate a local SQLite database, without relying on any software being installed outside of the Python requirements specified for the catalyst.coop package.

This change will enable easier installation of PUDL, as well as archiving and bulk distribution of the data products in a platform independent format.

## 0.1.0 (2019-09-12)

This is the only release of PUDL that will be made that makes use of PostgreSQL as the primary data product. It is provided for reference, in case there are users relying on this setup who need access to a well defined release.
