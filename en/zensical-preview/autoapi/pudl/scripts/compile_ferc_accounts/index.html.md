# `pudl.scripts.compile_ferc_accounts`

Compile each FERC form's chart of accounts from 18 C.F.R. on eCFR.

## `main(forms, date, out_dir, cache_dir)`

Compile `fercN/accounts.json` for the given FERC FORMS.

The charts of accounts are Part 101 (Form 1), Part 201 (Form 2), Part 352 (Form 6), and Part 367 (Form 60) of 18 C.F.R. Form 714 has no chart of accounts. A file is only rewritten if its accounts have changed. Requires network access to [www.ecfr.gov](<http://www.ecfr.gov>).
