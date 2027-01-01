# `pudl.scripts.compile_ferc_schedules`

Compile each FERC form's schedule-to-table index.

## `main(forms, out_dir, accounts_dir)`

Compile `fercN/schedules.json` for the given FERC FORMS.

Relates each schedule of a form to the XBRL, DBF, and PUDL tables and the FERC accounts that can be traced to a source. Compile the charts of accounts first (`compile_ferc_accounts 1 2 6 60`). Reads the datapackages of the raw FERC data in $PUDL\_OUTPUT, and the blank forms in docs/data\_sources/. Stops if a raw table is on no schedule.
