# `pudl.metadata.ferc.models`

Structure and meaning of the compiled FERC metadata files.

These models are the definition of `accounts.json`, `schedules.json` and the hand-written `schedule_text.json`. The compilers validate against them, and the JSON Schemas published with the compiled files are generated from them, so a field's description here is its documentation everywhere.

## `AccountNumber = Annotated[str, Field(pattern='^\\d{1,3}([.-]\\d+)?(-\\d{1,3}(\\.\\d+)?)?$')]`

## `Doi = Annotated[str, Field(pattern='^10\\.5281/zenodo\\.\\d+$')]`

## `FORM_SPECIFIC_FIELDS = {'major_only': {'1', '2'}, 'nonmajor_only': {'1', '2'}, 'uses_form': {'60'}}`

Account fields that only some forms' files have.

## `FormWithAccounts = Literal['1', '2', '6', '60']`

## `FormWithSchedules = Literal['1', '2', '6', '60', '714']`

## `RETIRED = '_retired'`

Ending of the `schedule_text.json` key of a schedule FERC has dropped.

The rest of the key is its page, which a current schedule may have too.

## `Account`

Bases: `FercModel`

One account in a form's chart of accounts.

### `account = Field(description="Account number, unique within the file. The suffix of a sub-account is a number and not a decimal, so 338.27 follows 338.6. Form 6 also writes sub-accounts with a hyphen (19-5). Two Form 60 records are ranges of another form's accounts (500-598).")`

### `cfr_cite = Field(description='Where the CFR defines the account: the part, or for Form 60 the section.')`

### `chart = Field(description='Chart the CFR lists the account in.')`

### `description = Field(description='Title of the account in the CFR. Null for an implied account.')`

### `group = Field(description="Lower-level headings above the account, separated by ' / '.")`

### `implied = Field(description="True if the CFR lists only the account's sub-accounts and not the account itself.")`

### `major_only = Field(default=False, description='True if the CFR restricts the account to Major filers. Forms 1 and 2 only.')`

### `nonmajor_only = Field(default=False, description='True if the CFR restricts the account to Nonmajor filers. Forms 1 and 2 only.')`

### `operation_type = Field(description='Which kind of O&M expense the account holds. Null for the others.')`

### `parent = Field(description='Account that a sub-account belongs to. Null for other accounts.')`

### `placement_inferred = Field(description='True if the CFR does not list the account in a chart, so its chart, section, group and operation_type are copied from a related account.')`

### `reserved = Field(description='True if the CFR lists the number as [Reserved], so it has no use.')`

### `section = Field(description='Top-level heading above the account in its chart. Always null for Form 60.')`

### `uses_form = Field(default=None, description='Form whose chart defines the accounts in the range, for the two Form 60 records that are ranges. Form 60 only.')`

## `AccountsFile`

Bases: `FercModel`

A FERC form's chart of accounts, compiled from the CFR.

### `accounts = Field(min_length=1, description='The accounts, in the order the CFR lists them.')`

### `metadata`

### `check_accounts()`

Check that numbers are unique, parents exist, and the form's fields are set.

## `AccountsMetadata`

Bases: `FercModel`

What a chart of accounts was compiled from.

### `ecfr_date = Field(pattern='^\\d{4}-\\d{2}-\\d{2}$', description='Date of the eCFR text the accounts were compiled from. The file is only updated when an account changes, so the text may have been checked since.')`

### `ecfr_url = Field(description='The eCFR text as of that date.')`

### `form = Field(description='FERC form number.')`

### `format_version = Field(description="Version of this file's structure. It increases when a change would break code that reads the file.")`

### `source = Field(description='Part of the Code of Federal Regulations that defines the accounts.')`

## `FercModel`

Bases: `BaseModel`

Base for all the models: rejects unknown fields, and never changes a type.

### `model_config = ConfigDict(extra='forbid', strict=True)`

## `Schedule`

Bases: `FercModel`

One schedule of a FERC form, and where its data is.

### `dbf_tables = Field(description='Raw tables from Visual FoxPro filings, for report year 2020 and earlier. Form 714 has none.')`

### `derived_pudl_tables = Field(description="PUDL tables that combine this schedule's data with others'.")`

### `description = Field(description='What the schedule collects.')`

### `ferc_accounts = Field(description="Accounts from the form's own chart that the schedule cites. The list is cumulative: it includes accounts that only an older edition of the form cites, because data from those years uses them.")`

### `final_report_year = Field(description='Final year FERC required a schedule it has since dropped. Null for a schedule on the current form. FERC reuses page numbers, so a page can have both a current schedule and a dropped one.')`

### `other_form_accounts = Field(description="Accounts the schedule cites from other forms' charts of accounts, also cumulative. Each key is the number of the form whose chart defines the accounts, and its value is the list of account numbers in that chart. For example, {'2': ['191']} on a Form 1 schedule is Account 191 of Form 2's chart.")`

### `page = Field(description="Page number printed on the form where the schedule starts. Null for Form 714's list of schedules, which only the XBRL data has.")`

### `pudl_tables = Field(description="PUDL tables that hold only this schedule's data. Empty if the schedule is not integrated into PUDL.")`

### `schedule = Field(description="The form's own name for the schedule: a page number for Forms 1, 2 and 6 ('204'), a roman numeral for Form 60 ('II'), and a part and number for Form 714 ('Part II - Schedule 1'). Null if the form gives it no name.")`

### `title = Field(min_length=1, description='Title of the schedule.')`

### `xbrl_tables = Field(description='Raw tables from XBRL filings, for report year 2021 and later.')`

## `ScheduleText`

Bases: `FercModel`

What maintainers write about one schedule, because no source states it.

### `derived_pudl_tables = Field(default=[], description="PUDL tables that combine this schedule's data with others'.")`

### `description = Field(min_length=1, description='What the schedule collects.')`

### `exclude_accounts = Field(default={}, description='Accounts to leave out. Each key is an account the compiler would add, and its value is the reason it is wrong.')`

### `extra_accounts = Field(default=[], description='Accounts the schedule uses but its form text does not cite.')`

### `extra_dbf_tables = Field(default=[], description="DBF tables whose names don't embed the page.")`

### `extra_pudl_tables = Field(default=[], description="PUDL tables with only this schedule's data and no _schedNNN name.")`

### `extra_xbrl_tables = Field(default=[], description='XBRL tables whose names give the wrong page.')`

### `final_report_year = Field(default=None, description='Dropped schedules only: the final year FERC required it.')`

### `other_form_accounts = Field(default={}, description="Accounts to look up in another form's chart. Each key is the number of the form whose chart the schedule means, and its value is the list of account numbers to assign to that chart.")`

### `roman_numeral = Field(default=None, pattern='^[IVXL]+$', description='Dropped Form 60 schedules only: the numeral, if it had one.')`

### `title = Field(default=None, description='Title, if the blank form gives no usable one.')`

## `ScheduleTextFile`

Bases: `RootModel[dict[str, ScheduleText]]`

A form's `schedule_text.json`: a schedule's key to the text about it.

### `check_dropped()`

Check that dropped schedules, and no others, have a final report year.

## `SchedulesFile`

Bases: `FercModel`

Index of a FERC form's schedules, relating each to its tables and accounts.

### `metadata`

### `schedules = Field(min_length=1, description='The schedules in page order, including ones FERC has dropped.')`

### `check_schedules()`

Check that a page and final report year identify one schedule.

## `SchedulesMetadata`

Bases: `FercModel`

What a schedule index was compiled from.

### `blank_forms = Field(min_length=1, description='File names of the blank forms: the latest annual one, the latest quarterly one if there is one, then any older editions, which only add accounts.')`

### `form = Field(description='FERC form number.')`

### `format_version = Field(description="Version of this file's structure. It increases when a change would break code that reads the file.")`

### `raw_data_dois = Field(description='Zenodo DOI of the raw data that the table names come from.')`

## `json_schemas()`

Map the published name of each compiled file's JSON Schema to its content.

## `write_compiled(path, model)`

Write a compiled file, leaving out the fields its form doesn't have.
