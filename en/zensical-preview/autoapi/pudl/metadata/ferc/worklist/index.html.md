# `pudl.metadata.ferc.worklist`

List the FERC schedules whose hand-written text needs review, and check the edits.

The titles and descriptions in `package_data/fercN/schedule_text.json` are written by a person or an LLM, so rewriting them without a reason buries the real changes in noise. A schedule is on the worklist only if something its text describes has changed since a base commit:

- it had no description;
- the text of its page in the blank form is different, or the page has gone;
- it gained or lost raw tables or accounts, or an account it cites has a new title.

The list depends only on the base commit and the sources, not on the edits made to the text. So the same list says what to edit beforehand and what may have been edited afterwards.

## `BLANK_FORMS = Path('docs/data_sources')`

## `HEADER_CELLS = {'name of respondent', 'this report is', 'an original', 'a resubmission', 'date of report', 'year period of report', 'end of', 'resubmission date mo da yr'}`

Cells of the header on every page, as [`form_lines`](<#pudl.metadata.ferc.worklist.form_lines>) returns them.

## `MAX_LISTED = 8`

The longest list of accounts, or change of wording in words, to print in full.

## `PACKAGE_DATA = Path('src/pudl/package_data')`

## `WRITTEN_FIELDS = ('title', 'description')`

Fields of `schedule_text.json` that are prose, and so must not change at random.

## `Worklist = dict[tuple[str, str], list[str]]`

Map of (form, key in `schedule_text.json`) to the reasons to review its text.

## `_changes(label, old, new)`

Describe what was added to and removed from a set.

## `account_changes(before, after, in_full=False)`

Describe the accounts a schedule gained and lost, by the form that defines them.

A long list is cut to its first and last accounts, unless `in_full` is set.

## `account_titles(repo)`

Return the title of every (form, account) pair.

## `build_worklist(old, new, forms=FERC_FORMS, in_full=False)`

List the schedules whose text needs review, comparing two repository trees.

`in_full` gives every account a schedule gained or lost, however many there are.

## `checkout_base(base, repo)`

Extract the FERC metadata and blank forms as of the commit `base` branched from.

Yields a temporary directory laid out like the repository.

## `cited_accounts(form, record)`

Return the (form, account) pairs a schedule cites.

## `compiled(repo, form)`

Return a form's compiled schedules by `schedule_text.json` key.

## `describe_diffs(old, new, which, worklist)`

Give the reasons and the diff for each schedule that `which` selects.

`which` is a schedule (`1:204`), a form (`1`) or `all`. The last two select only schedules on the worklist.

## `describe_wording(before, after)`

Say how a page's text has changed, quoting the words if there are only a few.

Most changes to a form are spelling corrections. Quoting them lets a reviewer dismiss them from the worklist, and leaves the decision to the reviewer: a program can't tell a typo from a change of "interstate" to "intrastate".

## `edited_schedules(old, new, forms=FERC_FORMS)`

Return the schedules whose title or description differs between two trees.

## `form_diffs(old, new, form, keys)`

Return a unified diff of each schedule's text in the two trees' blank forms.

## `form_lines(text)`

Split a page's text into lines to compare, without what changes in every edition.

Drops the page header and footer (`FERC FORM No. | (REV. 12-05) | Page | 204`), cells that hold only a number, a date or an XBRL element name, punctuation and case. Accounts in cells of their own are compared separately, after they are compiled.

## `form_text(repo, form)`

Map each key of `schedule_text.json` to its text in the current blank forms.

## `load(repo, form, kind)`

Load one of a form's JSON files, or an empty dict if there isn't one.

## `source_changes(form, old, new, old_titles, new_titles, in_full=False)`

Describe how a compiled schedule's raw tables and accounts have changed.

## `text_key(form, record)`

Return the `schedule_text.json` key of a record in `schedules.json`.
