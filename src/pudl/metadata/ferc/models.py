"""Structure and meaning of the compiled FERC metadata files.

These models are the definition of ``accounts.json``, ``schedules.json`` and the
hand-written ``schedule_text.json``. The compilers validate against them, and the JSON
Schemas published with the compiled files are generated from them, so a field's
description here is its documentation everywhere.
"""

import json
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, RootModel, model_validator

RETIRED = "_retired"
"""Ending of the ``schedule_text.json`` key of a schedule FERC has dropped.

The rest of the key is its page, which a current schedule may have too.
"""

AccountNumber = Annotated[str, Field(pattern=r"^\d{1,3}([.-]\d+)?(-\d{1,3}(\.\d+)?)?$")]
FormWithAccounts = Literal["1", "2", "6", "60"]
FormWithSchedules = Literal["1", "2", "6", "60", "714"]
Doi = Annotated[str, Field(pattern=r"^10\.5281/zenodo\.\d+$")]


class FercModel(BaseModel):
    """Base for all the models: rejects unknown fields, and never changes a type."""

    model_config = ConfigDict(extra="forbid", strict=True)


class AccountsMetadata(FercModel):
    """What a chart of accounts was compiled from."""

    form: FormWithAccounts = Field(description="FERC form number.")
    format_version: Literal[1] = Field(
        description=(
            "Version of this file's structure. It increases when a change would break "
            "code that reads the file."
        )
    )
    source: str = Field(
        description="Part of the Code of Federal Regulations that defines the accounts."
    )
    ecfr_date: str = Field(
        pattern=r"^\d{4}-\d{2}-\d{2}$",
        description=(
            "Date of the eCFR text the accounts were compiled from. The file is only "
            "updated when an account changes, so the text may have been checked since."
        ),
    )
    ecfr_url: str = Field(description="The eCFR text as of that date.")


class Account(FercModel):
    """One account in a form's chart of accounts."""

    account: AccountNumber = Field(
        description=(
            "Account number, unique within the file. The suffix of a sub-account is a "
            "number and not a decimal, so 338.27 follows 338.6. Form 6 also writes "
            "sub-accounts with a hyphen (19-5). Two Form 60 records are ranges of "
            "another form's accounts (500-598)."
        )
    )
    description: str | None = Field(
        description="Title of the account in the CFR. Null for an implied account."
    )
    chart: Literal[
        "balance_sheet",
        "carrier_property",
        "electric_plant",
        "gas_plant",
        "income",
        "om_expenses",
        "operating_expenses",
        "operating_revenue",
        "retained_earnings",
        "retained_income",
        "service_company_property",
    ] = Field(description="Chart the CFR lists the account in.")
    section: str | None = Field(
        description=(
            "Top-level heading above the account in its chart. Always null for Form 60."
        )
    )
    group: str | None = Field(
        description="Lower-level headings above the account, separated by ' / '."
    )
    operation_type: Literal["Operation", "Maintenance"] | None = Field(
        description="Which kind of O&M expense the account holds. Null for the others."
    )
    placement_inferred: bool = Field(
        description=(
            "True if the CFR does not list the account in a chart, so its chart, "
            "section, group and operation_type are copied from a related account."
        )
    )
    major_only: bool = Field(
        default=False,
        description=(
            "True if the CFR restricts the account to Major filers. Forms 1 and 2 only."
        ),
    )
    nonmajor_only: bool = Field(
        default=False,
        description=(
            "True if the CFR restricts the account to Nonmajor filers. Forms 1 and 2 "
            "only."
        ),
    )
    reserved: bool = Field(
        description="True if the CFR lists the number as [Reserved], so it has no use."
    )
    parent: AccountNumber | None = Field(
        description="Account that a sub-account belongs to. Null for other accounts."
    )
    implied: bool = Field(
        description=(
            "True if the CFR lists only the account's sub-accounts and not the account "
            "itself."
        )
    )
    uses_form: FormWithAccounts | None = Field(
        default=None,
        description=(
            "Form whose chart defines the accounts in the range, for the two Form 60 "
            "records that are ranges. Form 60 only."
        ),
    )
    cfr_cite: str = Field(
        description=(
            "Where the CFR defines the account: the part, or for Form 60 the section."
        )
    )


FORM_SPECIFIC_FIELDS = {
    "major_only": {"1", "2"},
    "nonmajor_only": {"1", "2"},
    "uses_form": {"60"},
}
"""Account fields that only some forms' files have."""


class AccountsFile(FercModel):
    """A FERC form's chart of accounts, compiled from the CFR."""

    metadata: AccountsMetadata
    accounts: list[Account] = Field(
        min_length=1, description="The accounts, in the order the CFR lists them."
    )

    @model_validator(mode="after")
    def check_accounts(self: Self) -> Self:
        """Check that numbers are unique, parents exist, and the form's fields are set."""
        numbers = [record.account for record in self.accounts]
        if len(numbers) != len(set(numbers)):
            raise ValueError("Account numbers are not unique.")
        for record in self.accounts:
            if record.parent and record.parent not in numbers:
                raise ValueError(
                    f"{record.account}'s parent {record.parent} is absent."
                )
            for field, forms in FORM_SPECIFIC_FIELDS.items():
                if (field in record.model_fields_set) != (self.metadata.form in forms):
                    raise ValueError(f"{record.account}: {field} is only for {forms}.")
        return self


class SchedulesMetadata(FercModel):
    """What a schedule index was compiled from."""

    form: FormWithSchedules = Field(description="FERC form number.")
    format_version: Literal[1] = Field(
        description=(
            "Version of this file's structure. It increases when a change would break "
            "code that reads the file."
        )
    )
    blank_forms: list[str] = Field(
        min_length=1,
        description=(
            "File names of the blank forms: the latest annual one, the latest quarterly "
            "one if there is one, then any older editions, which only add accounts."
        ),
    )
    raw_data_dois: dict[Literal["dbf", "xbrl"], Doi] = Field(
        description="Zenodo DOI of the raw data that the table names come from."
    )


class Schedule(FercModel):
    """One schedule of a FERC form, and where its data is."""

    schedule: str | None = Field(
        description=(
            "The form's own name for the schedule: a page number for Forms 1, 2 and 6 "
            "('204'), a roman numeral for Form 60 ('II'), and a part and number for "
            "Form 714 ('Part II - Schedule 1'). Null if the form gives it no name."
        )
    )
    page: str | None = Field(
        description=(
            "Page number printed on the form where the schedule starts. Null for Form "
            "714's list of schedules, which only the XBRL data has."
        )
    )
    title: str = Field(min_length=1, description="Title of the schedule.")
    description: str = Field(description="What the schedule collects.")
    final_report_year: int | None = Field(
        description=(
            "Final year FERC required a schedule it has since dropped. Null for a "
            "schedule on the current form. FERC reuses page numbers, so a page can have "
            "both a current schedule and a dropped one."
        )
    )
    pudl_tables: list[str] = Field(
        description=(
            "PUDL tables that hold only this schedule's data. Empty if the schedule is "
            "not integrated into PUDL."
        )
    )
    derived_pudl_tables: list[str] = Field(
        description="PUDL tables that combine this schedule's data with others'."
    )
    xbrl_tables: list[str] = Field(
        description="Raw tables from XBRL filings, for report year 2021 and later."
    )
    dbf_tables: list[str] = Field(
        description=(
            "Raw tables from Visual FoxPro filings, for report year 2020 and earlier. "
            "Form 714 has none."
        )
    )
    ferc_accounts: list[AccountNumber] = Field(
        description=(
            "Accounts from the form's own chart that the schedule cites. The list is "
            "cumulative: it includes accounts that only an older edition of the form "
            "cites, because data from those years uses them."
        )
    )
    other_form_accounts: dict[FormWithAccounts, list[AccountNumber]] = Field(
        description=(
            "Accounts the schedule cites from other forms' charts of accounts, also "
            "cumulative. Each key "
            "is the number of the form whose chart defines the accounts, and its value "
            "is the list of account numbers in that chart. For example, {'2': ['191']} "
            "on a Form 1 schedule is Account 191 of Form 2's chart."
        )
    )


class SchedulesFile(FercModel):
    """Index of a FERC form's schedules, relating each to its tables and accounts."""

    metadata: SchedulesMetadata
    schedules: list[Schedule] = Field(
        min_length=1,
        description="The schedules in page order, including ones FERC has dropped.",
    )

    @model_validator(mode="after")
    def check_schedules(self: Self) -> Self:
        """Check that a page and final report year identify one schedule."""
        keys = [(record.page, record.final_report_year) for record in self.schedules]
        if len(keys) != len(set(keys)):
            raise ValueError("Two schedules have the same page and final_report_year.")
        return self


class ScheduleText(FercModel):
    """What maintainers write about one schedule, because no source states it."""

    title: str | None = Field(
        default=None, description="Title, if the blank form gives no usable one."
    )
    description: str = Field(min_length=1, description="What the schedule collects.")
    extra_dbf_tables: list[str] = Field(
        default=[], description="DBF tables whose names don't embed the page."
    )
    extra_xbrl_tables: list[str] = Field(
        default=[], description="XBRL tables whose names give the wrong page."
    )
    extra_accounts: list[AccountNumber] = Field(
        default=[],
        description="Accounts the schedule uses but its form text does not cite.",
    )
    exclude_accounts: dict[AccountNumber, str] = Field(
        default={},
        description=(
            "Accounts to leave out. Each key is an account the compiler would add, and "
            "its value is the reason it is wrong."
        ),
    )
    other_form_accounts: dict[FormWithAccounts, list[AccountNumber]] = Field(
        default={},
        description=(
            "Accounts to look up in another form's chart. Each key is the number of the "
            "form whose chart the schedule means, and its value is the list of account "
            "numbers to assign to that chart."
        ),
    )
    extra_pudl_tables: list[str] = Field(
        default=[],
        description="PUDL tables with only this schedule's data and no _schedNNN name.",
    )
    derived_pudl_tables: list[str] = Field(
        default=[],
        description="PUDL tables that combine this schedule's data with others'.",
    )
    final_report_year: int | None = Field(
        default=None,
        description="Dropped schedules only: the final year FERC required it.",
    )
    roman_numeral: str | None = Field(
        default=None,
        pattern=r"^[IVXL]+$",
        description="Dropped Form 60 schedules only: the numeral, if it had one.",
    )


class ScheduleTextFile(RootModel[dict[str, ScheduleText]]):
    """A form's ``schedule_text.json``: a schedule's key to the text about it."""

    @model_validator(mode="after")
    def check_dropped(self: Self) -> Self:
        """Check that dropped schedules, and no others, have a final report year."""
        for key, entry in self.root.items():
            if key.endswith(RETIRED) != (entry.final_report_year is not None):
                raise ValueError(
                    f"{key}: a dropped schedule needs a final_report_year and a key "
                    f"that ends in {RETIRED}."
                )
            if entry.roman_numeral and not key.endswith(RETIRED):
                raise ValueError(f"{key}: only a dropped schedule has a roman_numeral.")
        return self


def json_schemas() -> dict[str, dict]:
    """Map the published name of each compiled file's JSON Schema to its content."""
    return {
        "ferc_accounts.schema.json": AccountsFile.model_json_schema(),
        "ferc_schedules.schema.json": SchedulesFile.model_json_schema(),
    }


def write_compiled(path: Path, model: AccountsFile | SchedulesFile) -> None:
    """Write a compiled file, leaving out the fields its form doesn't have."""
    data = model.model_dump(exclude_unset=True)
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
