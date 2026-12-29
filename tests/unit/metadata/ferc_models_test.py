"""Tests that the models of the compiled FERC metadata describe the real files."""

import copy
import json
from typing import Any

import pytest
from pydantic import BaseModel, ValidationError

import pudl
from pudl.metadata.ferc import (
    ACCOUNT_FORMS,
    FERC_FORMS,
    FORMAT_VERSION,
    published_metadata_files,
)
from pudl.metadata.ferc.models import (
    Account,
    AccountsFile,
    AccountsMetadata,
    Schedule,
    SchedulesFile,
    SchedulesMetadata,
    ScheduleText,
    ScheduleTextFile,
    json_schemas,
)

FILES = [("accounts", form) for form in ACCOUNT_FORMS]
FILES += [("schedules", form) for form in FERC_FORMS]
MODELS: dict[str, type[AccountsFile] | type[SchedulesFile]] = {
    "accounts": AccountsFile,
    "schedules": SchedulesFile,
}


def load(kind: str, form: str) -> dict[str, Any]:
    """Load one of a form's files."""
    path = pudl.PUDL_PACKAGE_DATA_PATH / f"ferc{form}" / f"{kind}.json"
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.mark.parametrize(("kind", "form"), FILES)
def test_compiled_files_match_the_models(kind: str, form: str) -> None:
    """The models accept each file, and write it back with the same field order."""
    data = load(kind, form)
    model = MODELS[kind].model_validate(data)
    assert json.dumps(model.model_dump(exclude_unset=True)) == json.dumps(data)
    assert model.metadata.format_version == FORMAT_VERSION


@pytest.mark.parametrize("form", FERC_FORMS)
def test_schedule_text_matches_the_model(form: str) -> None:
    """The hand-written files have only the documented fields."""
    ScheduleTextFile.model_validate(load("schedule_text", form))


def test_every_file_has_a_schema() -> None:
    """A schema is published for each kind of file."""
    kinds = {name.split("_")[1].split(".")[0] for name in published_metadata_files()}
    assert {f"ferc_{kind}.schema.json" for kind in kinds} == set(json_schemas())


@pytest.mark.parametrize(
    "model", [Account, AccountsMetadata, Schedule, SchedulesMetadata, ScheduleText]
)
def test_every_field_is_described(model: type[BaseModel]) -> None:
    """The descriptions are the documentation, in the JSON Schemas too."""
    for name, field in model.model_fields.items():
        assert field.description, name


@pytest.mark.parametrize(
    ("kind", "change", "message"),
    [
        ("schedules", {"last_report_year": 2001}, "Extra inputs"),
        ("schedules", {"ferc_accounts": ["Account 101"]}, "pattern"),
        ("schedules", {"final_report_year": "2001"}, "valid integer"),
        ("accounts", {"chart": "balance"}, "balance_sheet"),
        ("accounts", {"parent": "999"}, "parent 999 is absent"),
        ("accounts", {"uses_form": "1"}, "uses_form is only for"),
    ],
)
def test_models_reject_bad_records(kind: str, change: dict, message: str) -> None:
    """A mistake in one record stops the file from being written."""
    data = copy.deepcopy(load(kind, "1"))
    data[kind][0] |= change
    with pytest.raises(ValidationError, match=message):
        MODELS[kind].model_validate(data)


@pytest.mark.parametrize(
    ("key", "entry"),
    [
        ("204", {"description": "Plant.", "extra_dbf_table": ["f1_plant"]}),
        ("204", {"description": "Plant.", "final_report_year": 2001}),
        ("204", {"description": "Plant.", "roman_numeral": "II"}),
        ("429_retired", {"description": "Meters."}),
        ("204", {"title": "Plant"}),
    ],
)
def test_schedule_text_rejects_mistakes(key: str, entry: dict) -> None:
    """Misspelled fields, and dropped schedules without a year, are caught."""
    with pytest.raises(ValidationError):
        ScheduleTextFile.model_validate({key: entry})
