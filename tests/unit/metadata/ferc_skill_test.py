"""Tests that the compile-ferc-metadata skill agrees with the code and data it describes."""

import json
import re
import tomllib
from pathlib import Path

import pytest
import yaml

import pudl
from pudl.metadata.ferc.models import ScheduleText

REPO = Path(pudl.__file__).parents[2]
SKILL_DIR = REPO / "skills" / "compile-ferc-metadata"
SKILL = SKILL_DIR / "SKILL.md"
COMMANDS = (
    "compile_ferc_accounts",
    "compile_ferc_schedules",
    "ferc_account_text",
    "ferc_schedule_worklist",
)


def frontmatter() -> dict:
    """Parse the YAML frontmatter of the skill."""
    match = re.match(r"---\n(.*?)\n---\n", SKILL.read_text(encoding="utf-8"), re.DOTALL)
    assert match, "SKILL.md has no frontmatter"
    return yaml.safe_load(match.group(1))


def json_examples() -> list[dict]:
    """Return the JSON objects in the skill's fenced ``json`` blocks."""
    text = SKILL.read_text(encoding="utf-8")
    return [json.loads(b) for b in re.findall(r"```json\n(.*?)\n```", text, re.DOTALL)]


def package_file(form: str, kind: str) -> dict:
    path = pudl.PUDL_PACKAGE_DATA_PATH / f"ferc{form}" / f"{kind}.json"
    return json.loads(path.read_text(encoding="utf-8"))


def package_data(form: str, kind: str) -> list[dict]:
    return package_file(form, kind)[kind]


def test_frontmatter_names_the_directory() -> None:
    meta = frontmatter()
    assert meta["name"] == SKILL_DIR.name
    assert re.fullmatch(r"[a-z0-9]+(-[a-z0-9]+)*", meta["name"])
    assert meta["description"].strip()
    assert all(isinstance(v, str) for v in meta["metadata"].values())


def test_skill_is_registered_as_a_local_skill() -> None:
    lock = json.loads((REPO / "skills-lock.json").read_text(encoding="utf-8"))
    entry = lock["skills"][SKILL_DIR.name]
    assert entry["sourceType"] == "local"
    assert entry["source"] == "."


@pytest.mark.parametrize("command", COMMANDS)
def test_commands_are_pixi_entry_points(command: str) -> None:
    pyproject = tomllib.loads((REPO / "pyproject.toml").read_text(encoding="utf-8"))
    assert command in pyproject["project"]["scripts"]
    assert f"pixi run {command}" in SKILL.read_text(encoding="utf-8")


def test_linked_references_exist() -> None:
    """Every reference file is linked from the skill, and every link resolves."""
    linked = set(
        re.findall(r"\]\((references/[^)#]+)\)", SKILL.read_text(encoding="utf-8"))
    )
    files = {
        path.relative_to(SKILL_DIR).as_posix()
        for path in (SKILL_DIR / "references").iterdir()
    }
    assert linked == files


def test_blank_form_paths_exist() -> None:
    """The blank forms the skill names are where it says they are."""
    paths = re.findall(r"`(docs/data_sources/\S+_)<date>\.", SKILL.read_text())
    paths = [path for path in paths if "{" not in path]
    assert paths
    for path in paths:
        assert list((REPO / path).parent.glob(f"{Path(path).name}*")), path


def test_file_example_has_the_real_structure() -> None:
    """The dates and DOIs change when the files are recompiled, but not the fields."""
    [example] = [e for e in json_examples() if "metadata" in e]
    real = package_file("1", "schedules")
    assert list(example) == list(real)
    assert list(example["metadata"]) == list(real["metadata"])
    assert example["metadata"]["format_version"] == real["metadata"]["format_version"]


def test_schedule_example_is_a_real_record() -> None:
    [example] = [e for e in json_examples() if "xbrl_tables" in e]
    for form in ("1", "2", "6", "60", "714"):
        assert list(example) == list(package_data(form, "schedules")[0])
    [real] = [r for r in package_data("1", "schedules") if r["schedule"] == "204"]
    # The example shortens these two.
    assert real["description"].startswith(example["description"].removesuffix(" ..."))
    assert set(example["ferc_accounts"]) <= set(real["ferc_accounts"])
    shortened = {"description", "ferc_accounts"}
    assert {k: v for k, v in example.items() if k not in shortened} == {
        k: v for k, v in real.items() if k not in shortened
    }


@pytest.mark.parametrize(("form", "account"), [("1", "182.3"), ("60", "500-598")])
def test_account_examples_are_real_records(form: str, account: str) -> None:
    [example] = [e for e in json_examples() if e.get("account") == account]
    [real] = [r for r in package_data(form, "accounts") if r["account"] == account]
    assert example == real
    assert list(example) == list(real)


def test_schedule_text_fields_are_documented() -> None:
    """The skill's table lists every field that a maintainer can write, and no others."""
    text = SKILL.read_text(encoding="utf-8")
    table = text.split("Each entry can have these fields:")[1].split("\n## ")[0]
    documented = re.findall(r"^\| `(\w+)`", table, re.MULTILINE)
    assert documented
    assert set(documented) == set(ScheduleText.model_fields)
