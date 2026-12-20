"""Tests that the compile-ferc-metadata skill agrees with the code and data it describes."""

import json
import re
import tomllib
from pathlib import Path

import pytest
import yaml

import pudl

REPO = Path(pudl.__file__).parents[2]
SKILL_DIR = REPO / "skills" / "compile-ferc-metadata"
SKILL = SKILL_DIR / "SKILL.md"
COMMANDS = ("compile_ferc_accounts", "compile_ferc_schedules", "ferc_account_text")


def frontmatter() -> dict:
    """Parse the YAML frontmatter of the skill."""
    match = re.match(r"---\n(.*?)\n---\n", SKILL.read_text(encoding="utf-8"), re.DOTALL)
    assert match, "SKILL.md has no frontmatter"
    return yaml.safe_load(match.group(1))


def json_examples() -> list[dict]:
    """Return the JSON objects in the skill's fenced ``json`` blocks."""
    text = SKILL.read_text(encoding="utf-8")
    return [json.loads(b) for b in re.findall(r"```json\n(.*?)\n```", text, re.DOTALL)]


def package_data(form: str, kind: str) -> list[dict]:
    path = pudl.PUDL_PACKAGE_DATA_PATH / f"ferc{form}" / f"{kind}.json"
    return json.loads(path.read_text(encoding="utf-8"))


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


def test_schedule_example_has_the_real_fields_in_order() -> None:
    [example] = [e for e in json_examples() if "xbrl_tables" in e]
    for form in ("1", "2", "6", "60", "714"):
        assert list(example) == list(package_data(form, "schedules")[0])


@pytest.mark.parametrize(("form", "account"), [("1", "182.3"), ("60", "500-598")])
def test_account_examples_are_real_records(form: str, account: str) -> None:
    [example] = [e for e in json_examples() if e.get("account") == account]
    [real] = [r for r in package_data(form, "accounts") if r["account"] == account]
    assert example == real
    assert list(example) == list(real)


def test_documented_field_sets_match_each_form() -> None:
    """The skill says which forms have major_only, nonmajor_only and uses_form."""
    for form in ("1", "2"):
        assert {"major_only", "nonmajor_only"} <= set(package_data(form, "accounts")[0])
    for form in ("6", "60"):
        assert not {"major_only", "nonmajor_only"} & set(
            package_data(form, "accounts")[0]
        )
    assert "uses_form" in package_data("60", "accounts")[0]
    assert "uses_form" not in package_data("6", "accounts")[0]
