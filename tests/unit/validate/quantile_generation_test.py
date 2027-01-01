"""Unit tests for pudl.validate.quantile_generation."""

import re
import subprocess  # noqa: S404

import yaml

from pudl import PUDL_DBT_PATH
from pudl.validate import quantile_generation as qg
from pudl.validate import quantile_tests as qt


def test_get_skill_version(tmp_path):
    """The version is when the skill was last committed, and says if it's been changed."""

    def git(*args):
        subprocess.run(["git", *args], cwd=tmp_path, check=True)  # noqa: S603, S607

    assert qg.get_skill_version(tmp_path) is None
    git("init", "-q")
    skill = tmp_path / "skills" / qg.SKILL_NAME / "SKILL.md"
    skill.parent.mkdir(parents=True)
    skill.write_text("Old")
    git("add", ".")
    git(
        *("-c", "user.name=t", "-c", "user.email=t@example.com"),
        *("-c", "commit.gpgsign=false"),
        *("commit", "-q", "-m", "x", "--date=2026-12-28T10:47:32-06:00"),
    )
    assert qg.get_skill_version(tmp_path) == "2026-12-28T10:47:32-06:00"
    skill.write_text("New")
    assert qg.get_skill_version(tmp_path) == "2026-12-28T10:47:32-06:00 (modified)"


def test_skill_examples():
    """The constraints in the skill's examples are valid."""
    skill = PUDL_DBT_PATH.parent / "skills" / qg.SKILL_NAME / "SKILL.md"
    blocks = re.findall(r"```yaml\n(.*?)```", skill.read_text(), re.S)
    examples = [yaml.safe_load(b) for b in blocks if b.startswith("residential:")]
    assert len(examples) == 2
    for constraints in examples:
        definition = {
            "arguments": {"group_by": "customer_class", "constraints": constraints}
        }
        test = qt.QuantileTest.from_dbt("table", "column", definition)
        assert test.constraints.keys() == {"residential"}
