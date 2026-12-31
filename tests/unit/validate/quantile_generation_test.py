"""Unit tests for pudl.validate.quantile_generation."""

import re
import subprocess  # noqa: S404

import pytest
import yaml
from pydantic import ValidationError

from pudl import PUDL_DBT_PATH
from pudl.validate import quantile_generation as qg
from pudl.validate import quantile_tests as qt

LLM = qt.Provenance(source="llm", model="test-1", skill_version="2026-12-28")
OLD_ROWS = [
    {"category": "a", "quantile": 0.5, "min_value": 1, "max_value": 2},
    {"category": "b", "quantile": 0.5, "min_value": 3, "max_value": 4},
]


def make_request(**kwargs) -> qg.QuantileTestRequest:
    """Make a request like the ones from the notebook."""
    return qg.QuantileTestRequest.model_validate(
        {
            "table": "t",
            "column": "x",
            "group_by": "g",
            "categories": ["a", "b", "c"],
            "output": "notebook",
            "request_id": "1",
            "notebook": "nb.py",
        }
        | kwargs
    )


def make_proposal(**kwargs) -> qg.QuantileTestProposal:
    """Make a proposal like the ones from an agent."""
    return qg.QuantileTestProposal.model_validate(
        {"request_id": "1", "model": "test-1"} | kwargs
    )


def test_request_prompt():
    """The prompt has the path to the skill, and says which settings are up to the agent."""
    request = make_request(weight_column=None, row_condition=False, checkout="/pudl")
    prompt = request.to_prompt()
    assert "/pudl/skills/generate-quantile-constraints/SKILL.md" in prompt
    contents = yaml.safe_load(prompt.split("```yaml\n")[1].removesuffix("```\n"))
    assert qg.QuantileTestRequest(**contents) == request
    assert contents["weight_column"] is None  # The agent can choose one.
    assert contents["row_condition"] is False  # The user doesn't want one.
    assert "test" not in contents


@pytest.mark.parametrize(
    "kwargs,match",
    [
        ({"request_id": None}, "needs a request_id"),
        ({"weights": "w"}, "Extra inputs are not permitted"),
    ],
)
def test_bad_requests(kwargs, match):
    """Mistakes in a request are reported."""
    with pytest.raises(ValidationError, match=match):
        make_request(**kwargs)


@pytest.mark.parametrize("model", ["", " Unknown "])
def test_model_is_required(model):
    """An agent that doesn't know its model has to ask."""
    with pytest.raises(ValidationError, match="Ask the user"):
        make_proposal(model=model)


def test_apply_proposal():
    """Only the categories in the proposal change, and they stay in the same order."""
    proposal = make_proposal(
        constraints={
            "c": [
                {"quantile": 0.95, "max_value": 9},
                {"quantile": 0.05, "min_value": 7},
            ],
            "a": {
                "description": "Why",
                "quantiles": [{"quantile": 0.5, "min_value": 0}],
            },
        }
    )
    manual = qt.CategoryMetadata(provenance=qt.Provenance(source="manual"))
    rows, metadata = qg.apply_proposal(
        OLD_ROWS, {"b": manual}, make_request(replace=True), proposal, "2026-12-28"
    )
    assert [(row["category"], row["quantile"]) for row in rows] == [
        ("a", 0.5),
        ("b", 0.5),
        ("c", 0.05),
        ("c", 0.95),
    ]
    assert rows[0]["max_value"] is None
    assert metadata == {
        "a": qt.CategoryMetadata(description="Why", provenance=LLM),
        "b": manual,
        "c": qt.CategoryMetadata(provenance=LLM),
    }


def test_apply_proposal_removes_constraints():
    """An agent can decide that a category shouldn't be tested."""
    rows, metadata = qg.apply_proposal(
        OLD_ROWS,
        {"b": qt.CategoryMetadata(description="Old")},
        make_request(replace=True),
        make_proposal(removed={"b": "It only has one plant."}),
    )
    assert rows == OLD_ROWS[:1]
    assert metadata == {}


def test_apply_ungrouped_proposal():
    """Without a group_by, the constraints are a list."""
    request = make_request(group_by=None, categories=None)
    limits = [{"quantile": 0.5, "min_value": 1}]
    rows, metadata = qg.apply_proposal(
        [], {}, request, make_proposal(constraints=limits)
    )
    assert [row["category"] for row in rows] == [None]
    llm = qt.Provenance(source="llm", model="test-1")
    assert metadata == {None: qt.CategoryMetadata(provenance=llm)}


@pytest.mark.parametrize(
    "request_kwargs,proposal,match",
    [
        ({}, {"constraints": {"a": [{"quantile": 0, "min_value": 1}]}}, "replacing"),
        ({}, {"removed": {"a": "Why"}}, "replacing"),
        ({}, {"constraints": {"z": [{"quantile": 0, "min_value": 1}]}}, "requested"),
        ({}, {"constraints": [{"quantile": 0, "min_value": 1}]}, "needs a category"),
        ({}, {"constraints": {"c": []}}, "no constraints"),
        ({}, {"constraints": {"c": [{"quantile": 0.5}]}}, "needs a min_value"),
        ({}, {}, "explain why"),
        (
            {"group_by": None},
            {"constraints": {"c": [{"quantile": 0, "min_value": 1}]}},
            "should be a list",
        ),
        (
            {"replace": True},
            {
                "constraints": {"a": [{"quantile": 0, "min_value": 1}]},
                "removed": {"a": "Why"},
            },
            "both removed and constrained",
        ),
    ],
)
def test_bad_proposals(request_kwargs, proposal, match):
    """An agent can't change anything that it wasn't asked to."""
    with pytest.raises(ValueError, match=match):
        qg.apply_proposal(
            OLD_ROWS, {}, make_request(**request_kwargs), make_proposal(**proposal)
        )


@pytest.mark.parametrize(
    "wanted,proposed,expected",
    [
        (None, None, False),
        (None, "w", "w"),
        ("w", None, "w"),
        ("w", "w", "w"),
        (False, None, False),
    ],
)
def test_choose_settings(wanted, proposed, expected):
    """An agent can choose a setting if the user hasn't."""
    request = make_request(weight_column=wanted)
    proposal = make_proposal(weight_column=proposed)
    chosen = qg.choose_settings([], request, proposal)
    assert chosen.weight_column == expected
    assert chosen.row_condition is False
    assert chosen.group_by == "g"
    assert request.weight_column == wanted  # The original doesn't change.


@pytest.mark.parametrize(
    "wanted,match", [("w", "chose w as the weight"), (False, "doesn't want a weight")]
)
def test_agent_cannot_change_settings(wanted, match):
    """An agent can only recommend something else, if the user made a choice."""
    request = make_request(weight_column=wanted)
    with pytest.raises(ValueError, match=match):
        qg.choose_settings([], request, make_proposal(weight_column="other"))


def test_new_settings_need_new_constraints():
    """An agent can't add a weight to constraints that were written without one."""
    limits = [{"quantile": 0.5, "min_value": 1}]
    request = make_request(replace=True)
    proposal = make_proposal(weight_column="w", constraints={"a": limits})
    with pytest.raises(ValueError, match=r"don't use this weight_column: \['b'\]"):
        qg.choose_settings(OLD_ROWS, request, proposal)
    proposal = proposal.model_copy(update={"removed": {"b": "Why"}})
    assert qg.choose_settings(OLD_ROWS, request, proposal).weight_column == "w"


def test_choose_group():
    """If the agent chose the group, it can also choose the categories."""
    request = make_request(group_by=None, categories=None)
    limits = [{"quantile": 0.5, "min_value": 1}]
    proposal = make_proposal(group_by="g", constraints={"z": limits})
    request = qg.choose_settings([], request, proposal)
    rows, _ = qg.apply_proposal([], {}, request, proposal)
    assert [row["category"] for row in rows] == ["z"]


def test_decline_everything():
    """It's fine to only explain why nothing should be tested."""
    proposal = make_proposal(notes="These are all default values.")
    assert qg.apply_proposal(OLD_ROWS, {}, make_request(), proposal) == (OLD_ROWS, {})


@pytest.mark.parametrize(
    "old,edited,expected",
    [
        (None, False, qt.Provenance(source="programmatic")),  # A new category
        (LLM, False, LLM),  # No change
        (LLM, True, LLM.model_copy(update={"edited": True})),
        (qt.Provenance(source="manual"), True, qt.Provenance(source="manual")),
    ],
)
def test_update_provenance(old, edited, expected):
    """Generated constraints are marked if they're edited."""
    metadata: qg.Metadata = {
        "a": qt.CategoryMetadata(description="Why", provenance=old)
    }
    new_rows = [OLD_ROWS[0] | ({"min_value": 0} if edited else {})]
    result = qg.update_provenance(
        OLD_ROWS[:1] if old else [], new_rows, metadata, "programmatic"
    )
    assert result == {"a": qt.CategoryMetadata(description="Why", provenance=expected)}


def test_update_unknown_provenance():
    """If we don't know where constraints came from, editing them doesn't change that."""
    new_rows = [OLD_ROWS[0] | {"min_value": 0}, {"category": "c", "quantile": None}]
    assert qg.update_provenance(OLD_ROWS, new_rows, {}, "manual") == {}


def make_test(categories: list, metadata: dict, config: dict | None = None):
    """Make a test that has the same constraint on every category."""
    return qt.QuantileTest(
        table="t",
        column="x",
        group_by=None if None in categories else "g",
        constraints={
            c: [qt.QuantileConstraint(quantile=0, min_value=1)] for c in categories
        },
        category_metadata=metadata,
        config=config,
    )


@pytest.mark.parametrize(
    "test",
    [
        make_test(["a"], {}),
        make_test(["a", "b"], {"a": qt.CategoryMetadata(provenance=LLM)}),
        make_test(
            ["a", "b"],
            {"a": qt.CategoryMetadata(description="Why")},
            {"severity": "warn", "meta": {"x": 1, "provenance": LLM.model_dump()}},
        ),
        make_test([None], {}, {"meta": {"provenance": LLM.model_dump()}}),
    ],
)
def test_metadata_round_trip(test):
    """Metadata ends up where it was, unless something changes."""
    metadata, config = qg.write_metadata(
        qg.read_metadata(test), list(test.constraints), test.config
    )
    assert metadata == {
        c: m for c, m in test.category_metadata.items() if m != qt.CategoryMetadata()
    }
    new_test = make_test(list(test.constraints), metadata, config)
    assert qg.read_metadata(new_test) == qg.read_metadata(test)


def test_shared_provenance():
    """Provenance is only repeated if it isn't the same for the whole test."""
    llm = qt.CategoryMetadata(provenance=LLM)
    metadata, config = qg.write_metadata({"a": llm, "b": llm}, ["a", "b"], None)
    assert metadata == {}
    assert config == {"meta": {"provenance": LLM.model_dump(exclude_defaults=True)}}
    metadata, config = qg.write_metadata({"a": llm}, ["a", "b"], config)
    assert metadata == {"a": llm}
    assert config is None


def test_describe_provenance():
    """Only say what we know."""
    assert qg.describe_provenance(None) is None
    edited = LLM.model_copy(update={"edited": True})
    assert qg.describe_provenance(edited) == (
        "🤖 Generated by test-1, using the skill from 2026-12-28, then edited"
    )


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
    """The examples in the skill match what the notebook sends and accepts."""
    skill = PUDL_DBT_PATH.parent / "skills" / qg.SKILL_NAME / "SKILL.md"
    text = skill.read_text()
    request = next(
        b for b in re.findall(r"```yaml\n(.*?)```", text, re.S) if "table:" in b
    )
    fields = list(qg.QuantileTestRequest.model_fields)
    assert sorted(yaml.safe_load(request)) == sorted(fields)
    qg.QuantileTestRequest.model_validate(yaml.safe_load(request))
    inputs = re.findall(r"^\| `(\w+)` \| (Yes|No) \|", text, re.M)
    assert [name for name, _ in inputs] == fields[: len(inputs)]
    for name, required in inputs:
        field = qg.QuantileTestRequest.model_fields[name]
        assert field.is_required() == (required == "Yes")

    match = re.search(r'submit_proposal\("""\n(.*?)"""', text, re.S)
    assert match
    proposal = qg.QuantileTestProposal.model_validate(yaml.safe_load(match.group(1)))
    assert proposal.parse()[0].keys() == {"residential"}
