"""Unit tests for pudl.releases."""

import re

import pytest

from pudl import PUDL_ROOT_PATH, releases
from pudl.releases import (
    STABLE_TAG_REGEX,
    DeploymentType,
    get_deployment_type_from_tag,
)


@pytest.mark.parametrize(
    "git_tag,expected_type",
    [
        ("v2026.7.0", DeploymentType.STABLE),
        ("v2026.7.10", DeploymentType.STABLE),
        ("nightly-2026-07-05", DeploymentType.NIGHTLY),
        ("branch-2026-07-05-0600-abc123456-my-branch", DeploymentType.BRANCH),
        (
            "branch-2026-07-05-0600-abc123456-my-branch-with-dashes",
            DeploymentType.BRANCH,
        ),
    ],
)
def test_get_deployment_type_from_tag(git_tag, expected_type):
    """Each supported tag shape should map to the right deployment type."""
    assert get_deployment_type_from_tag(git_tag) == expected_type


@pytest.mark.parametrize(
    "git_tag",
    ["not-a-real-tag", "2026-07-05", "v2026", "nightly-2026-07", "v2026.7.0-rc1"],
)
def test_get_deployment_type_from_tag_rejects_unrecognized_tags(git_tag):
    """Tags that don't match any known shape should raise."""
    with pytest.raises(RuntimeError, match="does not look like"):
        get_deployment_type_from_tag(git_tag)


def test_list_stable_release_tags(mocker):
    fs = mocker.MagicMock()
    fs.ls.return_value = [
        "pudl.catalyst.coop/nightly",
        "pudl.catalyst.coop/v2026.9.0",
        "pudl.catalyst.coop/v2025.12.0/",
        "pudl.catalyst.coop/stable",
    ]

    assert releases.list_stable_release_tags(fs) == ["v2026.9.0", "v2025.12.0"]


@pytest.mark.parametrize("workflow", ["build-pudl.yml", "release.yml"])
def test_workflow_release_tag_pattern_matches_stable_tag_regex(workflow):
    """The workflows' copies of the pattern must agree with STABLE_TAG_REGEX."""
    text = (PUDL_ROOT_PATH / ".github/workflows" / workflow).read_text()
    [pattern] = re.findall(r'"\$TAG" =~ (\S+) \]\]', text)

    for tag in [
        "v2026.1.0",
        "v2026.12.10",
        "v2026.12",
        "v2026.123.0",
        "v2026.12.100",
        "v26.1.0",
        "v2026-1-0",
        "v2026.1.0rc1",
        "v2026.1.0.1",
        "xv2026.1.0",
    ]:
        # The workflow's pattern is anchored, so search() is what bash does.
        assert bool(re.search(pattern, tag)) == bool(STABLE_TAG_REGEX.fullmatch(tag))
