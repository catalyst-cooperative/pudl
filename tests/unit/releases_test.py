"""Unit tests for pudl.releases."""

import pytest

from pudl import releases
from pudl.releases import DeploymentType, get_deployment_type_from_tag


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
