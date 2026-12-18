"""How PUDL's builds and releases are tagged, and which releases have been published."""

import re
from enum import Enum

import s3fs

from pudl import PUDL_PUBLIC_BUCKET

# The release.yml and build-pudl.yml GitHub workflows repeat this pattern, since they
# run without PUDL installed. If it changes, change it there too.
STABLE_TAG_REGEX = re.compile(r"v(\d{4})\.(\d{1,2})\.(\d{1,2})")
"""A stable release tag, e.g. ``v2026.12.0``, capturing its three numbers."""


class DeploymentType(Enum):
    """Deployments can be 'nightly', 'branch', or 'stable'."""

    NIGHTLY = "nightly"
    STABLE = "stable"
    BRANCH = "branch"


def get_deployment_type_from_tag(git_tag: str) -> DeploymentType:
    """Check if tag looks like a 'nightly', 'branch', or 'stable' tag."""
    if STABLE_TAG_REGEX.fullmatch(git_tag):
        deploy_type = DeploymentType.STABLE
    elif re.match(r"nightly-\d{4}-\d{2}-\d{2}", git_tag):
        deploy_type = DeploymentType.NIGHTLY
    elif re.match(r"branch-\d{4}-\d{2}-\d{2}-\d{4}-.*-.*", git_tag):
        deploy_type = DeploymentType.BRANCH
    else:
        raise RuntimeError(
            f"Git tag does not look like a stable, nightly, or branch tag. Input tag: {git_tag}"
        )
    return deploy_type


def list_stable_release_tags(fs: s3fs.S3FileSystem | None = None) -> list[str]:
    """The versions of all stable releases in PUDL's public S3 bucket."""
    fs = fs or s3fs.S3FileSystem(anon=True)
    names = (path.rstrip("/").rsplit("/", 1)[-1] for path in fs.ls(PUDL_PUBLIC_BUCKET))
    return [name for name in names if STABLE_TAG_REGEX.fullmatch(name)]


def stable_version(tag: str) -> tuple[int, ...]:
    """The version numbers in a stable release tag, for putting releases in order."""
    match = STABLE_TAG_REGEX.fullmatch(tag)
    assert match is not None  # noqa: S101
    return tuple(int(part) for part in match.groups())


def latest_stable_tag(released_tags: list[str]) -> str | None:
    """The latest of the releases in ``released_tags``, if there are any."""
    return max(released_tags, key=stable_version, default=None)
