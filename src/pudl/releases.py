"""How PUDL's builds and releases are tagged."""

import re
from enum import Enum


class DeploymentType(Enum):
    """Deployments can be 'nightly', 'branch', or 'stable'."""

    NIGHTLY = "nightly"
    STABLE = "stable"
    BRANCH = "branch"


def get_deployment_type_from_tag(git_tag: str) -> DeploymentType:
    """Check if tag looks like a 'nightly', 'branch', or 'stable' tag."""
    if re.match(r"v\d{4}\.\d{1,2}\.\d{1,2}", git_tag):
        deploy_type = DeploymentType.STABLE
    elif re.match(r"nightly-\d{4}-\d{2}-\d{2}", git_tag):
        deploy_type = DeploymentType.NIGHTLY
    elif re.match(r"branch-\d{4}-\d{2}-\d{2}-\d{4}-.*-.*", git_tag):
        deploy_type = DeploymentType.BRANCH
    else:
        raise RuntimeError(
            f"Git tag does not look like a stable or nightly tag. Input tag: {git_tag}"
        )
    return deploy_type
