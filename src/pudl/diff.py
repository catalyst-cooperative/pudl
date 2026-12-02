"""Plan and run PUDL Diff comparisons of PUDL's Parquet outputs.

This is what the ETL (``pudl.dagster.assets.output.pudl_diff``) and deployments
(:mod:`pudl.deploy.pudl_diff`) share: which baselines a build compares against, how
its reports are named, and how a comparison is run. It must not depend on either.
"""

import re
import shutil
import sys
from dataclasses import dataclass, replace
from pathlib import Path

import s3fs
from pudl_diff.dataset import PudlDiffDataset
from pudl_diff.dataset_report import REPORT_FILENAME, PudlDiffReport
from pudl_diff.runner import run_dataset_diff
from pudl_diff.table_report import DiffOptions
from upath import UPath

from pudl.helpers import (
    STABLE_TAG_REGEX,
    DeploymentType,
    get_deployment_type_from_tag,
)
from pudl.logging_helpers import get_logger
from pudl.metadata.classes import FERCEQR_PACKAGE

logger = get_logger(__name__)

PUDL_DIFF_DIRNAME = "pudl_diff"
"""Directory of PUDL Diff reports within a build's outputs."""
PUDL_DIFF_ZIP_NAME = "pudl_diff.zip"
"""Archive of the PUDL Diff reports, distributed alongside the other outputs."""
PUBLIC_BUCKET = "pudl.catalyst.coop"
NIGHTLY_ROOT = f"s3://{PUBLIC_BUCKET}/nightly/"
STABLE_ROOT = f"s3://{PUBLIC_BUCKET}/stable/"
ALL_ROWS = DiffOptions(max_compare_rows=sys.maxsize)
"""Never skip the row-level comparison of a table for having too many rows."""
_PREFERRED_TAG_PREFIXES = ("v20", "nightly-", "branch-")
"""Prefixes of the tags that name a dataset, in decreasing order of preference."""
_LOCAL_RIGHT_LABEL = "local"
"""Names the build in a report on outputs that have no build tag."""
_RELEASE_ROOT_REGEX = re.compile(
    rf"(?P<scheme>s3|gs)://{re.escape(PUBLIC_BUCKET)}/(?P<release>[^/]+)/?"
)
"""The root of a top level directory in PUDL's public buckets."""
_EXCLUDED_TABLES = frozenset(r.name for r in FERCEQR_PACKAGE.resources)
"""FERC EQR tables, which PUDL Diff isn't tested on or expected to handle."""


class PudlDataset(PudlDiffDataset):
    """A :class:`PudlDiffDataset` that never offers up FERC EQR tables to compare."""

    def parquet_table_names(self) -> list[str]:
        """Names of the Parquet files in ``root`` that PUDL compares."""
        return [t for t in super().parquet_table_names() if t not in _EXCLUDED_TABLES]


@dataclass(frozen=True)
class DiffPlan:
    """One comparison of a build's outputs against a baseline dataset."""

    left_root: str
    """Root of the baseline (left) dataset."""
    right_label: str | None = None
    """Names the build being compared in the report's directory name. If not given,
    it is taken from the build's own datapackage (see :func:`dataset_label`)."""
    right_display_root: str | None = None
    """Root to record in the report for the build's outputs, if not where they
    are actually read from."""
    left_label: str | None = None
    """Names the baseline in the report's directory name. If not given, a stable
    release is named by its version, and anything else from its own datapackage."""


def public_dataset(root: str, **kwargs) -> PudlDataset:
    """A dataset at ``root``, read anonymously if it's in PUDL's public S3 bucket."""
    location = UPath(root, anon=True) if root.startswith("s3://") else UPath(root)
    return PudlDataset(location, **kwargs)


def list_stable_release_tags(fs: s3fs.S3FileSystem | None = None) -> list[str]:
    """The versions of all stable releases in PUDL's public S3 bucket."""
    fs = fs or s3fs.S3FileSystem(anon=True)
    names = (path.rstrip("/").rsplit("/", 1)[-1] for path in fs.ls(PUBLIC_BUCKET))
    return [name for name in names if STABLE_TAG_REGEX.fullmatch(name)]


def stable_version(tag: str) -> tuple[int, ...]:
    """The version numbers in a stable release tag, for putting releases in order."""
    match = STABLE_TAG_REGEX.fullmatch(tag)
    assert match is not None  # noqa: S101
    return tuple(int(part) for part in match.groups())


def latest_stable_tag(released_tags: list[str]) -> str | None:
    """The latest of the releases in ``released_tags``, if there are any."""
    return max(released_tags, key=stable_version, default=None)


def _versioned_release_plan(plan: DiffPlan) -> DiffPlan | None:
    """Refer to a baseline that's a stable release by its version.

    A release's versioned path is a permalink, so it names the report, whatever tags
    its outputs carry. The rolling stable path's contents change with every release, so
    a plan against it is pointed at the latest release's versioned path instead. Plans
    against anything else are returned unchanged.

    Returns:
        The plan to run, or ``None`` if the latest release couldn't be determined,
        which is logged as a warning.
    """
    match = _RELEASE_ROOT_REGEX.fullmatch(plan.left_root)
    if match is None:
        return plan
    release = match["release"]
    if release == "stable":
        try:
            release = latest_stable_tag(list_stable_release_tags())
        except OSError as e:
            logger.warning(
                f"Skipping the PUDL Diff: couldn't list stable releases: {e!r}"
            )
            return None
        if release is None:
            logger.warning("Skipping the PUDL Diff: found no stable releases.")
            return None
    elif not STABLE_TAG_REGEX.fullmatch(release):
        return plan
    return replace(
        plan,
        left_root=f"{match['scheme']}://{PUBLIC_BUCKET}/{release}/",
        left_label=plan.left_label or release,
    )


def plan_build_diffs(
    *,
    git_tag: str | None,
    build_id: str | None,
    gcs_output: str | None = None,
    left_root: str | None = None,
) -> list[DiffPlan]:
    """Decide which reports the ETL should produce for a build.

    Args:
        git_tag: The build's tag, e.g. ``nightly-2026-09-16`` or ``v2026.10.0``, or
            ``None`` if this isn't a tagged build (e.g. a local run).
        build_id: The unique ID of the build.
        gcs_output: Where the build's outputs are saved, if they are; the report
            records this as the location of the right dataset.
        left_root: A baseline to compare against instead of the defaults. This is
            always the only comparison, whatever the build type.

    Returns:
        One plan per baseline. Branch and nightly builds compare against the last
        nightly build and the last stable release, and an untagged build against the
        last nightly build only. A stable build gets no plans, since its report is
        made when it's deployed. A ``left_root`` replaces all of these.
    """
    deploy_type = get_deployment_type_from_tag(git_tag) if git_tag else None
    if deploy_type == DeploymentType.STABLE and left_root is None:
        return []

    if deploy_type is None:
        right_label = _LOCAL_RIGHT_LABEL
    elif deploy_type == DeploymentType.BRANCH:
        right_label = build_id or git_tag or _LOCAL_RIGHT_LABEL
    else:
        right_label = git_tag or _LOCAL_RIGHT_LABEL
    right_display_root = f"{gcs_output.rstrip('/')}/parquet" if gcs_output else None

    if left_root is not None:
        left_roots = [left_root]
    elif deploy_type is None:
        left_roots = [NIGHTLY_ROOT]
    else:
        left_roots = [NIGHTLY_ROOT, STABLE_ROOT]
    return [
        DiffPlan(
            left_root=root,
            right_label=right_label,
            right_display_root=right_display_root,
        )
        for root in left_roots
    ]


def _sanitize(label: str) -> str:
    return re.sub(r"[^\w.\-]+", "-", label).strip("-")


def _tag_preference(tag: str) -> int:
    """Rank a tag for naming a dataset: lower is more legible, so preferred."""
    for rank, prefix in enumerate(_PREFERRED_TAG_PREFIXES):
        if tag.startswith(prefix):
            return rank
    return len(_PREFERRED_TAG_PREFIXES)


def _preferred_tag(dataset: PudlDiffDataset) -> str | None:
    """The most legible of a dataset's git tags, if it has any.

    A dataset can have several tags on its git commit. Prefer versioned release tags,
    then nightly build tags, then branch build tags, then any other tag, and otherwise
    take the first of those in the order the dataset lists them.
    """
    tags = dataset.provenance().git_tags or []
    return min(tags, key=_tag_preference) if tags else None


def dataset_label(dataset: PudlDiffDataset) -> str:
    """Name a dataset by its preferred git tag.

    Failing that, use a short form of its datapackage ID.
    """
    if label := _preferred_tag(dataset):
        return _sanitize(label)
    if dataset_id := dataset.provenance().id:
        return f"datapackage-id-{_sanitize(dataset_id[:8])}"
    return "baseline"


def report_dir_name(left_label: str, right_label: str) -> str:
    """Name the directory holding the report on ``left_label`` vs ``right_label``."""
    return f"{_sanitize(left_label)}-vs-{_sanitize(right_label)}"


def run_diff_plan(
    plan: DiffPlan,
    right: PudlDiffDataset,
    reports_dir: Path,
) -> PudlDiffReport | None:
    """Compare ``right`` against a plan's baseline, and save the report.

    The report and its Parquet outputs are written to a directory named for the two
    datasets, within ``reports_dir``, replacing any earlier report of the same name.
    Each dataset is named by the plan's label for it. Without one, a stable release
    in PUDL's public buckets is named by its version, and anything else from its own
    datapackage (see :func:`dataset_label`). The rolling stable path is read from the
    latest release's versioned path.

    Every table is compared row by row, however large, since streaming keeps the
    memory needed bounded.

    Returns:
        The report, or ``None`` if the baseline couldn't be found or read, which is
        logged as a warning.
    """
    versioned_plan = _versioned_release_plan(plan)
    if versioned_plan is None:
        return None
    plan = versioned_plan
    left = public_dataset(plan.left_root)
    try:
        left_label = plan.left_label or dataset_label(left)
    except (OSError, ValueError) as e:
        logger.warning(
            f"Skipping the PUDL Diff against {plan.left_root}: couldn't read its "
            f"datapackage descriptor: {e!r}"
        )
        return None
    right_label = plan.right_label or dataset_label(right)
    output_path = reports_dir / report_dir_name(left_label, right_label)
    logger.info(f"Comparing against {plan.left_root}; writing to {output_path}.")
    # Don't let files left over from an earlier run linger in the new report.
    shutil.rmtree(output_path, ignore_errors=True)
    report = run_dataset_diff(left, right, output_path, options=ALL_ROWS)
    output_path.mkdir(parents=True, exist_ok=True)
    (output_path / REPORT_FILENAME).write_text(report.model_dump_json(indent=2))
    return report
