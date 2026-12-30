"""Compare PUDL's Parquet outputs against earlier builds.

Both the ETL (``pudl.dagster.assets.output.pudl_diff``) and deployments
(:mod:`pudl.deploy.pudl_diff`) use this module to choose baselines, name reports and
run comparisons. It must not depend on either of them.
"""

import contextlib
import os
import re
import shutil
import sys
import zipfile
from dataclasses import dataclass, replace
from pathlib import Path

from pudl_diff.dataset import PudlDiffDataset
from pudl_diff.dataset_report import REPORT_FILENAME, PudlDiffReport
from pudl_diff.download import download
from pudl_diff.runner import run_dataset_diff
from pudl_diff.table_report import DiffOptions
from upath import UPath

from pudl import PUDL_PUBLIC_BUCKET
from pudl.logging_helpers import get_logger
from pudl.metadata.classes import FERCEQR_PACKAGE
from pudl.releases import (
    STABLE_TAG_REGEX,
    DeploymentType,
    get_deployment_type_from_tag,
    latest_stable_tag,
    list_stable_release_tags,
)

logger = get_logger(__name__)

PUDL_DIFF_DIRNAME = "pudl_diff"
"""Directory of PUDL Diff reports within a build's outputs."""
PUDL_DIFF_ZIP_NAME = f"{PUDL_DIFF_DIRNAME}.zip"
"""Archive of the PUDL Diff reports, distributed alongside the other outputs."""
NIGHTLY_ROOT = f"s3://{PUDL_PUBLIC_BUCKET}/nightly/"
STABLE_ROOT = f"s3://{PUDL_PUBLIC_BUCKET}/stable/"
ALL_ROWS = DiffOptions(max_compare_rows=sys.maxsize)
"""Never skip the row-level comparison of a table for having too many rows."""
_PREFERRED_TAG_PREFIXES = ("v20", "nightly-", "branch-")
"""Prefixes of the tags that name a dataset, in decreasing order of preference."""
_PARQUET_ZIP_NAME = "pudl_parquet.zip"
"""Archive of all the Parquet outputs, in each directory of PUDL's public buckets."""
_LOCAL_RIGHT_LABEL = "local"
"""Names the build in a report on outputs that have no build tag."""
_RELEASE_ROOT_REGEX = re.compile(
    rf"(?P<scheme>s3|gs)://{re.escape(PUDL_PUBLIC_BUCKET)}/(?P<release>[^/]+)/?"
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
    """One comparison of a build's outputs against a baseline dataset.

    A plan says what to compare against and how to name the report. It doesn't hold
    the build's outputs (the right dataset): each caller constructs that dataset to
    suit where its outputs are, and passes it to :meth:`run`.
    """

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

    def _versioned(self) -> DiffPlan | None:
        """Refer to a baseline that's a stable release by its version.

        A release's versioned path never changes, so its version names the report,
        whatever git tags its datapackage records. The contents of ``stable/`` change
        with every release, so it is replaced by the latest release's versioned path.
        Plans against anything but a release are returned unchanged.

        Returns:
            The plan to run, or ``None`` if the latest release couldn't be
            determined, which is logged as a warning.
        """
        match = _RELEASE_ROOT_REGEX.fullmatch(self.left_root)
        if match is None:
            return self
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
            return self
        return replace(
            self,
            left_root=f"{match['scheme']}://{PUDL_PUBLIC_BUCKET}/{release}/",
            left_label=self.left_label or release,
        )

    def run(self, right: PudlDiffDataset, reports_dir: Path) -> PudlDiffReport | None:
        """Compare ``right`` against this plan's baseline, and save the report.

        The report and its Parquet outputs are written to a directory named for the two
        datasets, within ``reports_dir``, replacing any earlier report of the same name.
        Each dataset is named by this plan's label for it. Without one, a stable release
        in PUDL's public buckets is named by its version, and anything else from its own
        datapackage (see :func:`dataset_label`). The rolling stable path is read from the
        latest release's versioned path.

        A baseline in PUDL's public buckets is downloaded as its
        ``pudl_parquet.zip`` archive and extracted into a temporary directory, which is
        removed afterwards. Comparing tables in place would transfer much of each one
        more than once. If ``GCP_BILLING_PROJECT`` is set, the archive comes from the
        GCS copy of the bucket, and that project is billed for the requests. The report
        still records the baseline's requested directory as its root. Any other
        baseline is read where it is.

        Every table is compared row by row, however large, since streaming keeps the
        memory needed bounded.

        Returns:
            The report, or ``None`` if the baseline couldn't be found, downloaded or
            read, which is logged as a warning.
        """
        plan = self._versioned()
        if plan is None:
            return None
        with contextlib.ExitStack() as cleanup:
            try:
                left = public_dataset(plan.left_root)
                if _RELEASE_ROOT_REGEX.fullmatch(plan.left_root):
                    left = cleanup.enter_context(download(_parquet_archive(left)))
                left_label = plan.left_label or dataset_label(left)
            except (OSError, ValueError, zipfile.BadZipFile) as e:
                logger.warning(
                    f"Skipping the PUDL Diff against {plan.left_root}: couldn't get "
                    f"the baseline: {type(e).__name__}: {e}"
                )
                return None
            right_label = plan.right_label or dataset_label(right)
            output_path = reports_dir / report_dir_name(left_label, right_label)
            logger.info(
                f"Comparing against {plan.left_root}; writing to {output_path}."
            )
            # Don't let files left over from an earlier run linger in the new report.
            shutil.rmtree(output_path, ignore_errors=True)
            report = run_dataset_diff(left, right, output_path, options=ALL_ROWS)
        output_path.mkdir(parents=True, exist_ok=True)
        (output_path / REPORT_FILENAME).write_text(report.model_dump_json(indent=2))
        return report


def _parquet_archive(dataset: PudlDiffDataset) -> PudlDataset:
    """The Parquet archive of a published dataset, recorded as the dataset itself.

    PUDL publishes the same outputs to S3 and to a requester-pays GCS bucket. With a
    project to bill, the archive is read from GCS, which is where our builds and
    deployments run, and keeps them out of our S3 usage metrics. Without one, it's
    read from wherever ``dataset`` is.
    """
    root = dataset.root
    match = _RELEASE_ROOT_REGEX.fullmatch(str(root))
    if match and (billing_project := os.environ.get("GCP_BILLING_PROJECT")):
        root = UPath(
            f"gs://{PUDL_PUBLIC_BUCKET}/{match['release']}",
            requester_pays=billing_project,
        )
    return PudlDataset(root / _PARQUET_ZIP_NAME, display_root=dataset.display_root)


def public_dataset(root: str, **kwargs) -> PudlDataset:
    """A dataset at ``root``, read anonymously if it's in PUDL's public S3 bucket."""
    location = UPath(root, anon=True) if root.startswith("s3://") else UPath(root)
    return PudlDataset(location, **kwargs)


def plan_build_diffs(
    *,
    git_tag: str | None,
    build_id: str | None,
    published_output_root: str | None = None,
    left_root: str | None = None,
) -> list[DiffPlan]:
    """Decide which reports the ETL should produce for a build.

    Args:
        git_tag: The build's tag, e.g. ``nightly-2026-09-16`` or ``v2026.10.0``, or
            ``None`` if this isn't a tagged build (e.g. a local run).
        build_id: The unique ID of the build.
        published_output_root: Where the build's outputs will be saved, if anywhere,
            e.g. ``gs://builds.catalyst.coop/<build-id>``. The comparison doesn't read
            from it; the report records it as the location of the right dataset.
        left_root: A baseline to compare against instead of the defaults.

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
    right_display_root = (
        f"{published_output_root.rstrip('/')}/parquet"
        if published_output_root
        else None
    )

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


def dataset_label(dataset: PudlDiffDataset) -> str:
    """Name a dataset by the most legible of its git tags.

    A dataset can have several tags on its git commit. Prefer versioned release tags,
    then nightly build tags, then branch build tags, then any other tag, and otherwise
    take the first of those in the order the dataset lists them. A dataset with no
    tags is named by a short form of its datapackage ID.
    """
    tags = dataset.provenance().git_tags or []
    # Every tag starts with the empty string, which catches any other kind of tag.
    for prefix in (*_PREFERRED_TAG_PREFIXES, ""):
        for tag in tags:
            if tag.startswith(prefix):
                return _sanitize(tag)
    if dataset_id := dataset.provenance().id:
        return f"datapackage-id-{_sanitize(dataset_id[:8])}"
    return "baseline"


def report_dir_name(left_label: str, right_label: str) -> str:
    """Name the directory holding the report on ``left_label`` vs ``right_label``."""
    return f"{_sanitize(left_label)}-vs-{_sanitize(right_label)}"
