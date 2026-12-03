"""Prepare PUDL Diff reports for distribution when a build is deployed.

Branch and nightly builds make their reports inside the ETL (see
``pudl.dagster.assets.output.pudl_diff``), and deployments archive them as they are.
A stable release instead makes its report at deploy time, against the previous stable
release, so that the roots recorded in the report are the permanent versioned paths
rather than the ephemeral build outputs. That report is the durable record of how the
data changed from one release to the next.

The comparisons themselves are run by :mod:`pudl.diff`.
"""

import shutil
import zipfile
from pathlib import Path

from pudl import PUDL_PUBLIC_BUCKET
from pudl.deploy.pudl import PARQUET_DATAPACKAGE_NAME, DeploymentPlan
from pudl.diff import (
    PUDL_DIFF_DIRNAME,
    PUDL_DIFF_ZIP_NAME,
    DiffPlan,
    PudlDataset,
)
from pudl.logging_helpers import get_logger
from pudl.releases import (
    DeploymentType,
    latest_stable_tag,
    list_stable_release_tags,
    stable_version,
)

logger = get_logger(__name__)


def previous_stable_tag(git_tag: str, released_tags: list[str]) -> str | None:
    """The latest release before ``git_tag``, if any, from among ``released_tags``."""
    current = stable_version(git_tag)
    return latest_stable_tag(
        [tag for tag in released_tags if stable_version(tag) < current]
    )


def zip_diff_reports(local_path: Path) -> Path | None:
    """Archive the ``pudl_diff`` directory in ``local_path``, if there is one.

    The archive is small, and it gets uploaded with the release to Zenodo.
    """
    reports_dir = local_path / PUDL_DIFF_DIRNAME
    if not reports_dir.is_dir():
        return None
    zip_path = local_path / PUDL_DIFF_ZIP_NAME
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for path in sorted(reports_dir.rglob("*")):
            if path.is_file():
                zf.write(path, arcname=path.relative_to(local_path))
    logger.info(f"Created PUDL Diff report archive: {zip_path}")
    return zip_path


def prepare_diff_reports(local_path: Path, plan: DeploymentPlan) -> None:
    """Get the PUDL Diff reports in prepared outputs ready to be distributed.

    A stable release replaces whatever reports its build carried with a comparison
    against the previous stable release. The deployment fails if that report can't be
    made, or any table can't be compared, since a release's permanent record can't be
    added to later. Differences between the releases don't fail it. Reports from a
    branch or nightly build are kept as they are. Either way they are archived.

    Args:
        local_path: The prepared outputs, as left by
            :func:`~pudl.deploy.pudl.prepare_outputs_for_distribution`.
        plan: What's being deployed.

    Raises:
        RuntimeError: If a stable release's report can't be made, or any table in it
            can't be compared.
    """
    if plan.deploy_type == DeploymentType.STABLE:
        _replace_with_stable_report(local_path, plan)
    zip_diff_reports(local_path)


def _replace_with_stable_report(local_path: Path, plan: DeploymentPlan) -> None:
    shutil.rmtree(local_path / PUDL_DIFF_DIRNAME, ignore_errors=True)
    (local_path / PUDL_DIFF_ZIP_NAME).unlink(missing_ok=True)

    previous = previous_stable_tag(plan.git_tag, list_stable_release_tags())
    if previous is None:
        logger.warning(f"No stable release precedes {plan.git_tag}; no PUDL Diff.")
        return

    right = PudlDataset(
        local_path,
        descriptor_name=PARQUET_DATAPACKAGE_NAME,
        display_root=f"s3://{PUDL_PUBLIC_BUCKET}/{plan.versioned_path_suffix}/",
    )
    diff_plan = DiffPlan(
        left_root=f"s3://{PUDL_PUBLIC_BUCKET}/{previous}/",
        left_label=previous,
        right_label=plan.git_tag,
    )
    report = diff_plan.run(right, local_path / PUDL_DIFF_DIRNAME)
    # Only a baseline that has to be looked up or named can be skipped, and here
    # both the previous release's versioned path and its name are given.
    assert report is not None  # noqa: S101
    if report.error is not None:
        raise RuntimeError(f"The PUDL Diff against {previous} failed: {report.error}")
    if report.summary.failed_table_count:
        raise RuntimeError(
            f"The PUDL Diff against {previous} failed to compare these tables: "
            f"{', '.join(report.summary.failed_tables)}"
        )
    logger.info(
        f"PUDL Diff against {previous}: {report.summary.changed_table_count} tables "
        f"changed."
    )
