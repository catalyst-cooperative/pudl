"""Dagster asset that compares this build's Parquet outputs against baselines.

The asset has two modes, chosen by its run config:

* With ``compare_to_self``, the outputs are compared against themselves. This is a
  smoke test of PUDL Diff on the data that was just built, which downloads nothing.
  The only correct answer is that every table is identical, so anything else fails
  the asset. This is the default, and ``dg_fast.yml``, ``dg_full.yml``, and
  ``dg_pytest.yml`` use it.
* Otherwise, they are compared against earlier builds, as decided by
  :func:`pudl.diff.plan_build_diffs`. Differences are expected, so this never fails.
  ``dg_nightly.yml`` uses this for builds on Google Batch.

The reports are written to ``$PUDL_OUTPUT/pudl_diff``, so they are saved with the rest
of the build's outputs and distributed along with them when it's deployed. A stable
release's report is made when it's deployed rather than here (see
:func:`pudl.deploy.pudl_diff.prepare_diff_reports`). FERC EQR tables aren't compared.
"""

import os
from pathlib import Path

import dagster as dg
import pydantic
from pudl_diff.dataset_report import PudlDiffReport

from pudl.diff import (
    PUDL_DIFF_DIRNAME,
    DiffPlan,
    PudlDataset,
    plan_build_diffs,
)
from pudl.logging_helpers import get_logger

logger = get_logger(__name__)


class PudlDiffConfig(dg.Config):
    """Whether to run PUDL Diff, and what to compare against."""

    run: bool = True
    """Run PUDL Diff."""
    compare_to_self: bool = True
    """Compare the outputs against themselves, and fail unless they're identical."""
    left_root: str | None = None
    """Compare only against the dataset at this root. Requires setting
    ``compare_to_self`` to false."""

    @pydantic.model_validator(mode="after")
    def _only_one_baseline(self) -> PudlDiffConfig:
        if self.compare_to_self and self.left_root is not None:
            raise ValueError("Set only one of compare_to_self and left_root.")
        return self


def _report_metadata(report: PudlDiffReport) -> dg.MetadataValue:
    summary = report.summary
    return dg.MetadataValue.json(
        {
            "success": report.success,
            "is_identical": report.is_identical,
            "tables_compared": summary.table_count,
            "tables_changed": summary.changed_table_count,
            "tables_failed": summary.failed_table_count,
            "peak_rss": summary.peak_rss,
            "elapsed_seconds": report.elapsed_seconds,
        }
    )


def _compare_to_self(parquet_path: Path, reports_dir: Path) -> dg.MaterializeResult:
    """Compare the outputs against themselves, raising unless they're identical."""
    plan = DiffPlan(
        left_root=str(parquet_path),
        left_label="local",
        right_label="local",
    )
    report = plan.run(PudlDataset(parquet_path), reports_dir)
    if report is None:
        raise RuntimeError(f"PUDL Diff couldn't read the outputs in {parquet_path}.")
    if report.error is not None:
        raise RuntimeError(f"PUDL Diff self-comparison failed: {report.error}")
    if not report.tables:
        raise RuntimeError(f"PUDL Diff found no tables to compare in {parquet_path}.")
    if bad := sorted(
        name
        for name, table in report.tables.items()
        if not (table.success and table.is_identical)
    ):
        raise RuntimeError(
            "PUDL Diff self-comparison found tables that failed or weren't identical "
            f"to themselves: {', '.join(bad)}. See the report in {reports_dir}."
        )
    return dg.MaterializeResult(metadata={"self": _report_metadata(report)})


@dg.asset(
    name="pudl_diff",
    group_name="out_pudl",
    deps=["pudl_datapackage"],
    required_resource_keys={"pudl_paths"},
    description=(
        "Reports on how this build's Parquet outputs differ from earlier builds, or "
        "checks that PUDL Diff finds them identical to themselves. Written to "
        "$PUDL_OUTPUT/pudl_diff."
    ),
)
def pudl_diff(
    context: dg.AssetExecutionContext, config: PudlDiffConfig
) -> dg.MaterializeResult:
    """Compare this build against its baselines, and save a report on each."""
    if not config.run:
        logger.info("Skipping PUDL Diff: its run config doesn't turn it on.")
        return dg.MaterializeResult(metadata={"skipped": True})

    pudl_paths = context.resources.pudl_paths
    reports_dir = pudl_paths.output_file(PUDL_DIFF_DIRNAME)
    if config.compare_to_self:
        return _compare_to_self(pudl_paths.parquet_path(), reports_dir)

    plans = plan_build_diffs(
        git_tag=os.environ.get("GIT_TAG"),
        build_id=os.environ.get("BUILD_ID"),
        published_output_root=os.environ.get("PUDL_GCS_OUTPUT"),
        left_root=config.left_root,
    )
    if not plans:
        logger.info("No PUDL Diff reports are made in the ETL for this build.")
        return dg.MaterializeResult(metadata={"skipped": True})

    metadata: dict[str, dg.MetadataValue] = {}
    for plan in plans:
        # A dataset's display root is fixed when it's created, and comes from the
        # plan. It records the durable location of the build's outputs, if known.
        right = PudlDataset(
            pudl_paths.parquet_path(), display_root=plan.right_display_root
        )
        # A failed comparison must never fail the build: differences are expected,
        # and this report is informational.
        try:
            report = plan.run(right, reports_dir)
        except Exception:
            logger.exception(f"PUDL Diff against {plan.left_root} failed.")
            metadata[f"{plan.left_root} error"] = dg.MetadataValue.bool(True)
            continue
        if report is None:
            metadata[f"{plan.left_root} skipped"] = dg.MetadataValue.bool(True)
            continue
        # The report's own record of the baseline: a versioned path for stable.
        metadata[report.left_dataset.root] = _report_metadata(report)
    return dg.MaterializeResult(metadata=metadata)


__all__ = ["PudlDiffConfig", "pudl_diff"]
