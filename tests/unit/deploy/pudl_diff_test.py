"""Unit tests for pudl.deploy.pudl_diff."""

import json
import zipfile
from pathlib import Path

import pytest
from pudl_diff.dataset import PudlDiffDataset

from pudl import diff
from pudl.deploy import pudl_diff
from pudl.deploy.pudl import DeploymentPlan
from pudl.deploy.pudl_diff import (
    prepare_diff_reports,
    previous_stable_tag,
    zip_diff_reports,
)


def _patch_public_dataset(mocker, baseline: PudlDiffDataset):
    # DiffPlan.run looks the baseline up in pudl.diff, not in the deploy module.
    return mocker.patch.object(diff, "public_dataset", return_value=baseline)


@pytest.mark.parametrize(
    ("current", "expected"),
    [
        ("v2026.10.0", "v2026.9.1"),
        ("v2026.9.1", "v2026.9.0"),
        ("v2026.9.0", "v2025.12.0"),
        ("v2025.12.0", None),
    ],
)
def test_previous_stable_tag(current, expected):
    released = ["v2026.9.0", "v2025.12.0", "v2026.9.1", "v2026.10.0"]
    assert previous_stable_tag(current, released) == expected


def test_zip_diff_reports(tmp_path: Path):
    report_dir = tmp_path / "pudl_diff" / "a-vs-b"
    report_dir.mkdir(parents=True)
    (report_dir / "pudl_diff_report.json").write_text("{}")

    zip_path = zip_diff_reports(tmp_path)

    assert zip_path == tmp_path / "pudl_diff.zip"
    assert zip_path is not None
    with zipfile.ZipFile(zip_path) as zf:
        assert zf.namelist() == ["pudl_diff/a-vs-b/pudl_diff_report.json"]


def test_zip_diff_reports_without_reports(tmp_path: Path):
    assert zip_diff_reports(tmp_path) is None
    assert not (tmp_path / "pudl_diff.zip").exists()


def test_prepare_diff_reports_keeps_a_nightly_builds_reports(tmp_path: Path):
    (tmp_path / "pudl_diff" / "x-vs-y").mkdir(parents=True)
    (tmp_path / "pudl_diff" / "x-vs-y" / "pudl_diff_report.json").write_text("{}")
    plan = DeploymentPlan(git_tag="nightly-2026-09-16", environment="production")

    prepare_diff_reports(tmp_path, plan)

    assert (tmp_path / "pudl_diff" / "x-vs-y" / "pudl_diff_report.json").exists()
    assert (tmp_path / "pudl_diff.zip").exists()


@pytest.fixture
def stable_plan() -> DeploymentPlan:
    return DeploymentPlan(git_tag="v2026.10.0", environment="production")


def test_prepare_diff_reports_replaces_a_stable_releases_reports(
    tmp_path: Path, mocker, stable_plan: DeploymentPlan, write_diff_dataset
):
    # The build being deployed was a nightly, so it carries reports against it.
    stale = tmp_path / "outputs" / "pudl_diff" / "nightly-x-vs-nightly-y"
    stale.mkdir(parents=True)
    (stale / "pudl_diff_report.json").write_text("{}")
    (stale.parents[1] / "pudl_diff.zip").write_text("stale")
    write_diff_dataset(tmp_path / "outputs", ["a", "c"])
    baseline = write_diff_dataset(tmp_path / "previous", ["a", "b"])
    mocker.patch.object(
        pudl_diff, "list_stable_release_tags", return_value=["v2026.9.0", "v2026.10.0"]
    )
    public = _patch_public_dataset(mocker, baseline)

    prepare_diff_reports(tmp_path / "outputs", stable_plan)

    public.assert_called_once_with("s3://pudl.catalyst.coop/v2026.9.0/")
    reports = tmp_path / "outputs" / "pudl_diff"
    assert [p.name for p in reports.iterdir()] == ["v2026.9.0-vs-v2026.10.0"]
    report = json.loads(
        (reports / "v2026.9.0-vs-v2026.10.0" / "pudl_diff_report.json").read_text()
    )
    assert report["right_dataset"]["root"] == "s3://pudl.catalyst.coop/v2026.10.0/"
    with zipfile.ZipFile(tmp_path / "outputs" / "pudl_diff.zip") as zf:
        assert (
            "pudl_diff/v2026.9.0-vs-v2026.10.0/pudl_diff_report.json" in zf.namelist()
        )
        assert not any("nightly" in name for name in zf.namelist())


def test_prepare_diff_reports_stable_without_a_previous_release(
    tmp_path: Path, mocker, stable_plan: DeploymentPlan
):
    mocker.patch.object(pudl_diff, "list_stable_release_tags", return_value=[])

    prepare_diff_reports(tmp_path, stable_plan)

    assert not (tmp_path / "pudl_diff").exists()


def test_prepare_diff_reports_fails_a_stable_release_if_the_baseline_is_unreadable(
    tmp_path: Path, mocker, stable_plan: DeploymentPlan, write_diff_dataset
):
    write_diff_dataset(tmp_path / "outputs", ["a"])
    mocker.patch.object(
        pudl_diff, "list_stable_release_tags", return_value=["v2026.9.0"]
    )
    _patch_public_dataset(mocker, PudlDiffDataset(tmp_path / "nowhere"))

    with pytest.raises(RuntimeError, match=r"v2026\.9\.0"):
        prepare_diff_reports(tmp_path / "outputs", stable_plan)


def test_prepare_diff_reports_fails_a_stable_release_if_the_diff_fails(
    tmp_path: Path, mocker, stable_plan: DeploymentPlan, write_diff_dataset
):
    # No tables in common, so the run as a whole fails.
    write_diff_dataset(tmp_path / "outputs", ["a"])
    baseline = write_diff_dataset(tmp_path / "previous", ["a"])
    (tmp_path / "previous" / "t.parquet").rename(tmp_path / "previous" / "u.parquet")
    mocker.patch.object(
        pudl_diff, "list_stable_release_tags", return_value=["v2026.9.0"]
    )
    _patch_public_dataset(mocker, baseline)

    with pytest.raises(RuntimeError, match="failed"):
        prepare_diff_reports(tmp_path / "outputs", stable_plan)


def test_prepare_diff_reports_fails_a_stable_release_if_a_table_fails(
    tmp_path: Path, mocker, stable_plan: DeploymentPlan, write_diff_dataset
):
    write_diff_dataset(tmp_path / "outputs", ["a"])
    baseline = write_diff_dataset(tmp_path / "previous", ["a"])
    (tmp_path / "previous" / "t.parquet").write_text("not a Parquet file")
    mocker.patch.object(
        pudl_diff, "list_stable_release_tags", return_value=["v2026.9.0"]
    )
    _patch_public_dataset(mocker, baseline)

    with pytest.raises(RuntimeError, match=r"failed to compare these tables: t$"):
        prepare_diff_reports(tmp_path / "outputs", stable_plan)
