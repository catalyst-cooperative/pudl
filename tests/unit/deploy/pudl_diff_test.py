"""Unit tests for pudl.deploy.pudl_diff."""

import json
import shutil
import zipfile
from pathlib import Path

import pytest

from pudl.deploy import pudl_diff
from pudl.deploy.pudl import DeploymentPlan
from pudl.deploy.pudl_diff import (
    prepare_diff_reports,
    previous_stable_tag,
)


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


def test_prepare_diff_reports_keeps_and_archives_a_nightly_builds_reports(
    tmp_path: Path,
):
    report_path = tmp_path / "pudl_diff" / "x-vs-y" / "pudl_diff_report.json"
    report_path.parent.mkdir(parents=True)
    report_path.write_text("{}")
    plan = DeploymentPlan(git_tag="nightly-2026-09-16", environment="production")

    prepare_diff_reports(tmp_path, plan)

    assert report_path.exists()
    with zipfile.ZipFile(tmp_path / "pudl_diff.zip") as zf:
        assert zf.namelist() == ["pudl_diff/x-vs-y/pudl_diff_report.json"]


@pytest.fixture
def stable_plan() -> DeploymentPlan:
    return DeploymentPlan(git_tag="v2026.10.0", environment="production")


def test_prepare_diff_reports_replaces_a_stable_releases_reports(
    tmp_path: Path,
    mocker,
    stable_plan: DeploymentPlan,
    write_diff_dataset,
    publish_baseline,
):
    # The build being deployed was a nightly, so it carries reports against it.
    stale = tmp_path / "outputs" / "pudl_diff" / "nightly-x-vs-nightly-y"
    stale.mkdir(parents=True)
    (stale / "pudl_diff_report.json").write_text("{}")
    (stale.parents[1] / "pudl_diff.zip").write_text("stale")
    write_diff_dataset(tmp_path / "outputs", ["a", "c"])
    publish_baseline(write_diff_dataset(tmp_path / "previous", ["a", "b"]))
    mocker.patch.object(
        pudl_diff, "list_stable_release_tags", return_value=["v2026.9.0", "v2026.10.0"]
    )

    prepare_diff_reports(tmp_path / "outputs", stable_plan)

    reports = tmp_path / "outputs" / "pudl_diff"
    assert [p.name for p in reports.iterdir()] == ["v2026.9.0-vs-v2026.10.0"]
    report = json.loads(
        (reports / "v2026.9.0-vs-v2026.10.0" / "pudl_diff_report.json").read_text()
    )
    assert report["left_dataset"]["root"] == "s3://pudl.catalyst.coop/v2026.9.0/"
    assert report["right_dataset"]["root"] == "s3://pudl.catalyst.coop/v2026.10.0/"
    with zipfile.ZipFile(tmp_path / "outputs" / "pudl_diff.zip") as zf:
        names = zf.namelist()
    assert "pudl_diff/v2026.9.0-vs-v2026.10.0/pudl_diff_report.json" in names
    assert all(n.startswith("pudl_diff/v2026.9.0-vs-v2026.10.0/") for n in names)


def test_prepare_diff_reports_stable_without_a_previous_release(
    tmp_path: Path, mocker, stable_plan: DeploymentPlan
):
    mocker.patch.object(pudl_diff, "list_stable_release_tags", return_value=[])

    prepare_diff_reports(tmp_path, stable_plan)

    assert not (tmp_path / "pudl_diff").exists()
    assert not (tmp_path / "pudl_diff.zip").exists()


def _remove_the_baseline(baseline: Path) -> None:
    shutil.rmtree(baseline)


def _remove_shared_tables(baseline: Path) -> None:
    (baseline / "t.parquet").rename(baseline / "u.parquet")


def _corrupt_table(baseline: Path) -> None:
    (baseline / "t.parquet").write_text("not a Parquet file")


@pytest.mark.parametrize(
    "break_baseline", [_remove_the_baseline, _remove_shared_tables, _corrupt_table]
)
def test_prepare_diff_reports_fails_a_stable_release_if_the_diff_is_incomplete(
    tmp_path: Path,
    mocker,
    stable_plan: DeploymentPlan,
    write_diff_dataset,
    publish_baseline,
    break_baseline,
):
    write_diff_dataset(tmp_path / "outputs", ["a"])
    previous = write_diff_dataset(tmp_path / "previous", ["a"])
    break_baseline(tmp_path / "previous")
    publish_baseline(previous)
    mocker.patch.object(
        pudl_diff, "list_stable_release_tags", return_value=["v2026.9.0"]
    )

    with pytest.raises(RuntimeError):
        prepare_diff_reports(tmp_path / "outputs", stable_plan)
