"""Unit tests for pudl.diff."""

import json
from pathlib import Path

import polars as pl
import pytest
from pudl_diff.dataset import PudlDiffDataset

from pudl import diff
from pudl.diff import (
    NIGHTLY_ROOT,
    STABLE_ROOT,
    DiffPlan,
    PudlDataset,
    dataset_label,
    plan_build_diffs,
    report_dir_name,
    run_diff_plan,
)

BRANCH_TAG = "branch-2026-10-31-1939-3e5887d46-my-branch"


@pytest.mark.parametrize(
    ("git_tag", "expected_lefts", "expected_right"),
    [
        ("nightly-2026-09-16", [NIGHTLY_ROOT, STABLE_ROOT], "nightly-2026-09-16"),
        (BRANCH_TAG, [NIGHTLY_ROOT, STABLE_ROOT], "the-build-id"),
        ("v2026.10.0", [], "v2026.10.0"),
        (None, [NIGHTLY_ROOT], "local"),
    ],
)
def test_plan_build_diffs_by_build_type(git_tag, expected_lefts, expected_right):
    plans = plan_build_diffs(
        git_tag=git_tag,
        build_id="the-build-id",
        gcs_output="gs://builds.catalyst.coop/the-build-id",
    )

    assert [p.left_root for p in plans] == expected_lefts
    assert {p.right_label for p in plans} <= {expected_right}
    assert {p.right_display_root for p in plans} <= {
        "gs://builds.catalyst.coop/the-build-id/parquet"
    }


@pytest.mark.parametrize("git_tag", ["nightly-2026-09-16", "v2026.10.0", None])
def test_plan_build_diffs_left_root_override_is_the_only_comparison(git_tag):
    plans = plan_build_diffs(git_tag=git_tag, build_id=None, left_root="/my/baseline")

    assert [p.left_root for p in plans] == ["/my/baseline"]
    assert plans[0].right_display_root is None


@pytest.mark.parametrize(
    ("tags", "expected"),
    [
        (["v2026.9.0"], "v2026.9.0"),
        (["something", "nightly-2026-09-15"], "nightly-2026-09-15"),
        (["odd tag/1"], "odd-tag-1"),
        (["nightly-2026-09-15", "v2026.9.0", "branch-2026-09-15-1-abc-x"], "v2026.9.0"),
        (["branch-2026-09-15-1-abc-x", "nightly-2026-09-15"], "nightly-2026-09-15"),
        (["something", "branch-2026-09-15-1-abc-x"], "branch-2026-09-15-1-abc-x"),
        (["nightly-2026-09-14", "nightly-2026-09-15"], "nightly-2026-09-14"),
        (None, "datapackage-id-abcdef12"),
    ],
)
def test_dataset_label(tmp_path: Path, tags, expected):
    descriptor = {"id": "abcdef12-3456", "resources": []}
    if tags:
        descriptor["git_tags"] = tags
    (tmp_path / "datapackage.json").write_text(json.dumps(descriptor))

    assert dataset_label(PudlDiffDataset(tmp_path)) == expected


def test_report_dir_name():
    assert report_dir_name("v2026.9.0", "v2026.10.0") == "v2026.9.0-vs-v2026.10.0"
    assert report_dir_name("a b", "c/d") == "a-b-vs-c-d"


def _patch_public_dataset(mocker, baseline: PudlDiffDataset):
    return mocker.patch.object(diff, "public_dataset", return_value=baseline)


def test_run_diff_plan_writes_a_report_named_for_both_datasets(
    tmp_path: Path, mocker, write_diff_dataset
):
    baseline = write_diff_dataset(tmp_path / "left", ["a", "b"], ["nightly-2026-09-15"])
    right = write_diff_dataset(tmp_path / "right", ["a", "c"])
    _patch_public_dataset(mocker, baseline)
    plan = DiffPlan(left_root="s3://pudl.catalyst.coop/nightly/", right_label="mine")

    report = run_diff_plan(plan, right, tmp_path / "reports")

    assert report is not None
    assert report.summary.changed_table_count == 1
    report_dir = tmp_path / "reports" / "nightly-2026-09-15-vs-mine"
    assert (report_dir / "pudl_diff_report.json").exists()


def test_run_diff_plan_names_unlabeled_datasets_by_their_preferred_tags(
    tmp_path: Path, mocker, write_diff_dataset
):
    baseline = write_diff_dataset(
        tmp_path / "left", ["a"], ["nightly-2026-09-15", "v2026.9.0"]
    )
    right = write_diff_dataset(
        tmp_path / "right", ["a"], [BRANCH_TAG, "nightly-2026-09-16"]
    )
    _patch_public_dataset(mocker, baseline)
    plan = DiffPlan(left_root="s3://pudl.catalyst.coop/nightly/")

    run_diff_plan(plan, right, tmp_path / "reports")

    assert (
        tmp_path
        / "reports"
        / "v2026.9.0-vs-nightly-2026-09-16"
        / "pudl_diff_report.json"
    ).exists()


def test_run_diff_plan_compares_the_rows_of_tables_of_any_size(
    tmp_path: Path, mocker, write_diff_dataset
):
    baseline = write_diff_dataset(tmp_path / "left", ["a"], ["nightly-2026-09-15"])
    right = write_diff_dataset(tmp_path / "right", ["a"])
    _patch_public_dataset(mocker, baseline)
    plan = DiffPlan(left_root="s3://pudl.catalyst.coop/nightly/", right_label="mine")

    report = run_diff_plan(plan, right, tmp_path / "reports")

    assert report is not None
    assert report.options is not None
    max_rows = report.options.max_compare_rows
    assert max_rows is not None
    assert max_rows > 10**12


def test_run_diff_plan_skips_an_unreadable_baseline(
    tmp_path: Path, mocker, write_diff_dataset
):
    right = write_diff_dataset(tmp_path / "right", ["a"])
    _patch_public_dataset(mocker, PudlDiffDataset(tmp_path / "nowhere"))
    plan = DiffPlan(left_root="s3://pudl.catalyst.coop/nightly/", right_label="mine")

    assert run_diff_plan(plan, right, tmp_path / "reports") is None
    assert not (tmp_path / "reports").exists()


def test_primary_keys_fall_back_to_pudls_own_metadata(tmp_path: Path):
    """A dataset with no datapackage of its own gets its primary keys from PUDL."""
    dataset = PudlDiffDataset(tmp_path)

    assert dataset.primary_key("core_eia__codes_wet_dry_bottom") == ["code"]


def test_pudl_dataset_never_offers_ferc_eqr_tables(tmp_path: Path):
    for name in ["core_ferceqr__transactions", "core_pudl__entity_plants_pudl"]:
        pl.DataFrame({"x": [1]}).write_parquet(tmp_path / f"{name}.parquet")

    assert PudlDataset(tmp_path).parquet_table_names() == [
        "core_pudl__entity_plants_pudl"
    ]


def test_list_stable_release_tags(mocker):
    fs = mocker.MagicMock()
    fs.ls.return_value = [
        "pudl.catalyst.coop/nightly",
        "pudl.catalyst.coop/v2026.9.0",
        "pudl.catalyst.coop/v2025.12.0/",
        "pudl.catalyst.coop/stable",
    ]

    assert diff.list_stable_release_tags(fs) == ["v2026.9.0", "v2025.12.0"]


@pytest.mark.parametrize("root", [STABLE_ROOT, STABLE_ROOT.rstrip("/")])
def test_run_diff_plan_reads_stable_from_the_latest_versioned_path(
    tmp_path: Path, mocker, write_diff_dataset, root
):
    baseline = write_diff_dataset(tmp_path / "left", ["a"])
    right = write_diff_dataset(tmp_path / "right", ["a"])
    public = _patch_public_dataset(mocker, baseline)
    mocker.patch.object(
        diff, "list_stable_release_tags", return_value=["v2026.10.0", "v2026.9.1"]
    )
    plan = DiffPlan(left_root=root, right_label="mine")

    assert run_diff_plan(plan, right, tmp_path / "reports") is not None

    public.assert_called_once_with("s3://pudl.catalyst.coop/v2026.10.0/")
    assert [p.name for p in (tmp_path / "reports").iterdir()] == ["v2026.10.0-vs-mine"]


@pytest.mark.parametrize("listing", [{"return_value": []}, {"side_effect": OSError}])
def test_run_diff_plan_skips_stable_if_no_release_can_be_found(
    tmp_path: Path, mocker, write_diff_dataset, listing
):
    right = write_diff_dataset(tmp_path / "right", ["a"])
    public = _patch_public_dataset(mocker, right)
    mocker.patch.object(diff, "list_stable_release_tags", **listing)
    plan = DiffPlan(left_root=STABLE_ROOT, right_label="mine")

    assert run_diff_plan(plan, right, tmp_path / "reports") is None
    public.assert_not_called()


def test_run_diff_plan_replaces_an_earlier_report_of_the_same_name(
    tmp_path: Path, mocker, write_diff_dataset
):
    baseline = write_diff_dataset(tmp_path / "left", ["a"])
    right = write_diff_dataset(tmp_path / "right", ["a"])
    _patch_public_dataset(mocker, baseline)
    plan = DiffPlan(left_root="/baseline", left_label="old", right_label="new")
    stale = tmp_path / "reports" / "old-vs-new" / "stale.parquet"
    other = tmp_path / "reports" / "other-vs-new" / "kept.parquet"
    for path in [stale, other]:
        path.parent.mkdir(parents=True)
        path.touch()

    assert run_diff_plan(plan, right, tmp_path / "reports") is not None

    assert not stale.exists()
    assert other.exists()


@pytest.mark.parametrize(
    ("root", "expected_root"),
    [
        ("s3://pudl.catalyst.coop/v2026.9.0", "s3://pudl.catalyst.coop/v2026.9.0/"),
        ("gs://pudl.catalyst.coop/v2026.9.0/", "gs://pudl.catalyst.coop/v2026.9.0/"),
        ("gs://pudl.catalyst.coop/stable/", "gs://pudl.catalyst.coop/v2026.10.0/"),
    ],
)
def test_run_diff_plan_names_a_release_by_its_version_not_its_tags(
    tmp_path: Path, mocker, write_diff_dataset, root, expected_root
):
    baseline = write_diff_dataset(tmp_path / "left", ["a"], [BRANCH_TAG])
    right = write_diff_dataset(tmp_path / "right", ["a"])
    public = _patch_public_dataset(mocker, baseline)
    mocker.patch.object(
        diff, "list_stable_release_tags", return_value=["v2026.9.0", "v2026.10.0"]
    )
    plan = DiffPlan(left_root=root, right_label="mine")

    assert run_diff_plan(plan, right, tmp_path / "reports") is not None

    public.assert_called_once_with(expected_root)
    version = expected_root.rstrip("/").rsplit("/", 1)[-1]
    assert [p.name for p in (tmp_path / "reports").iterdir()] == [f"{version}-vs-mine"]
