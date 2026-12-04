"""Unit tests for pudl.diff."""

import json
from pathlib import Path

import polars as pl
import pytest
from pudl_diff.dataset import PudlDiffDataset
from upath import UPath

from pudl import diff
from pudl.diff import (
    NIGHTLY_ROOT,
    STABLE_ROOT,
    DiffPlan,
    PudlDataset,
    dataset_label,
    plan_build_diffs,
)

BRANCH_TAG = "branch-2026-10-31-1939-3e5887d46-my-branch"
OUTPUT_ROOT = "gs://builds.catalyst.coop/the-build-id"


@pytest.mark.parametrize(
    ("git_tag", "left_root", "expected_lefts", "expected_right"),
    [
        ("nightly-2026-09-16", None, [NIGHTLY_ROOT, STABLE_ROOT], "nightly-2026-09-16"),
        (BRANCH_TAG, None, [NIGHTLY_ROOT, STABLE_ROOT], "the-build-id"),
        ("v2026.10.0", None, [], None),
        (None, None, [NIGHTLY_ROOT], "local"),
        ("nightly-2026-09-16", "/mine", ["/mine"], "nightly-2026-09-16"),
        ("v2026.10.0", "/mine", ["/mine"], "v2026.10.0"),
        (None, "/mine", ["/mine"], "local"),
    ],
)
def test_plan_build_diffs(git_tag, left_root, expected_lefts, expected_right):
    plans = plan_build_diffs(
        git_tag=git_tag,
        build_id="the-build-id",
        published_output_root=OUTPUT_ROOT,
        left_root=left_root,
    )

    assert plans == [
        DiffPlan(
            left_root=left,
            right_label=expected_right,
            right_display_root=f"{OUTPUT_ROOT}/parquet",
        )
        for left in expected_lefts
    ]


def test_plan_build_diffs_without_a_published_output_root():
    plans = plan_build_diffs(git_tag=None, build_id=None)

    assert [p.right_display_root for p in plans] == [None]


@pytest.mark.parametrize(
    ("tags", "expected"),
    [
        (["nightly-2026-09-15", "v2026.9.0", "branch-2026-09-15-1-abc-x"], "v2026.9.0"),
        (["branch-2026-09-15-1-abc-x", "nightly-2026-09-15"], "nightly-2026-09-15"),
        (["something", "branch-2026-09-15-1-abc-x"], "branch-2026-09-15-1-abc-x"),
        (["odd tag/1"], "odd-tag-1"),
        (None, "datapackage-id-abcdef12"),
    ],
)
def test_dataset_label(tmp_path: Path, tags, expected):
    descriptor = {"id": "abcdef12-3456", "resources": []}
    if tags:
        descriptor["git_tags"] = tags
    (tmp_path / "datapackage.json").write_text(json.dumps(descriptor))

    assert dataset_label(PudlDiffDataset(tmp_path)) == expected


def test_diff_plan_run_names_unlabeled_datasets_by_their_preferred_tags(
    tmp_path: Path, write_diff_dataset, publish_baseline
):
    publish_baseline(
        write_diff_dataset(
            tmp_path / "left", ["a", "b"], ["nightly-2026-09-15", "v2026.9.0"]
        )
    )
    right = write_diff_dataset(
        tmp_path / "right", ["a", "c"], [BRANCH_TAG, "nightly-2026-09-16"]
    )

    report = DiffPlan(left_root=NIGHTLY_ROOT).run(right, tmp_path / "reports")

    assert report is not None
    assert report.summary.changed_table_count == 1
    report_dir = tmp_path / "reports" / "v2026.9.0-vs-nightly-2026-09-16"
    assert (report_dir / "pudl_diff_report.json").exists()


@pytest.mark.parametrize(
    ("left_root", "listing"),
    [
        (NIGHTLY_ROOT, {}),  # Its datapackage can't be read.
        (STABLE_ROOT, {"return_value": []}),
        (STABLE_ROOT, {"side_effect": OSError}),
    ],
)
def test_diff_plan_run_skips_a_baseline_it_cannot_find_or_read(
    tmp_path: Path, mocker, write_diff_dataset, publish_baseline, left_root, listing
):
    right = write_diff_dataset(tmp_path / "right", ["a"])
    publish_baseline(PudlDiffDataset(tmp_path / "nowhere"))
    mocker.patch.object(diff, "list_stable_release_tags", **listing)
    plan = DiffPlan(left_root=left_root, right_label="mine")

    assert plan.run(right, tmp_path / "reports") is None
    assert not (tmp_path / "reports").exists()


def test_pudl_dataset_never_offers_ferc_eqr_tables(tmp_path: Path):
    for name in ["core_ferceqr__transactions", "core_pudl__entity_plants_pudl"]:
        pl.DataFrame({"x": [1]}).write_parquet(tmp_path / f"{name}.parquet")

    assert PudlDataset(tmp_path).parquet_table_names() == [
        "core_pudl__entity_plants_pudl"
    ]


def test_diff_plan_run_replaces_an_earlier_report_of_the_same_name(
    tmp_path: Path, write_diff_dataset, publish_baseline
):
    publish_baseline(write_diff_dataset(tmp_path / "left", ["a"]))
    right = write_diff_dataset(tmp_path / "right", ["a"])
    plan = DiffPlan(left_root="/baseline", left_label="old", right_label="new")
    stale = tmp_path / "reports" / "old-vs-new" / "stale.parquet"
    other = tmp_path / "reports" / "other-vs-new" / "kept.parquet"
    for path in [stale, other]:
        path.parent.mkdir(parents=True)
        path.touch()

    assert plan.run(right, tmp_path / "reports") is not None

    assert not stale.exists()
    assert other.exists()


@pytest.mark.parametrize(
    ("root", "expected_root"),
    [
        ("s3://pudl.catalyst.coop/v2026.9.0", "s3://pudl.catalyst.coop/v2026.9.0/"),
        ("s3://pudl.catalyst.coop/stable", "s3://pudl.catalyst.coop/v2026.10.0/"),
        ("gs://pudl.catalyst.coop/stable/", "gs://pudl.catalyst.coop/v2026.10.0/"),
    ],
)
def test_diff_plan_run_names_a_release_by_its_version_not_its_tags(
    tmp_path: Path, mocker, write_diff_dataset, publish_baseline, root, expected_root
):
    publish_baseline(write_diff_dataset(tmp_path / "left", ["a"], [BRANCH_TAG]))
    right = write_diff_dataset(tmp_path / "right", ["a"])
    mocker.patch.object(
        diff, "list_stable_release_tags", return_value=["v2026.9.0", "v2026.10.0"]
    )
    plan = DiffPlan(left_root=root, right_label="mine")

    report = plan.run(right, tmp_path / "reports")

    assert report is not None
    assert report.left_dataset.root == expected_root
    version = expected_root.rstrip("/").rsplit("/", 1)[-1]
    assert [p.name for p in (tmp_path / "reports").iterdir()] == [f"{version}-vs-mine"]


def test_diff_plan_run_compares_against_a_published_baselines_archive(
    tmp_path: Path, write_diff_dataset, publish_baseline
):
    publish_baseline(write_diff_dataset(tmp_path / "left", ["a", "b"]))
    right = write_diff_dataset(tmp_path / "right", ["a", "b"])
    # Only the archive still matches, so reading the baseline in place would differ.
    write_diff_dataset(tmp_path / "changed", ["c"])
    (tmp_path / "changed" / "t.parquet").replace(tmp_path / "left" / "t.parquet")
    plan = DiffPlan(left_root=NIGHTLY_ROOT, left_label="old", right_label="new")

    report = plan.run(right, tmp_path / "reports")

    assert report is not None
    assert report.is_identical
    assert report.left_dataset.root == NIGHTLY_ROOT


@pytest.mark.parametrize(
    ("billing_project", "expected_archive", "expected_options"),
    [
        (
            "my-project",
            "gs://pudl.catalyst.coop/nightly/pudl_parquet.zip",
            {"requester_pays": "my-project"},
        ),
        ("", "s3://pudl.catalyst.coop/nightly/pudl_parquet.zip", {"anon": True}),
    ],
)
def test_parquet_archive_comes_from_gcs_if_there_is_a_project_to_bill(
    mocker, billing_project, expected_archive, expected_options
):
    mocker.patch.dict("os.environ", {"GCP_BILLING_PROJECT": billing_project})
    dataset = PudlDataset(UPath(NIGHTLY_ROOT, anon=True))

    archive = diff._parquet_archive(dataset)

    assert str(archive.root) == expected_archive
    assert dict(archive.root.storage_options) == expected_options
    assert archive.display_root == dataset.display_root
