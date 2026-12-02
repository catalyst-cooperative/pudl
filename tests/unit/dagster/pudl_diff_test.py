"""Unit tests for the pudl_diff Dagster asset."""

import json

import dagster as dg
import polars as pl
import pytest

from pudl.dagster.assets.output import pudl_diff as asset_module
from pudl.dagster.assets.output.pudl_diff import PudlDiffConfig, pudl_diff
from pudl.diff import DiffPlan
from pudl.workspace.setup import PudlPaths


@pytest.fixture
def context(tmp_path):
    paths = PudlPaths(pudl_input=tmp_path / "in", pudl_output=tmp_path / "out")
    return dg.build_asset_context(resources={"pudl_paths": paths})


def _invoke(context, **config) -> dg.MaterializeResult:
    result = pudl_diff(context, PudlDiffConfig(**config))
    assert isinstance(result, dg.MaterializeResult)
    return result


def _write_outputs(context, table: pl.DataFrame, primary_key: list[str]) -> None:
    parquet_path = context.resources.pudl_paths.parquet_path()
    parquet_path.mkdir(parents=True)
    resource = {
        "name": "t",
        "schema": {
            "fields": [{"name": "x", "type": "integer"}],
            "primaryKey": primary_key,
        },
    }
    (parquet_path / "datapackage.json").write_text(
        json.dumps({"resources": [resource]})
    )
    table.write_parquet(parquet_path / "t.parquet")


def test_pudl_diff_is_skipped_by_default(context, mocker):
    plan = mocker.patch.object(asset_module, "plan_build_diffs")

    result = _invoke(context)

    assert result.metadata == {"skipped": True}
    plan.assert_not_called()


def test_pudl_diff_compares_against_the_configured_baseline(context, mocker):
    plan = mocker.patch.object(
        asset_module,
        "plan_build_diffs",
        return_value=[DiffPlan("/my/baseline", "local")],
    )
    run = mocker.patch.object(asset_module, "run_diff_plan", return_value=None)

    result = _invoke(context, run=True, left_root="/my/baseline")

    assert plan.call_args.kwargs["left_root"] == "/my/baseline"
    run.assert_called_once()
    assert result.metadata == {
        "/my/baseline skipped": dg.MetadataValue.bool(True),
    }


def test_pudl_diff_never_fails_the_build_against_a_baseline(context, mocker):
    mocker.patch.object(
        asset_module,
        "plan_build_diffs",
        return_value=[DiffPlan("/a", "r"), DiffPlan("/b", "r")],
    )
    mocker.patch.object(asset_module, "run_diff_plan", side_effect=OSError("boom"))

    result = _invoke(context, run=True)

    assert result.metadata is not None
    assert set(result.metadata) == {"/a error", "/b error"}


def test_pudl_diff_self_comparison_passes_without_a_build_plan(context, mocker):
    _write_outputs(context, pl.DataFrame({"x": [1, 2]}), ["x"])
    plan = mocker.patch.object(asset_module, "plan_build_diffs")
    reports_dir = context.resources.pudl_paths.output_file("pudl_diff")
    stale = reports_dir / "local-vs-local" / "stale.parquet"
    stale.parent.mkdir(parents=True)
    stale.touch()

    result = _invoke(context, run=True, compare_to_self=True)

    assert [p.name for p in reports_dir.iterdir()] == ["local-vs-local"]
    assert (reports_dir / "local-vs-local" / "pudl_diff_report.json").exists()
    assert not stale.exists()

    assert result.metadata is not None
    assert set(result.metadata) == {"self"}
    plan.assert_not_called()


def test_pudl_diff_self_comparison_fails_on_an_unclean_result(context, mocker):
    _write_outputs(context, pl.DataFrame({"x": [1, 2]}), ["not_a_column"])

    with pytest.raises(RuntimeError, match="PUDL Diff"):
        _invoke(context, run=True, compare_to_self=True)


def test_pudl_diff_self_comparison_fails_with_nothing_to_compare(context):
    with pytest.raises(RuntimeError, match="PUDL Diff"):
        _invoke(context, run=True, compare_to_self=True)


def test_pudl_diff_rejects_two_baselines(context):
    with pytest.raises(ValueError, match="only one"):
        _invoke(context, run=True, compare_to_self=True, left_root="/a")
