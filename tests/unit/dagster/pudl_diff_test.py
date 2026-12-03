"""Unit tests for the pudl_diff Dagster asset."""

import json
import os
from pathlib import Path

import dagster as dg
import polars as pl
import pydantic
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


def _write_dataset(path: Path, table: pl.DataFrame, primary_key: list[str]) -> None:
    path.mkdir(parents=True)
    resource = {
        "name": "t",
        "schema": {
            "fields": [{"name": "x", "type": "integer"}],
            "primaryKey": primary_key,
        },
    }
    (path / "datapackage.json").write_text(json.dumps({"resources": [resource]}))
    table.write_parquet(path / "t.parquet")


def _reports(context) -> list[Path]:
    reports_dir = context.resources.pudl_paths.output_file("pudl_diff")
    return list(reports_dir.glob("*/pudl_diff_report.json"))


def test_pudl_diff_is_skipped_by_default(context):
    _invoke(context)

    assert not _reports(context)


def test_pudl_diff_compares_against_the_configured_baseline(
    context, mocker, tmp_path: Path
):
    # Don't let the environment make this look like a tagged build.
    mocker.patch.dict(os.environ)
    os.environ.pop("GIT_TAG", None)
    table = pl.DataFrame({"x": [1, 2]})
    _write_dataset(context.resources.pudl_paths.parquet_path(), table, ["x"])
    _write_dataset(tmp_path / "baseline", table, ["x"])

    _invoke(context, run=True, left_root=str(tmp_path / "baseline"))

    assert len(_reports(context)) == 1


def test_pudl_diff_never_fails_the_build_against_a_baseline(context, mocker):
    mocker.patch.object(
        asset_module,
        "plan_build_diffs",
        return_value=[DiffPlan("/a", "r"), DiffPlan("/b", "r")],
    )
    run = mocker.patch.object(DiffPlan, "run", side_effect=OSError("boom"))

    _invoke(context, run=True)

    assert run.call_count == 2


def test_pudl_diff_self_comparison_passes_on_identical_outputs(context):
    parquet_path = context.resources.pudl_paths.parquet_path()
    _write_dataset(parquet_path, pl.DataFrame({"x": [1, 2]}), ["x"])

    _invoke(context, run=True, compare_to_self=True)

    [report] = _reports(context)
    assert report.parent.name == "local-vs-local"


@pytest.mark.parametrize(
    "primary_key",
    [
        ["not_a_column"],  # The one table can't be compared.
        None,  # There are no tables to compare.
    ],
)
def test_pudl_diff_self_comparison_fails(context, primary_key):
    if primary_key is not None:
        parquet_path = context.resources.pudl_paths.parquet_path()
        _write_dataset(parquet_path, pl.DataFrame({"x": [1, 2]}), primary_key)

    with pytest.raises(RuntimeError):
        _invoke(context, run=True, compare_to_self=True)


def test_pudl_diff_config_rejects_two_baselines():
    with pytest.raises(pydantic.ValidationError):
        PudlDiffConfig(compare_to_self=True, left_root="/a")
