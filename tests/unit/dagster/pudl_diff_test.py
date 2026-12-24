"""Unit tests for the pudl_diff Dagster asset."""

import os
from pathlib import Path

import dagster as dg
import pydantic
import pytest

from pudl.dagster.assets.output import pudl_diff as asset_module
from pudl.dagster.assets.output.pudl_diff import PudlDiffConfig, pudl_diff
from pudl.diff import DiffPlan
from pudl.workspace.setup import PudlPaths


@pytest.fixture
def write_outputs(write_diff_dataset):
    """Write a small dataset laid out like the ETL's Parquet outputs."""

    def write(root: Path, **kwargs) -> None:
        write_diff_dataset(
            root, ["a", "b"], descriptor_name="datapackage.json", **kwargs
        )

    return write


@pytest.fixture
def context(tmp_path):
    paths = PudlPaths(pudl_input=tmp_path / "in", pudl_output=tmp_path / "out")
    return dg.build_asset_context(resources={"pudl_paths": paths})


def _invoke(context, **config) -> dg.MaterializeResult:
    result = pudl_diff(context, PudlDiffConfig(**config))
    assert isinstance(result, dg.MaterializeResult)
    return result


def _reports(context) -> list[Path]:
    reports_dir = context.resources.pudl_paths.output_file("pudl_diff")
    return list(reports_dir.glob("*/pudl_diff_report.json"))


def test_pudl_diff_can_be_turned_off(context):
    _invoke(context, run=False)

    assert not _reports(context)


def test_pudl_diff_compares_against_the_configured_baseline(
    context, mocker, tmp_path: Path, write_outputs
):
    # Don't let the environment make this look like a tagged build.
    mocker.patch.dict(os.environ)
    os.environ.pop("GIT_TAG", None)
    write_outputs(context.resources.pudl_paths.parquet_path())
    write_outputs(tmp_path / "baseline")

    _invoke(context, compare_to_self=False, left_root=str(tmp_path / "baseline"))

    assert len(_reports(context)) == 1


def test_pudl_diff_never_fails_the_build_against_a_baseline(context, mocker):
    mocker.patch.object(
        asset_module,
        "plan_build_diffs",
        return_value=[DiffPlan("/a", "r"), DiffPlan("/b", "r")],
    )
    # The first comparison fails, and the second's baseline is skipped.
    run = mocker.patch.object(DiffPlan, "run", side_effect=[OSError("boom"), None])

    result = _invoke(context, compare_to_self=False)

    assert run.call_count == 2
    assert result.metadata is not None
    assert set(result.metadata) == {"/a error", "/b skipped"}


def test_pudl_diff_compares_outputs_to_themselves_by_default(context, write_outputs):
    write_outputs(context.resources.pudl_paths.parquet_path())

    _invoke(context)

    [report] = _reports(context)
    assert report.parent.name == "local-vs-local"


@pytest.mark.parametrize(
    "primary_key",
    [
        "not_a_column",  # The one table can't be compared.
        None,  # There are no outputs, so the whole comparison fails.
    ],
)
def test_pudl_diff_self_comparison_fails(context, write_outputs, primary_key):
    if primary_key is not None:
        parquet_path = context.resources.pudl_paths.parquet_path()
        write_outputs(parquet_path, primary_key=primary_key)

    with pytest.raises(RuntimeError):
        _invoke(context)


def test_pudl_diff_config_rejects_two_baselines():
    with pytest.raises(pydantic.ValidationError):
        PudlDiffConfig(left_root="/a")
