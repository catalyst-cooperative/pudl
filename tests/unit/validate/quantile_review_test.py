"""Unit tests for pudl.validate.quantile_review."""

import polars as pl
import pytest
from click.testing import CliRunner

from pudl.scripts import dbt_helper
from pudl.validate import quantile_review as qr

# Pyrefly only looks for modules in src.
from .conftest import limits  # type: ignore[missing-import]


@pytest.fixture
def review_inputs(tmp_path, mocker):
    """A small table, and a place for dbt_helper to find it."""
    pl.DataFrame(
        {
            "report_year": [
                year
                for start in range(2020, 2030, 2)
                for year in [start] * 2 + [start + 1] * 2
            ],
            "plant_id_eia": [1, 2, 3, 2] * 5,
            "fuel": ["gas", "coal", "gas", None] * 5,
            "heat": [1.0, 20.0, 1.1, 0.0] * 5,
        }
    ).write_parquet(tmp_path / "fuel.parquet")
    paths = mocker.patch("pudl.validate.distributions.PudlPaths").return_value
    paths.parquet_path.return_value = tmp_path
    return tmp_path


def test_review_quantiles_command(review_inputs):
    """The report describes the data, and then the constraints if there are any."""
    command = ["review-quantiles", "fuel", "heat", "--group-by", "fuel"]
    result = CliRunner().invoke(dbt_helper.main, command, catch_exceptions=False)
    assert "| gas " in result.output
    assert "Constraints now" not in result.output
    assert "## Suggested limits" in result.output
    assert "leave room for 25% of that range" in result.output

    command += ["--constraints", "-", "--explain", "gas", "0", "2"]
    command += ["--row-condition", "heat < 20", "--margin", "0.7"]
    result = CliRunner().invoke(
        dbt_helper.main,
        command,
        input="gas: [{quantile: 0.5, min_value: 0.9, max_value: 1.05}]",
        catch_exceptions=False,
    )
    for expected in (
        "What's in gas from 0 to 2, by plant_id_eia",
        "isn't true: heat < 20",
        "If each category only had half of its years",
        "leave room for 70% of that range",
        "| gas      | 0.5      | 1.0            | 0.9       | 1.05      | true   |",
        "| gas      | 0.5      | 1.1            | 0.9       | 1.05      | false  | 1 ",
    ):
        assert expected in result.output


def test_review_unknown_test(review_inputs):
    """A test has to be on the column that's being reviewed."""
    command = ["review-quantiles", "fuel", "heat", "--test", "wrong"]
    result = CliRunner().invoke(dbt_helper.main, command)
    assert result.exit_code == 2
    assert "fuel.heat has no test named wrong." in result.output


def test_check_new_test(outages, tmp_path):
    """Report limits that don't work with the settings of the test."""
    test = outages.model_copy(update={"constraints": {"a": limits((0.5, 80, None))}})
    problems, _ = qr.check_new_test(test, tmp_path)
    assert "already fails" in problems[0]
    test = test.model_copy(update={"row_condition": "minutes > 0"})
    assert qr.check_new_test(test, tmp_path) == ([], [])
    test = test.model_copy(update={"row_condition": "minutes > 50"})
    assert len(qr.check_new_test(test, tmp_path)[1]) == 1  # This could hide errors.
