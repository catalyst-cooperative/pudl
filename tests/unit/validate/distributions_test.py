"""Unit tests for pudl.validate.distributions."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from pudl.validate import distributions as dist
from pudl.validate import quantile_tests as qt


@pytest.fixture
def fuel_parquet(tmp_path) -> Path:
    """A tiny table with ties, categories, and records that should be ignored."""
    pd.DataFrame(
        [
            ("BIT", 20.0, 1.0, 2020),
            ("BIT", 20.0, 2.0, 2021),
            ("BIT", 24.0, 7.0, 2021),
            ("SUB", 17.0, 5.0, 2020),
            ("SUB", 18.0, 5.0, 2021),
            (None, 99.0, 5.0, 2021),
            ("BIT", np.nan, 5.0, 2021),
            ("BIT", np.inf, 5.0, 2021),
            ("BIT", 99.0, 0.0, 2021),
            ("BIT", 99.0, -1.0, 2021),
            ("BIT", 99.0, None, 2021),
        ],
        columns=["fuel", "heat", "units", "year"],
    ).to_parquet(tmp_path / "fuel.parquet")
    return tmp_path


def test_weighted_distribution(fuel_parquet):
    """Ties are pooled, and records without a usable value or weight are ignored."""
    relation = dist.dbt_relation("fuel", dbt_root=Path(), parquet_path=fuel_parquet)
    distribution = dist.weighted_distribution(relation, "heat", "units", "fuel")
    assert distribution.rows() == [
        ("BIT", 20.0, 3.0, 2, 3.0),
        ("BIT", 24.0, 7.0, 1, 10.0),
        ("SUB", 17.0, 5.0, 1, 5.0),
        ("SUB", 18.0, 5.0, 1, 10.0),
    ]
    # The condition applies to the whole expression, even if it contains an OR.
    distribution = dist.weighted_distribution(
        relation, "heat", "units", "fuel", row_condition="year = 2020 OR year = 1999"
    )
    assert distribution.rows() == [
        ("BIT", 20.0, 1.0, 1, 1.0),
        ("SUB", 17.0, 5.0, 1, 5.0),
    ]
    # With no weights or categories, all records with a value count equally.
    distribution = dist.weighted_distribution(relation, "heat")
    assert distribution["category"].to_list() == [None] * 5
    assert distribution["records"].sum() == distribution["weight"].sum() == 9


def test_dbt_relation(tmp_path, fuel_parquet):
    """Tests can refer to intermediate models, as well as to PUDL tables."""
    model_dir = tmp_path / "dbt" / "models" / "pudl"
    model_dir.mkdir(parents=True)
    (model_dir / "validate_fuel.sql").write_text(
        "SELECT heat * 2 AS double_heat FROM {{ source('pudl', 'fuel') }}"
    )
    relation = dist.dbt_relation("validate_fuel", tmp_path / "dbt", fuel_parquet)
    assert dist.weighted_distribution(relation, "double_heat")["value"].min() == 34.0
    with pytest.raises(FileNotFoundError, match="missing_table"):
        dist.dbt_relation("missing_table", tmp_path / "dbt", fuel_parquet)


def test_distribution_quantiles(fuel_parquet):
    """Many quantiles at once are the same as one at a time, even if there's no data."""
    relation = dist.dbt_relation("fuel", Path(), fuel_parquet)
    distribution = dist.weighted_distribution(relation, "heat", "units")
    quantiles = np.arange(1, 1000) / 1000
    assert dist.distribution_quantiles(distribution, quantiles) == [
        dist.distribution_quantile(distribution, quantile) for quantile in quantiles
    ]
    assert dist.distribution_quantiles(distribution.clear(), quantiles) == []
    assert dist.distribution_quantile(distribution.clear(), 0.5) is None


def test_evaluate_quantile_constraints(fuel_parquet):
    """Bounds are inclusive, and a category with no data doesn't pass."""
    relation = dist.dbt_relation("fuel", Path(), fuel_parquet)
    distribution = dist.weighted_distribution(relation, "heat", "units", "fuel")
    constraints: dict[str | None, list[qt.QuantileConstraint]] = {
        "BIT": [
            qt.QuantileConstraint(quantile=0.3, min_value=20, max_value=20),
            qt.QuantileConstraint(quantile=0.31, max_value=23),
        ],
        "LIG": [qt.QuantileConstraint(quantile=0.5, min_value=0)],
    }
    results = dist.evaluate_quantile_constraints(distribution, constraints)
    assert results["quantile_value"].to_list() == [20.0, 24.0, None]
    assert results["passes"].to_list() == [True, False, False]


def test_read_column_types(fuel_parquet):
    """Get the names and types that DuckDB uses."""
    types = dist.read_column_types(f"read_parquet('{fuel_parquet}')")
    assert set(types.values()) >= {"VARCHAR", "DOUBLE"}
