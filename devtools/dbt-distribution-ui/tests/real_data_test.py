"""Try the explorer with every quantile test in dbt, and the data in $PUDL_OUTPUT.

These only run with ``--real-data``. They find problems with unusual data that nobody thought of
when making up the data for the other tests. They only read the real files.
"""

import duckdb
import numpy as np
import pytest
from conftest import copy_notebooks
from explorer_notebook_test import check_range_slider, explore

from pudl import PUDL_DBT_PATH
from pudl.validate import distributions as dist
from pudl.validate import quantile_tests as qt
from pudl.validate import quantile_checks as qc
from pudl.validate import quantile_mistakes as qm
from pudl.validate import table_context as tc

pytestmark = pytest.mark.real_data

TESTS = [
    test for tests in qt.load_quantile_tests(PUDL_DBT_PATH).values() for test in tests
]
SIZES = [1000, 100, 10, 2, 1.5, 1.1]


@pytest.fixture(scope="module")
def notebooks(tmp_path_factory):
    """Copies of the notebooks that read the real tests, but have their own unsaved edits."""
    directory = tmp_path_factory.mktemp("real") / "notebooks"
    copy_notebooks(directory, PUDL_DBT_PATH)
    return directory


@pytest.mark.parametrize("test", TESTS, ids=lambda test: test.name)
def test_explore_every_category(notebooks, test):
    """Every cell runs for every category."""
    location = {
        "table": test.table,
        "column": test.column,
        "group_by": test.group_by,
        "test": test.name,
    }
    for i, category in enumerate(test.constraints):
        # Trying both scales for one category is enough.
        for log in (False, True) if i == 0 else (False,):
            found = explore(notebooks, log, **location, category=category)
            assert (found["test_name"], found["category"]) == (test.name, category)
            check_range_slider(found)


@pytest.mark.parametrize("test", TESTS, ids=lambda test: test.name)
def test_random_mistakes(test):
    """Where a mistake is in the last chart always agrees with whether the test would fail."""
    relation = dist.dbt_relation(test.table, PUDL_DBT_PATH)
    schema = duckdb.sql(f"DESCRIBE SELECT * FROM {relation}").fetchall()
    year = tc.choose_year({row[0]: row[1] for row in schema})
    if not year:
        pytest.skip("It has no years.")
    by_year = dist.weighted_distribution(
        relation,
        test.column,
        test.weight_column,
        test.group_by,
        test.row_condition,
        split_by=year,
        significant_digits=4,
    )
    rng = np.random.default_rng(0)
    for category, limits in test.constraints.items():
        data = dist.select_category(by_year, category)
        years = data["part"].drop_nulls().unique().sort().to_list()
        for i in range(16):
            n = min(len(years), int(rng.integers(1, 5)))
            factors = [*SIZES, *(1 / size for size in SIZES), -1.0]
            # Half of the time, all of the mistakes are the same.
            chosen = rng.choice(factors, n) if i % 2 else [rng.choice(factors)] * n
            mistakes = dict(
                zip(rng.choice(years, n, replace=False).tolist(), chosen, strict=True)
            )
            share = float(rng.choice([1, 0.5, 0.1]))
            wrong = qc.simulate_errors(data, mistakes, share)
            results = dist.evaluate_quantile_constraints(wrong, {category: limits})
            sizes, _ = qm.summarize_mistakes(data, mistakes, share)
            for size in sizes.values():
                passing = qm.find_passing_shares(data, limits, [size], mistakes, share)
                first = qm.combine_limits(passing).sort("stage_from").row(0, named=True)
                passes = first["pass_from"] < first["pass_to"] == first["stage_to"]
                assert passes == results["passes"].all(), (category, mistakes, share)
