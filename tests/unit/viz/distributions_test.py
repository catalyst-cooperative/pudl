"""Tests of the interactive charts of distributions."""

from pudl.viz.distributions import (
    describe_limit,
)


def test_describe_limit():
    """Limits use the notation of a quantile function."""
    assert describe_limit(0.05, "min_value", 18) == "Q(0.05) ≥ 18"
    assert describe_limit(0.95, "max_value", 28.05) == "Q(0.95) ≤ 28.05"
