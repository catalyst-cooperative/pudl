"""Check that the dbt seeds describing FERC EQR products and units match the metadata.

The ``ferceqr_unit_classes`` and ``ferceqr_product_unit_classes`` dbt seeds say which units each
FERC EQR product may be priced or measured in (see the ``ferceqr_allowed_unit_pairs`` dbt
macro). They repeat the lists of valid units and products in
:mod:`pudl.metadata.enums`, so these tests keep the two in step.
"""

import pandas as pd
import pytest

from pudl.metadata.enums import (
    PRODUCT_NAMES_FERCEQR_CONTRACTS,
    PRODUCT_NAMES_FERCEQR_TRANSACTIONS,
    RATE_UNITS_FERCEQR,
    UNITS_FERCEQR,
)
from pudl.validate.dbt import PUDL_DBT_PATH

UNIT_CLASSES = pd.read_csv(PUDL_DBT_PATH / "seeds" / "ferceqr_unit_classes.csv")
PRODUCT_UNIT_CLASSES = pd.read_csv(
    PUDL_DBT_PATH / "seeds" / "ferceqr_product_unit_classes.csv"
)


@pytest.mark.parametrize(
    ("unit_column", "enum"),
    [("units", UNITS_FERCEQR), ("rate_units", RATE_UNITS_FERCEQR)],
)
def test_unit_classes_cover_enum(unit_column: str, enum: list[str]) -> None:
    """Every unit the metadata accepts has a class, and no others are in force."""
    in_force = UNIT_CLASSES[
        (UNIT_CLASSES["unit_column"] == unit_column)
        & (UNIT_CLASSES["dictionary_version"] == "v3.5")
    ]
    assert not in_force["unit"].duplicated().any()
    assert set(in_force["unit"]) == set(enum)


def test_unit_classes_are_unique_and_known() -> None:
    """A unit has one class per column and dictionary version."""
    assert not UNIT_CLASSES.duplicated(
        ["unit_column", "unit", "dictionary_version"]
    ).any()
    assert set(UNIT_CLASSES["unit_column"]) == {"units", "rate_units"}
    assert set(UNIT_CLASSES["dictionary_version"]) == {"v3.5", "v4.0"}


def test_products_cover_enums() -> None:
    """Every FERC EQR product has rules for both unit columns, and no others do."""
    products = set(PRODUCT_NAMES_FERCEQR_CONTRACTS) | set(
        PRODUCT_NAMES_FERCEQR_TRANSACTIONS
    )
    for unit_column in ("units", "rate_units"):
        rules = PRODUCT_UNIT_CLASSES[PRODUCT_UNIT_CLASSES["unit_column"] == unit_column]
        assert set(rules["product_name"]) == products


def test_allowed_classes_exist() -> None:
    """The classes products may use are classes that some unit has, or ``any``.

    ``any`` can't be combined with other classes for the same product and column.
    """
    classes = set(UNIT_CLASSES["unit_class"]) | {"any"}
    assert set(PRODUCT_UNIT_CLASSES["allowed_unit_class"]) <= classes
    for _, rules in PRODUCT_UNIT_CLASSES.groupby(["product_name", "unit_column"]):
        allowed = set(rules["allowed_unit_class"])
        assert allowed == {"any"} or "any" not in allowed
        assert not rules["allowed_unit_class"].duplicated().any()
