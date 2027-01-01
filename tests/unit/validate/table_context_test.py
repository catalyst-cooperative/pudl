"""Unit tests for pudl.validate.table_context."""

import pytest

from pudl.validate import distributions as dist
from pudl.validate import table_context as tc


@pytest.mark.parametrize(
    "columns,expected",
    [
        ({"operating_date": "DATE", "report_date": "DATE"}, "year(report_date)"),
        ({"report_date": "DATE", "report_year": "INTEGER"}, "report_year"),
        ({"opened": "TIMESTAMP"}, "year(opened)"),
        ({"value": "DOUBLE"}, None),
    ],
)
def test_choose_year(columns, expected):
    """Prefer the date that a record is about."""
    assert tc.choose_year(columns) == expected


@pytest.mark.parametrize(
    "table,group_by,expected",
    [
        ("core_eia861__yearly_energy_efficiency", "customer_class", "utility_id_eia"),
        ("core_eia861__yearly_energy_efficiency", "utility_id_eia", "state"),
        ("out_ferc714__summarized_demand", None, "respondent_id_ferc714"),
        ("_core_phmsagas__yearly_distribution_misc", None, "operator_id_phmsa"),
    ],
)
def test_choose_entity(table, group_by, expected):
    """Find what reported the data, in many kinds of tables."""
    resource = tc.find_metadata(table)
    assert resource
    types = {"string": "VARCHAR", "integer": "INTEGER", "date": "DATE"}
    columns = {f.name: types.get(f.type, "DOUBLE") for f in resource.schema.fields}
    assert tc.choose_entity(columns, resource, group_by) == expected


def test_list_entities():
    """All of the useful columns are listed once, with IDs before places."""
    columns = {"state": "VARCHAR", "plant_id_eia": "INTEGER", "capacity_mw": "DOUBLE"}
    assert tc.list_entities(columns) == ["plant_id_eia", "state"]
    assert tc.list_entities(columns, group_by="plant_id_eia") == ["state"]


def test_choose_entity_without_metadata():
    """Use the names of the columns if that's all there is."""
    columns = {"record_id": "VARCHAR", "x": "DOUBLE", "state": "VARCHAR"}
    assert tc.choose_entity(columns) == "state"
    assert tc.choose_entity(columns, group_by="state") is None


def test_describe_meanings():
    """Explain columns and codes using our metadata."""
    resource = tc.find_metadata("out_eia923__fuel_receipts_costs")
    columns = tc.describe_columns(resource, ["fuel_mmbtu_per_unit", None])
    assert columns["column"].to_list() == ["fuel_mmbtu_per_unit"]
    codes = tc.describe_codes(resource, "energy_source_code", ["WO", "SUN", None])
    assert dict(codes.select("code", "label").iter_rows())["WO"] == "waste_oil"
    assert all(codes[name].count() for name in codes.columns)
    assert tc.describe_codes(resource, "plant_id_eia", ["1"]).is_empty()
    assert tc.find_metadata("not_a_table") is None
    assert tc.describe_columns(None, ["x"]).is_empty()


def test_get_code_names():
    """Codes have names if the column refers to a table of codes."""
    table = "out_eia923__fuel_receipts_costs"
    names = tc.get_code_names(table, "energy_source_code")
    assert names["WO"]["label"] == "waste oil"
    assert names["WO"]["description"]
    for other in ("plant_id_eia", "not_a_column", None):
        assert tc.get_code_names(table, other) == {}
    assert tc.get_code_names("not_a_table", "energy_source_code") == {}


def test_count_unusual_values(outages, tmp_path):
    """Count what the tests ignore, and what might not be real."""
    path = f"'{tmp_path / 'outages.parquet'}'"
    counts = tc.count_unusual_values(path, "minutes", "customers", "kind")
    assert counts.rows(named=True)[0] == {
        "category": "a",
        "records": 6,
        "null": 1,
        "infinite": 0,
        "negative": 1,
        "zero": 1,
        "unusable_weight": 1,
    }


@pytest.mark.parametrize(
    "row_condition,n_errors",
    [
        (None, 0),
        ("minutes > 0", 0),
        ("kind = 'a'", 0),
        ("minutes > 50", 1),  # Values that are too small would disappear.
        ("minutes < 500", 1),
        ("customers >= 1", 1),
    ],
)
def test_conditions_that_hide_errors(outages, tmp_path, row_condition, n_errors):
    """A condition shouldn't depend on how big a value is."""
    test = outages.model_copy(update={"row_condition": row_condition})
    relation = dist.dbt_relation("outages", tmp_path)
    assert len(tc.find_hidden_errors(test, relation, ["a"])) == n_errors


def test_is_money():
    """Our metadata says which columns are in dollars."""
    table = "out_eia__yearly_generators"
    resource = tc.find_metadata(table)
    assert tc.is_money(resource, "fuel_cost_per_mmbtu")
    assert not tc.is_money(resource, "capacity_factor")
    assert not tc.is_money(resource, "not_a_column")
    assert not tc.is_money(None, "fuel_cost_per_mmbtu")
