"""Tests for the PHMSA gas transmission and gathering transforms."""

from typing import cast

import pandas as pd

from pudl.transform.phmsagas_transmission import (
    clean_report_columns,
    core_phmsagas__yearly_transmission_leaks,
    core_phmsagas__yearly_transmission_miles_by_class_location,
    core_phmsagas__yearly_transmission_miles_by_install_decade,
    core_phmsagas__yearly_transmission_miles_by_material,
    core_phmsagas__yearly_transmission_miles_by_nps,
    core_phmsagas__yearly_transmission_operators,
)


def _report(**values) -> pd.DataFrame:
    """One raw report row with the identifying columns every page has."""
    base = {
        "report_number": ["20230001"],
        "report_year": [2023],
        "operator_id_phmsa": ["31618"],
        "commodity_group": [" Natural Gas "],
        "interstate_or_intrastate": ["INTERSTATE"],
        "report_state": [" tx"],
    }
    return pd.DataFrame(base | {k: [v] for k, v in values.items()})


def test_clean_report_columns():
    """Report ids, years, commodity, jurisdiction and state are standardized."""
    out = clean_report_columns(_report())
    row = out.iloc[0]
    assert row["report_id"] == 20230001
    assert row["operator_id_phmsa"] == 31618
    assert row["report_date"] == pd.Timestamp("2023-01-01")
    assert row["commodity_group"] == "natural_gas"
    assert row["interstate_or_intrastate"] == "interstate"
    assert row["operating_state"] == "TX"


def test_miles_by_install_decade():
    """Decades are renamed; onshore+offshore and all-system aggregates are dropped."""
    raw = _report(
        onshore_transmission_1960_1969_miles=100.0,
        onshore_transmission_unknown_miles=5.0,
        onshore_total_transmission_miles=105.0,
        offshore_transmission_1960_1969_miles=None,  # not reported: dropped
        total_transmission_1960_1969_miles=100.0,  # onshore + offshore: dropped
        onshore_type_a_gathering_2020_2029_miles=2.0,
        total_total_total_miles=107.0,  # dropped
    )
    out = cast(
        pd.DataFrame, core_phmsagas__yearly_transmission_miles_by_install_decade(raw)
    )
    got = set(
        zip(
            out.pipeline_location,
            out.pipeline_system_type,
            out.install_decade,
            out.miles,
            strict=True,
        )
    )
    assert got == {
        ("onshore", "transmission", "1960s", 100.0),
        ("onshore", "transmission", "unknown_decade", 5.0),
        ("onshore", "transmission", "total_decades", 105.0),
        ("onshore", "gathering_type_a", "2020s", 2.0),
    }


def test_miles_by_material():
    """Steel materials take the names used for distribution pipe."""
    raw = _report(
        onshore_transmission_pipe_steel_cathodically_protected_coated_miles=90.0,
        onshore_transmission_pipe_steel_cathodically_unprotected_bare_miles=10.0,
        onshore_transmission_pipe_total_miles=100.0,
        total_total_pipe_total_miles=100.0,
        transmission_pipe_other_materials_description="fiberglass",
    )
    out = cast(pd.DataFrame, core_phmsagas__yearly_transmission_miles_by_material(raw))
    assert dict(zip(out.material, out.miles, strict=True)) == {
        "cathodically_protected_steel_coated": 90.0,
        "unprotected_steel_bare": 10.0,
        "total": 100.0,
    }


def test_miles_by_class_location():
    """Columns without an onshore or offshore prefix add the two up and are dropped."""
    raw = _report(
        onshore_transmission_pipe_class_1_miles=80.0,
        onshore_transmission_pipe_class_total_miles=80.0,
        transmission_pipe_class_1_miles=80.0,
        onshore_transmission_pipe_hca_miles=3.0,  # a different breakdown: not here
    )
    out = cast(
        pd.DataFrame, core_phmsagas__yearly_transmission_miles_by_class_location(raw)
    )
    assert sorted(zip(out.class_location, out.miles, strict=True)) == [
        ("class_1", 80.0),
        ("total", 80.0),
    ]


def test_leaks():
    """Leaks by cause and area; failures are counted in HCAs; typos are fixed."""
    raw = _report(
        repaired_leaks_transmission_external_corrosion_onshore_hca=2,
        repaired_leaks_transmission_other_outside_force_damange_onshore_nonhca=1,
        repaired_leaks_transmission_excavation_damage_offshore=4,
        repaired_leaks_gathering_vandalism_onshore_type_b=3,
        repaired_failures_transmission_external_corrosion=1,
        known_leaks_transmission_total_total=9,  # not part of this table
    )
    out = cast(pd.DataFrame, core_phmsagas__yearly_transmission_leaks(raw))
    got = set(
        zip(
            out.incident_type,
            out.pipeline_location,
            out.pipeline_system_type,
            out.consequence_area,
            out.leak_cause,
            out.leaks,
            strict=True,
        )
    )
    assert got == {
        ("leak", "onshore", "transmission", "hca", "external_corrosion", 2),
        ("leak", "onshore", "transmission", "non_hca", "other_outside_force_damage", 1),
        ("leak", "offshore", "transmission", "total", "excavation_damage", 4),
        ("leak", "onshore", "gathering_type_b", "total", "vandalism", 3),
        ("failure", "all", "transmission", "hca", "external_corrosion", 1),
    }


def test_clean_report_states_years_and_commodities():
    """State names and offshore regions become codes; old years get their century."""
    raw = pd.DataFrame(
        {
            "report_number": ["1", "2", "3", "4", "5"],
            "report_year": ["95.0", "2010", "2025", "1999.0", "2001"],
            "operator_id_phmsa": ["10", "11", "12", "13", "14"],
            "commodity_group": [
                None,
                "Natural Gas",
                "Other Gas-Ethylene",
                None,
                "Hydrogen Gas",
            ],
            "interstate_or_intrastate": [None, "INTRASTATE", "INTERSTATE", None, None],
            "report_state": [
                "TEXAS",
                "OCS-Gulf of Mexico",
                "OCS-GULF OF AMERICA",
                "AL, FL GA",
                "77057",
            ],
        }
    )
    out = clean_report_columns(raw)
    assert out["report_date"].dt.year.tolist() == [1995, 2010, 2025, 1999, 2001]
    assert out["operating_state"].tolist()[:4] == [
        "TX",
        "OCS_GULF",
        "OCS_GULF",
        "AL FL GA",
    ]
    assert pd.isna(out["operating_state"].iloc[4])
    assert out["commodity_group"].tolist()[1:3] == ["natural_gas", "other_gas"]
    assert out["interstate_or_intrastate"].tolist() == [
        "all",
        "intrastate",
        "interstate",
        "all",
        "all",
    ]


def test_operators():
    """One row per report, with the first non-empty value and cleaned ZIP codes."""
    raw = pd.concat(
        [
            _report(
                operator_name_phmsa=" Gas Co ",
                office_address_zip="7702.0",
                headquarters_address_zip="77002-1234",
                report_submission_type="ORIGINAL",
            ),
            _report(report_state="LA", operator_name_phmsa=None),
        ],
        ignore_index=True,
    )
    out = cast(pd.DataFrame, core_phmsagas__yearly_transmission_operators(raw))
    assert len(out) == 1
    row = out.iloc[0]
    assert row["report_id"] == 20230001
    assert row["operator_name_phmsa"] == "Gas Co"
    assert row["office_zip"] == "07702"
    assert row["headquarters_zip"] == "77002"
    assert row["report_filing_type"] == "Original"


def test_miles_by_nps():
    """Sizes lose their nps_ prefix; type C gathering keeps its "other size" total."""
    transmission = _report(
        onshore_transmission_pipe_nps_4_or_less_miles=10.0,
        onshore_transmission_pipe_nps_36_miles=5.0,
        onshore_transmission_pipe_unknown_size_miles=1.0,
        onshore_transmission_pipe_total_miles=16.0,
        total_transmission_pipe_total_miles=16.0,  # onshore + offshore: dropped
    )
    gathering = _report(
        onshore_type_c_gathering_pipe_other_size_miles=2.0,
        onshore_type_c_gathering_pipe_other_size_total_miles=3.0,
    )
    out = cast(
        pd.DataFrame,
        core_phmsagas__yearly_transmission_miles_by_nps(transmission, gathering),
    )
    got = set(
        zip(out.pipeline_system_type, out.nominal_pipe_size, out.miles, strict=True)
    )
    assert got == {
        ("transmission", "4_or_less", 10.0),
        ("transmission", "36", 5.0),
        ("transmission", "unknown", 1.0),
        ("transmission", "total", 16.0),
        ("gathering_type_c", "other", 3.0),
    }
