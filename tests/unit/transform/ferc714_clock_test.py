"""Offline regression fixtures. All hourly loads are synthetic."""

from datetime import UTC, date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pandas as pd

from pudl.transform.ferc714_clock import (
    HOUR,
    audit,
    audit_frame,
    classify,
    parse_instant,
    resolve,
    transitions,
)

CENTRAL = ZoneInfo("America/Chicago")
PHOENIX = ZoneInfo("America/Phoenix")


def fixture(year, clock, rid="58"):
    """Generate an independent UTC timeline, with demand following local routines."""
    start = datetime(year, 1, 1, 6, tzinfo=UTC)
    end = start.replace(year=year + 1)
    values = [
        8,
        7,
        6,
        6,
        8,
        7,
        11,
        26,
        23,
        39,
        41,
        38,
        31,
        34,
        41,
        51,
        60,
        78,
        79,
        59,
        46,
        36,
        19,
        10,
    ]
    labels = CENTRAL if clock == "daylight" else timezone(timedelta(hours=-6))
    original = []
    rows = []
    t = start
    while t < end:
        local = t.astimezone(labels)
        original.append(t.isoformat())
        rows.append(
            {
                "respondent_id_ferc714": rid,
                "report_year": str(year),
                "report_date": local.replace(tzinfo=None).isoformat(),
                "timezone": CENTRAL.key,
                "fold": str(local.fold),
                "demand_mwh": str(values[t.astimezone(CENTRAL).hour]),
            }
        )
        t += HOUR
    return rows, original


def test_instant():
    assert parse_instant("2023-01-11") == datetime(2023, 1, 12)
    assert parse_instant("2023-01-11T00:00:00") == datetime(2023, 1, 11)
    assert parse_instant("2023-01-11T24:00:00") == datetime(2023, 1, 12)
    assert parse_instant("2024-02-29T23:59:59") == datetime(2024, 3, 1)
    assert parse_instant("2024-12-31") == datetime(2025, 1, 1)


def test_invalid():
    for value in [
        "2023-02-29",
        "2023-01-11T24:30:00",
        "2024-01-01T04:30:00",
        "2024-01-01T01:00Z",
        "2024-02-01T25:00:00",
        "2024-01-01T22:59:59",
    ]:
        try:
            parse_instant(value)
        except ValueError:
            continue
        raise AssertionError(value)


def test_spring():
    assert resolve(datetime(2024, 3, 10, 2), CENTRAL, "daylight") == (
        None,
        "nonexistent_local_time",
    )
    assert resolve(datetime(2024, 3, 10, 2), CENTRAL, "standard")[0] == datetime(
        2024, 3, 10, 8, tzinfo=UTC
    )
    assert resolve(datetime(2024, 7, 1, 2), CENTRAL, "standard")[0] == datetime(
        2024, 7, 1, 8, tzinfo=UTC
    )


def test_fall():
    t = datetime(2024, 11, 3, 1)
    assert resolve(t, CENTRAL, "daylight") == (None, "fold_required")
    assert resolve(t, CENTRAL, "daylight", "0")[0] == datetime(
        2024, 11, 3, 6, tzinfo=UTC
    )
    assert resolve(t, CENTRAL, "daylight", "1")[0] == datetime(
        2024, 11, 3, 7, tzinfo=UTC
    )
    assert resolve(t + HOUR, CENTRAL, "daylight", "1") == (None, "invalid_fold")


def test_fixed_zone():
    assert transitions(2024, PHOENIX) == ()
    assert classify({}, 2024, PHOENIX) == ("standard", [])
    assert resolve(datetime(2024, 7, 1, 2), PHOENIX, "standard")[0] == datetime(
        2024, 7, 1, 9, tzinfo=UTC
    )


def test_pre_2007():
    assert transitions(2006, CENTRAL) == (
        (date(2006, 4, 2), 1),
        (date(2006, 10, 29), -1),
    )
    assert transitions(2007, CENTRAL) == (
        (date(2007, 3, 11), 1),
        (date(2007, 11, 4), -1),
    )


def test_round_trip():
    early, first = fixture(2023, "standard")
    late, second = fixture(2024, "daylight")
    assert len(early) == 8760 and len(late) == 8784
    checked = audit(early + late)
    assert {r["clock"] for r in checked[:8760]} == {"standard"}
    assert {r["clock"] for r in checked[8760:]} == {"daylight"}
    assert [r["candidate_utc"] for r in checked] == first + second
    assert sum(r["report_date"].startswith("2024-03-10") for r in checked) == 23
    assert sum(r["report_date"].startswith("2024-11-03") for r in checked) == 25


def test_conflict_and_flat():
    spring = fixture(2023, "standard")[0]
    autumn = fixture(2023, "daylight")[0]
    source = spring[:4100] + autumn[4100:]
    values = {parse_instant(r["report_date"]): float(r["demand_mwh"]) for r in source}
    assert classify(values, 2023, CENTRAL)[0] == "review"
    assert classify(dict.fromkeys(values, 42.0), 2023, CENTRAL)[0] == "review"
    assert classify({}, 2023, CENTRAL)[0] == "review"


def test_duplicates_held():
    row = {
        "respondent_id_ferc714": "16",
        "report_year": "2023",
        "report_date": "2023-01-11",
        "timezone": PHOENIX.key,
        "demand_mwh": "10",
    }
    other = dict(row, report_date="2023-01-12T00:00:00")
    out = audit([row, other, dict(row, respondent_id_ferc714="133")])
    assert [r["reason"] for r in out] == ["duplicate_utc", "duplicate_utc", "ok"]
    assert out[0]["candidate_utc"] == out[1]["candidate_utc"] == ""
    assert audit([dict(row, timezone=CENTRAL.key)])[0]["reason"] == "clock_unresolved"


def test_audit_frame() -> None:
    """Keep local source rows intact while exposing proposed UTC corrections."""
    rows, expected = fixture(2024, "daylight")
    frame = pd.DataFrame(rows)
    frame["report_date"] = pd.to_datetime(frame.report_date)
    frame["report_year"] = frame.report_year.astype("Int64")
    frame["demand_mwh"] = frame.demand_mwh.astype("Float64")
    frame["respondent_id_ferc714"] = frame.respondent_id_ferc714.astype("Int64")
    original = frame.copy()
    checked = audit_frame(frame)
    assert (checked.candidate_utc == pd.to_datetime(expected, utc=True)).all()
    pd.testing.assert_frame_equal(frame, original)
    unverified = audit_frame(frame.drop(columns=["fold"]))
    assert unverified.candidate_utc.isna().sum() == 2
    assert (unverified.reason == "fold_required").sum() == 2
