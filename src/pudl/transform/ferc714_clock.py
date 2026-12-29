"""Audit FERC 714 local hourly instants by respondent and filing year."""

import json
import re
from collections import Counter, defaultdict
from datetime import UTC, date, datetime, time, timedelta, timezone
from functools import lru_cache
from math import isfinite
from statistics import StatisticsError, correlation, mean
from zoneinfo import ZoneInfo

import pandas as pd

HOUR = timedelta(hours=1)
DAY = timedelta(days=1)


def parse_instant(label: str) -> datetime:
    """Parse local XBRL instants. Date-only labels denote end of day."""
    if re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}(?:T(?:24:00(?::00(?:[.]0+)?)?|23:59:59))?", label
    ):
        return datetime.combine(date.fromisoformat(label[:10]) + DAY, time.min)
    if not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:00(?::00(?:[.]0+)?)?", label
    ):
        raise ValueError(f"Expected local hourly label, got {label!r}")
    return datetime.fromisoformat(label)


@lru_cache(maxsize=256)
def transitions(year: int, zone: ZoneInfo) -> tuple[tuple[date, int], ...]:
    """Get US one-hour clock changes from IANA, including pre-2007 rules."""
    day = date(year, 1, 1)
    events = []
    previous = datetime.combine(day, time(12), zone).utcoffset()
    while day.year == year:
        current = datetime.combine(day, time(12), zone).utcoffset()
        if current is None or previous is None:
            raise ValueError("Missing UTC offset")
        if current != previous:
            diff = (current - previous) / HOUR
            if abs(diff) != 1:
                raise ValueError("Unsupported transition size")
            events.append((day, int(diff)))
        day += DAY
        previous = current
    return tuple(events)


def ramp(values: dict[datetime, float], day: date, side: int) -> dict[int, float]:
    """Average hour-to-hour weekday changes in a two-week window."""
    by_hour = defaultdict(list)
    for n in range(1, 15):
        d = day + n * side * DAY
        if d.weekday() < 5:
            for h in range(2, 13):
                t = datetime.combine(d, time(h))
                if t in values and t - HOUR in values:
                    by_hour[h].append(values[t] - values[t - HOUR])
    return {h: mean(v) for h, v in by_hour.items() if len(v) >= 6}


def classify(
    values: dict[datetime, float], year: int, zone: ZoneInfo
) -> tuple[str, list]:
    """Require two independent seasonal votes. Weak or conflicting votes abstain."""
    shifts = transitions(year, zone)
    if not shifts:
        return "standard", []
    if [direction for _, direction in shifts] != [1, -1]:
        return "review", []
    votes = []
    evidence = []
    for day, shift in shifts:
        before = ramp(values, day, -1)
        after = ramp(values, day, 1)
        hours = [
            h for h in range(3, 12) if h in before and h in after and h - shift in after
        ]
        if len(hours) < 7:
            return "review", evidence
        x = [before[h] for h in hours]
        try:
            stays = correlation(x, [after[h] for h in hours])
            jumps = correlation(x, [after[h - shift] for h in hours])
        except StatisticsError:
            return "review", evidence
        if not (isfinite(stays) and isfinite(jumps)):
            return "review", evidence
        evidence.append(
            {
                "date": day.isoformat(),
                "stays": round(stays, 5),
                "jumps": round(jumps, 5),
            }
        )
        if max(stays, jumps) < 0.7 or abs(stays - jumps) < 0.1:
            return "review", evidence
        votes.append("daylight" if stays > jumps else "standard")
    return (votes[0] if votes[0] == votes[1] else "review"), evidence


def valid_folds(t: datetime, zone: ZoneInfo) -> dict[str, datetime]:
    """Collect valid UTC instants using a local-time round trip."""
    options = {}
    for occurrence in (0, 1):
        utc = t.replace(tzinfo=zone, fold=occurrence).astimezone(UTC)
        back = utc.astimezone(zone)
        if back.replace(tzinfo=None) == t and back.fold == occurrence:
            options[str(occurrence)] = utc
    return options


def fixed_utc(t: datetime, zone: ZoneInfo, fold: str) -> tuple[datetime | None, str]:
    """Apply the standard-time offset throughout the year."""
    # The source follows a fixed standard offset even when local clocks change.
    local = t.replace(tzinfo=zone)
    offset, summer = local.utcoffset(), local.dst()
    if offset is None or summer is None:
        return None, "invalid_offset"
    fixed = timezone(offset - summer)
    if fold == "1":
        return None, "invalid_fold"
    return t.replace(tzinfo=fixed).astimezone(UTC), "ok"


def resolve(
    t: datetime, zone: ZoneInfo, clock: str, fold: str = ""
) -> tuple[datetime | None, str]:
    """Map a local instant to UTC, holding nonexistent or unverified repeated labels."""
    if t.tzinfo is not None or t.minute or t.second or t.microsecond:
        raise ValueError("Expected naive local hourly input")
    if clock == "review":
        return None, "clock_unresolved"
    if fold not in ("", "0", "1"):
        return None, "invalid_fold"
    if clock == "standard":
        return fixed_utc(t, zone, fold)
    if clock != "daylight":
        raise ValueError("Unknown clock")
    options = valid_folds(t, zone)
    if not options:
        return None, "nonexistent_local_time"
    if len(options) > 1 and not fold:
        return None, "fold_required"
    if fold and fold not in options:
        return None, "invalid_fold"
    return options[fold or "0"], "ok"


def audit_group(
    group: list[dict], rid: str, year: int
) -> tuple[ZoneInfo, list[datetime], str, list]:
    """Score only unique local hours with finite measurements."""
    zones = {r["timezone"] for r in group}
    if len(zones) != 1:
        raise ValueError(f"Mixed time zones in {rid}/{year}")
    zone = ZoneInfo(zones.pop())
    instants = [parse_instant(r["report_date"]) for r in group]
    if any(t < datetime(year, 1, 1) or t > datetime(year + 1, 1, 1) for t in instants):
        raise ValueError(f"Timestamp outside {rid}/{year}")
    counts = Counter(instants)
    values = {}
    for r, t in zip(group, instants, strict=True):
        if counts[t] == 1 and r["demand_mwh"] != "":
            value = float(r["demand_mwh"])
            if isfinite(value):
                values[t] = value
    clock, evidence = classify(values, year, zone)
    return zone, instants, clock, evidence


def audit(rows: list[dict]) -> list[dict]:
    """Return one candidate or explicit hold per input row, preserving input order."""
    groups = defaultdict(list)
    for row in rows:
        key = row["respondent_id_ferc714"], int(row["report_year"])
        if not key[0] or not 1990 <= key[1] <= 2099:
            raise ValueError("Expected respondent ID and US filing year 1990–2099")
        groups[key].append(row)
    results = {}
    seen = Counter()
    for (rid, year), group in groups.items():
        zone, instants, clock, evidence = audit_group(group, rid, year)
        for r, t in zip(group, instants, strict=True):
            stamp, reason = resolve(t, zone, clock, r.get("fold", ""))
            if stamp is not None:
                seen[rid, stamp] += 1
            results[id(r)] = (stamp, reason, clock, evidence)
    output = []
    for r in rows:
        stamp, reason, clock, evidence = results[id(r)]
        if stamp is not None and seen[r["respondent_id_ferc714"], stamp] > 1:
            stamp, reason = None, "duplicate_utc"
        output.append(
            dict(
                r,
                clock=clock,
                reason=reason,
                candidate_utc=stamp.isoformat() if stamp else "",
                evidence=json.dumps(evidence, separators=(",", ":")),
            )
        )
    return output


def audit_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Audit one respondent's normalized local records before UTC conversion.

    Call after clean_utc_code_offsets_and_set_timezone, before dropping missing
    offsets or constructing UTC. Pass all years together for the respondent.
    Check zone assignments first. The fold column, if supplied, must be supported
    by source evidence. No implicit disambiguation by incoming record order.
    """
    required = [
        "respondent_id_ferc714",
        "report_year",
        "report_date",
        "timezone",
        "demand_mwh",
    ]
    if (
        frame.empty
        or (frame.respondent_id_ferc714 != frame.respondent_id_ferc714.iloc[0]).any()
    ):
        raise ValueError("Supply one respondent with at least one observation")
    if frame[required[:-1]].isna().any().any():
        raise ValueError("Missing clock metadata")
    if (
        frame.report_date.dt.tz is not None
        or (frame.report_date != frame.report_date.dt.floor("h")).any()
    ):
        raise ValueError("Expected whole local hours")
    raw = frame[required].copy()
    raw["report_date"] = raw.report_date.dt.strftime("%Y-%m-%dT%H:%M:%S")
    raw["demand_mwh"] = raw.demand_mwh.astype("string").fillna("")
    if "fold" in frame:
        raw["fold"] = frame.fold.astype("string").fillna("")
    checked = pd.DataFrame(audit(raw.to_dict("records")), index=frame.index)
    checked["candidate_utc"] = pd.to_datetime(
        checked.candidate_utc.replace("", pd.NA), utc=True
    )
    return checked[["clock", "candidate_utc", "reason", "evidence"]]
