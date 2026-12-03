# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "marimo>=0.25",
#     "pandas",
# ]
# ///

"""Interactive labelling dashboard for the EPA ↔ EIA (CAMD) crosswalk.

Review one CAMD unit at a time; verdicts (match / reject / skip) write to
``labelled_units.csv`` next to this notebook. The crosswalk cache is loaded or
built from ``$PUDL_OUTPUT/epa_eia_crosswalk_review.parquet``.

Run: ``pixi run -e dev marimo run devtools/epa-eia-crosswalk/labelling_dashboard.py``
"""

import marimo

__generated_with = "0.25.1"
app = marimo.App(width="full")


@app.cell
def _imports():
    import sys
    from pathlib import Path

    import marimo as mo
    import pandas as pd

    # Make the sibling cache module importable regardless of the working directory.
    nb_dir = Path(mo.notebook_dir())
    if str(nb_dir) not in sys.path:
        sys.path.insert(0, str(nb_dir))

    import prepare_review_cache as cache_mod  # noqa: E402

    return cache_mod, mo, nb_dir, pd, sys


@app.cell
def _title(mo):
    mo.md("""
    # EPA ↔ EIA crosswalk labelling dashboard

    Review one CAMD unit at a time. Each unit is shown once (all years folded
    together), so the same plant in different reporting years won't be repeated
    as separate records. Confirm a match, mark it incorrect, or skip.
    """)
    return


@app.cell
def _labels_path(mo, nb_dir):
    labels_csv = nb_dir / "labelled_units.csv"
    target_labels = 1000
    mo.md(f"Labels will be written to `{labels_csv}` (target: ≤ {target_labels}).")
    return labels_csv, target_labels


@app.cell
def _load_cache(cache_mod, mo):
    cache = cache_mod.load_or_build_cache()
    years = sorted(cache.report_year.dropna().unique())
    mo.md(
        f"Cache loaded: `{len(cache):,}` rows × {cache.shape[1]} columns, "
        f"years {years[0]}–{years[-1]}."
    )
    return (cache,)


@app.cell
def _labelling_guide(mo):
    mo.md("""
    **Labelling guide**

    `boiler_id` is often empty because not every CAMD unit has a boiler in EIA-860.

    | EIA "Unit types" | `boiler_id` missing means | label as |
    |---|---|---|
    | `GT` / `CT` / `IC` (turbine / engine) | normal — no boiler in EIA-860 | **Confirm** if plant, generator, nameplate, and fuel line up |
    | `ST` / `CC` / `CA` (steam / HRSG) | boiler side unresolved | **Confirm** the generator mapping, add a note like "ST, boiler unmatched" |
    """)
    return


@app.cell
def _build_units(cache, mo, pd):
    def fmt_set(vals):
        """Collapse a set of values into a sorted, comma-separated display string."""
        seen = []
        for v in vals:
            if pd.isna(v):
                continue
            if isinstance(v, float) and v.is_integer():
                v = int(v)
            s = str(v)
            if s not in seen:
                seen.append(s)
        return ", ".join(seen)

    # Latest-year scalar descriptors for each unit.
    matched = cache[cache["eia_plant_id"].notna()].copy()
    key = ["camd_plant_id", "camd_unit_id"]
    latest = (
        matched.sort_values("report_year")
        .drop_duplicates(key, keep="last")
        .set_index(key)[
            [
                "camd_state",
                "camd_facility_name",
                "camd_fuel_type",
                "camd_status",
                "camd_status_date",
                "camd_retire_year",
                "camd_nameplate_capacity",
                "eia_plant_name",
                "eia_state",
                "eia_retire_year",
                "match_type_gen",
                "match_type_boiler",
            ]
        ]
    )

    agg = matched.groupby(key).agg(
        camd_generator_ids=("camd_generator_id", fmt_set),
        eia_plant_ids=("eia_plant_id", fmt_set),
        eia_generator_ids=("eia_generator_id", fmt_set),
        eia_boiler_ids=("eia_boiler_id", fmt_set),
        eia_unit_types=("eia_unit_type", fmt_set),
        eia_fuel_types=("eia_fuel_type", fmt_set),
        eia_nameplate_capacities=("eia_nameplate_capacity", fmt_set),
        years=(
            "report_year",
            lambda s: ", ".join(map(str, sorted(s.dropna().unique()))),
        ),
        n_years=("report_year", "nunique"),
        n_eia_plants=("eia_plant_id", "nunique"),
        n_eia_generators=("eia_generator_id", "nunique"),
        n_eia_boilers=("eia_boiler_id", "nunique"),
        n_eia_unit_types=("eia_unit_type", "nunique"),
        n_eia_fuels=("eia_fuel_type", "nunique"),
    )

    units = latest.join(agg).reset_index()
    units["unit_key"] = (
        units["camd_plant_id"].astype(str) + "|" + units["camd_unit_id"].astype(str)
    )
    # Shuffle so the labelled subset is a representative sample, not the
    # most-complex units first. Fixed seed keeps the order reproducible.
    units = units.sample(frac=1.0, random_state=42).reset_index(drop=True)

    mo.md(f"{len(units):,} distinct units to review (randomized order).")
    return (units,)


@app.function
def next_unreviewed_pos(units, reviewed, start):
    """Index of the first not-yet-reviewed unit at or after ``start``."""
    n = len(units)
    if n == 0:
        return 0
    for offset in range(n):
        i = (start + offset) % n
        if units.iloc[i]["unit_key"] not in reviewed:
            return i
    return start % n


@app.cell
def _state(labels_csv, mo, next_unreviewed_pos, pd, units):
    def load_existing_labels(path):
        if path.exists():
            return pd.read_csv(path).to_dict("records")
        return []

    get_verdicts, set_verdicts = mo.state(load_existing_labels(labels_csv))
    reviewed = {v["unit_key"] for v in get_verdicts()}
    get_pos, set_pos = mo.state(next_unreviewed_pos(units, reviewed, 0))
    return get_pos, get_verdicts, set_pos, set_verdicts


@app.cell
def _current(get_pos, units):
    current = units.iloc[get_pos() % max(len(units), 1)] if len(units) else None
    return (current,)


@app.cell
def _cards(current, get_verdicts, mo):
    def _show(v):
        if v is None:
            return "—"
        if isinstance(v, float):
            if v != v:  # NaN
                return "—"
            if v.is_integer():
                v = int(v)
        s = str(v)
        return "—" if s in ("", "nan", "NaT", "<NA>", "None") else s.replace("|", " / ")

    already = next(
        (v for v in get_verdicts() if v["unit_key"] == current["unit_key"]), None
    )

    def card(title, rows):
        lines = [f"**{title}**", "", "| | |", "|---|---|"]
        lines += [f"| {k} | {v} |" for k, v in rows]
        return mo.md("\n".join(lines))

    epa = card(
        "EPA (CAMD)",
        [
            ("Facility", _show(current["camd_facility_name"])),
            (
                "State / plant ID",
                f"{_show(current['camd_state'])} / {_show(current['camd_plant_id'])}",
            ),
            ("Unit ID", _show(current["camd_unit_id"])),
            ("Generator IDs", _show(current["camd_generator_ids"])),
            ("Fuel type", _show(current["camd_fuel_type"])),
            ("Nameplate (MW)", _show(current["camd_nameplate_capacity"])),
            ("Status", _show(current["camd_status"])),
            ("Status date", _show(current["camd_status_date"])),
        ],
    )
    eia = card(
        "EIA (matched)",
        [
            ("Facility", _show(current["eia_plant_name"])),
            (
                "State / plant IDs",
                f"{_show(current['eia_state'])} / {_show(current['eia_plant_ids'])}",
            ),
            ("Boiler IDs", _show(current["eia_boiler_ids"])),
            ("Generator IDs", _show(current["eia_generator_ids"])),
            ("Fuel types", _show(current["eia_fuel_types"])),
            ("Nameplate (MW)", _show(current["eia_nameplate_capacities"])),
            ("Unit types", _show(current["eia_unit_types"])),
        ],
    )

    status_line = (
        f"Already labelled as **{already['verdict']}**"
        if already
        else "Not yet labelled"
    )
    meta = mo.md(
        "\n".join(
            [
                f"Years seen: **{_show(current['years'])}** · "
                f"EIA plants: {_show(current['n_eia_plants'])} · "
                f"generators: {_show(current['n_eia_generators'])} · "
                f"boilers: {_show(current['n_eia_boilers'])}",
                f"*{status_line}*",
                f"*gen match: {_show(current['match_type_gen'])}*",
                f"*boiler match: {_show(current['match_type_boiler'])}*",
            ]
        )
    )
    mo.vstack([mo.hstack([epa, eia]), meta])
    return (already,)


@app.cell
def _controls(
    current,
    get_pos,
    get_verdicts,
    labels_csv,
    mo,
    next_unreviewed_pos,
    pd,
    set_pos,
    set_verdicts,
    target_labels,
    units,
):
    notes = mo.ui.text(placeholder="Optional note for this record", full_width=True)
    at_cap = len(get_verdicts()) >= target_labels

    def record(verdict):
        note = notes.value.strip() or None
        new_verdicts = get_verdicts() + [
            {
                "unit_key": current["unit_key"],
                "camd_plant_id": current["camd_plant_id"],
                "camd_unit_id": current["camd_unit_id"],
                "camd_facility_name": current["camd_facility_name"],
                "camd_state": current["camd_state"],
                "eia_plant_ids": current["eia_plant_ids"],
                "eia_generator_ids": current["eia_generator_ids"],
                "eia_boiler_ids": current["eia_boiler_ids"],
                "verdict": verdict,
                "years": current["years"],
                "note": note,
                "reviewed_at": pd.Timestamp.now().isoformat(timespec="seconds"),
            }
        ]
        set_verdicts(new_verdicts)
        pd.DataFrame(new_verdicts).to_csv(labels_csv, index=False)
        reviewed = {v["unit_key"] for v in new_verdicts}
        set_pos(lambda p: next_unreviewed_pos(units, reviewed, p + 1))

    def skip(_):
        reviewed = {v["unit_key"] for v in get_verdicts()}
        set_pos(lambda p: next_unreviewed_pos(units, reviewed, p + 1))

    confirm = mo.ui.button(
        label="Confirm match",
        kind="success",
        disabled=at_cap,
        on_click=lambda _: record("match"),
    )
    reject = mo.ui.button(
        label="Not a match",
        kind="danger",
        disabled=at_cap,
        on_click=lambda _: record("reject"),
    )
    skip_btn = mo.ui.button(label="Skip", kind="neutral", on_click=skip)

    cap_note = mo.md(
        f"Target reached ({target_labels} labels). Confirm/reject disabled."
    )
    footer = [cap_note] if at_cap else []
    mo.vstack([mo.hstack([confirm, reject, skip_btn]), *footer, notes])
    return confirm, notes, reject, skip_btn


@app.cell
def _detail_rows(cache, current, mo):
    cols = [
        "report_year",
        "camd_generator_id",
        "camd_fuel_type",
        "camd_nameplate_capacity",
        "camd_status",
        "eia_plant_id",
        "eia_generator_id",
        "eia_boiler_id",
        "eia_unit_type",
        "eia_fuel_type",
        "eia_nameplate_capacity",
        "match_type_gen",
        "match_type_boiler",
    ]
    rows = cache.loc[
        (cache.camd_plant_id == current["camd_plant_id"])
        & (cache.camd_unit_id == current["camd_unit_id"]),
        cols,
    ].sort_values("report_year")
    return (rows,)


@app.cell
def _detail_table(mo, rows):
    mo.ui.table(rows, label="All years for this unit", pagination=False)
    return


@app.cell
def _progress(get_pos, get_verdicts, mo, target_labels, units):
    verdicts = get_verdicts()
    n_match = sum(1 for v in verdicts if v["verdict"] == "match")
    n_reject = sum(1 for v in verdicts if v["verdict"] == "reject")
    pos = get_pos() % max(len(units), 1)
    mo.md(
        f"**Progress**: {len(verdicts)} / {target_labels} labelled "
        f"({n_match} match / {n_reject} reject) · "
        f"{len(units):,} units total · current #{pos + 1}"
    )
    return n_match, n_reject, verdicts


if __name__ == "__main__":
    app.run()
