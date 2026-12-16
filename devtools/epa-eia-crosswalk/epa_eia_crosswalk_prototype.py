# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "marimo>=0.25",
#     "pandas",
#     "requests",
# ]
# ///

"""Interactive prototype for the EPA ⇄ EIA crosswalk.

Builds the deterministic CAMD → EIA crosswalk from EASEY facility data and raw
EIA-860 identifiers, compares it to the previous (FACTS-based) crosswalk, and
drills into unmatched records.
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

    # Make the sibling EASEY module importable regardless of the working directory.
    nb_dir = Path(mo.notebook_dir())
    if str(nb_dir) not in sys.path:
        sys.path.insert(0, str(nb_dir))

    import eia860_raw  # noqa: E402
    import epa_easey  # noqa: E402
    import epa_eia_crosswalk  # noqa: E402

    return epa_easey, epa_eia_crosswalk, eia860_raw, mo, nb_dir, pd, sys


@app.cell
def _title(mo):
    mo.md("""
    # EPA ↔ EIA crosswalk prototype

    1. Pull EPA (CAMD) facility/unit attributes from the EASEY bulk-files API.
    2. Load raw EIA-860 generator and boiler identifiers.
    3. Run the deterministic CAMD → EIA matcher.

    Requires the API key in the `EPA_API_KEY` environment variable.
    """)
    return


@app.cell
def _step1_header(mo):
    mo.md("""
    ## Step 1 — EPA (CAMD) facility data
    """)
    return


@app.cell
def _years(epa_easey, mo):
    files = epa_easey.list_facility_files()
    years = sorted(y for y in files if y >= epa_easey.DEFAULT_START_YEAR)
    mo.md(f"{len(years)} bulk facility files available ({years[0]}–{years[-1]}).")
    return (years,)


@app.cell
def _fetch(epa_easey, mo, years):
    for y in years:
        df = epa_easey.load_or_fetch_facility_attributes(y)
        print(f"{y}: {len(df):,} rows cached")
    frames = {y: epa_easey.load_or_fetch_facility_attributes(y) for y in years}
    return (frames,)


@app.cell
def _summary(frames, mo, pd):
    summary = pd.DataFrame(
        [
            {"year": y, "rows": len(df), "columns": df.shape[1]}
            for y, df in sorted(frames.items())
        ]
    )
    mo.ui.table(summary, label="Cached EPA facility/unit attributes")
    return (summary,)


@app.cell
def _preview(frames, mo):
    latest = max(frames)
    cols = [
        "state",
        "facility_name",
        "facility_id",
        "unit_id",
        "unit_type",
        "primary_fuel_type",
        "operating_status",
        "associated_generators_nameplate_capacity_mwe",
        "year",
    ]
    sample = frames[latest][cols].head(20)
    mo.ui.table(sample, label=f"Sample — {latest}")
    return (sample,)


@app.cell
def _step2_header(mo):
    mo.md("""
    ## Step 2 — Raw EIA-860 identifiers
    """)
    return


@app.cell
def _raw_eia(epa_eia_crosswalk, eia860_raw, mo):
    gens = eia860_raw.load_or_fetch("generator", epa_eia_crosswalk.EIA_YEAR)
    assn = eia860_raw.load_or_fetch("boiler_assn", epa_eia_crosswalk.EIA_YEAR)
    mo.md(
        f"Raw EIA-860 ({epa_eia_crosswalk.EIA_YEAR}): "
        f"**{len(gens):,}** generators, **{len(assn):,}** boiler↔generator rows."
    )
    return assn, gens


@app.cell
def _step3_header(mo):
    mo.md("""
    ## Step 3 — Deterministic crosswalk
    """)
    return


@app.cell
def _toggles(mo):
    reconcile = mo.ui.checkbox(label="Reconcile plants (eGRID crosswalk)", value=True)
    unit_manual = mo.ui.checkbox(
        label="Include unit manual matches/exclusions", value=True
    )
    mo.hstack([reconcile, unit_manual])
    return reconcile, unit_manual


@app.cell
def _build(epa_eia_crosswalk, mo, reconcile, unit_manual):
    crosswalk = epa_eia_crosswalk.build_crosswalk(
        reconcile_plants=reconcile.value,
        include_unit_manual=unit_manual.value,
    )
    mo.md(f"Crosswalk rows: **{len(crosswalk):,}**")
    return (crosswalk,)


@app.cell
def _match_types(crosswalk, mo):
    gen_counts = (
        crosswalk["match_type_gen"]
        .value_counts(dropna=False)
        .rename_axis("match_type_gen")
        .reset_index(name="count")
    )
    boiler_counts = (
        crosswalk["match_type_boiler"]
        .value_counts(dropna=False)
        .rename_axis("match_type_boiler")
        .reset_index(name="count")
    )
    mo.vstack(
        [
            mo.md("**Generator match types**"),
            mo.ui.table(gen_counts, label="match_type_gen", pagination=False),
            mo.md("**Boiler match types**"),
            mo.ui.table(boiler_counts, label="match_type_boiler", pagination=False),
        ]
    )
    return boiler_counts, gen_counts


@app.cell
def _crosswalk_sample(crosswalk, mo):
    crosswalk_cols = [
        "camd_plant_id",
        "camd_unit_id",
        "camd_generator_id",
        "plant_id_eia",
        "generator_id",
        "boiler_id",
        "match_type_gen",
        "match_type_boiler",
    ]
    crosswalk_sample = crosswalk[crosswalk_cols].head(20)
    mo.ui.table(crosswalk_sample, label="Sample matches", pagination=False)
    return (crosswalk_sample,)


@app.cell
def _step4_header(mo):
    mo.md("""
    ## Step 4 — Compare to the previous crosswalk
    """)
    return


@app.cell
def _comparison(epa_eia_crosswalk, crosswalk, mo, pd):
    cmp = epa_eia_crosswalk.compare_to_oracle(crosswalk)
    comparison = pd.DataFrame(
        [
            {"metric": "new crosswalk rows", "value": cmp["new_rows"]},
            {"metric": "old crosswalk rows", "value": cmp["old_rows"]},
            {"metric": "identical (shared)", "value": cmp["shared"]},
            {"metric": "only in new", "value": cmp["only_new"]},
            {"metric": "only in old", "value": cmp["only_old"]},
            {
                "metric": "only in old (excluding unmatched/excluded)",
                "value": cmp["only_old_matched"],
            },
            {"metric": "match_type_gen label diffs", "value": cmp["gen_label_diffs"]},
            {
                "metric": "match_type_boiler label diffs",
                "value": cmp["boiler_label_diffs"],
            },
        ]
    )
    mo.ui.table(comparison, label="Oracle comparison", pagination=False)
    return (comparison,)


@app.cell
def _step5_header(mo):
    mo.md("""
    ## Step 5 — Records not matched by the new crosswalk
    """)
    return


@app.cell
def _unmatched(epa_eia_crosswalk, crosswalk, mo):
    unmatched = epa_eia_crosswalk.unmatched_records(crosswalk)
    n_units = unmatched[["camd_plant_id", "camd_unit_id"]].drop_duplicates().shape[0]
    n_plants = unmatched["camd_plant_id"].nunique()
    mo.md(
        f"**{len(unmatched):,}** unmatched rows · "
        f"**{n_units:,}** distinct units · **{n_plants:,}** plants."
    )
    fuel = (
        unmatched["camd_fuel_type"]
        .value_counts(dropna=False)
        .rename_axis("camd_fuel_type")
        .reset_index(name="count")
    )
    unmatched_cols = [
        "camd_plant_id",
        "camd_unit_id",
        "camd_generator_id",
        "camd_facility_name",
        "camd_fuel_type",
        "camd_nameplate_capacity",
    ]
    unmatched_sample = unmatched[unmatched_cols].head(20)
    mo.vstack(
        [
            mo.md("**Unmatched by fuel type**"),
            mo.ui.table(fuel, label="fuel type", pagination=False),
            mo.md("**Unmatched sample**"),
            mo.ui.table(unmatched_sample, label="unmatched", pagination=False),
        ]
    )
    return (unmatched,)


if __name__ == "__main__":
    app.run()
