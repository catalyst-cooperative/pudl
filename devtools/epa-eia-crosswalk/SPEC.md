# EPA ⇄ EIA crosswalk — static port specification

A precise spec for re-implementing the deterministic EPA (CAMD) → EIA power-plant
crosswalk in Python, replacing the deprecated FACT API with EASEY bulk data. This is
the **static** variant: a single CAMD unit universe (reconstructed by unioning EASEY's
yearly snapshots), matching against one EIA-860 vintage.

Source of truth: `r-epa-eia-crosswalk.Rmd` (the upstream crosswalk's R code).

## 1. Goal and scope

Reproduce the upstream crosswalk's deterministic matching and emit the same 7-column
output PUDL consumes for `core_epa__assn_eia_epacamd`:

```
plant_id_epa  emissions_unit_id_epa  generator_id_epa
plant_id_eia  boiler_id              generator_id
```

(plus `report_year`, added downstream by PUDL).

**In scope:** plant-ID reconciliation, Step 1 (generator match), Step 2 (boiler match),
Step 3 (assembly), unmatched-CAMD handling.

**Out of scope (deferred):** unit manual matches / exclusions, NEEDS IDs, FRS IDs,
descriptive enrichment columns (facility name, fuel, nameplate, status — PUDL drops
them all).

## 2. Constants

| name | value | notes |
|---|---|---|
| `eia_860_year` | latest available (e.g. 2024) | EIA data vintage |
| `earliest_retirement_year` | **2010** | units retired before 2010 are excluded |

## 3. Inputs

### 3.1 CAMD side (from EASEY bulk)

Build one CAMD unit table at `(plant_id_epa, unit_id, generator_id)` granularity from
`facility-{year}.csv`, unioned over years **2010..`eia_860_year`** for the static
universe (retired units drop out of later snapshots; pre-2010 retirees are naturally
absent from 2010+ files).

FACT → EASEY field mapping:

| crosswalk (FACT) | EASEY `facilities/attributes` field | notes |
|---|---|---|
| `orisCode` | `facility_id` | ORIS = `plant_id_epa` |
| `name` | `facility_name` | descriptor |
| `state.abbrev` | `state` | descriptor |
| `geographicLocation.{lat,lon}` | `latitude`, `longitude` | descriptor |
| `unit.unitId` | `unit_id` | `emissions_unit_id_epa` |
| `unit.status` | `operating_status` | "Operating"/"Retired"/"Long-term Cold Storage" → OPR/RET/LTCS |
| `unit.statusDate` | — (absent) | see §7 |
| `generator.generatorId` | parse `associated_generators_nameplate_capacity_mwe` | `generator_id_epa` |
| `generator.nameplateCapacity` | same string | descriptor |
| `fuel.fuelDesc` (primary) | `primary_fuel_type` | descriptor |

The generator/nameplate field must be parsed: `"A1ST (191.8), A1CT (170.1)"` →
`[("A1ST", 191.8), ("A1CT", 170.1)]`; also handle single `"1 (153.1)"`, null, and empty.

### 3.2 EIA side (from PUDL)

- **Generators** — `core_eia860__scd_generators`, one record per
  `(plant_id_eia, generator_id, report_date)`, including operating **and** retired
  (retirement year ≥ 2010). Fields: `plant_id_eia`, `plant_name_eia`, `state`,
  `generator_id`, `prime_mover_code` (= unit type), `capacity_mw` (= nameplate),
  `energy_source_code_1` (= fuel), retirement year.
- **Boiler-generator association** (the Rmd's `6_1_EnviroAssoc`) —
  `core_eia860__assn_boiler_generator`: `plant_id_eia`, `generator_id`, `boiler_id`.

**Renewable filter:** exclude prime movers `BA, CE, CP, FC, FW, HA, HY, PS, PV, WS, WT`.

### 3.3 Plant-ID reconciliation

`src/pudl/package_data/glue/epa_eia_plant_id_crosswalk.csv` (23 rows). For every EIA
generator/boiler row, if `plant_id_eia` is in the table, set
`MOD_EIA_PLANT_ID = plant_id_epa` (the ORIS from the table); otherwise
`MOD_EIA_PLANT_ID = plant_id_eia`. Set `PLANT_ID_CHANGE_FLAG = (plant_id_eia != MOD_EIA_PLANT_ID)`.

Note the direction: eGRID maps *EIA plant code → CAMD ORIS*; the join later keys on
`CAMD_PLANT_ID == MOD_EIA_PLANT_ID`.

## 4. ID modifier functions (exact semantics)

Each sub-step applies **exactly one** modifier to the **original** identifier (they are
not chained); the result is written to the `MOD_*` column and used only as the join key.

1. `special_char(x)` = uppercase, then delete every non-word character
   (`\W` in R's ICU regex ⇒ keep `[A-Za-z0-9_]`). E.g. `un14→UN14`, `CT 2A→CT2A`,
   `CT-1→CT1`.
2. `to_numeric(x)` = if `x` parses as a number, return `as.character(as.numeric(x))`
   (canonical numeric string: strip leading zeros, drop trailing `.0`); else return `x`
   unchanged. E.g. `002→2`, `2→2`, `ABC1→ABC1`. Result stays a *string*.
3. `leading_letters(x)` = if `x` ends in digits, return those digits canonicalized as
   in (2); else if `x` ends in digits+letters, return that trailing `digits letters`
   substring; else return `x` unchanged. E.g. `CT1A→1A`, `SGT1→1`, `GEN1A→1A`,
   `123ABC→123ABC`, `No 5→5`.

### 4.1 Implementation risks to keep an eye on

- Python `re` must emulate R `stringr`'s ICU `\W` on the exact input bytes.
- `as.character(as.numeric(x))` float formatting must match R for any decimal IDs
  (rare; generator IDs are typically short ints or `NNX`).
- These two are why §8 (oracle diff) is mandatory, not optional.

## 5. Matching pipeline

CAMD identity for matching is the triple `(CAMD_PLANT_ID, CAMD_UNIT_ID, CAMD_GENERATOR_ID)`.
Both steps operate on the *unmatched remainder* from the prior step/sub-step.

### Step 1 — match CAMD → EIA generators (`3_1_Generator`)

Join keys: `(CAMD_PLANT_ID = MOD_EIA_PLANT_ID, MOD_CAMD_GENERATOR_ID = MOD_EIA_GENERATOR_ID)`.

* **1a** exact: `MOD_*` = original identifiers.
* **1b** `special_char` on `MOD_CAMD_GENERATOR_ID` and `MOD_EIA_GENERATOR_ID`.
* **1c** `to_numeric` on both generator-ID fields.
* **1d** `leading_letters` on both generator-ID fields.

### Step 2 — match CAMD → EIA boilers (`6_1_EnviroAssoc`)

Join keys: `(CAMD_PLANT_ID = MOD_EIA_PLANT_ID, MOD_CAMD_UNIT_ID = MOD_EIA_BOILER_ID,
MOD_CAMD_GENERATOR_ID = MOD_EIA_GENERATOR_ID)`. CAMD `unit_id` corresponds to EIA
`boiler_id` (the combustion unit).

* **2a** exact · **2b** `special_char` · **2c** `to_numeric` · **2d** `leading_letters`
  — applied to `(MOD_CAMD_UNIT_ID, MOD_CAMD_GENERATOR_ID)` and
  `(MOD_EIA_BOILER_ID, MOD_EIA_GENERATOR_ID)` together.

(Steps 1 and 2 run **independently**; each against the full unmatched set.)

### Step 3 — assemble

1. Left-join Step-1 (generator) matches with Step-2 (boiler) matches on
   `(CAMD_PLANT_ID, CAMD_UNIT_ID, CAMD_GENERATOR_ID, EIA_PLANT_ID, EIA_GENERATOR_ID)`,
   pulling in `EIA_BOILER_ID` from Step 2.
2. `MATCH_TYPE_GEN` = Step-1 label; `MATCH_TYPE_BOILER` = Step-2 label.
3. Append any CAMD triples that matched in **no** step with
   `MATCH_TYPE_GEN = MATCH_TYPE_BOILER = "CAMD Unmatched"` (EIA IDs null).

One CAMD triple can yield multiple output rows (rare: one CAMD generator maps to
several EIA boilers, e.g. `PB1,RF1,PB2,RF2`); keep all rows — PUDL de-dups downstream.

## 6. Output

Emit the full 33-column crosswalk if fidelity matters for diffing, but the **contract**
for PUDL is these 7 (mapping to the old CSV columns):

| output | old CSV column |
|---|---|
| `plant_id_epa` | `CAMD_PLANT_ID` |
| `emissions_unit_id_epa` | `CAMD_UNIT_ID` |
| `generator_id_epa` | `CAMD_GENERATOR_ID` |
| `plant_id_eia` | `EIA_PLANT_ID` |
| `boiler_id` | `EIA_BOILER_ID` |
| `generator_id` | `EIA_GENERATOR_ID` |
| (report_year via PUDL) | — |

`MATCH_TYPE_GEN` / `MATCH_TYPE_BOILER` should also be retained for the diff and future
debugging, even though PUDL drops them.

## 7. Open decisions / risks

1. **`statusDate` is absent from EASEY.** The old FACT filter
   `(OPR & statusDate ≤ eia_year-end) | ({RET,LTCS} & statusDate ≥ 2010-01-01)` is
   reproduced by the snapshot-union trick instead of an explicit date. Confirm this is
   acceptable (it is the working hypothesis; see §8).
2. **`operating_status` text → OPR/RET/LTCS mapping** must be pinned (descriptor only,
   since PUDL drops status).
3. **Generator-ID list parity** — verify EASEY's parsed `associated_generators…` equals
   the old FACTS `generatorId` set, wholistically, before trusting matches.
4. **EIA ID cleaning parity** — PUDL strips leading zeros on `generator_id`/`boiler_id`/
   unit IDs; confirm that matches the crosswalk's `to_numeric`/`leading_letters`
   behavior on the EIA side (the crosswalk keeps raw IDs and normalizes via `MOD_`).
   Decide: apply crosswalk modifiers to PUDL's cleaned IDs, or map PUDL IDs to raw form.
5. **Which EIA-860 vintage** for the static port (one year vs. a chosen reference year).

## 8. Verification (required)

Diff our 7-column output against the old `epa_eia_crosswalk.csv` for an overlapping
reference year (e.g. 2024), partitioned by `MATCH_TYPE`. Reconcile **every** difference
before classifying the port as faithful:

- exact-match rows should agree 100%;
- `special_char`/`to_numeric`/`leading_letters` rows expose regex/canonicalization drift;
- `CAMD Unmatched` rows expose universe-filter divergence (the `statusDate` question).

Only after parity, layer on the deferred pieces (manual matches, per-year snapshots).
