===============================================================================
PUDL ID Mapping
===============================================================================

FERC-EIA Entity Mapping
=======================

The Status of FERC 1 and EIA IDs
--------------------------------

Many of the same utilities are reporting data to FERC and EIA, but there is no official
crosswalk file or universal ID to connect the records and obtain information from both
sources in one table. The EIA assigns their own IDs to distinguish the utilities and
plants that report to them over time. These IDs are useful for parsing EIA data, but
they are not connected to utility and plant data reported by FERC. FERC Form 1 uses a
respondent ID to keep track of utilities, but it does not have an ID system in place to
keep track of unique plants or records over time.

Why is this significant? Without plant IDs, you can't track plant characteristics over
time. Without shared plant IDs, you can't develop a holistic understanding of individual
plants based on the data they report to different entities. Linking the financial
information from FERC 1 with the operational data from EIA923 and EIA860 for instance
helps us cultivate a more complete picture of the marginal cost of electricity.

PUDL IDs
--------

To make the data from FERC 1 and EIA more usable and interchangeable, we have developed
universal ``plant_id_pudl`` and ``utility_id_pudl`` values that are the same across
datasets. The plant IDs are assigned via a manual mapping process that is codified in a
spreadsheet located at ``pudl/package_data/glue/pudl_id_mapping.xlsx``. The utility IDs
are assigned in a CSV located at ``pudl/package_data/glue/utility_id_pudl.csv``.
These maps contain all unique plant and utility names reported to FERC and EIA from the
oldest to the newest year of data we've collected for each data source.

We assign plant and utility PUDL IDs to each record first by giving each record a
unique ID and then by identifying and fixing records that should share an ID. See below
for more detailed instructions.

Plants, as defined by this mapping process, are considered co-located generation assets.
Records that have the same ``plant_id_eia`` should also have the same ``plant_id_pudl``.

.. warning::
    PUDL IDs should **never** be hard-coded into any analysis or transformation functions as
    they may come to represent different plants or utilities as new records are added
    and mapped.

PUDL IDs are not static. They identify unique plants/utilities in a given iteration of
the data, but they may not remain exactly the same over time. The spreadsheet assigns
``plant_id_pudl``'s based on a record's position in the spreadsheet, so if you change
the PUDL ID of a record in the middle, it will change the PUDL ID of all those below it
(unless they are referencing a PUDL ID that already exists).

.. warning::
    No more than one person should ever update the PUDL ID mapping spreadsheet at a
    time. Two people updating PUDL IDs simultaneously will lead to discrepancies in the
    PUDL ID values.

The :mod:`pudl.glue.ferc1_eia` module is where most of the ID coordination happens
after the records are manually mapped. It also contains the functions that determine
whether plants/utilities have or haven't been mapped.


FERC1 Utility IDs
-----------------

The FERC1 data source is actually a nesting doll of two data sources. Before 2021, the
FERC1 was reported as a FoxPro database DBF. 2021 and on, FERC1 is reported in XBRL
files. The DBF and XBRL data do not share IDs for the reporting utilities. DBF reports
utility respondents with ``respondent_id``'s while XBRL reports utility respondents
with ``entity_id``'s, which we rename to ``utility_id_ferc1_dbf`` and
``utility_id_ferc1_xbrl``. We needed a way to link these disparate IDs, so we created
``utility_id_ferc1``. These IDs are assigned and stored in
``pudl/package_data/glue/utility_id_ferc1.csv``.

.. warning::
    When there are new FERC1 utilities to be mapped, you will probably need to map the
    utility ID's before the tables will be able to be transformed because the
    PUDL-assigned utility ID is used as a merge key.

.. warning::
    To fully map the FERC1 utilities you'll need to run the unmapped IDs
    check - documented below - twice because there are two layers of ID's as
    described above.

Checking for Unmapped Records
-----------------------------

With every new year of data comes the possibility of new plants and utilities.
:mod:`pudl.dagster.assets.core.unmapped_ids` defines a set of normal Dagster assets
(``missing_plant_id_pudl_in_plants_ferc1``, ``missing_plants_in_plants_eia``,
``missing_utility_id_eia_in_utilities_eia``, etc.) that identify plants and utilities
which exist in the FERC 1 and EIA data but do not yet appear in the stored ID maps.
These assets run as part of every ETL, and a blocking asset check fails the run if any
of them contain rows -- so an ETL run failing one of these checks is usually your first
signal that new plants or utilities need to be mapped.

Materializing just these assets and their upstream dependencies is much faster than
running the full ETL:

.. code-block:: console

    $ pixi run unmapped-ids

The ``unmapped_ids`` job (see :mod:`pudl.dagster.jobs`) selects the
``core_unmapped_ids`` asset group and everything upstream of it. That includes the FERC
1 DBF and XBRL SQLite assets, which are only rebuilt if the existing DBs are stale (e.g.
after switching to a new FERC 1 archive in ``zenodo_dois.yml``).

Each asset is written out as a CSV under ``$PUDL_OUTPUT`` (e.g.
``$PUDL_OUTPUT/missing_plants_in_plants_ferc1.csv``), so the results of every nightly
build are also available for download from the gcloud builds.catalyst.coop bucket
without having to run anything locally.

Assigning PUDL IDs to Unmapped Records
--------------------------------------

Here comes the manually intensive part of the process! Now we must ensure that 1) every
record gets assigned a PUDL ID and 2) that records pertaining to the same plant have the
same PUDL ID.

.. warning::
    The ordering of the rows in the mapping spreadsheet is important. **YOU MUST NOT
    SORT THE PUDL ID MAPPING SPREADSHEET**, as it will change the values of many
    assigned IDs. If you need to view only a subset of the data in the sheet for ease of
    mapping you can filter it.

Mapping Plants
^^^^^^^^^^^^^^

The ``missing_plant_id_in_plants_ferc1/eia.csv`` files should display basic plant
information such as the facility name, utility name, and capacity. We show capacity here
so that we can prioritize which plants to map. The larger the capacity, the more
important it is to get it mapped. Sort the records by capacity so the highest priority
records at the top.

From the FERC and EIA unmapped plants spreadsheets, copy the ``plant_id_eia`` (only in
EIA), ``plant_name_ferc1/eia``, ``utility_id_ferc1/eia``, and ``utility_name_ferc1/eia``
columns and paste them at the bottom of the corresponding columns in the plants tab of
the ``pudl_id_mapping.xlsx`` spreadsheet. Next drag the auto-incrementing formula in the
``plant_id_pudl`` column and the naming formula in the ``plant_name_pudl`` column so
that all new records are automatically assigned PUDL plant names and unique PUDL IDs.
You should also drag the ``find_plant_id_eia_matches`` formula down, which we'll use in
the next step.

In previous iterations of the spreadsheet, matching FERC and EIA records were placed in
the same row with the FERC version in the FERC columns and the EIA version in the EIA
columns. This is not necessary. As long as matching FERC and EIA records (and same-plant
records within a data source) have the same PUDL ID in the ``plant_id_pudl`` column,
you’re good to go!

Linking FERC1-EIA Records
#########################

Now that all of the unmapped plants have been added to the spreadsheet and given an ID,
we need to check whether they should actually be linked to, and share PUDL IDS with,
another record. Because utilities may spell plant names differently year to year (EX:
``La Cygne`` and ``lacygne``) or report subcomponents of a single plant (EX: ``Hancock``
and ``Hancock Peaker``), it is not uncommon for multiple records to share a PUDL ID. As
mentioned above, plants with the same EIA ID should also have the same PUDL ID. The cell
formula that assigns PUDL IDs does not account for this, but there is a column,
``find_plant_id_eia_matches``, in the ``pudl_id_mapping`` spreadsheet that will look for
past instances of the same ``plant_id_eia``. If you haven't already, drag this formula
down so that it checks all the new records. If it finds a match, update the newer record
to have the same PUDL ID.

.. note::
    To save time, we’re only linking plants with a capacity of 5 MW or higher. Because
    you sorted the records by capacity, this should be easy. Just look at the unmapped
    plants csv for the first plant under 5 MW and everything below that can remain
    unlinked.

For each new record, search the ``pudl_id_mapping`` spreadsheet for a piece of the
plant name string (e.g. for ``chenango solar``, you could search for ``chen``,
or ``chenan``). If the new records you're mapping come from FERC, look for matches
in the ``plant_name_eia`` column (and vice versa for EIA). Searching
for a piece can help catch misspellings in the plant name, which are more common
in the FERC records. You can also use the ``devtools/pudl_id_mapping_help.ipynb``
notebook to speed up this process.

* **If co-located EIA plants have distinct EIA plant IDs and no FERC 1 plant:**
  they should *not* be lumped under a single PUDL Plant ID, as that artificially reduces
  the granularity of data without providing any additional linkage to other datasets.
* **If a record has the same plant and utility name as another record:**
  assign it the same PUDL ID as the other record **by reference** to the cell in which
  the first instance of that PUDL ID appears. **Never simply enter the PUDL ID as a
  number**, as it will not update automatically when IDs change due to re-mapping or
  other alterations. If the new plant name is similar in that it’s a different unit or a
  part of a facility that uses a different fuel type (e.g.  ``Conemaugh (Steam)`` and
  ``Conemaugh (CT)``, they should still share the same PUDL ID. That’s because
  co-located fossil-fueled generators are considered parts of the same plant.
* **If the plant name looks similar but there are discrepancies:**
  such as different operators (e.g. a facility ``keystone`` with operators ``baltimore
  gas and electric`` and ``atlantic gas and electric``), then it’s best to look at the
  capacity first to see if the facilities are the same. If that’s indeterminate, you can
  Google the plant to see if it has the same location or if there is ownership or
  construction history that helps determine if the facilities are the same or
  co-located. Once you've run the ETL, you can also look at the PUDL
  ``plants_eia860`` and ``plants_all_ferc1`` tables to compare the records'
  location information.

Mapping Utilities
^^^^^^^^^^^^^^^^^

Both FERC and EIA have utility IDs, so we’re fairly confident that they don’t require
intra-dataset mapping. For this reason, we only focus on connecting utilities between
datasets.

Linking FERC1-EIA Records
#########################

.. note::
    The following section needs to be updated to include new steps for mapping FERC1
    XBRL utilities with DBF utilities.

Copy the information output to the ``missing_utility_id_in_utilities_eia/ferc1.csv``
files and paste it in the appropriate columns at the bottom of the
``utility_id_pudl.csv``  sheet. Note that FERC 1 utility information goes in the
left-hand columns and EIA utility information goes in the right-hand columns.

Next, you'll have to manually assign ``utility_id_pudl`` values to each row. There is no
formula you can drag down, so just find the largest ``utility_id_pudl`` and create new
values incrementing from there.

Next, run the auto-matching script to automatically match utilities with identical
names (after some light cleaning to remove variations in Inc. vs Incorporated, etc.).
To test this match without overwriting the existing matching spreadsheet, run:

.. code-block:: console

    $ pixi run auto_match_utilities --test-run

The console will output information about the number of matches made, which utilities
are mapped to more than one ID, and which warrant additional manual review. Once you
are satisfied with the proposed changes, run:

.. code-block:: console

    $ pixi run auto_match_utilities

Make sure to save the file when you're done!


Testing Newly Mapped Records
----------------------------

Before you integrate these newly mapped records into the PUDL database, rematerialize
the unmapped-IDs assets described above to make sure you've covered all of the unmapped
entities -- each asset check should now pass with zero unmapped IDs.

Integrating Newly Mapped Records into PUDL
------------------------------------------

Once you’ve successfully mapped all unmapped PUDL IDs, you’ll want to rerun the ETL!
This ensures that the newly mapped IDs get integrated into the PUDL database and output
tables that folks are using. Make sure to tell everyone else to do so as well so that
you can all use the newly mapped PUDL IDs. But first, make sure to head back to the
:doc:`existing_data_updates` page to wrap up the validation tests!

EIA-EPA Entity Mapping
=======================

EIA and EPA units are mapped through a crosswalk produced by methods derived from
the EPA. See :doc:`../data_sources/epacems` for more details on the distinction
between EPA and EIA units, and :doc:`../data_sources/epacamd_eia` for details on
the crosswalk itself.

Annual coverage via backfilling and forward-filling
----------------------------------------------------

The crosswalk-matching code isn't simply run once -- PUDL re-runs it against each
new year of EIA-860/923 data as that data is integrated, so
:ref:`core_epa__assn_eia_epacamd` natively covers only the years that reprocessing
has been run for so far (currently 2018-2024), not the full span of years EIA-860
and EPA CEMS both report data for.

To make the crosswalk usable for every one of those years (currently 2001-2025, see
:func:`pudl.dagster.assets.core.glue._crosswalk_report_years`), years outside the
native range are backfilled/forward-filled: years before the earliest native year
reuse that year's matches, and years after the latest native year reuse its matches.
The native years themselves are left completely unchanged, including any genuine
differences within them -- for example, ``plant_id_epa`` 63628's EIA plant ID changed
from 2953 to 63628 between the 2018 and 2019 runs of EPA's crosswalk-matching code,
and that split is preserved rather than collapsed to a single answer. See
:func:`pudl.dagster.assets.core.glue._backfill_and_forward_fill_report_years` for the
implementation.

:ref:`core_epa__assn_eia_epacamd_subplant_ids`, by contrast, has no ``report_year``
column at all: its ``subplant_id`` assignments don't vary by year. The subplant graph
is built once from a single, year-agnostic collapse of the crosswalk
(:func:`pudl.dagster.assets.core.glue._core_epa__assn_eia_epacamd_unique`), rather than
rebuilt independently per year. Rebuilding it per year was tested directly against
production data and found to renumber subplants that have no real year-to-year change
of their own: ``subplant_id`` is assigned relative to the *full* set of subplants
:func:`pudl.dagster.assets.core.glue.make_subplant_ids` sees at a plant in a given
year, so adding, removing, or reassigning any one subplant at a plant shifts every
other subplant's number at that same plant, even one with no real change at all.

This creates a known, narrow gap: a unit whose crosswalk mapping genuinely points to a
different ``plant_id_eia`` in different eras (see
:func:`pudl.dagster.assets.core.glue._core_epa__assn_eia_epacamd_unique`'s conflict
resolution) is grouped, in the subplant ID table, under only one of its plant
assignments -- not whichever one actually applied in a given year. Code that needs the
correct ``plant_id_eia`` for a specific year should join against
:ref:`core_epa__assn_eia_epacamd` directly, as described above, rather than relying on
the subplant ID table's grouping for that purpose.

:ref:`core_epacems__hourly_emissions` and :ref:`core_epamats__hourly_emissions`, by
contrast, each join against the one report year's own slice of
:ref:`core_epa__assn_eia_epacamd` that actually applies to that dataset-year, so the
genuine year-to-year differences described above are preserved downstream instead of
being collapsed to a single mapping. See
:func:`pudl.transform.epacems._crosswalk_for_report_year`.

Stable, age-based subplant_id ordering
----------------------------------------------------

Within each ``plant_id_eia``, ``subplant_id`` is assigned by graph analysis: EPA
emissions units, EIA generators, and EIA-860 boiler-generator ``unit_id_pudl``
groupings are treated as nodes in a graph, and each connected component becomes one
subplant (see :func:`pudl.dagster.assets.core.glue.make_subplant_ids`). Subplants are
numbered within each plant from oldest to newest generator, rather than in whatever
order graph construction happens to discover them in. A component's age key is each
member generator's best-available in-service date -- operating date, falling back to
retirement date and then original planned operating date -- with EIA-860's earliest
report date for the generator as a tiebreaker; a component with no EIA generator
match at all (a CEMS-only emissions unit) sorts last within its plant, since it has
no age data. See :func:`pudl.dagster.assets.core.glue._generator_age_keys` and
:func:`pudl.dagster.assets.core.glue._subplant_ids_from_prepped_crosswalk`.

This matters because graph-discovery order tracks the crosswalk's row order through
several outer merges -- an accident of upstream processing, not a property of the
plant -- so without age-based ordering, an unrelated change to input row order or
shape could silently renumber a plant's subplants with no change to the plant itself.
Age-based ordering doesn't make ``subplant_id`` fully stable across PUDL releases: the
crosswalk itself can improve, e.g. by discovering that two previously-separate
subplants are actually connected via a shared ``unit_id_pudl``, which still renumbers
them (keeping the older of the two original subplants' id) -- only that unrelated
data changes and input ordering don't cause renumbering on their own.

Manual override table
----------------------------------------------------

The automated crosswalk has known gaps and errors that can't be fixed by better
matching logic alone: cases EPA's crosswalk-matching code never covers at all (e.g.
whole combined-cycle blocks with no row), and cases it maps to the wrong EIA
generator. :func:`pudl.dagster.assets.core.glue._apply_manual_overrides` layers a
small, reviewed override table on top of the automated crosswalk to correct these,
seeded from `Open Grid Emissions
<https://github.com/singularity-energy/open-grid-emissions>`__'s own long-maintained
crosswalk corrections (see :issue:`5776`). It replaces an older one-off hardcoded fix
for a single plant (``plant_id_epa`` 55248), which is now expressed the same way as
any other correction: a time-bounded deletion/addition pair in the table below.

File format
^^^^^^^^^^^

The override table lives at
``src/pudl/package_data/glue/epa_eia_crosswalk_manual.csv``, with one row per
corrected edge per applicable time range:

``plant_id_epa``, ``emissions_unit_id_epa``, ``plant_id_eia``, ``generator_id``
    The edge being added or removed, in the same terms as
    :ref:`core_epa__assn_eia_epacamd`.
``mapping_type``
    Either ``"addition"`` (the edge belongs in the crosswalk, but automated matching
    misses it) or ``"deletion"`` (automated matching produces this edge, but it's
    wrong). There is no separate "correction" type: replacing one EIA generator with
    another is expressed as one deletion row for the wrong edge plus one addition row
    for the right one, both bounded to the same years. Keeping the table purely
    additive/subtractive this way means an addition row never silently drops some
    other edge that automated got right for the same unit -- see
    :func:`pudl.dagster.assets.core.glue._assert_no_unresolved_conflicts` below.
``start_year``, ``end_year``
    The inclusive range of ``report_year`` values the row applies to. Either or
    both may be blank: a blank ``start_year`` means "since the earliest year the
    crosswalk covers," a blank ``end_year`` means "through the latest year" (an
    open-ended correction that keeps applying to every future year too, not just
    the ones that existed when the row was written), and both blank means every
    year. A few concrete situations, drawn from the table's actual rows:

    * **An edge that holds for the whole crosswalk:** leave both blank, e.g. EPA
      unit (``plant_id_epa`` 147, ``emissions_unit_id_epa`` ``K-1``) always maps
      to (``plant_id_eia`` 147, ``generator_id`` ``KY1``).
    * **One EPA unit legitimately mapping to more than one EIA generator at
      once:** give every row the same bounds. EPA unit (613, ``PFL7A``) maps to
      both (613, ``7GT1``) and (613, ``ST7``) for 2021 and earlier -- a
      combustion turbine and the steam turbine it shares with a sibling unit --
      so both addition rows are bounded ``end_year=2021``. Identical bounds
      across rows for the same unit is how the validation checks (see below)
      tell this apart from an unresolved, ambiguous transition.
    * **A mapping that changes from one EIA generator to another:** use two
      addition rows whose bounds are contiguous -- the first row's
      ``end_year`` is exactly one less than the second row's ``start_year``,
      with neither bound left blank at that boundary. EPA unit (1571,
      ``SMECO``) maps to (1571, ``SGT1``) through 2016 (``end_year=2016``),
      then to (61890, ``SGT1``) from 2017 onward (``start_year=2017``,
      ``end_year`` blank), matching EIA-860's record of that generator moving
      between plants.
      :func:`pudl.dagster.assets.core.glue._assert_no_ambiguous_target_transitions`
      enforces that these bounds tile the timeline with no gap or overlap.
    * **A correction only needed until automated matching catches up:** bound
      the row to just the years it's needed, and leave later years alone
      rather than adding a redundant row. EPA unit (1010, unit ``1``) is
      corrected to map to ``plant_id_eia`` 57842 only for 2011-2016
      (``start_year=2011``, ``end_year=2016``); EPA's own crosswalk gets that
      mapping right again starting in 2017, so no override row covers that
      year or any year after it.
``author``, ``last_updated``, ``notes``
    Provenance for the row -- who reviewed it, when, and why -- so a future reviewer
    isn't left re-deriving the reasoning from scratch.

Adding or editing an override
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

**1)** Add or edit a row in
``src/pudl/package_data/glue/epa_eia_crosswalk_manual.csv``, following the column
semantics above. A correction -- replacing one target with another -- needs two
rows: a ``"deletion"`` for the wrong edge and an ``"addition"`` for the right one,
both bounded to the same years. Fill in ``author``, ``last_updated``, and ``notes``
with how you confirmed the edge (e.g. a CAMPD facility page, an EIA-860 filing, or a
traced ``plant_id_eia`` change), so a future reviewer doesn't have to redo your
research.

**2)** Materialize the crosswalk tables to run your edit through both validation
check groups and see its effect downstream:

.. code-block:: console

    $ pixi run dg launch --assets "core_epa__assn_eia_epacamd,core_epa__assn_eia_epacamd_subplant_ids" --config src/pudl/package_data/settings/dg_full.yml

A bad row fails loudly here, naming the exact row(s) and the rule they broke (see
Validation, below) -- fix it and re-run until it passes.

**3)** If your edit changes row counts -- closing a coverage gap or adding
previously-missing generators, for example -- regenerate the row count expectations
so ``dbt_helper validate`` doesn't flag the change as unexpected:

.. code-block:: console

    $ pixi run dbt_helper update-tables core_epa__assn_eia_epacamd core_epa__assn_eia_epacamd_subplant_ids --row-counts --no-schema --clobber

Validation
^^^^^^^^^^

Because this table is hand-maintained, two groups of checks run every time it's read
(:func:`pudl.dagster.assets.core.glue._read_manual_epacamd_eia_crosswalk`), raising
``AssertionError`` immediately rather than letting a bad row silently corrupt the
crosswalk:

* :func:`pudl.dagster.assets.core.glue._validate_manual_overrides_schema` checks the
  table's own internal consistency: no exact duplicate rows; no reversed
  ``start_year``/``end_year`` bounds; no two rows declaring the same edge with the
  same ``mapping_type`` over overlapping years (an ambiguous duplicate); no row
  adding an edge that another row deletes over overlapping years (a
  self-contradiction); and, when an EPA unit's addition-row targets change over
  time, that the distinct year-ranges those targets cover tile the timeline
  cleanly, with no gap or overlap at a transition between them.
* :func:`pudl.dagster.assets.core.glue._validate_manual_overrides_against_crosswalk`
  checks the table against the automated crosswalk it corrects: no addition row
  that's already fully redundant with what automated produces for every applicable
  year (it isn't correcting anything, so it should be removed); no deletion row
  that's a no-op (automated never produces that edge in the first place); and no
  addition row that leaves some other automated edge for the same unit unaccounted
  for, unless a deletion row removes it, a sibling addition row also declares it (a
  unit that legitimately maps to more than one EIA generator, e.g. a shared steam
  turbine), or it matches the crosswalk's latest-year mapping -- read as a
  deliberate decision to let the old and new mapping coexist going forward, rather
  than an unreviewed leftover.

Closing coverage gaps
^^^^^^^^^^^^^^^^^^^^^

Some EPA CEMS units have no automated match at all, so
:ref:`core_epa__assn_eia_epacamd_subplant_ids` has no way to connect their emissions
to any EIA generator. The override table's addition rows close these gaps the same
way they correct mismatches -- as of this table's current content, every EPA unit
EPA CEMS reports has at least one match, resolving a previously known 105-unit
coverage gap (see :issue:`5776`).
