"""Check the compiled FERC schedule indexes against the raw FERC databases.

The table names in ``package_data/fercN/schedules.json`` come from the raw FERC XBRL
and DBF datapackages.
(The PUDL table names are checked in ``tests/unit/metadata/ferc_schedules_test.py``.)
The fast ETL extracts only Forms 1 and 714, so the other forms are checked only in the
nightly builds.
"""

import json
import warnings
from typing import Literal

import pytest

import pudl
from pudl.metadata.ferc import FERC_FORMS
from pudl.metadata.ferc.schedules import unplaced_tables
from pudl.settings import FercForm, GlobalDataConfig

SOURCES = [
    *[(form, "xbrl") for form in FERC_FORMS],
    *[(form, "dbf") for form in FERC_FORMS if form != "714"],
]


@pytest.mark.parametrize(("form", "data_format"), SOURCES)
def test_raw_tables_match_datapackage(
    prebuilt_outputs,
    global_data_config: GlobalDataConfig,
    pudl_test_paths,
    form: str,
    data_format: Literal["dbf", "xbrl"],
) -> None:
    """Schedules name only tables in the raw database, and all of them.

    A new table fails the test for Forms 1 and 714, whose new data is integrated by
    hand. It is only a warning for the other forms, whose DOIs are updated by a bot.
    """
    source = f"ferc{form}"
    assert global_data_config.ferc_to_sqlite is not None
    if not global_data_config.ferc_to_sqlite.get_dataset_years(
        dataset=FercForm(int(form)), data_format=data_format
    ):
        pytest.skip(f"This ETL run does not extract {source} {data_format} data.")
    # Not the descriptor in the Parquet directory, which the compiler reads and which
    # lists the same tables: it isn't downloaded when the ETL reuses a nightly build.
    descriptor = (
        pudl_test_paths.pudl_output / f"{source}_{data_format}_datapackage.json"
    )
    resources = json.loads(descriptor.read_text(encoding="utf-8"))["resources"]
    schedules = json.loads(
        (pudl.PUDL_PACKAGE_DATA_PATH / source / "schedules.json").read_text(
            encoding="utf-8"
        )
    )["schedules"]
    names = {resource["name"] for resource in resources}
    listed = {table for s in schedules for table in s[f"{data_format}_tables"]}
    assert listed
    assert listed <= names
    if unplaced := unplaced_tables(names, schedules):
        message = f"Recompile the {source} schedules, which lack: {unplaced}"
        assert form not in ("1", "714"), message
        warnings.warn(message, stacklevel=1)
