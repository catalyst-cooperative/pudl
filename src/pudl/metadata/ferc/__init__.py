"""Compile FERC charts of accounts and schedule-to-table indexes.

Each FERC form that PUDL covers has a chart of accounts defined in 18 C.F.R. and a list
of schedules in its blank form.
The modules here derive compact JSON records for both and relate each schedule to the
raw XBRL and DBF tables, PUDL tables, and accounts that can be traced to a source.
The compiled files live in ``src/pudl/package_data/fercN/`` and are published with the
nightly build outputs.
"""

from pathlib import Path

import pudl

FERC_FORMS = ("1", "2", "6", "60", "714")
"""FERC forms with a compiled schedule index."""

ACCOUNT_FORMS = ("1", "2", "6", "60")
"""FERC forms with a compiled chart of accounts. Form 714 has none."""


FORMAT_VERSION = 1
"""Version of the compiled files' structure. Increase it when a change breaks readers.

:mod:`pudl.metadata.ferc.models` defines the structure and repeats this number.
"""


def published_metadata_files() -> dict[str, Path]:
    """Map the published name of each compiled file to its path in ``package_data``.

    The names (``ferc1_accounts.json``, ``ferc1_schedules.json``, ...) are the ones used
    alongside the other build outputs, such as ``ferc1_xbrl_datapackage.json``.
    """
    kinds = [("accounts", form) for form in ACCOUNT_FORMS]
    kinds += [("schedules", form) for form in FERC_FORMS]
    return {
        f"ferc{form}_{kind}.json": (
            pudl.PUDL_PACKAGE_DATA_PATH / f"ferc{form}" / f"{kind}.json"
        )
        for kind, form in kinds
    }
