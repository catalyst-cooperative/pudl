"""Compile each FERC form's schedule-to-table index."""

import sys
from pathlib import Path

import click


@click.command(context_settings={"help_option_names": ["-h", "--help"]})
@click.argument(
    "forms", nargs=-1, required=True, type=click.Choice(["1", "2", "6", "60", "714"])
)
@click.option(
    "--out-dir",
    type=click.Path(file_okay=False, path_type=Path),
    help="Directory holding the fercN subdirectories to write. Defaults to package_data.",
)
@click.option(
    "--accounts-dir",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    help=(
        "Directory holding the compiled fercN/accounts.json files. "
        "Defaults to package_data."
    ),
)
@click.option(
    "--from-scratch",
    is_flag=True,
    help=(
        "Forms 1, 2, and 6: ignore the existing compiled file and derive everything "
        "from sources."
    ),
)
def main(
    forms: tuple[str, ...],
    out_dir: Path | None,
    accounts_dir: Path | None,
    from_scratch: bool,
):
    """Compile ``fercN/schedules.json`` for the given FERC FORMS.

    Relates each schedule of a form to the XBRL, DBF, and PUDL tables and the FERC
    accounts that can be traced to a source.
    Compile the charts of accounts first (``compile_ferc_accounts 1 2 6 60``).
    Reads the XBRL datapackages, DBF SQLite databases, and Parquet files in
    $PUDL_OUTPUT, and the blank forms in docs/data_sources/.
    """
    # Deferred to keep --help fast; see pudl/scripts/__init__.py for rationale.
    from pudl.metadata.ferc.schedules import compile_schedules  # noqa: PLC0415

    compile_schedules(
        list(forms),
        out_dir=out_dir,
        accounts_dir=accounts_dir,
        from_scratch=from_scratch,
    )


if __name__ == "__main__":
    sys.exit(main())
