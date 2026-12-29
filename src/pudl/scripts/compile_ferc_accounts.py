"""Compile each FERC form's chart of accounts from 18 C.F.R. on eCFR."""

import sys
from pathlib import Path

import click


@click.command(context_settings={"help_option_names": ["-h", "--help"]})
@click.argument(
    "forms", nargs=-1, required=True, type=click.Choice(["1", "2", "6", "60"])
)
@click.option(
    "--date",
    help="eCFR date (YYYY-MM-DD) to compile. Defaults to the latest available.",
)
@click.option(
    "--out-dir",
    type=click.Path(file_okay=False, path_type=Path),
    help="Directory holding the fercN subdirectories to write. Defaults to package_data.",
)
@click.option(
    "--cache-dir",
    type=click.Path(file_okay=False, path_type=Path),
    help="Where to cache downloaded eCFR XML. Defaults to a temporary directory.",
)
def main(
    forms: tuple[str, ...],
    date: str | None,
    out_dir: Path | None,
    cache_dir: Path | None,
):
    """Compile ``fercN/accounts.json`` for the given FERC FORMS.

    The charts of accounts are Part 101 (Form 1), Part 201 (Form 2), Part 352 (Form 6),
    and Part 367 (Form 60) of 18 C.F.R. Form 714 has no chart of accounts.
    A file is only rewritten if its accounts have changed.
    Requires network access to www.ecfr.gov.
    """
    # Deferred to keep --help fast; see pudl/scripts/__init__.py for rationale.
    from pudl.metadata.ferc.accounts import compile_accounts  # noqa: PLC0415

    compile_accounts(list(forms), date=date, out_dir=out_dir, cache_dir=cache_dir)


if __name__ == "__main__":
    sys.exit(main())
