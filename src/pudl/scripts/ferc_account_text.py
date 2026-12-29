"""Print the text of one FERC account from 18 C.F.R."""

import sys

import click


@click.command(context_settings={"help_option_names": ["-h", "--help"]})
@click.argument("form", type=click.Choice(["1", "2", "6", "60"]))
@click.argument("account")
@click.option(
    "--date",
    help="eCFR date (YYYY-MM-DD) to read. Defaults to the latest available.",
)
def main(form: str, account: str, date: str | None):
    """Print the eCFR text of ACCOUNT in the chart of accounts of FERC FORM.

    The charts are Part 101 (Form 1), Part 201 (Form 2), Part 352 (Form 6), and
    Part 367 (Form 60) of 18 C.F.R. A parent that the CFR defines only through its
    sub-accounts (117 for 117.1 to 117.4) prints its sub-accounts' text, and a
    sub-account defined only in its parent's text (Form 2's 351.1) prints the parent's.
    Requires network access to www.ecfr.gov. Parts 101, 201 and 352 are each 165 to
    650 KB, so this prints only the text under the account's heading.
    """
    # Deferred to keep --help fast; see pudl/scripts/__init__.py for rationale.
    from pudl.metadata.ferc.ecfr import fetch_account_text  # noqa: PLC0415

    try:
        click.echo(fetch_account_text(form, account, date))
    except LookupError as err:
        raise click.ClickException(str(err)) from err


if __name__ == "__main__":
    sys.exit(main())
