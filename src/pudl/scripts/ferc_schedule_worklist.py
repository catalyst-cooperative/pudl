"""List the FERC schedules whose hand-written text needs review, or check the edits."""

import sys

import click


@click.command(context_settings={"help_option_names": ["-h", "--help"]})
@click.option(
    "--base",
    default="main",
    show_default=True,
    help=(
        "Compare with the commit where the current branch left this one. If the branch "
        "is stacked on another that is not merged yet, give that branch."
    ),
)
@click.option(
    "--check",
    is_flag=True,
    help="Fail if a title or description that is not on the list was edited.",
)
@click.option(
    "--allow",
    multiple=True,
    metavar="FORM:KEY",
    help="With --check, accept an edit that is not on the list, e.g. 1:204. Repeatable.",
)
@click.option(
    "--diff",
    metavar="FORM[:KEY]",
    help=(
        "Print the changes to a schedule in full, with a diff of its text in the blank "
        "form, and exit. 1:204 is one schedule, 1 is every schedule of Form 1 on the "
        "list, and 'all' is the whole list."
    ),
)
def main(base: str, check: bool, allow: tuple[str, ...], diff: str | None):
    """List the schedules whose title and description in schedule_text.json need review.

    A schedule is listed if it had no description, or if its page in the blank form, its
    raw tables, or the accounts it cites have changed. Leave the text of every other
    schedule alone. Run this after compile_ferc_accounts and compile_ferc_schedules.

    When the edits are done, run it again with --check.
    """
    # Deferred to keep --help fast; see pudl/scripts/__init__.py for rationale.
    from pudl import PUDL_ROOT_PATH  # noqa: PLC0415
    from pudl.metadata.ferc.worklist import (  # noqa: PLC0415
        build_worklist,
        checkout_base,
        describe_diffs,
        edited_schedules,
    )

    def split(name: str) -> tuple[str, str]:
        form, _, key = name.partition(":")
        if not key:
            raise click.BadParameter(f"{name!r} is not FORM:KEY, such as 1:204")
        return form, key

    allowed = {split(name) for name in allow}
    repo = PUDL_ROOT_PATH
    with checkout_base(base, repo) as old:
        worklist = build_worklist(old, repo, in_full=bool(diff))
        if diff:
            click.echo(describe_diffs(old, repo, diff, worklist))
            return
        edited = edited_schedules(old, repo)

    if check:
        if stray := sorted(edited - set(worklist) - allowed):
            names = ", ".join(f"{form}:{key}" for form, key in stray)
            raise click.ClickException(
                f"Edited, but nothing they describe has changed: {names}. Restore their "
                "text, or pass --allow and give the reason in the update log."
            )
        click.echo(f"{len(edited)} edited, all on the worklist or allowed.")
        return
    for (form, key), reasons in worklist.items():
        mark = "edited" if (form, key) in edited else "to do"
        click.echo(f"{form}:{key} [{mark}] {'; '.join(reasons)}")
    click.echo(f"{len(worklist)} schedules to review.")


if __name__ == "__main__":
    sys.exit(main())
