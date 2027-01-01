---
name: finish-docs-conversion
description: >-
  Settle what the scripts in PUDL's devtools/sphinx-to-zensical couldn't convert from
  RST to Markdown. Use after running `run.py convert`, when its worklist isn't empty.
  Covers corrections that no longer apply, merge conflicts, leftover RST, and broken
  links in the converted docs. Not for general editing of the documentation.
---

# Finish the docs conversion

Scripts convert PUDL's docs from RST and Sphinx to Markdown and Zensical. What they can't
settle is on a worklist. Settle those items, and change nothing else. The conversion is
rerun whenever its input or its rules change, so every extra edit is one that somebody has
to review and carry along.

## Rules

1. Only edit places that are on the worklist, or that a failing check in step 3 names.
2. Make the smallest edit that settles the item. Change markup, not wording. Don't rewrap,
   reorder or reformat the lines around it, and don't correct typos, dead links or facts.
3. Keep every word of the source. If text seems to be missing or wrong, look at the RST.
4. If the same problem appears in many places, stop and report it. It needs a new rule in
   `convert/`, not many edits by hand.
5. Don't edit anything in `devtools/sphinx-to-zensical`, generated pages, or `site/`.
6. If an item needs a decision about content, leave it and report it. Don't guess.
7. Don't commit, stage or push. The scripts' result is staged, so your edits have to stay
   unstaged for a reviewer to tell them apart.

Report other problems that you notice, but don't fix them.

## Steps

`TOOLS` is the folder two levels above this file, and `TARGET` is the converted worktree.
If you weren't told where `TARGET` is, ask. Run `run.py` with the Pixi environment of the
worktree that contains `TOOLS`.

1. Read the worklist with `python TOOLS/run.py worklist TARGET`. If `git diff` in `TARGET`
   already shows unstaged edits, somebody has started, so continue from there.
2. Settle each item with the recipe for its kind, below. To see the original RST, find the
   source commit in `git log` in `TARGET`. It's the last one before the conversion's own
   commits, which rename the RST files and merge the hand-written ones. Then use `git show COMMIT:PATH`, with `.rst` instead of `.md`.
3. In `TARGET`, run these, and fix only what they report about converted text:
   - `pixi run docs-check`, which fails on broken links
   - `pixi run pytest-unit`
4. Run `python TOOLS/run.py check TARGET`. It fails if you edited anything that isn't on the
   worklist. Undo those edits. For a fix that step 3 called for, add `--allow FILE:LINE`.
5. Report what you did, as described at the end.

## Recipes

### fixup

A correction from an earlier conversion no longer fits, because the text around it changed.
The item shows it as a diff, and its line number is a guess.

- If the text it corrects is still there, make the same correction to it. Keep the source's
  new wording, and add only what the correction added.
- If that text is gone, or already correct, do nothing.
- If only the wrapping of a line differs, do nothing.

### merge

The source changed a file that the conversion replaces with a hand-written version. Run the
`git diff` command in the item to see what the source changed.

- **Has merge conflicts**: keep both intentions. The `converted` side has the structure to
  keep. Carry over what the source changed, in Markdown. Remove all conflict markers.
- **Merged cleanly**: check that the source's change doesn't write RST, or name an `.rst`
  file, a Sphinx setting or a renamed template. If it doesn't, do nothing.
- **Changed or added in the source, and handled differently here**: if the conversion
  deleted the file, find what replaced it, and carry the source's change over. If there's
  no obvious place for it, report it.
- **`pixi.lock`**: settle `pyproject.toml` first. Then run `pixi lock` in `TARGET`. Never
  edit the lockfile by hand.

### navigation

A page was added or removed in the source, but `nav` in `zensical.toml` is hand-written. Put
a new page where the source's `toctree` has it, with the same kind of title as its
neighbors. For a renamed page, also add its old address to `redirects`.

### converter

A script had trouble with a role, label or directive.

- **unresolved**, **unknown label**, **unknown doc**, **no such table**: the target wasn't
  found, so the name was left as plain code or text. Search `TARGET` for it. If it exists
  under exactly one name, link to it. If it doesn't exist, leave it.
- **guessed A -> B**: check that B is what the text means. If not, use the right name.
- **left role**: write the role as Markdown, using the table below.
- **skipped string**: a string outside docstrings and metadata contains RST. Convert it only
  if it's shown to people. Leave it if the code parses it, or a test compares it.
- **unhandled**, **inside a table cell**, **pandoc**: compare that part of the page with the
  RST, and restore what was lost.

### docstring and RST

Leftover RST, or text that Markdown would show wrongly. Fix it with the table below. Leave
it if it isn't markup, such as a regular expression or an example of RST.

### mention

The text names Sphinx, RST or an `.rst` file.

- Instructions for working on the current docs: name the current tool, file or command.
  See `docs/dev/build_docs.md`.
- History, such as release notes, and files that really are called `.rst`: leave it.

## Markup

| RST | In pages and docstrings |
| --- | --- |
| ``` ``code`` ``` | `` `code` `` |
| `` :func:`pudl.a.b` `` | ``[`pudl.a.b`][]`` |
| `` :func:`~pudl.a.b` ``, or a short name | ``[`b`][pudl.a.b]``, always with the full name |
| `` :ref:`table_name` `` | ``[`table_name`][]`` |
| `` :doc:`page` ``, `` :ref:`label` `` in a page | a Markdown link to `page.md` or `page.md#label`, relative to the page |
| the same in a docstring | `[title](https://docs.catalyst.coop/pudl/en/latest/page.html#label)` |
| `` :issue:`12` ``, `` :pr:`12` ``, `` :user:`x` `` in a page | `#12`, `!12`, `@x` |
| `` `text <https://…>`__ `` | `[text](https://…)` |
| `.. note::` | `!!! note`, a blank line, then the text indented by 4 spaces |
| `::` or `.. code-block:: x` | a fenced code block that names its language, or `text` |

Exceptions:

- **Table and column descriptions** in `src/pudl/metadata`: write the names of tables and
  objects as plain code, without a link. Use complete URLs in links.
- **Comments, and docstrings in `tests/`**: plain code, without links.
- **`README.md` and `CONTRIBUTING.md`**: GitHub shows these too, so don't use `!!!`,
  `{ #id }` or `[...][]`.
- Indent text that continues a list item by 4 spaces.

## Report

List every worklist item by number, with one of these outcomes, and a few words on why:

- **edited**
- **left**, because nothing was wrong
- **needs a decision**, with the question

Then give the results of `docs-check`, the unit tests and `run.py check`, every `--allow`
that you used, and problems that the scripts should handle instead. Don't run
`run.py freeze`. Somebody has to review the edits first.
