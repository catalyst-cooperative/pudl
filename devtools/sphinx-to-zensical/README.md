# Sphinx to Zensical

Converts PUDL's documentation from RST and Sphinx to Markdown and Zensical, so that we can
change how it's done and run it again. This folder can be deleted once the conversion is
merged and nobody needs to rerun it.

## How it works

`run.py convert` starts from a commit where the docs are still RST, and works in a separate
worktree. It takes about 20 seconds, and always gives the same result for the same input.

1. **Rename** the RST files to `.md`.
2. **Copy the hand-written files** from an earlier conversion: configuration, themes, page
   templates, and the code that generates pages. `manifest.toml` lists them. If the source
   changed one of them too, the two sets of changes are merged.
3. **Convert** pages, templates and docstrings with the scripts in `convert/`, then format
   them with our pre-commit hooks.
4. **Apply corrections** from the patches in `fixups/`. These are edits that a person or an
   agent made after an earlier run.
5. **Write a worklist** of everything that the first four steps couldn't settle, such as a
   correction that no longer fits, a merge conflict, or a link to something unknown.

An agent settles the worklist by following
[a skill](skills/finish-docs-conversion/SKILL.md) that allows no other edits, and
`run.py check` enforces that. After a review, `run.py freeze` saves the agent's edits as
patches, so the next run makes them without an agent. For the commits now in
`manifest.toml`, the worklist is empty and no agent is needed.

## Before you start

- Install this worktree's environment with `pixi install`. Pandoc and Zensical come with it.
- Run all the commands below from the root of this worktree. `TARGET` is a new folder
    outside of it, like `../docs-rerun`.
- Another version of Pandoc may give slightly different results. The saved corrections were
    made with version 3.15, from `pixi.lock`.
- The commits in `manifest.toml` have to exist in your clone. See
    [Keep the commits](#keep-the-commits).

## Run it again

To check that everything works, convert the same commit as last time. The result should be
the same as `design` in `manifest.toml`, and the last command should print nothing:

```console
$ pixi run --frozen python devtools/sphinx-to-zensical/run.py convert TARGET
$ git -C TARGET diff DESIGN
```

To convert newer docs, for example after more PRs have been merged:

1. If the source has new pages, headings, tables or Python objects, update the list of
   things that links can point to. This installs the source's environment and builds its
   docs with Sphinx. To skip the install, add `--python` with the path of Python in an
   environment that has Sphinx:

    ```console
    $ pixi run --frozen python devtools/sphinx-to-zensical/run.py refs --source SOURCE
    ```

2. Make a branch, and commit the renamed files separately. This lets Git follow each page's
   history through the conversion:

    ```console
    $ git worktree add -b BRANCH TARGET SOURCE
    $ pixi run --frozen python devtools/sphinx-to-zensical/run.py convert TARGET --rename-only
    $ git -C TARGET commit
    ```

    The docs don't build at this commit, and the files still contain RST, so skip the
    Markdown hooks with `SKIP=mdformat,markdownlint-cli2`.

3. If the source changed any hand-written files, merge those before converting the pages.
   That keeps code changes and merge conflicts in a commit of their own, where they're
   easier to review:

    ```console
    $ pixi run --frozen python devtools/sphinx-to-zensical/run.py convert TARGET --source SOURCE --merge-only
    $ pixi run --frozen python devtools/sphinx-to-zensical/run.py worklist TARGET
    ```

    Settle what's on the worklist, and commit the result in `TARGET`. Then set `base` in
    `manifest.toml` to `SOURCE`, and `design` to the new commit. The next step then copies
    these files without merging anything.

4. Convert everything else. The result is staged, but not committed:

    ```console
    $ pixi run --frozen python devtools/sphinx-to-zensical/run.py convert TARGET --source SOURCE
    ```

5. If the worklist isn't empty, run `pixi install` in `TARGET` and ask an agent:

    > Follow devtools/sphinx-to-zensical/skills/finish-docs-conversion/SKILL.md to finish the
    > conversion in TARGET.

6. Review the agent's edits with `git -C TARGET diff`. The scripts' work is staged, so this
   only shows what the agent did. To check again that it stayed on the worklist:

    ```console
    $ pixi run --frozen python devtools/sphinx-to-zensical/run.py check TARGET
    ```

7. Commit the result in `TARGET`. Then save the agent's edits for the next run. This updates
   `fixups/` and `manifest.toml`, which you commit in this worktree:

    ```console
    $ pixi run --frozen python devtools/sphinx-to-zensical/run.py freeze TARGET
    ```

`TARGET` won't contain this folder, unless the source does. Copy it there if you want to
continue from the new branch.

## Change the result

Where to make a change depends on how much it affects:

| Change | Where |
| --- | --- |
| The same thing in many places | A rule in `convert/`. Then rerun, and use `freeze` if it affected any corrections. |
| Configuration, themes, page templates or generated pages | The file itself, on the converted branch. Commit it, and set `design` in `manifest.toml` to that commit. List new files under `hand_written`. |
| The text of a few pages or docstrings | The file itself, on the converted branch. Then save it as a correction, as shown below. |

If something is wrong in the RST too, it's better to fix it there, before the conversion.

To save edits that were made on a converted branch, run the conversion again from the same
source, and compare it with the branch:

```console
$ pixi run --frozen python devtools/sphinx-to-zensical/run.py convert TARGET
$ pixi run --frozen python devtools/sphinx-to-zensical/run.py freeze TARGET --design BRANCH
```

This saves *every* difference in the converted files, so the branch shouldn't contain
unrelated work. Files in `devtools/` are ignored.

## Keep the commits

`base` and `design` in `manifest.toml` are commit IDs. Signing, rebasing or squashing gives
the commits new IDs, and Git eventually deletes the old ones. After doing that, set both to
the new IDs. If the branch will be deleted, tag the two commits first.

## Other tools

`convert/rst2md.py` is the main converter: Pandoc parses the RST, and the script writes
Markdown. `convert_python.py` handles docstrings, comments and metadata strings with regular
expressions instead.

`check/` has scanners for leftover or mangled markup. `run.py` uses `scan_docstrings.py`,
and the rest are for looking around.

`compare/` compares the old and new sites, page by page. It needs a copy of the Sphinx site
in `sphinx-site/`, which isn't in Git:

```console
$ devtools/sphinx-to-zensical/compare/build_scratch_site.sh [TARGET]
$ devtools/sphinx-to-zensical/compare/run_comparison.sh
```

The first command builds a converted worktree in `/tmp/zd`, and leaves `site/` alone. The
results are in `/tmp/cmp`, and `show_differences.py` and `show_word_differences.py` print
them. `compare_python_ast.py` checks that the conversion didn't change any code.
`compare_pages.py`, `compare_data_dictionary.py` and `compare_api_objects.py` are older,
simpler versions.

`report/build.sh` does the comparison and writes `conversion-report.html`, the summary for
the team. With `--report-only`, it only exports the report again. Needs `sphinx-site/`, and
marimo from the `dev` environment.

`browser/` has scripts for testing the site in headless Chrome.
