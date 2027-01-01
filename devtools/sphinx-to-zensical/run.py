#!/usr/bin/env python
"""Convert PUDL's docs from RST and Sphinx to Markdown and Zensical. See README.md.

The scripts in convert/ do most of the work. Hand-written files come from git, and known
corrections from the patches in fixups/. Whatever those can't settle goes on a worklist for a
person or an agent, and `check` makes sure that nothing else was edited.

The result is staged in the target worktree, and never committed. Edits made afterwards are
the unstaged changes, so `git diff` in the target shows exactly what was done by hand.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "convert"))
import refs  # noqa: E402

REPO = HERE.parents[1]
REFS = HERE / "convert/refs.json.gz"
KNOWN = HERE / "fixups/known_warnings.txt"
MANIFEST = tomllib.loads((HERE / "manifest.toml").read_text())
DOCS_CODE = (
    "AGENTS.md",
    "docs/",
    "src/pudl/docs/",
    "src/pudl/metadata/",
    "tests/unit/docs/",
)
PATCHES = {
    "metadata.patch": ("src/pudl/metadata/",),
    "docstrings.patch": ("src/", "tests/"),
    "templates.patch": ("docs/templates/",),
    "release_notes.patch": ("docs/release_notes.md",),
    "pages.patch": ("",),
}


def git(*args, cwd=REPO, check=True, text=True) -> str:
    run = subprocess.run(
        ["git", *args], cwd=cwd, capture_output=True, text=text, check=False
    )
    if check and run.returncode:
        sys.exit(f"git {' '.join(map(str, args))} failed:\n{run.stderr}")
    return run.stdout


def script(name: str, *args, cwd: Path) -> list[str]:
    """Run one of the other scripts, and return its lines of output."""
    run = subprocess.run(
        [sys.executable, HERE / name, *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=False,
    )
    if run.returncode:
        sys.exit(f"{name} failed:\n{run.stdout[-2000:]}{run.stderr[-4000:]}")
    return run.stdout.splitlines()


def converted_name(path: str) -> str:
    """The name that a file from the RST docs has after the conversion."""
    if path == "docs/CODE_OF_CONDUCT.md":
        return "docs/code_of_conduct.md"
    if path.endswith(".rst.jinja") or path in {"README.rst", "CONTRIBUTING.rst"}:
        return path.replace(".rst", ".md")
    if path.startswith("docs/") and path.endswith(".rst"):
        return path.removesuffix(".rst") + ".md"
    return path


def is_hand_written(path: str) -> bool:
    return any(
        path.startswith(p) if p.endswith("/") else path == p
        for p in MANIFEST["hand_written"]
    )


# -- Steps ---------------------------------------------------------------------------------
def rename(target: Path) -> None:
    """Rename the RST files, without changing them, so that git can follow their history."""
    files = git("ls-files", cwd=target).splitlines()
    if "docs/code_of_conduct.rst" in files:
        git(
            "rm", "-q", "docs/code_of_conduct.rst", cwd=target
        )  # It only includes the Markdown file.
        files.remove("docs/code_of_conduct.rst")
    for old in files:
        if (new := converted_name(old)) != old:
            if new.lower() == old.lower():  # macOS can't rename these in one step.
                git("mv", old, new + ".tmp", cwd=target)
                old = new + ".tmp"
            git("mv", old, new, cwd=target)
    # The package can't be built without its README.
    config = target / "pyproject.toml"
    config.write_text(
        config.read_text()
        .replace("README.rst", "README.md")
        .replace("text/x-rst", "text/markdown")
    )
    git("add", "pyproject.toml", cwd=target)


def merge_hand_written(target: Path, source: str, worklist: list) -> None:
    base, design = MANIFEST["base"], MANIFEST["design"]

    def blobs(ref):
        """Contents of the hand-written files at a commit, by their new names."""
        lines = (
            line.split(maxsplit=3) for line in git("ls-tree", "-r", ref).splitlines()
        )
        return {
            converted_name(path): sha
            for _, _, sha, path in lines
            if is_hand_written(converted_name(path))
        }

    old, new, final = blobs(base), blobs(source), blobs(design)
    for path in sorted(old | new | final):
        o, n, f = old.get(path), new.get(path), final.get(path)
        file = target / path
        if (
            n == f or o == f
        ):  # The conversion didn't change it, or the source already has the change.
            continue
        if n == o:
            if f is None:
                git("rm", "-q", "--cached", "--ignore-unmatch", path, cwd=target)
                file.unlink(missing_ok=True)
            else:
                file.parent.mkdir(parents=True, exist_ok=True)
                file.write_bytes(git("cat-file", "blob", f, text=False))
            continue
        # Both changed it, or the source changed a file that we deleted.
        if path == "pixi.lock":
            worklist.append(
                item(
                    "merge",
                    path,
                    0,
                    "Run `pixi lock` in the target, to add our dependencies to the source's lockfile.",
                )
            )
            continue
        if not (o and n and f):
            worklist.append(
                item(
                    "merge",
                    path,
                    0,
                    f"Changed or added in the source, and handled differently here. See: git diff {base} {source} -- {original(path, source)}",
                )
            )
            if f and not n:
                file.parent.mkdir(parents=True, exist_ok=True)
                file.write_bytes(git("cat-file", "blob", f, text=False))
            elif o and n:  # The conversion deleted it.
                git("rm", "-q", "--cached", "--ignore-unmatch", path, cwd=target)
                file.unlink(missing_ok=True)
            continue
        merged = subprocess.run(
            ["git", "merge-file", "--object-id", "-p", "--diff3", "-L", "source", "-L", "base", "-L", "converted", n, o, f],
            cwd=REPO, capture_output=True, check=False,
        )  # fmt: skip
        file.write_bytes(merged.stdout)
        # Files that write or describe the docs can merge cleanly and still be wrong.
        if merged.returncode or path.startswith(DOCS_CODE):
            detail = (
                "Has merge conflicts"
                if merged.returncode
                else "Merged cleanly, but the source's changes may still produce RST"
            )
            worklist.append(
                item(
                    "merge",
                    path,
                    0,
                    f"{detail}. The source's changes: git diff {base} {source} -- {original(path, source)}",
                )
            )


def original(path: str, ref: str) -> str:
    """The name of a converted file at a commit from before the conversion."""
    names = {
        converted_name(p): p
        for p in git("ls-tree", "-r", "--name-only", ref).splitlines()
    }
    return names.get(path, path)


def check_navigation(target: Path, worklist: list) -> None:
    """Find pages that were added or removed in the source, since the navigation is hand-written."""
    is_page = lambda p: (
        p.startswith("docs/")
        and p.endswith(".md")
        and not p.startswith(("docs/templates/", "docs/pudl/"))
    )  # noqa: E731
    old = {
        converted_name(p)
        for p in git("ls-tree", "-r", "--name-only", MANIFEST["base"]).splitlines()
    }
    new = set(git("ls-files", cwd=target).splitlines())
    navigation = (target / "zensical.toml").read_text()
    for path in sorted(filter(is_page, old ^ new)):
        name = path.removeprefix("docs/")
        if path in new and f'"{name}"' not in navigation:
            worklist.append(
                item(
                    "navigation",
                    "zensical.toml",
                    0,
                    f"{path} is new. Add it to `nav`, where the source's toctree has it.",
                )
            )
        elif path not in new and f'"{name}"' in navigation:
            worklist.append(
                item(
                    "navigation",
                    "zensical.toml",
                    0,
                    f"{path} is gone. Remove it from `nav`, and if it was renamed, add its old address to `redirects`.",
                )
            )


def convert(target: Path) -> list[str]:
    """Run the scripts, and return what they had trouble with."""
    pages = [
        p
        for p in git("ls-files", "docs", cwd=target).splitlines()
        if p.endswith(".md") and not p.startswith(("docs/templates/", "docs/pudl/"))
    ]
    pages = [
        p.removeprefix("docs/")
        for p in pages
        if not is_hand_written(p) and p != "docs/code_of_conduct.md"
    ]
    templates = [
        p.removeprefix("docs/templates/")
        for p in git("ls-files", "docs/templates", cwd=target).splitlines()
        if p.endswith(".md.jinja") and not is_hand_written(p)
    ]
    python = [
        p
        for p in git("ls-files", "src", "tests", cwd=target).splitlines()
        if p.endswith(".py") and not is_hand_written(p)
    ]
    problems = script("convert/convert_pages.py", REFS, target, *pages, cwd=target)
    problems += script("convert/convert_readme.py", REFS, target, cwd=target)
    problems += script(
        "convert/convert_templates.py", REFS, target, *templates, cwd=target
    )
    problems += script("convert/convert_python.py", REFS, target, *python, cwd=target)[
        1:
    ]  # The first line has counts.
    script("convert/fix_nested_lists.py", target, cwd=target)
    return problems


def format_files(target: Path) -> None:
    """Run the same formatters as our pre-commit hooks."""
    git("add", "-A", cwd=target)
    pages = [
        p
        for p in git(
            "ls-files", "docs", "README.md", "CONTRIBUTING.md", cwd=target
        ).splitlines()
        if p.endswith(".md") and not p.startswith("docs/pudl/")
    ]
    for _ in range(
        2
    ):  # A second pass has nothing to do, unless the first didn't settle.
        run = subprocess.run(
            ["prek", "run", "mdformat", "--files", *pages],
            cwd=target,
            capture_output=True,
            text=True,
            check=False,
        )
    # This formats the Python examples in the pages.
    subprocess.run(
        ["prek", "run", "ruff-format", "--files", *pages],
        cwd=target,
        capture_output=True,
        check=False,
    )
    if run.returncode:
        sys.exit(f"mdformat failed:\n{run.stdout[-3000:]}{run.stderr[-2000:]}")
    conflicts = git("grep", "-lE", "^<<<<<<< ", cwd=target, check=False).split()
    skip = [f"--extend-exclude={p}" for p in conflicts]
    subprocess.run(
        ["ruff", "check", "-q", "--fix", *skip, "src", "tests"], cwd=target, check=False
    )
    subprocess.run(
        ["ruff", "format", "-q", *skip, "src", "tests"], cwd=target, check=True
    )
    git("add", "-A", cwd=target)


def apply_fixups(target: Path, worklist: list) -> Counter:
    """Apply each hunk of the patches wherever its text is, regardless of line numbers."""
    counts = Counter()
    for patch in sorted((HERE / "fixups").glob("*.patch")):
        for part in re.split(r"^diff --git .*\n", patch.read_text(), flags=re.M)[1:]:
            path = re.search(r"^\+\+\+ b/(.*)$", part, re.M)[1]
            file = target / path
            text = file.read_text() if file.exists() else None
            for hunk in re.split(r"^(?=@@ )", part, flags=re.M)[1:]:
                header, *lines = hunk.rstrip("\n").split("\n")
                lines = [
                    line or " " for line in lines if not line.startswith("\\")
                ]  # Our hooks strip the space from empty lines.
                start = int(re.match(r"@@ -\d+(?:,\d+)? \+(\d+)", header)[1])
                state, text = (
                    apply_hunk(text, lines, start)
                    if text is not None
                    else ("failed", None)
                )
                counts[state] += 1
                if state == "failed":
                    worklist.append(
                        item(
                            "fixup",
                            path,
                            nearest_line(text, lines, start),
                            "This correction no longer fits. Make the same change to the new text, if it still applies.",
                            "\n".join(lines),
                        )
                    )
            if text is not None:
                file.write_text(text)
    return counts


def apply_hunk(text: str, lines: list[str], start: int) -> tuple[str, str]:
    """Replace the hunk's old lines with its new ones. Uses less context if it has to."""
    first = next(i for i, line in enumerate(lines) if line[0] in "+-")
    last = max(i for i, line in enumerate(lines) if line[0] in "+-")
    padded = f"\n{text}"
    for context in (3, 1):
        part = lines[max(0, first - context) : last + 1 + context]
        old, new = (
            "\n" + "\n".join(x[1:] for x in part if x[0] in keep) + "\n"
            for keep in (" -", " +")
        )
        if new in padded and (old not in padded or old in new):
            return "already there", text
        found = [m.start() for m in re.finditer(f"(?={re.escape(old)})", padded)]
        if found:
            # If the same text is in several places, use the one closest to where it was.
            at = min(found, key=lambda i: abs(padded.count("\n", 0, i) + 1 - start))
            return "applied", (padded[:at] + new + padded[at + len(old) :])[1:]
    return "failed", text


def nearest_line(text: str | None, lines: list[str], start: int) -> int:
    """The line that is most likely to be the one that a hunk was meant for."""
    if text is None:
        return 0
    wanted = Counter(
        w for line in lines if line[0] != "+" for w in set(re.findall(r"\w{4,}", line))
    )
    current = text.split("\n")
    size = max(1, sum(line[0] != "+" for line in lines))
    score = lambda i: (
        len(
            wanted.keys() & set(re.findall(r"\w{4,}", " ".join(current[i : i + size])))
        ),
        -abs(i + 1 - start),
    )  # noqa: E731
    return max(range(len(current)), key=score) + 1


def item(kind: str, path: str, line: int, detail: str, hunk: str = "") -> dict:
    return {"kind": kind, "file": path, "line": line, "detail": detail, "hunk": hunk}


def scan(target: Path) -> list[dict]:
    """Look for RST and Sphinx leftovers in the result."""
    found = []
    for line in script("check/scan_docstrings.py", "src/pudl", cwd=target):
        path, number, detail = line.split(":", 2)
        found.append(item("docstring", path, int(number), detail.strip()))
    leftovers = {
        "RST": re.compile(
            r":(?:py:)?(?:ref|doc|func|class|meth|mod|attr|data|issue|pr|user|download):`|^\s*\.\. [\w-]+::|`[^`]+ <[^>]+>`_|\bINCLUDE \.\."
        ),
        "mention": re.compile(
            r"\b(?:Sphinx|reStructuredText|RST|intersphinx|autoapi_|doc8)\b|\w\.rst\b|_rst\b",
            re.I,
        ),
    }
    skip = re.compile(
        r"(devtools|notebooks|docs/data_sources/.*\.html|.*\.(ipynb|lock|svg|png|pdf|css)$)"
    )
    for path in git("ls-files", cwd=target).splitlines():
        if skip.match(path) or not (target / path).is_file():
            continue
        try:
            lines = (target / path).read_text().split("\n")
        except UnicodeDecodeError:
            continue
        for n, line in enumerate(lines, 1):
            for kind, pattern in leftovers.items():
                if pattern.search(line):
                    found.append(item(kind, path, n, line.strip()[:160]))
                    break
    return found


def warning_key(w: dict) -> str:
    """Identifies a warning without its line number, which changes all the time."""
    return f"{w['kind']} | {w['file']} | {w['detail']}"


def converter_warnings(problems: list[str]) -> list[dict]:
    out = []
    for p in problems:
        m = re.match(r"((?:src|tests)/[^:]+):(\d+): (.*)", p)
        name, _, detail = p.partition(": ")
        if m:
            out.append(item("converter", m[1], int(m[2]), m[3]))
        elif name.endswith(".jinja"):
            folder = (
                "docs/templates/"
                if "_child" in name
                else "docs/templates/access_examples/"
            )
            out.append(item("converter", folder + name, 0, detail))
        elif name.startswith(("docs/", "README", "CONTRIBUTING")) and detail:
            out.append(
                item(
                    "converter",
                    name.split(".")[0] + ".md" if "/" not in name else name,
                    0,
                    detail,
                )
            )
        elif detail:
            out.append(item("converter", f"docs/{name}.md", 0, detail))
    return out


def locate(target: Path, warning: dict) -> dict:
    """Find the line that a converter's warning is about, since it changed or wasn't known."""
    words = re.findall(r"[\w./-]{4,}", warning["detail"].rsplit(" ", 1)[-1])
    file = target / warning["file"]
    if words and file.is_file():
        text = file.read_text().split("\n")
        for word in (
            words[0],
            re.split(r"[./]", words[0])[-1],
        ):  # Links can be relative.
            lines = [n for n, line in enumerate(text, 1) if word and word in line]
            if lines:
                return warning | {
                    "line": min(lines, key=lambda n: abs(n - warning["line"]))
                }
    return warning


def new_warnings(warnings: list[dict]) -> list[dict]:
    """Leave out the ones that were there last time, and turned out to be harmless or fixed."""
    known = Counter(KNOWN.read_text().splitlines()) if KNOWN.exists() else Counter()
    out = []
    for w in warnings:
        if known[warning_key(w)] > 0:
            known[warning_key(w)] -= 1
        else:
            out.append(w)
    return out


# -- Commands ------------------------------------------------------------------------------
def state_file(target: Path) -> Path:
    return (
        Path(git("rev-parse", "--absolute-git-dir", cwd=target).strip())
        / "sphinx-to-zensical.json"
    )


def write_worklist(target: Path, state: dict) -> None:
    lines = [
        "# What the scripts couldn't settle",
        "",
        "Written by run.py. Follow skills/finish-docs-conversion/SKILL.md, and edit nothing else.",
        "",
    ]
    for n, w in enumerate(state["worklist"], 1):
        lines.append(
            f"## {n}. {w['kind']}: {w['file']}{':' + str(w['line']) if w['line'] else ''}\n\n{w['detail']}\n"
        )
        if w["hunk"]:
            lines.append(f"`````diff\n{w['hunk']}\n`````\n")
    state_file(target).write_text(json.dumps(state))
    state_file(target).with_suffix(".md").write_text("\n".join(lines))


def cmd_convert(args) -> None:
    target, source = (
        args.target.resolve(),
        git("rev-parse", "--verify", f"{args.source}^{{commit}}").strip(),
    )
    if not target.exists():
        git("worktree", "add", "-q", "--detach", target, source)
    if git("status", "--porcelain", cwd=target).strip():
        sys.exit(
            f"{target} has uncommitted changes. Commit them, or start with a new worktree."
        )
    if any(p.endswith(".rst.jinja") for p in git("ls-files", cwd=target).splitlines()):
        print("Renaming files")
        rename(target)
        if args.rename_only:
            print(
                "The renamed files are staged. Commit them, then run this again without --rename-only."
            )
            return
    if refs.load(REFS)["source"] != source:
        print(
            "NOTE: refs.json.gz is from another commit, so links to anything new won't resolve. Consider running `refs` first."
        )
    worklist: list[dict] = []
    print("Adding hand-written files")
    merge_hand_written(target, source, worklist)
    check_navigation(target, worklist)
    if args.merge_only:
        git("add", "-A", cwd=target)
        tree = git("write-tree", cwd=target).strip()
        write_worklist(
            target, {"source": source, "converted": tree, "worklist": worklist}
        )
        print(
            f"The hand-written files are staged, and {len(worklist)} things need attention. Settle them and commit."
        )
        print(
            "Then set `base` and `design` in manifest.toml, as described in README.md."
        )
        print(f"Worklist: {state_file(target).with_suffix('.md')}")
        return
    print("Converting pages, templates and docstrings")
    problems = converter_warnings(convert(target))
    print("Formatting")
    format_files(target)
    before = git("write-tree", cwd=target).strip()
    print("Applying fixups")
    print("  ", dict(apply_fixups(target, worklist)))
    format_files(target)
    warnings = problems + scan(target)
    conflicts = {
        w["file"] for w in worklist if w["detail"].startswith("Has merge conflicts")
    }
    worklist += [
        locate(target, w) if w["kind"] == "converter" else w
        for w in new_warnings(warnings)
        if w["file"] not in conflicts
    ]
    state = {
        "source": source,
        "before_fixups": before,
        "converted": git("write-tree", cwd=target).strip(),
        "converter_warnings": problems,
        "worklist": worklist,
    }
    write_worklist(target, state)
    print(f"\nThe result is tree {state['converted'][:12]}, staged in {target}")
    print(
        f"{len(worklist)} things need attention: {dict(Counter(w['kind'] for w in worklist))}"
    )
    print(f"Worklist: {state_file(target).with_suffix('.md')}")


def cmd_refs(args) -> None:
    """Build the RST docs with Sphinx, and save everything that links can point to."""
    source = git("rev-parse", "--verify", f"{args.source}^{{commit}}").strip()
    print("Downloading the inventories of other packages' docs")
    config = tomllib.loads((REPO / "zensical.toml").read_text())
    urls = config["project"]["plugins"]["mkdocstrings"]["handlers"]["python"][
        "inventories"
    ]
    with ThreadPoolExecutor(8) as pool:
        objects = set().union(*pool.map(refs.inventory, urls))
    scratch = Path(tempfile.mkdtemp(prefix="sphinx-to-zensical-"))
    tree = scratch / "source"
    git("worktree", "add", "-q", "--detach", tree, source)
    try:
        python = (
            [args.python.absolute()]
            if args.python
            else ["pixi", "run", "--frozen", "python"]
        )
        env = os.environ | {
            "PYTHONPATH": str(tree / "src"),
            "PUDL_DOCS_DISABLE_INTERSPHINX": "1",
        }
        if args.python:
            env["PATH"] = f"{args.python.absolute().parent}:{env['PATH']}"
        print("Building the RST docs with Sphinx")
        build = [
            "-m",
            "sphinx",
            "--jobs",
            "auto",
            "-q",
            "-b",
            "dummy",
            "-d",
            scratch / "doctrees",
            "docs",
            scratch / "out",
        ]
        for command in (
            build,
            [
                HERE / "convert/dump_refs.py",
                scratch / "doctrees",
                scratch / "refs.json",
            ],
        ):
            run = subprocess.run(
                [*python, *command],
                cwd=tree,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            if run.returncode:
                sys.exit(
                    f"{command[0]} failed:\n{run.stdout[-2000:]}{run.stderr[-4000:]}"
                )
        print("Collecting Python objects")
        new = json.loads((scratch / "refs.json").read_text())
        new["objects"] = sorted(objects | refs.pudl_objects(tree / "src"))
    finally:
        git("worktree", "remove", "--force", tree)
        shutil.rmtree(scratch)
    old = refs.load(REFS)
    for key in new:
        print(f"{key}: {len(new[key])}, was {len(old[key])}")
    new["source"] = source
    refs.save(new, REFS)


def cmd_worklist(args) -> None:
    print(state_file(args.target.resolve()).with_suffix(".md").read_text())


def cmd_check(args) -> None:
    """Fail if anything was edited that isn't on the worklist."""
    target = args.target.resolve()
    state = json.loads(state_file(target).read_text())
    allowed: dict[str, list[int]] = {}
    for w in state["worklist"]:
        allowed.setdefault(w["file"], []).append(w["line"])
    for extra in args.allow:
        path, _, line = extra.partition(":")
        allowed.setdefault(path, []).append(int(line or 0))
    outside = []
    for path in git("diff", "--name-only", state["converted"], cwd=target).splitlines():
        diff = git("diff", "-U0", state["converted"], "--", path, cwd=target)
        for start, size in re.findall(r"^@@ -(\d+)(?:,(\d+))? ", diff, re.M):
            first, last = int(start), int(start) + int(size or 1)
            near = lambda n: (
                n == 0 or first - args.distance <= n <= last + args.distance
            )  # noqa: E731, B023
            if not any(near(n) for n in allowed.get(path, [])):
                outside.append(f"{path}:{first}")
    outside += [
        f"{p} (new file)"
        for p in git(
            "ls-files", "--others", "--exclude-standard", cwd=target
        ).splitlines()
        if p not in allowed
    ]
    left = [warning_key(w) for w in new_warnings(scan(target))]
    markers = git(
        "grep", "-lE", "^(<<<<<<<|>>>>>>>) ", cwd=target, check=False
    ).splitlines()
    for title, found in (
        ("Edits that aren't on the worklist", outside),
        ("Merge conflicts left", markers),
        (
            "Leftovers that are new since the last conversion. Fix them, or explain why they're fine",
            left,
        ),
    ):
        if found:
            print(f"{title}:\n  " + "\n  ".join(found))
    if outside or markers:
        sys.exit(1)
    print("All edits are on the worklist.")


def cmd_freeze(args) -> None:
    """Save the corrections in the target as patches, so that the next run makes them again."""
    target = args.target.resolve()
    state = json.loads(state_file(target).read_text())
    final = args.design or "HEAD"
    if not args.design and git("status", "--porcelain", cwd=target).strip():
        sys.exit("Commit the finished conversion first.")
    paths = [
        p
        for p in git(
            "diff", "--name-only", state["before_fixups"], final, cwd=target
        ).splitlines()
        if not is_hand_written(p) and not p.startswith("devtools/")
    ]
    groups: dict[str, list[str]] = {name: [] for name in PATCHES}
    for path in paths:
        groups[
            next(
                name for name, prefixes in PATCHES.items() if path.startswith(prefixes)
            )
        ].append(path)
    (HERE / "fixups").mkdir(exist_ok=True)
    for name, files in groups.items():
        out = HERE / "fixups" / name
        out.unlink(missing_ok=True)
        if files:
            diff = git(
                "diff",
                "--no-color",
                "--no-ext-diff",
                "--no-renames",
                "--no-indent-heuristic",
                "-U3",
                state["before_fixups"],
                final,
                "--",
                *files,
                cwd=target,
            )
            out.write_text(re.sub(r"[ \t]+$", "", diff, flags=re.M).rstrip("\n") + "\n")
            print(f"{out.relative_to(HERE)}: {len(files)} files")
    with tempfile.TemporaryDirectory() as scratch:
        tree = Path(scratch) / "final"
        git(
            "worktree",
            "add",
            "-q",
            "--detach",
            tree,
            git("rev-parse", f"{final}^{{commit}}", cwd=target).strip(),
        )
        keys = [warning_key(w) for w in state["converter_warnings"] + scan(tree)]
        git("worktree", "remove", "--force", tree)
    KNOWN.write_text("\n".join(sorted(keys)) + "\n")
    print(f"{KNOWN.relative_to(HERE)}: {len(keys)} warnings")
    manifest = (HERE / "manifest.toml").read_text()
    for key, value in (
        ("base", state["source"]),
        ("design", git("rev-parse", final, cwd=target).strip()),
    ):
        manifest = re.sub(
            rf'^{key} = ".*"', f'{key} = "{value[:12]}"', manifest, flags=re.M
        )
        print(f"{key} is now {value[:12]}")
    (HERE / "manifest.toml").write_text(manifest)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", maxsplit=1)[0])
    commands = parser.add_subparsers(required=True)
    c = commands.add_parser(
        "convert", help="convert the docs at a commit, in a separate worktree"
    )
    c.add_argument(
        "target", type=Path, help="worktree to write to. Created if it doesn't exist"
    )
    c.add_argument(
        "--source",
        default=MANIFEST["base"],
        help="commit with the RST docs (default: base in manifest.toml)",
    )
    c.add_argument(
        "--rename-only",
        action="store_true",
        help="stop after renaming, to commit that separately",
    )
    c.add_argument(
        "--merge-only",
        action="store_true",
        help="stop after merging the hand-written files, to settle and commit those separately",
    )
    c.set_defaults(run=cmd_convert)
    c = commands.add_parser(
        "refs", help="rebuild refs.json.gz for another source commit"
    )
    c.add_argument(
        "--source",
        default=MANIFEST["base"],
        help="commit with the RST docs (default: base in manifest.toml)",
    )
    c.add_argument(
        "--python",
        type=Path,
        help="use this Python instead of installing the source's Pixi environment",
    )
    c.set_defaults(run=cmd_refs)
    c = commands.add_parser("worklist", help="show what still needs attention")
    c.add_argument("target", type=Path)
    c.set_defaults(run=cmd_worklist)
    c = commands.add_parser(
        "check", help="check that only things on the worklist were edited"
    )
    c.add_argument("target", type=Path)
    c.add_argument(
        "--allow",
        action="append",
        default=[],
        metavar="FILE[:LINE]",
        help="also allow edits here",
    )
    c.add_argument(
        "--distance",
        type=int,
        default=15,
        help="how many lines from an item edits can be (default: 15)",
    )
    c.set_defaults(run=cmd_check)
    c = commands.add_parser(
        "freeze", help="save the corrections as patches for the next run"
    )
    c.add_argument("target", type=Path)
    c.add_argument(
        "--design",
        help="commit with the finished conversion (default: HEAD of the target)",
    )
    c.set_defaults(run=cmd_freeze)
    args = parser.parse_args()
    args.run(args)


if __name__ == "__main__":
    main()
