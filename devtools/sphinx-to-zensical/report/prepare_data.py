"""Sort the differences between the two sites by cause, for the conversion report.

Usage: python prepare_data.py SUMMARY_JSON SPHINX_SITE ZENSICAL_SITE REPO OUT_JSON

SUMMARY_JSON is written by ../compare/compare_sites.py. Each difference is a run of words that
isn't the same in the two sites. Causes are assigned by the rules in `cause()`, in order, so
a difference that no rule recognizes ends up in "other" instead of being hidden.
"""

import ast
import difflib
import html
import json
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

from bs4 import BeautifulSoup

TOKEN = r"\w+|[^\w\s]"
ROLE = re.compile(
    r":(?:py:)?(?:ref|func|class|meth|const|mod|attr|obj|doc|data|exc|issue|pr|user):|:meth\b|`"
)
# Code that reads the built site, and was rewritten by hand along with its docstrings.
ADAPTED = ("pudl.deploy.zenodo_metadata", "pudl.scripts.zenodo_data_release")
# Pages about the docs themselves, or whose text had to change with them.
REWRITTEN = {
    "dev/build_docs.html",
    "dev/dev_setup.html",
    "dev/metadata.html",
    "dev/run_a_release.html",
}


def docstrings(source: str, module: str) -> dict[str, str]:
    out = {}

    def walk(node, path):
        previous = None
        for b in node.body:
            if (
                isinstance(b, ast.Expr)
                and isinstance(b.value, ast.Constant)
                and isinstance(b.value.value, str)
            ):
                out[f"{path}.{previous}" if previous else path] = b.value.value
            previous = None
            if isinstance(b, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                walk(b, f"{path}.{b.name}")
            elif isinstance(b, ast.AnnAssign) and isinstance(b.target, ast.Name):
                previous = b.target.id
            elif isinstance(b, ast.Assign) and isinstance(b.targets[0], ast.Name):
                previous = b.targets[0].id

    walk(ast.parse(source), module)
    return out


def edited_docstrings(repo: Path) -> tuple[set[str], set[str]]:
    """Names of objects whose docstrings were edited, and of all that have one."""
    git = lambda *a: (
        subprocess.run(
            ["git", "-C", repo, *a], capture_output=True, text=True, check=True
        ).stdout
    )  # noqa: E731
    # What the scripts wrote, before any corrections. Docstrings that differ were edited.
    state = Path(
        git("rev-parse", "--absolute-git-dir").strip(), "sphinx-to-zensical.json"
    )
    if not state.exists():
        sys.exit(f"{repo} wasn't converted by run.py, so edits can't be told apart.")
    converted = json.loads(state.read_text())["before_fixups"]
    name = lambda f: (
        f.removeprefix("src/")
        .removesuffix(".py")
        .removesuffix("/__init__")
        .replace("/", ".")
    )  # noqa: E731
    changed = set(
        git(
            "diff",
            "--name-only",
            "--diff-filter=M",
            converted,
            "HEAD",
            "--",
            "src/pudl/*.py",
        ).split()
    )
    edited, documented = set(), set()
    for f in git("ls-files", "src/pudl/*.py").split():
        new = docstrings((repo / f).read_text(), name(f))
        documented |= new.keys()
        if f in changed:
            old = docstrings(git("show", f"{converted}:{f}"), name(f))
            edited |= {
                k
                for k in new
                if re.findall(r"\w+", new[k]) != re.findall(r"\w+", old.get(k, ""))
            }
    return edited, documented


def cause(
    page: str, key: str, a: list[str], x: list[str], y: list[str], b: list[str]
) -> str:
    """Why a run of words changed from x to y, in text that was a and is now b."""
    old, new = " ".join(x), " ".join(y)
    if key.startswith("pudl.docs") or page in REWRITTEN:
        return "docs"
    if key.endswith(".model_config"):
        return "pydantic"
    if key and not b and key not in DOCUMENTED:
        if old.startswith("Show Value"):
            return "constants"
        return "pydantic" if "Usage Documentation" in old else "inherited"
    if key in EDITED or key.startswith(ADAPTED):
        return "edited"
    if "Usage Documentation" in old and "Models" in old:
        return "pydantic"
    if (
        ROLE.search(old.replace(" ", ""))
        or re.search(r": (ref|func|class|meth|const|mod|pr) :", old)
        or old in {"* *", "__"}
    ):
        return "markup"
    if (
        (old, new) == ("nrel", "nlr")
        or page == "data_sources/vcerare.html"
        or "eba - net" in old
    ):
        return "links"
    if old in {"Params :", ": param"} or old.startswith("type prime_mover_set"):
        return "markup"
    if (
        "github" in old + new
        or new in {"/ issues /", "/ pull /"}
        or re.fullmatch(r"/ blob / .*", new)
    ):
        return "urls"
    if (
        not re.search(r"\w", old + new)
        or re.fullmatch(r"(\W|\d+|[A-Za-z])( [.):])?", new)
        and re.fullmatch(r"\W*(\d+ \.)?", old)
    ):
        return "numbering" if re.search(r"\w", new) else "punctuation"
    if re.fullmatch(r"[\w.\[\], |]+ :", new) and not old:
        return "types"
    if not old:
        return "restored"
    return "other"


def side_by_side(old: list[str], new: list[str]):
    """The lines that differ, with their differing words marked, and those words."""
    split = lambda lines: re.findall(TOKEN, " ".join(lines))  # noqa: E731
    for tag, i1, i2, j1, j2 in difflib.SequenceMatcher(
        None, old, new, autojunk=False
    ).get_opcodes():
        if tag == "equal" or split(old[i1:i2]) == split(new[j1:j2]):
            continue
        a, b = (
            re.findall(r"\w+|\s+|[^\w\s]", "\n".join(x))
            for x in (old[i1:i2], new[j1:j2])
        )
        left, right = [], []
        for t, a1, a2, b1, b2 in difflib.SequenceMatcher(
            None, a, b, autojunk=False
        ).get_opcodes():
            for side, part, css in ((left, a[a1:a2], "del"), (right, b[b1:b2], "ins")):
                text = html.escape("".join(part))
                side.append(
                    text
                    if t == "equal" or not text.strip()
                    else f"<{css}>{text}</{css}>"
                )
        x, y = split(old[i1:i2]), split(new[j1:j2])
        runs = [
            (x[p:q], y[r:s])
            for t, p, q, r, s in difflib.SequenceMatcher(
                None, x, y, autojunk=False
            ).get_opcodes()
            if t != "equal"
        ]
        yield "".join(left), "".join(right), runs


def link_cause(
    page: str, key: str, text: str, old: str | None, new: str | None, urls: set[str]
) -> str:
    if key.startswith("pudl.docs") or page in REWRITTEN:
        return "docs"
    if old and new:
        if "/sponsors/" in old:
            return "sponsors"
        return "shadowed" if new.startswith("/autoapi/") else "retargeted"
    if old:
        if old.rstrip("/") in urls:
            return "link_text"
        if re.search(r"dagster\.io/docs|build_foreign_keys", old):
            return "lost_link"
        return "link_text" if re.search(r"/(issues|pull)/", old) else "links"
    return "new_link"


summary, sphinx, zensical, repo, out = (Path(p) for p in sys.argv[1:6])
data = json.loads(summary.read_text())
EDITED, DOCUMENTED = edited_docstrings(repo)
pages, counts, leftovers = {}, Counter(), []
for page, r in data["pages"].items():
    items = {}
    for key, a, b in r["text"]:
        rows = []
        for left, right, runs in side_by_side(a, b):
            causes = []
            for x, y in runs:
                c = cause(page, key, a, x, y, b)
                counts[c] += 1
                causes.append(c)
                if c == "other":
                    leftovers.append((page, key, " ".join(x)[:90], " ".join(y)[:90]))
            rows.append({"old": left, "new": right, "causes": sorted(set(causes))})
        items[key] = {"rows": rows, "links": []}
    for key, gone, added in r["links"]:
        links = []
        new_by_text = {}
        for t, u in added:
            new_by_text.setdefault(t, []).append(u)
        for t, u in gone:
            v = new_by_text[t].pop() if new_by_text.get(t) else None
            links.append([t, u, v])
        links += [[t, None, v] for t, vs in new_by_text.items() for v in vs]
        urls = {v.rstrip("/") for _, v in added}
        for row in links:
            row.append(link_cause(page, key, *row, urls))
        items.setdefault(key, {"rows": [], "links": []})["links"] = links
    pages[page] = {"items": items, "missing": r["missing_objects"]}

# Places on ordinary pages that other sites could link to, and that no longer exist.
lost_anchors = {}
for page in data["compared"]:
    if page.startswith("autoapi/"):
        continue
    old, new = (
        BeautifulSoup((s / page).read_text(), "lxml") for s in (sphinx, zensical)
    )
    ids = {e["id"] for e in new.find_all(id=True)}
    article = old.select_one("article.bd-article")
    gone = (
        [
            e["id"]
            for e in article.select(
                "section[id], span[id], h1[id], h2[id], h3[id], h4[id]"
            )
            if e["id"] not in ids
        ]
        if article
        else []
    )
    gone = [i for i in gone if not re.fullmatch(r"id\d+|index-\d+|footnote.*", i)]
    if gone:
        lost_anchors[page] = gone

out.write_text(
    json.dumps(
        {
            "totals": data["totals"],
            "compared": data["compared"],
            "missing_pages": data["missing_pages"],
            "pages": pages,
            "lost_anchors": lost_anchors,
        }
    )
)
print(counts, len(EDITED), "edited docstrings")
print(
    Counter(
        l[3] for p in pages.values() for i in p["items"].values() for l in i["links"]
    )
)
print({k: v[:8] for k, v in lost_anchors.items()})
print(len(leftovers), "unexplained")
for row in leftovers[:90]:
    print("  ", row)
