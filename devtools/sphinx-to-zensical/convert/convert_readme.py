"""Convert README and CONTRIBUTING, and the pages under docs/ that include them.

Usage: python convert_readme.py REFS REPO

GitHub shows these two files as well, and doesn't support attributes like `{ #id }`,
admonitions, or images with paths under docs/ in the published site.
"""

import re
import sys
from pathlib import Path

from refs import load
from rst2md import Converter

refs, repo = load(sys.argv[1]), Path(sys.argv[2])
RAW = "https://raw.githubusercontent.com/catalyst-cooperative/pudl/main/"
HEADING_ID = re.compile(r"^(#+ .*?) \{ #[\w-]+ \}$", re.M)


def convert(name: str) -> str:
    conv = Converter(refs, name.removesuffix(".md"))
    text = conv.convert((repo / name).read_text())
    for problem in conv.problems:
        print(problem)
    return HEADING_ID.sub(r"\1", text)


def substitute(path: Path, *pairs: tuple[str, str]) -> None:
    text = path.read_text()
    for pattern, new in pairs:
        text, n = re.subn(pattern, lambda _, new=new: new, text)
        if n != 1:
            print(
                f"{path.relative_to(repo)}: expected one match for {pattern!r}, found {n}"
            )
    path.write_text(text)


readme = convert("README.md").lstrip("\n")
SECTIONS = ("orgs", "sustainers", "grants")
for name in SECTIONS:
    for edge in ("start", "end"):
        readme = readme.replace(
            f'<a id="pudl-{name}-{edge}"></a>', f"<!-- --8<-- [{edge}:{name}] -->"
        )
readme = re.sub(
    r"\[!\[([^\]]*)\]\((docs/[^)]+)\)\{ (width|height)=\"(\d+)\" \}\]\(([^)]+)\)",
    lambda m: (
        f'<a href="{m[5]}"><img src="{RAW}{m[2]}" alt="{m[1]}" {m[3]}="{m[4]}"></a>'
    ),
    readme,
)
(repo / "README.md").write_text(readme)

contributing = convert("CONTRIBUTING.md").replace(
    '<a id="after-intro"></a>', "<!-- --8<-- [start:after-intro] -->"
)


def quote(match: re.Match) -> str:
    """Turn an admonition into a block quote, which GitHub can show."""
    lines = re.sub(r"^    ", "", match[2], flags=re.M).strip("\n").split("\n")
    return "\n".join(f"> {line}".rstrip() for line in lines) + "\n\n"


contributing = re.sub(
    r'!!! tip(?: "(.*?)")?\n\n((?:    .*\n|\n)+)', quote, contributing
)
(repo / "CONTRIBUTING.md").write_text(
    contributing.rstrip() + "\n\n<!-- --8<-- [end:after-intro] -->\n"
)

docs = repo / "docs"
substitute(
    docs / "CONTRIBUTING.md", (r"INCLUDE .*", '--8<-- "CONTRIBUTING.md:after-intro"')
)
substitute(docs / "LICENSE.md", (r"INCLUDE .*", '--8<-- "LICENSE.txt"'))
substitute(
    docs / "index.md",
    *((rf"INCLUDE .*pudl_{k}_start.*", f'--8<-- "README.md:{k}"') for k in SECTIONS),
)
table = docs / "data_dictionaries/ferc1_db.csv"
rows = re.sub(r"`([^`<]+?)\s*<([^>]+)>`_{1,2}", r"[\1](\2)", table.read_text())
table.write_text(re.sub(r",$", "", rows, flags=re.M))  # There's an empty last column.
