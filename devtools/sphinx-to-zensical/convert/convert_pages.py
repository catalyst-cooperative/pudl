"""Convert every hand-written page (already renamed to .md) in place.

Usage: python convert_pages.py REFS REPO [PATH_UNDER_DOCS...]
"""

import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from refs import load
from rst2md import Converter

refs = load(sys.argv[1])
docs = Path(sys.argv[2]) / "docs"
names = sys.argv[3:] or [
    str(p.relative_to(docs))
    for p in sorted(docs.rglob("*.md"))
    if p.relative_to(docs).parts[0] not in ("templates", "pudl", "_build")
    and p.name != "code_of_conduct.md"
]


def run(name):
    conv = Converter(refs, name.removesuffix(".md"))
    path = docs / name
    path.write_text(conv.convert(path.read_text()))
    return conv.problems


with ThreadPoolExecutor(8) as pool:
    for problems in pool.map(run, names):
        print("\n".join(problems)) if problems else None
