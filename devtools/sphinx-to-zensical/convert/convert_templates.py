"""Convert the prose in the data source and access example templates in place.

Usage: python convert_templates.py REFS REPO [TEMPLATE_NAME...]

The templates that lay out a whole page (package, resource, ...) are rewritten by hand.
"""

import re
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from refs import load
from rst2md import Converter

# Data source pages list their downloads with a shared template.
DOWNLOADS = re.compile(
    r"\{% for filename in download_paths -?%\}.*?\{% endfor %\}", re.S
)

refs = load(sys.argv[1])
templates = Path(sys.argv[2]) / "docs/templates"
paths = [templates / n for n in sys.argv[3:]] or [
    *sorted(templates.glob("*_child*.md.jinja")),
    *sorted(templates.glob("access_examples/*.md.jinja")),
]


def run(path):
    folder = (
        "data_dictionaries" if path.parent.name == "access_examples" else "data_sources"
    )
    conv = Converter(refs, f"{folder}/{path.name.split('_child')[0]}")
    text = conv.convert_jinja(path.read_text())
    text = DOWNLOADS.sub('{% include "download_links.md.jinja" %}', text)
    text = re.sub(r"^( *)-   ", r"\1- ", text, flags=re.M)
    path.write_text(text.replace(".rst.jinja", ".md.jinja"))
    return [f"{path.name}: {p}" for p in conv.problems]


with ThreadPoolExecutor(8) as pool:
    for problems in pool.map(run, paths):
        print("\n".join(problems)) if problems else None
