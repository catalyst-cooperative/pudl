"""Dump the labels, page titles and tables of a Sphinx build of the RST docs to JSON.

Usage: python dump_refs.py DOCTREES_DIR OUT_JSON

This needs the Python environment that the RST docs are built with. `run.py refs` runs it.
"""

import json
import pickle
import sys
from pathlib import Path

from docutils.nodes import make_id

from pudl.metadata.classes import all_resources

doctrees, out = map(Path, sys.argv[1:])
env = pickle.load((doctrees / "environment.pickle").open("rb"))
std = env.domaindata["std"]
refs = {
    "labels": {
        k: [doc, anchor, title]
        for k, (doc, anchor, title) in std["labels"].items()
        if doc
    }
    | {
        k: [d, a, k]
        for k, (d, a) in std["anonlabels"].items()
        if d and k not in std["labels"]
    },
    "titles": {k: v.astext() for k, v in env.titles.items()},
    "doc_files": {},
    "tables": {r.sphinx_ref_name: r.name for r in all_resources()},
    "table_ids": {r.name: make_id(r.sphinx_ref_name) for r in all_resources()},
}
out.write_text(json.dumps(refs, default=str))
