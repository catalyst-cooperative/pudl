"""The labels, titles and Python objects that links can point to, in refs.json.gz.

`run.py refs` makes that file, from a Sphinx build of the RST docs.
"""

import gzip
import json
import re
import urllib.request
import zlib
from pathlib import Path


def load(path: str | Path) -> dict:
    return json.loads(gzip.decompress(Path(path).read_bytes()))


def save(refs: dict, path: str | Path) -> None:
    # Leaving out the time makes the same contents give the same file.
    text = json.dumps(refs, sort_keys=True, separators=(",", ":"))
    Path(path).write_bytes(gzip.compress(text.encode(), 9, mtime=0))


def inventory(url: str) -> set[str]:
    """Names of the objects in a Sphinx inventory."""
    # Some sites refuse Python's default client name.
    request = urllib.request.Request(url, headers={"User-Agent": "sphinx-to-zensical"})  # noqa: S310
    with urllib.request.urlopen(request, timeout=60) as response:  # noqa: S310
        body = zlib.decompress(response.read().split(b"\n", 4)[4]).decode()
    return {line.split(" ")[0] for line in body.splitlines() if " std:doc" not in line}


def pudl_objects(src: Path) -> set[str]:
    """Names of the objects in PUDL's API reference, found without importing it."""
    import griffe

    found = set()

    def walk(obj, path):
        found.add(path)
        for name, member in {
            **getattr(obj, "inherited_members", {}),
            **obj.members,
        }.items():
            inherited = name not in obj.members
            if re.fullmatch(r"__.*__", name) or (member.is_alias and not inherited):
                continue
            if inherited:
                found.add(f"{path}.{name}")
            else:
                walk(member, f"{path}.{name}")

    walk(griffe.load("pudl", search_paths=[src], allow_inspection=False), "pudl")
    return found
