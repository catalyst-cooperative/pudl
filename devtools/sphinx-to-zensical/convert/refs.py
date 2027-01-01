"""The labels, titles and Python objects that links can point to, in refs.json.gz.

`run.py refs` makes that file, from a Sphinx build of the RST docs.
"""

import collections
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


class Resolver:
    """Finds the full names of Python objects, in the same places that Sphinx looks."""

    ALIASES = {"pd": "pandas", "np": "numpy", "gpd": "geopandas", "pl": "polars"}

    def __init__(self, refs: dict):
        self.objects = set(refs["objects"])
        self.own = {o for o in self.objects if o.startswith("pudl")}
        self.by_name = collections.defaultdict(set)
        for o in self.own:
            self.by_name[o.rsplit(".", 1)[-1]].add(o)

    def find(self, name: str, scope: str, module: str) -> tuple[str | None, bool]:
        """Return the full name, and whether it's a guess.

        `scope` is the full name of the object whose docstring mentions this one. A leading
        dot means that the name is probably a member of the same class.
        """
        name, in_class = name.lstrip("."), name.startswith(".")
        classes = []
        while scope != module and "." in scope:
            classes.append(f"{scope}.{name}")
            scope = scope.rpartition(".")[0]
        nearby = [*classes, f"{module}.{name}"]
        if not in_class:  # Names in the module come before those in the class.
            nearby = [name, nearby.pop(), *nearby]
        for full in nearby:
            if full in self.own:
                return full, False
        alias, dot, rest = name.partition(".")
        for full in (name, f"{self.ALIASES.get(alias, alias)}{dot}{rest}"):
            if full in self.objects:
                return full, False
        while "." in module:
            module = module.rpartition(".")[0]
            if (full := f"{module}.{name}") in self.own:
                return full, False
        if len(found := [o for o in self.own if o.endswith(f".{name}")]) == 1:
            return found[0], False
        found = self.by_name.get(name.rpartition(".")[2], ())
        if name.startswith("pudl.") and len(found) == 1:
            return next(iter(found)), True
        return None, False
