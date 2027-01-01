"""Indent nested lists in docstrings by four spaces, and put a blank line before lists.

Usage: python fix_nested_lists.py REPO

Python-Markdown needs both, and RST needs neither.
"""

import ast
import pathlib
import re
import sys

B = r"(\s*)([*-]|\d+[.)]) "
for p in sorted(pathlib.Path(sys.argv[1], "src/pudl").rglob("*.py")):
    if p.name == "dbt_schema.py":
        continue
    src = p.read_text()
    if re.search(r"^<<<<<<< ", src, re.M):  # Left for the worklist.
        continue
    L = src.split("\n")
    ch = False
    spans = []
    for n in ast.walk(ast.parse(src)):
        if isinstance(getattr(n, "body", None), list):
            for b in n.body:
                if (
                    isinstance(b, ast.Expr)
                    and isinstance(b.value, ast.Constant)
                    and isinstance(b.value.value, str)
                ):
                    spans.append((b.value.lineno - 1, b.value.end_lineno))
    ins = []
    for a, z in spans:
        parent = None
        shifting = False
        fence = False
        for i in range(a, z):
            l = L[i]
            ind = len(l) - len(l.lstrip())
            if l.strip().startswith("```"):
                fence = not fence
            if fence or not l.strip():
                continue
            m = re.match(B, l)
            if m:
                if parent is not None and ind == parent + 2:
                    L[i] = "  " + l
                    shifting = True
                    ch = True
                    continue
                parent = ind
                shifting = False
                prev = L[i - 1]
                if (
                    i > a
                    and prev.strip().endswith(":")
                    and not re.match(B, prev)
                    and not re.match(
                        r"\s*(Args|Returns|Raises|Examples?|Notes?|Yields|Attributes):$",
                        prev,
                    )
                    and len(prev) - len(prev.lstrip()) <= ind
                ):
                    ins.append(i)
            elif parent is not None and ind <= parent:
                parent = None
                shifting = False
            elif shifting and ind >= parent + 4:
                L[i] = "  " + l
            elif shifting:
                shifting = False
    for i in sorted(set(ins), reverse=True):
        L.insert(i, "")
        ch = True
    if ch:
        p.write_text("\n".join(L))
