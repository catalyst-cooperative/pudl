import ast
import inspect
import pathlib
import re

for p in sorted(pathlib.Path("src/pudl").rglob("*.py")):
    for n in ast.walk(ast.parse(p.read_text())):
        for b in n.body if isinstance(getattr(n, "body", None), list) else []:
            if not (
                isinstance(b, ast.Expr)
                and isinstance(b.value, ast.Constant)
                and isinstance(b.value.value, str)
            ):
                continue
            L = inspect.cleandoc(b.value.value).split("\n")
            sec = None
            bad = 0
            first = None
            for i, l in enumerate(L):
                if l and not l[0].isspace():
                    m = re.match(r"(Examples?):$", l)
                    sec = m[1] if m else None
                if ">>>" in l and l.strip().startswith(">>>") and not sec:
                    bad += 1
                    first = first or i
            u = [
                i
                for i, l in enumerate(L)
                if re.match(r"Examples?:?$", l)
                and i + 1 < len(L)
                and (
                    L[i + 1].startswith("---")
                    or not L[i + 1].strip()
                    or not L[i + 1][0].isspace()
                )
            ]
            if bad or u:
                print(
                    p.relative_to("src/pudl"),
                    b.lineno,
                    getattr(n, "name", "module"),
                    bad,
                    "under" if u else "",
                )
