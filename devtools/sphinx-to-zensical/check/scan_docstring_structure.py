import ast
import collections
import inspect
import pathlib
import re

c = collections.Counter()
for p in sorted(pathlib.Path("src/pudl").rglob("*.py")):
    for n in ast.walk(ast.parse(p.read_text())):
        if not isinstance(getattr(n, "body", None), list):
            continue
        for b in n.body:
            if not (
                isinstance(b, ast.Expr)
                and isinstance(b.value, ast.Constant)
                and isinstance(b.value.value, str)
            ):
                continue
            L = inspect.cleandoc(b.value.value).split("\n")
            fence = False
            for i, l in enumerate(L):
                w = f"{p.relative_to('src/pudl')}:{b.lineno + i}"
                prev = L[i - 1] if i else ""
                if l.strip().startswith("```"):
                    fence = not fence
                if fence:
                    continue
                k = None
                if re.match(r"\s*[-=^~]{4,}\s*$", l):
                    k = "UNDER"
                elif re.search(r"(?<!:)::\s*$", l):
                    k = "LIT"
                elif m := re.match(r"(\s*)([*-]|\d+[.)]) ", l):
                    ind = len(m[1])
                    if (
                        prev.strip()
                        and not re.match(r"\s*([*-]|\d+[.)]) ", prev)
                        and len(prev) - len(prev.lstrip()) <= ind
                        and not prev.strip().endswith(":")
                        or prev.strip().endswith(":")
                        and not re.match(
                            r"(Args|Returns|Raises|Examples?|Notes?|Yields|Attributes):$",
                            prev.strip(),
                        )
                        and not re.match(r"\s*([*-]|\d+[.)]) ", prev)
                    ):
                        k = "LISTNOBLANK"
                    if ind % 4 and i > 0:
                        k = "NEST%d" % (ind % 4)
                elif re.search(r"\|_|_\||^\s*\|", l):
                    k = "LINEBLOCK"
                elif re.search(
                    r"(?<![\w`*\\])_[A-Za-z]\w*_(?!\w)|\bhttps?://\S+_\b\s*>`",
                    re.sub(r"`[^`]*`", "", l),
                ):
                    k = "UNDERSC"
                if k:
                    c[k] += 1
                    print(k, w, l[:110])
print(c)
