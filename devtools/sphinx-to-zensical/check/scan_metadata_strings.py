import ast
import collections
import pathlib
import re

pat = {
    "role": r":[\w:]+:`[^`]+`",
    "link": r"`[^`<]*<[^>`]+>`_{0,2}",
    "dbl": r"``[^`]+``",
    "named": r"`[^`<>]+`_(?!\w)",
    "bullet": r"(?m)^\s*\* ",
    "dir": r"\.\. ",
    "escape": r"\\[_*`]",
    "under": r"(?m)^\s*[-^~=]{4,}\s*$",
    "litblock": r"::\s*\n",
    "single": r"(?<![`:\w])`[^`<>]+`(?![_`])",
}
c = collections.Counter()
ex = collections.defaultdict(list)
files = collections.Counter()
for p in sorted(pathlib.Path("src/pudl/metadata").rglob("*.py")):
    tree = ast.parse(p.read_text())
    docs = set()
    for n in ast.walk(tree):
        if hasattr(n, "body") and isinstance(n.body, list):
            for b in n.body:
                if isinstance(b, ast.Expr) and isinstance(b.value, ast.Constant):
                    docs.add(id(b.value))
    for n in ast.walk(tree):
        if (
            isinstance(n, ast.Constant)
            and isinstance(n.value, str)
            and id(n) not in docs
        ):
            for k, r in pat.items():
                for m in re.finditer(r, n.value):
                    c[k] += 1
                    files[p.name] += 1
                    ex[k].append(
                        (
                            p.name,
                            n.lineno,
                            n.value[max(0, m.start() - 10) : m.end() + 15],
                        )
                    )
print(c)
print(files.most_common(60))
for k in ("named", "dir", "escape", "under", "litblock"):
    print(k, ex[k][:14])
for k in ("role", "link", "bullet", "single"):
    print(k, ex[k][:: max(1, len(ex[k]) // 9)])
