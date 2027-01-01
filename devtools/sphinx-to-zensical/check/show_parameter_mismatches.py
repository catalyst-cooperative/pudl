import ast
import re
from pathlib import Path

want = {}
for l in Path("/tmp/zb.log").open():
    m = re.match(r"griffe: (\S+?):(\d+): Parameter '(.*?)' does not", l)
    if m:
        want.setdefault(m[1], []).append(m[3])
for f, ps in want.items():
    src = Path(f).read_text()
    t = ast.parse(src)
    for n in ast.walk(t):
        if isinstance(n, (ast.FunctionDef, ast.ClassDef, ast.AsyncFunctionDef)):
            d = ast.get_docstring(n) or ""
            m = re.search(
                r"(?ms)^(Args|Arguments|Params|Parameters|Attributes):\n(.*?)(?=^\S|\Z)",
                d,
            )
            if not m:
                continue
            if isinstance(n, ast.ClassDef):
                names = []
            else:
                a = n.args
                names = (
                    [x.arg for x in a.posonlyargs + a.args + a.kwonlyargs]
                    + ([a.vararg.arg] if a.vararg else [])
                    + ([a.kwarg.arg] if a.kwarg else [])
                )
            hit = [
                p
                for p in ps
                if re.search(rf"(?m)^ +\**{re.escape(p)}(?: \(.*?\))?:", m[2])
            ]
            if hit and not all(h in names for h in hit):
                print(
                    f"##### {f}:{n.lineno} {n.name}({', '.join(names)})  BAD={[h for h in hit if h not in names]}  deco={[ast.unparse(x)[:60] for x in n.decorator_list]}"
                )
                print(m[0].rstrip()[:1500])
