import ast
import subprocess


def norm(s):
    t = ast.parse(s)
    for n in ast.walk(t):
        if isinstance(getattr(n, "body", None), list):
            n.body = [
                b
                for b in n.body
                if not (
                    isinstance(b, ast.Expr)
                    and isinstance(b.value, ast.Constant)
                    and isinstance(b.value.value, str)
                )
            ]
    return ast.dump(t)


def show(r, f):
    return subprocess.run(
        ["git", "show", f"{r}:{f}"], capture_output=True, text=True
    ).stdout


fs = subprocess.run(
    "git diff --name-only --diff-filter=M 04092e0841 a9070326f4 -- *.py",
    shell=True,
    capture_output=True,
    text=True,
).stdout.split()
d = [f for f in fs if norm(show("04092e0841", f)) != norm(show("a9070326f4", f))]
print(len(fs), "files compared; code differs in", d)
