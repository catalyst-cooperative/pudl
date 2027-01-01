"""zs.py LOG [n]: summarize zensical diagnostics."""

import collections
import pathlib
import re
import sys

t = re.sub(r"\x1b\[[0-9;]*m", "", pathlib.Path(sys.argv[1]).open().read())
n = int(sys.argv[2]) if len(sys.argv) > 2 else 40
c = collections.Counter()
out = []
for b in re.split(r"(?=^(?:Warning|Error):)", t, flags=re.M):
    m = re.match(r"(Warning|Error): (.*)", b)
    if not m:
        continue
    loc = re.search(r"\[ (\S+) \]", b)
    src = re.search(r"^\s*(\d+) │ (.*)$", b, re.M)
    und = re.search(r"^\s*│ (\s*)(─[─┬]*)", b, re.M)
    frag = ""
    if src and und:
        s = len(und[1])
        frag = src[2][s : s + len(und[2])]
    c[m[2]] += 1
    out.append(f"{m[2][:40]} | {loc[1] if loc else ''} | {frag or b.strip()[:200]}")
print(c)
print("\n".join(out[:n]))
print(t.strip().splitlines()[-3:])
