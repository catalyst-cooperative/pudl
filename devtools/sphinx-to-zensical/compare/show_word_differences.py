import difflib
import json
import pathlib
import re
import sys

s = json.load(pathlib.Path("/tmp/cmp/summary.json").open())
api = sys.argv[1] == "api"
pat = sys.argv[2] if len(sys.argv) > 2 else ""
W = lambda l: re.findall(r"\w+|[^\w\s]", " ".join(l))
for p, r in s["pages"].items():
    if p.startswith("autoapi/") != api:
        continue
    for key, a, b in r["text"]:
        if pat and not re.search(pat, key or p):
            continue
        x, y = W(a), W(b)
        out = []
        if len(x) > 60000:
            x, y = a, b
        for t, i, j, u, v in difflib.SequenceMatcher(
            None, x, y, autojunk=len(x) > 20000
        ).get_opcodes():
            if t != "equal":
                out.append(
                    f"{' '.join(x[max(0, i - 3) : i])[-60:]} [ {' '.join(x[i:j])[:150]} => {' '.join(y[u:v])[:150]} ]"
                )
        print("##", key or p, len(out))
        [print("    ", o) for o in out[: 12 if not api else 5]]
