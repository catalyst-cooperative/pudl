import difflib
import json
import pathlib
import re
import sys

s = json.load(pathlib.Path("/tmp/cmp/summary.json").open())
kind = sys.argv[1]
n = int(sys.argv[2])
W = lambda l: re.findall(r"\w+|[^\w\s]", " ".join(l))
k = 0
for p, r in s["pages"].items():
    api = p.startswith("autoapi/")
    if kind == "pt" and not api:
        for key, a, b in r["text"]:
            print("##", p)
            for l in list(difflib.unified_diff(a, b, lineterm="", n=0))[2:]:
                if not l.startswith("@@"):
                    print("  ", l[:210])
                    k += 1
                if k > n:
                    sys.exit()
    if kind == "pl" and not api:
        for key, g, a in r["links"]:
            print("##", p, len(g), len(a))
            print("   -", g[:6])
            print("   +", a[:6])
    if kind == "at" and api:
        for key, a, b in r["text"]:
            x, y = W(a), W(b)
            for t, i, j, u, v in difflib.SequenceMatcher(
                None, x, y, autojunk=False
            ).get_opcodes():
                if t != "equal":
                    print(
                        key,
                        "|",
                        " ".join(x[max(0, i - 3) : i]),
                        "[",
                        " ".join(x[i:j])[:90],
                        "=>",
                        " ".join(y[u:v])[:90],
                        "]",
                    )
                    k += 1
                    break
            if k > n:
                sys.exit()
    if kind == "al" and api:
        for key, g, a in r["links"]:
            print(key, g[:3], "=>", a[:3])
            k += 1
            if k > n:
                sys.exit()
if kind == "mo":
    print(
        [
            m
            for p, r in s["pages"].items()
            for m in r["missing_objects"]
            if not re.search(r"\.__\w+__$", m)
        ]
    )
