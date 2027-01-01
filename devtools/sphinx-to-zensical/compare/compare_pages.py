import collections
import difflib
import pathlib
import re
from concurrent.futures import ProcessPoolExecutor

from bs4 import BeautifulSoup

HERE = pathlib.Path(__file__).resolve().parents[1]
O = HERE / "sphinx-site"
N = HERE.parents[1] / "site"


def words(f, new):
    s = BeautifulSoup(f.read_text(), "lxml")
    ids = {e["id"] for e in s.find_all(id=True)}
    a = s.find("article", class_="md-content__inner" if new else "bd-article")
    if a is None:
        return ids, None
    for sel in (
        "a.headerlink",
        ".sd-summary-icon",
        ".sd-summary-state-marker",
        "script",
        "style",
        ".md-source-file",
        "a.md-content__button",
        ".tabbed-labels",
        "label.sd-tab-label",
        "span.linenos",
        "svg",
        "button",
        ".toctree-wrapper",
    ):
        for e in a.select(sel):
            e.decompose()
    t = a.get_text(" ")
    t = re.sub(r"\bNote\b|\bWarning\b|\bImportant\b|\bTip\b", "", t)
    return ids, re.sub(r"[!#](?=\d{2,5}\b)", "", t)


def norm(t):
    return re.findall(r"\w+", t)


def job(rel):
    o, n = O / rel, N / rel
    if not n.exists():
        return rel, "MISSING", [], []
    oi, ot = words(o, False)
    ni, nt = words(n, True)
    miss = sorted(
        i
        for i in oi - ni
        if not re.match(
            r"(id|cite|sd-tab|pst|rtd|search|index-|footnote|term|bd|theme|module-|main-)",
            i,
        )
    )
    if ot is None or nt is None:
        return rel, "NOART", miss, []
    a, b = norm(ot), norm(nt)
    d = []
    if a != b:
        for tag, i1, i2, j1, j2 in difflib.SequenceMatcher(
            None, a, b, autojunk=len(a) > 30000
        ).get_opcodes():
            if tag != "equal":
                d.append(
                    (
                        " ".join(a[max(0, i1 - 2) : i1]),
                        " ".join(a[i1:i2])[:110],
                        " ".join(b[j1:j2])[:110],
                    )
                )
    return rel, "ok", miss, d


if __name__ == "__main__":
    skip = (
        "autoapi/",
        "_modules/",
        "_static",
        "genindex",
        "py-modindex",
        "search.html",
        "_downloads",
        "_images",
    )
    rels = [
        p.relative_to(O).as_posix()
        for p in O.rglob("*.html")
        if not p.relative_to(O).as_posix().startswith(skip)
        and "data_dictionaries/pudl_db" not in str(p)
    ]
    with ProcessPoolExecutor(5) as ex:
        res = sorted(ex.map(job, rels))
    import pickle

    pickle.dump(res, pathlib.Path("/tmp/full.pkl").open("wb"))
    print(len(res), collections.Counter(r[1] for r in res))
    print("missing", [r[0] for r in res if r[1] != "ok"])
    print("identical text:", sum(1 for r in res if r[1] == "ok" and not r[3]))
    print("ids:")
    for r in res:
        if r[2]:
            print(" ", r[0], len(r[2]), r[2][:6])
    print("text:")
    for r in res:
        if r[3]:
            print(" ", r[0], len(r[3]), r[3][:2])
