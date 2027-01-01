"""Compare what readers see in the Sphinx and Zensical builds of the PUDL docs.

Usage: python compare_sites.py SPHINX_SITE ZENSICAL_SITE OUTPUT_DIR

Every page in both builds is reduced to the same kind of plain text outline, containing
its headings, paragraphs, list items, table rows, code blocks and images, one per line.
The outlines are compared exactly, and so are the links on each page. Docstrings are
compared object by object, since the two tools lay out the API reference differently.
Nothing is sampled and there are no thresholds, so the same input always gives the same
report. The only differences that are ignored are those listed in `RULES`.

Writes report.html (side by side differences), summary.json, and the outlines in old/ and
new/, which can be compared with any other diff tool.
"""

import difflib
import html
import json
import posixpath
import re
import sys
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from urllib.parse import unquote, urldefrag, urljoin

from bs4 import BeautifulSoup, NavigableString, Tag

RULES = """
Whitespace, line wrapping, and curly versus straight quotes and dashes are ignored.
Site furniture is left out: navigation, headers, footers, permalinks, copy buttons, icons.
"PR #123" and "issue #123" links: Sphinx showed "#123" and Zensical shows "#123" or "!123".
User links: Sphinx showed "@user", and so does Zensical.
Lists of subpages are left out. Sphinx generated them, and now they're written by hand.
"()" after a function name, which Sphinx added to links.
"(PDF)" or "(HTML)" after the name of a download, which we added.
Labels of tabs are compared as a set at the end of the page, since their order differs.
"Return type" of a function is left out, along with other types.
Links: `_downloads/<hash>/x` and `_images/x` are compared by file name.
Links: `autoapi/pudl/x/index.html` and `autoapi/pudl/x.html` are the same page.
Links: "#module-pudl.x" and "#pudl.x" are the same place.
API reference: signatures, types and source code are left out; docstring text is kept.
"""

DROP = (
    "a.headerlink, script, style, svg, button, .linenos, .linenodiv, .md-source-file, "
    ".toctree-wrapper, .sd-summary-icon, .sd-summary-state-marker, nav, input, "
    ".md-content__button, .viewcode-link, .md-code__nav, .prev-next-footer"
)
SKIP = (
    "_modules/",
    "_static/",
    "_downloads/",
    "_images/",
    "genindex",
    "py-modindex",
    "search.html",
)
SUBPAGES = ("/data.html", "/code.html", "citations_media/index.html", "data_dictionaries/index.html",
            "data_sources/index.html", "dev/index.html", "methodology/index.html")  # fmt: skip
BLOCK = {"p", "ul", "ol", "dl", "table", "pre", "div", "section", "blockquote", "details",
         "figure", "article", "h1", "h2", "h3", "h4", "h5", "h6", "li", "dd", "dt", "aside",
         "summary", "figcaption", "hr"}  # fmt: skip


def clean(text: str) -> str:
    for a, b in (("“", '"'), ("”", '"'), ("‘", "'"), ("’", "'"), ("—", "---"),
                 ("–", "--"), ("…", "..."), ("\xa0", " "), ("\u200b", ""), ("¶", "")):  # fmt: skip
        text = text.replace(a, b)
    text = re.sub(r"[!#](?=\d{2,5}\b)", "#", text)
    text = re.sub(r"(?<=\w)\(\)", "", text)
    text = re.sub(r" \((PDF|HTML)\)$", "", text)
    text = re.sub(r"\s+", " ", text).strip()
    return re.sub(r"\s+([.,;:)\]])", r"\1", re.sub(r"([(\[])\s+", r"\1", text))


def target(href: str, page: str) -> str:
    """Make a link comparable between the two sites."""
    if re.match(r"(https?:|mailto:|ftp:)", href):
        href = href.replace("https://docs.catalyst.coop/pudl/en/latest/", "/")
        if not href.startswith("/"):
            return unquote(href).rstrip("/")
    path, anchor = urldefrag(urljoin("/" + page, href))
    path = re.sub(r"^/_downloads/[0-9a-f]+/", "FILE:", path)
    if (
        re.search(r"\.(pdf|zip|csv|txt|md|xlsx?|png|jpe?g|svg|html?)$", path)
        and "data_sources/" in path
        and path.count("/") > 2
    ):
        path = "FILE:" + posixpath.basename(path)
    path = re.sub(r"^(/autoapi/.*)/index\.html$", r"\1.html", path)
    anchor = unquote(anchor).removeprefix("module-")
    if anchor and path == "/autoapi/" + anchor.replace(".", "/") + ".html":
        anchor = ""
    return path + (f"#{anchor}" if anchor else "")


def outline(root: Tag, page: str, links: list) -> list[str]:
    lines: list[str] = []
    buf: list[str] = []
    prefix = [""]

    def flush():
        text = clean("".join(buf))
        buf.clear()
        if text:
            lines.append(prefix[0] + text)
            if prefix[0].strip() in {"-", "#", "##", "###", "####", "#####", "######"}:
                prefix[0] = ""

    def walk(node):
        for child in node.children:
            if isinstance(child, NavigableString):
                if type(child) is NavigableString:
                    buf.append(str(child))
                continue
            name = child.name
            if name == "a" and child.get("href"):
                text = clean(child.get_text())
                if text:
                    links.append((text, target(child["href"], page)))
            if name == "br":
                buf.append(" ")
            elif name == "img":
                flush()
                src = child.get("src", "")
                lines.append(
                    f"![{clean(child.get('alt') or '')}]({posixpath.basename(src)})"
                )
            elif name == "pre":
                flush()
                code = child.get_text().strip("\n")
                lines.extend(
                    "    " + x.rstrip() for x in code.splitlines() if x.strip()
                )
            elif name == "table":
                flush()
                if child.caption and clean(child.caption.get_text()):
                    lines.append(clean(child.caption.get_text()))
                for tr in child.find_all("tr"):
                    cells = tr.find_all(["td", "th"], recursive=False)
                    for a in tr.find_all("a", href=True):
                        if clean(a.get_text()):
                            links.append((clean(a.get_text()), target(a["href"], page)))
                    row = [
                        clean(c.get_text(" " if c.find(["p", "li", "br"]) else ""))
                        for c in cells
                    ]
                    while row and not row[-1]:
                        row.pop()
                    if row:
                        lines.append("| " + " | ".join(row))
            elif name in BLOCK:
                flush()
                if re.fullmatch("h[1-6]", name):
                    prefix[0] = "# "
                elif name == "li":
                    prefix[0] = "- "
                walk(child)
                flush()
                prefix[0] = ""
            else:
                walk(child)

    walk(root)
    flush()
    return lines


def load(path: Path) -> Tag | None:
    soup = BeautifulSoup(path.read_text(), "lxml")
    article = soup.select_one("article.md-content__inner, article.bd-article")
    if article:
        labels = article.select(".tabbed-labels label, label.sd-tab-label")
        tabs = sorted(clean(x.get_text()) for x in labels)
        for x in labels:
            x.decompose()
        for x in tabs:
            p = soup.new_tag("p")
            p.string = f"[tab] {x}"
            article.append(p)
        # Pages that consist of a list of subpages.
        for ul in article.find_all("ul", recursive=False):
            items = ul.find_all("li", recursive=False)
            if (
                items
                and all(
                    li.a and clean(li.get_text()) == clean(li.a.get_text())
                    for li in items
                )
                and path.as_posix().endswith(SUBPAGES)
            ):
                ul.decompose()
        for el in article.select(DROP):
            el.decompose()
    return article


def docstrings(article: Tag, page: str, new: bool) -> dict[str, tuple[list[str], list]]:
    """Text of each documented object, by its full name."""
    out = {}
    if new:
        found = [
            (o, o.find(re.compile("^h[1-6]$"), id=True))
            for o in article.select(".doc-object")
        ]
        items = [(h["id"], o.find("div", class_="doc-contents")) for o, h in found if h]
        drop = ".doc-children, .doc-object, details.mkdocstrings-source, .doc-signature, .doc-class-bases"
    else:
        items = []
        module = article.find("section", id=re.compile("^module-"))
        if module:
            items.append((module["id"].removeprefix("module-"), module))
        for dl in article.select("dl.py"):
            for dt in dl.find_all("dt", id=True, recursive=False):
                items.append((dt["id"], dl.find("dd", recursive=False)))
        drop = "dl.py, #attributes, #classes, #functions, #submodules, #subpackages, #exceptions, #module-contents, #package-contents"
    # Copies, because removing an object's children also removes objects inside it.
    copies = [(i, BeautifulSoup(str(b), "lxml")) for i, b in items if b]
    for name, body in copies:
        root = body.find(["div", "dd", "section"])
        for el in root.select(drop):
            if el is not root and el.parent is not None:
                el.decompose()
        if new:
            for p in root.find_all("p"):
                if p.get_text().strip().startswith("Bases:"):
                    p.decompose()
        else:
            for h in root.find_all("h1"):
                h.decompose()
            for p in root.find_all("p"):
                if p.get_text().strip().startswith("Bases:"):
                    p.decompose()
        fields = []
        # Parameters, returns and raises: "- name: description", without the types.
        if new:
            for table in root.select("table"):
                head = [clean(th.get_text()) for th in table.select("thead th")]
                if "Description" not in head or not {"Type", "Name"} & set(head):
                    continue
                d = head.index("Description")
                for tr in table.select("tbody tr"):
                    td = tr.find_all("td", recursive=False)
                    who = clean(td[0].get_text()) if head[0] == "Name" else ""
                    if who or clean(td[d].get_text()):
                        fields.append((who, td[d]))
                title = table.find_previous("p")
                if title and title.find(class_="doc-section-title"):
                    title.decompose()
                table.extract()
        else:
            for dl in root.select("dl.field-list"):
                for dt, dd in zip(
                    dl.find_all("dt", recursive=False),
                    dl.find_all("dd", recursive=False),
                ):
                    kind = clean(dt.get_text()).rstrip(":")
                    if kind in {"Return type", "Type"}:
                        continue
                    rows = (
                        dd.select(":scope > ul.simple > li, :scope > ul > li")
                        if kind in {"Parameters", "Raises", "Keyword Arguments"}
                        else []
                    )
                    for row in rows or [dd]:
                        who = (
                            row.find("strong")
                            if kind in {"Parameters", "Raises", "Keyword Arguments"}
                            else None
                        )
                        label = (
                            clean(who.get_text()) if who and kind != "Raises" else ""
                        )
                        first = row.find("p") or row
                        if kind not in {"Returns", "Yields"}:
                            # Remove "name (type) – ", up to the first dash.
                            for c in list(first.children):
                                t = c.get_text() if isinstance(c, Tag) else str(c)
                                if "–" in t:
                                    c.replace_with(t.split("–", 1)[1])
                                    break
                                c.extract()
                        fields.append((label, row))
                dl.extract()
        links: list = []
        lines = outline(root, page, links)
        for who, cell in fields:
            text = " ".join(
                x.removeprefix("- ").strip() for x in outline(cell, page, links)
            )
            if who or text:
                lines.append(f"@ {who}: {text}" if who else f"@ {text}")
        out[name] = (lines, links)
    return out


def words(lines: list[str]) -> list[str]:
    return re.findall(r"\w+|[^\w\s]", " ".join(lines))


def compare(args):
    old_root, new_root, page, new_page = args
    a, b = load(old_root / page), load(new_root / new_page)
    result = {
        "page": page,
        "text": [],
        "links": [],
        "missing_objects": [],
        "objects": 0,
    }
    if a is None or b is None:
        # Redirect pages have no content in either build.
        result["note"] = f"no article: old={a is None} new={b is None}"
        if (a is None) != (b is None):
            result["text"].append(
                (
                    "",
                    ["(no content)"] if a is None else ["(content)"],
                    ["(no content)"] if b is None else ["(content)"],
                )
            )
        return result, [], []
    if page.startswith("autoapi/"):
        x, y = docstrings(a, page, False), docstrings(b, new_page, True)
        result["objects"] = len(x)
        result["missing_objects"] = sorted(x.keys() - y.keys())
        pairs = [(k, x[k], y[k]) for k in x if k in y]
        old_lines = [l for k, v, _ in pairs for l in [f"=== {k}", *v[0]]]
        new_lines = [l for k, _, v in pairs for l in [f"=== {k}", *v[0]]]
    else:
        la, lb = [], []
        old_lines, new_lines = outline(a, page, la), outline(b, new_page, lb)
        pairs = [("", (old_lines, la), (new_lines, lb))]
    for key, (ol, ok), (nl, nk) in pairs:
        # An object or page is only equal if all of its words and punctuation are.
        if words(ol) != words(nl):
            result["text"].append((key, ol, nl))
        gone, added = Counter(ok) - Counter(nk), Counter(nk) - Counter(ok)
        if gone or added:
            result["links"].append(
                (key, sorted(gone.elements()), sorted(added.elements()))
            )
    return result, old_lines, new_lines


def markup(old: list[str], new: list[str]) -> str:
    """Show only the lines that differ, with the words that differ highlighted."""
    rows = []
    for tag, i1, i2, j1, j2 in difflib.SequenceMatcher(
        None, old, new, autojunk=False
    ).get_opcodes():
        if tag == "equal" or words(old[i1:i2]) == words(new[j1:j2]):
            continue
        a, b = (
            re.findall(r"\w+|\s+|[^\w\s]", "\n".join(x))
            for x in (old[i1:i2], new[j1:j2])
        )
        left, right = [], []
        for t, a1, a2, b1, b2 in difflib.SequenceMatcher(
            None, a, b, autojunk=False
        ).get_opcodes():
            for side, part, css in ((left, a[a1:a2], "del"), (right, b[b1:b2], "ins")):
                text = html.escape("".join(part))
                side.append(
                    text
                    if t == "equal" or not text.strip()
                    else f"<{css}>{text}</{css}>"
                )
        rows.append(f"<tr><td>{''.join(left)}</td><td>{''.join(right)}</td></tr>")
    return "".join(rows)


def main():
    old_root, new_root, out = (Path(p) for p in sys.argv[1:4])
    jobs, missing = [], []
    for path in sorted(old_root.rglob("*.html")):
        page = path.relative_to(old_root).as_posix()
        if page.startswith(SKIP):
            continue
        new_page = page
        if page.startswith("autoapi/"):
            flat = re.sub(r"/index\.html$", ".html", page)
            new_page = flat if (new_root / flat).exists() else page
        if (new_root / new_page).exists():
            jobs.append((old_root, new_root, page, new_page))
        else:
            missing.append(page)
    with ProcessPoolExecutor(6) as pool:
        results = list(pool.map(compare, jobs, chunksize=4))
    body, summary = [], {"missing_pages": missing, "compared": {}, "pages": {}}
    totals = Counter()
    for (r, old, new), job in zip(results, jobs):
        for name, lines in (("old", old), ("new", new)):
            f = out / name / (r["page"] + ".txt")
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_text("\n".join(lines) + "\n")
        kind = "api" if r["page"].startswith("autoapi/") else "page"
        totals[f"{kind}s compared"] += 1
        totals[f"{kind}s identical"] += not (
            r["text"] or r["links"] or r["missing_objects"]
        )
        totals[f"{kind}s with different text"] += bool(r["text"])
        totals[f"{kind}s with different links"] += bool(r["links"])
        totals["api objects compared"] += r["objects"]
        totals["api objects with different text"] += (
            len(r["text"]) if kind == "api" else 0
        )
        totals["api objects missing"] += len(r["missing_objects"])
        # Every page that was compared, with its number of Python objects.
        summary["compared"][r["page"]] = r["objects"]
        if not (r["text"] or r["links"] or r["missing_objects"]):
            continue
        summary["pages"][r["page"]] = {
            k: r[k] for k in ("text", "links", "missing_objects")
        }
        parts = []
        for key, a, b in r["text"]:
            rows = markup(a, b)
            if key:
                parts.append(f"<h3>{html.escape(key)}</h3>")
            parts.append(
                f"<table><tr><th>Sphinx</th><th>Zensical</th></tr>{rows}</table>"
            )
        if r["missing_objects"]:
            parts.append(
                f"<p><b>No longer listed:</b> {html.escape(', '.join(r['missing_objects']))}</p>"
            )
        for key, gone, added in r["links"]:
            cells = (
                "<br>".join(html.escape(f"{t} → {u}") for t, u in x)
                for x in (gone, added)
            )
            parts.append(
                f"<h4>Links {html.escape(key)}</h4><table><tr><td>{'</td><td>'.join(cells)}</td></tr></table>"
            )
        n = f"{len(r['text'])} text, {len(r['links'])} link, {len(r['missing_objects'])} missing"
        body.append(
            f"<details><summary>{html.escape(r['page'])} <small>({n})</small></summary>{''.join(parts)}</details>"
        )
    summary["totals"] = totals
    (out / "summary.json").write_text(json.dumps(summary, indent=1))
    style = (
        "body{font:14px system-ui;margin:2em}table{width:100%;table-layout:fixed;border-collapse:collapse}"
        "td,th{border:1px solid #ccc;padding:6px;vertical-align:top;white-space:pre-wrap;overflow-wrap:anywhere;"
        "font:12px ui-monospace,monospace}del{background:#fdb8c0;text-decoration:none}ins{background:#acf2bd;"
        "text-decoration:none}summary{cursor:pointer;font-weight:600;padding:4px}"
    )
    counts = "".join(f"<li>{k}: {v}</li>" for k, v in totals.items())
    (out / "report.html").write_text(
        f"<!doctype html><meta charset=utf-8><title>PUDL docs: Sphinx and Zensical</title><style>{style}</style>"
        f"<h1>PUDL docs: Sphinx and Zensical</h1><ul>{counts}<li>pages missing: {html.escape(str(missing))}</li></ul>"
        f"<h2>Differences that are ignored</h2><pre>{html.escape(RULES)}</pre><h2>Pages that differ</h2>{''.join(body)}"
    )
    print(json.dumps({**totals, "missing pages": missing}, indent=1))


if __name__ == "__main__":
    main()
