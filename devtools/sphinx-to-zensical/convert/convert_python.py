"""Convert the RST in Python docstrings, strings and comments to Markdown, in place.

Usage: python convert_python.py REFS REPO [PATH...]

Docstrings under src/ get links, since they're rendered in the API reference. Metadata
strings name tables in plain backticks. Everything else gets plain code spans.
"""

import ast
import collections
import io
import pathlib
import re
import sys
import textwrap
import tokenize

from refs import load

refs = load(sys.argv[1])
repo = pathlib.Path(sys.argv[2])
objects = set(refs["objects"])
own = {o for o in objects if o.startswith("pudl")}
by_name = collections.defaultdict(set)
for o in own:
    by_name[o.rsplit(".", 1)[-1]].add(o)
tables = set(refs["tables"].values())
BASE = "https://docs.catalyst.coop/pudl/en/latest/"
stats = collections.Counter()
warnings = []
ALIASES = {"pd": "pandas", "np": "numpy", "gpd": "geopandas", "pl": "polars"}
PY = "func class meth mod attr data const exc obj function".split()


def doc_link(title, page, anchor=""):
    return f"[{title}]({BASE}{page}.html{'#' + anchor if anchor else ''})"


def role(m, mode, scope, where):
    kind, body = m[1].split(":")[-1], re.sub(r"\s+", " ", m[2])
    t = re.fullmatch(r"(.*?)\s*<([^>]+)>", body)
    title, target = (t[1], t[2]) if t else (None, body)
    stats[kind] += 1
    if kind in PY:
        short = target.startswith("~")
        target = re.sub(r"\s", "", target.lstrip("~!"))
        target = target.lstrip(".")
        name = title or (target.rsplit(".", 1)[-1] if short else target)
        bare = target.removesuffix("()")
        if mode != "doc":
            return f"`{title or bare}`"
        if not title:
            name = name.removesuffix("()")
        found = None
        parts = scope.split(".")
        for i in range(len(parts), 0, -1):  # innermost scope first
            c = ".".join([*parts[:i], bare])
            if c in own:
                found = c
                break
        if found:
            # Resolvable from where it's written, so the short name is enough.
            return (
                f"[`{name}`][{'' if name == bare else bare}]"
                if title is None or name == bare
                else f"[`{name}`][{bare}]"
            )
        if bare in objects:
            found = bare
        elif (
            full := re.sub(r"^(pd|np|gpd|pl)\.", lambda a: ALIASES[a[1]] + ".", bare)
        ) in objects:
            found = full
        elif len(c := [o for o in own if o.endswith("." + bare)]) == 1:
            found = c[0]
        elif (
            bare.startswith("pudl.")
            and kind != "mod"  # A module that's gone hasn't become a function.
            and len(c := by_name.get(bare.rsplit(".", 1)[-1], ())) == 1
        ):
            found = next(iter(c))
            warnings.append(f"{where}: guessed {bare} -> {found}")
        if found:
            return f"[`{name}`][{'' if name == found else found}]"
        warnings.append(f"{where}: unresolved {kind} {bare}")
        return f"`{name}`"
    if kind == "ref":
        table = refs["tables"].get(target) or (target if target in tables else None)
        if table or (not title and re.match(r"(i?_?core|out)_", target)):
            table = table or target
            if table not in tables:
                warnings.append(f"{where}: no such table {table}")
                return f"`{table}`"
            return f"[`{table}`][]" if mode == "doc" else f"`{table}`"
        if target in refs["labels"]:
            page, anchor, text = refs["labels"][target]
            return doc_link(title or text, page, anchor)
    if kind == "doc":
        page = target.lstrip("/")
        if page in refs["titles"]:
            return doc_link(title or refs["titles"][page], page)
    if kind == "file":
        return f"`{target}`"
    if kind in ("issue", "pr"):
        return "#" + target.lstrip("#")
    if kind == "user" and target:
        return f"[@{target}](https://github.com/{target})"
    warnings.append(f"{where}: left role {m[0]}")
    return m[0]


def inline(s, mode, scope, where):
    s = re.sub(r":((?:py:)?[a-z]+):`([^`]+)`", lambda m: role(m, mode, scope, where), s)

    def link(m):
        stats["link"] += 1
        return f"[{m[1].rstrip()}]({m[2]})"

    s = re.sub(r"(?<!`)`([^`<>]+?)\s*<((?:https?|mailto):[^>\s]+)>`_{1,2}", link, s)
    s, n = re.subn(r"(?<!`)``([^`\n]+(?:\n[^`\n]+)?)``(?!`)", r"`\1`", s)
    stats["code"] += n
    s, n = re.subn(r"(?m)^(\s*)\.\. (note|warning)::\n\s*\n", r"\1!!! \2\n\n", s)
    stats["admonition"] += n
    return s


def number_lists(text):
    """Number the items of RST lists that are written with `#.`."""
    out, counts = [], {}
    for line in text.split("\n"):
        ind = len(line) - len(line.lstrip())
        if m := re.match(r"(\s*)#\. +(.*)", line):
            counts = {k: v for k, v in counts.items() if k <= ind}
            counts[ind] = counts.get(ind, 0) + 1
            line = f"{m[1]}{counts[ind]}. {m[2]}"
        elif line.strip():  # A paragraph that isn't part of an item ends the list.
            counts = {k: v for k, v in counts.items() if k < ind}
        out.append(line)
    return "\n".join(out)


def grid_tables(text):
    """Turn RST grid tables into pipe tables."""
    lines, out, i = text.split("\n"), [], 0
    while i < len(lines):
        if not re.match(r"\s*\+-{3,}[-+]*\+\s*$", lines[i]):
            out.append(lines[i])
            i += 1
            continue
        ind = re.match(r"\s*", lines[i])[0]
        rows = []
        cur = None
        while i < len(lines) and re.match(r"\s*[+|]", lines[i]):
            t = lines[i].strip()
            i += 1
            if t[0] == "+":
                if cur:
                    rows.append(cur)
                cur = None
            else:
                cells = [x.strip() for x in t.strip("|").split("|")]
                cur = (
                    cells
                    if cur is None
                    else [
                        " ".join(filter(None, p)) for p in zip(cur, cells, strict=True)
                    ]
                )
        widths = [max(3, *(len(r[k]) for r in rows)) for k in range(len(rows[0]))]
        fmt = lambda r: (
            ind + "| " + " | ".join(x.ljust(n) for x, n in zip(r, widths)) + " |"
        )
        out += [
            fmt(rows[0]),
            ind + "| " + " | ".join("-" * n for n in widths) + " |",
            *map(fmt, rows[1:]),
        ]
    return "\n".join(out)


def rewrap(old, new, width=88):
    """Rewrap only the paragraphs that conversion pushed over the line length."""
    before = {l for l in old.split("\n")}
    lines, out, i, fence = new.split("\n"), [], 0, False
    while i < len(lines):
        l = lines[i]
        if l.strip().startswith("```"):
            fence = not fence
        if (
            fence
            or len(l) <= width
            or l in before
            or l.lstrip().startswith((">>>", "|", "#"))
            or " " not in l.strip()
        ):
            out.append(l)
            i += 1
            continue
        if i == 0 and (
            len(lines) == 1 or not lines[1].strip()
        ):  # a summary has to be one line
            out.append(l)
            i += 1
            continue
        ind = len(l) - len(l.lstrip())
        j = i + 1
        nxt = lines[j] if j < len(lines) else ""
        nind = len(nxt) - len(nxt.lstrip())
        bullet = re.match(r"\s*(?:[*-]|\d+\.)\s+", l)
        starts = lambda x: re.match(
            r"\s*(?:[*-] |\d+\. |>>>|```|\w+(?: \([^)]*\))?: |\"\"\"|!!!)", x
        )
        if nxt.strip() and nind >= ind and not starts(nxt):
            hang = nind
        elif bullet:
            hang = bullet.end()
        elif re.match(r"\s*\w+(?: \([^)]*\))?: ", l) and ind >= 8:
            hang = ind + 4
        else:
            hang = ind
        body = [l.strip()]
        while (
            j < len(lines)
            and lines[j].strip()
            and len(lines[j]) - len(lines[j].lstrip()) == hang
            and not starts(lines[j])
            and '"""' not in lines[j]
        ):
            body.append(lines[j].strip())
            j += 1
        text = " ".join(body)
        # Keep code spans and link text whole.
        text = re.sub(r"`[^`]+`", lambda m: m[0].replace(" ", "\0"), text)
        w = textwrap.fill(
            text,
            width,
            initial_indent=" " * ind,
            subsequent_indent=" " * hang,
            break_long_words=False,
            break_on_hyphens=False,
        )
        out += w.replace("\0", " ").split("\n")
        i = j
        stats["rewrapped"] += 1
    return "\n".join(out)


def scopes(tree, module):
    """Map (line, col) of each docstring to the dotted path of what it documents."""
    out = {}

    def walk(node, path):
        body = getattr(node, "body", [])
        if not isinstance(body, list):
            return
        for k, b in enumerate(body):
            if (
                isinstance(b, ast.Expr)
                and isinstance(b.value, ast.Constant)
                and isinstance(b.value.value, str)
            ):
                out[(b.value.lineno, b.value.col_offset)] = path
            if isinstance(b, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                walk(b, f"{path}.{b.name}")
            elif hasattr(b, "body"):
                walk(b, path)

    walk(tree, module)
    return out


def convert(p):
    rel = p.relative_to(repo).as_posix()
    src = p.read_text()
    linked = rel.startswith("src/")
    module = (
        rel.removeprefix("src/")
        .removesuffix(".py")
        .removesuffix("/__init__")
        .replace("/", ".")
    )
    docs = scopes(ast.parse(src), module)
    starts = [0]
    for l in src.splitlines(keepends=True):
        starts.append(starts[-1] + len(l))
    edits = []
    for tok in tokenize.generate_tokens(io.StringIO(src).readline):
        if tok.type not in (
            tokenize.STRING,
            tokenize.COMMENT,
            getattr(tokenize, "FSTRING_MIDDLE", -1),
        ):
            continue
        where = f"{rel}:{tok.start[0]}"
        col = (
            len(src.splitlines()[tok.start[0] - 1][: tok.start[1]].encode())
            if tok.type == tokenize.STRING
            else 0
        )
        is_doc = tok.type == tokenize.STRING and (tok.start[0], col) in docs
        if (
            tok.type == tokenize.STRING
            and not is_doc
            and not rel.startswith("src/pudl/metadata/")
        ):
            if re.search(r"``[^`]+``|:\w+:`", tok.string):
                warnings.append(f"{where}: skipped string {tok.string[:90]!r}")
            continue
        if tok.type == getattr(tokenize, "FSTRING_MIDDLE", -1) and not rel.startswith(
            "src/pudl/metadata/"
        ):
            continue
        a, b = (
            starts[tok.start[0] - 1] + tok.start[1],
            starts[tok.end[0] - 1] + tok.end[1],
        )
        old = src[a:b]
        new = inline(
            old,
            "doc" if is_doc and linked else "plain",
            docs.get((tok.start[0], col), module),
            where,
        )
        if is_doc:
            new = grid_tables(number_lists(new))
        new = new.replace(".rst.jinja", ".md.jinja")
        if new == old:
            continue
        if is_doc or old.startswith(('"""', 'r"""', 'f"""')):
            pad = " " * tok.start[1]
            new = rewrap(pad + old, pad + new)[len(pad) :]
        edits.append((a, b, new))
    for a, b, new in reversed(edits):
        src = src[:a] + new + src[b:]
    if edits:
        ast.parse(src)
        p.write_text(src)
        stats["files"] += 1


paths = [repo / x for x in sys.argv[3:]] or [
    *(repo / "src").rglob("*.py"),
    *(repo / "tests").rglob("*.py"),
]
for p in sorted(q for x in paths for q in ([x] if x.is_file() else x.rglob("*.py"))):
    if p.name != "_version.py":
        convert(p)
print(stats)
print("\n".join(warnings))
