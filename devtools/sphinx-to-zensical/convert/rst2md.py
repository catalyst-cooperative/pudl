"""One-off conversion of PUDL's Sphinx RST to Zensical-flavored Markdown.

Pandoc parses the RST and this module renders pandoc's syntax tree as Markdown, resolving
Sphinx roles with label and page titles taken from a finished Sphinx build. It handles
plain ``.rst`` pages and the prose parts of ``.rst.jinja`` templates.

Usage: python rst2md.py REFS_JSON SRC DEST [--docname NAME] [--jinja]

REFS_JSON comes from dump_refs.py. Problems are reported on stderr.
"""

import argparse
import json
import posixpath
import re
import subprocess
import sys
import unicodedata
from pathlib import Path

WIDTH = 88
SP = "\x00"  # breakable space
ADMONITIONS = {
    "note": ("note", None),
    "warning": ("warning", None),
    "tip": ("tip", None),
    "important": ("tip", "Important"),
    "caution": ("warning", "Caution"),
    "seealso": ("info", "See also"),
    "todo": ("info", "Todo"),
}


def make_id(text: str) -> str:
    """Mimic docutils.nodes.make_id."""
    text = (
        unicodedata.normalize("NFKD", text.lower()).encode("ascii", "ignore").decode()
    )
    text = re.sub(r"[^a-z0-9]+", "-", " ".join(text.split()))
    return re.sub(r"^[-0-9]+|-+$", "", text)


def md_slug(text: str) -> str:
    """Mimic markdown.extensions.toc.slugify."""
    text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode()
    text = re.sub(r"[^\w\s-]", "", text).strip().lower()
    return re.sub(r"[-\s]+", "-", text)


class Converter:
    def __init__(self, refs: dict, docname: str):
        self.refs, self.docname = refs, docname
        self.problems: list[str] = []
        self.tokens: list[str] = []
        self.width = WIDTH

    # -- Sphinx roles -----------------------------------------------------------
    def problem(self, msg):
        self.problems.append(f"{self.docname}: {msg}")

    def rel(self, doc: str) -> str:
        here = posixpath.dirname(self.docname) or "."
        name = self.refs["doc_files"].get(doc, doc + ".md")
        return posixpath.relpath(name, here)

    def role(self, role: str, text: str) -> str:
        text = " ".join(text.split())
        m = re.fullmatch(r"(.*?)\s*<([^<>]+)>", text)
        title, target = (m[1], m[2]) if m else (None, text)
        kind = role.split(":")[-1]
        if kind in ("pr", "issue", "user"):
            mark = {"pr": "!", "issue": "#", "user": "@"}[kind]
            # Some releases notes give the whole address, or repeat the "#".
            url = r"https://github.com/([\w-]+/[\w-]+)/(?:pull|issues)/(\d+)"
            return ", ".join(
                f"{u[1]}{mark}{u[2]}"
                if (u := re.fullmatch(url, t))
                else mark + t.lstrip("#")
                for t in map(str.strip, target.split(","))
            )
        if kind == "ref":
            tables = self.refs["tables"]
            if target in tables:
                name = tables[target]
                return f"[{esc(title)}][{name}]" if title else f"[`{name}`][]"
            if target.lower() not in self.refs["labels"]:
                self.problem(f"unknown label {target}")
                return esc(title or target)
            doc, anchor, name = self.refs["labels"][target.lower()]
            path = "" if doc == self.docname else self.rel(doc)
            return f"[{esc(title or name)}]({path}#{anchor})"
        if kind == "doc":
            doc = (
                target[1:]
                if target.startswith("/")
                else posixpath.normpath(
                    posixpath.join(posixpath.dirname(self.docname), target)
                )
            )
            if doc not in self.refs["titles"]:
                self.problem(f"unknown doc {doc}")
                return esc(title or target)
            return f"[{esc(title or self.refs['titles'][doc])}]({self.rel(doc)})"
        if kind == "download":
            return f"[{esc(title or target)}]({target})"
        if kind == "pep":
            return f"[PEP {target}](https://peps.python.org/pep-{int(target):04d}/)"
        if kind == "file":
            return f"`{target}`"
        return py_ref(self.refs, kind, target, title, self.problem)

    # -- Inlines ----------------------------------------------------------------
    def inlines(self, xs, table=False) -> str:
        out = []
        for x in xs:
            t, c = x["t"], x.get("c")
            if t == "Str":
                s = esc(c)
                out.append(s.replace("|", r"\|") if table else s)
            elif t in ("Space", "SoftBreak"):
                out.append(SP)
            elif t == "LineBreak":
                out.append("<br>")
            elif t == "Emph":
                out.append(f"*{self.inlines(c, table)}*")
            elif t == "Strong":
                out.append(f"**{self.inlines(c, table)}**")
            elif t in ("Superscript", "Subscript"):
                tag = t[:3].lower()
                out.append(f"<{tag}>{self.inlines(c, table)}</{tag}>")
            elif t == "Quoted":
                q = "'" if c[0]["t"] == "SingleQuote" else '"'
                out.append(q + self.inlines(c[1], table) + q)
            elif t == "Code":
                (_, classes, kv), text = c
                if "interpreted-text" in classes:
                    role = dict(kv)["role"]
                    out.append(self.role(role, text))
                else:
                    text = " ".join(text.split())
                    tick = "``" if "`" in text else "`"
                    pad = " " if "`" in text else ""
                    s = f"{tick}{pad}{text}{pad}{tick}"
                    out.append(s.replace("|", r"\|") if table else s)
            elif t == "Link":
                _, inner, (url, _title) = c
                text = self.inlines(inner, table)
                plain = "".join(
                    y["c"] if y["t"] == "Str" else " "
                    for y in inner
                    if y["t"] != "Image"
                )
                out.append(f"<{url}>" if plain == url else f"[{text}]({url})")
            elif t == "Image":
                (_, _, kv), alt, (url, _title) = c
                kv = dict(kv)
                attrs = " ".join(
                    f'{k}="{v.removesuffix("px")}"'
                    for k, v in kv.items()
                    if k in ("width", "height")
                )
                s = f"![{self.inlines(alt).replace(SP, ' ')}]({url})"
                out.append(s + (f"{{ {attrs} }}" if attrs else ""))
            elif t == "Span":
                out.append(self.inlines(c[1], table))
            elif t == "Math":
                out.append(f"${c[1]}$")
            else:
                self.problem(f"unhandled inline {t}: {c}")
        return "".join(out)

    def text(self, xs, first=0) -> str:
        return fill(self.inlines(xs), first, self.width)

    # -- Blocks -----------------------------------------------------------------
    def blocks(self, xs, tight=False) -> str:
        parts = [p for p in (self.block(x) for x in xs) if p]
        return ("\n" if tight else "\n\n").join(parts)

    def nested(self, xs) -> str:
        """Render blocks that will be indented four spaces."""
        self.width -= 4
        try:
            return self.blocks(xs)
        finally:
            self.width += 4

    def items(self, items, markers) -> str:
        tight = all(b["t"] != "Para" or len(i) == 1 for i in items for b in i)
        out = []
        for item, mark in zip(items, markers, strict=False):
            body = self.nested(item)
            out.append(mark + indent(body, " " * 4)[len(mark) :] if body else mark)
        return ("\n" if tight else "\n\n").join(out)

    def block(self, x) -> str:
        t, c = x["t"], x.get("c")
        if t in ("Para", "Plain"):
            return self.text(c)
        if t == "Header":
            level, _, inl = c
            text = self.inlines(inl).replace(SP, " ")
            plain = plain_text(inl, self)
            old, new = make_id(plain), md_slug(plain)
            suffix = f" {{ #{old} }}" if old != new and old else ""
            return f"{'#' * level} {text}{suffix}"
        if t == "BulletList":
            return self.items(c, ["-   "] * len(c))
        if t == "OrderedList":
            start = c[0][0]
            marks = [f"{n}.".ljust(4) for n in range(start, start + len(c[1]))]
            return self.items(c[1], marks)
        if t == "DefinitionList":
            out = []
            for term, defs in c:
                body = "\n\n".join(self.nested(d) for d in defs)
                out.append(
                    self.inlines(term).replace(SP, " ")
                    + "\n\n:   "
                    + indent(body, "    ")[4:]
                )
            return "\n\n".join(out)
        if t == "CodeBlock":
            (_, classes, _), text = c
            lang = {"ipython3": "python", "default": ""}.get(
                classes[0] if classes else "", classes[0] if classes else ""
            )
            return f"```{lang or 'text'}\n{text}\n```"
        if t == "BlockQuote":
            # RST turns any indented paragraph or list into a quote. None are quotes.
            return self.blocks(c)
        if t == "HorizontalRule":
            return (
                "______________________________________________________________________"
            )
        if t == "LineBlock":
            return "<br>\n".join(self.inlines(line).replace(SP, " ") for line in c)
        if t == "Table":
            return self.table(c)
        if t == "Figure":
            return self.blocks(c[2])
        if t == "Div":
            return self.div(c)
        self.problem(f"unhandled block {t}")
        return ""

    def div(self, c) -> str:
        (_, classes, _), body = c
        kind = classes[0] if classes else ""
        if kind in ADMONITIONS:
            if body and body[0]["t"] == "Div" and "title" in body[0]["c"][0][1]:
                body = body[1:]
            name, title = ADMONITIONS[kind]
            head = f'!!! {name} "{title}"' if title else f"!!! {name}"
            return f"{head}\n\n{indent(self.nested(body), '    ')}"
        if kind == "tab-set":
            return self.blocks(body)
        if kind in ("tab-item", "dropdown"):
            title = plain_text(body[0]["c"], self)
            head = f'=== "{title}"' if kind == "tab-item" else f'??? note "{title}"'
            return f"{head}\n\n{indent(self.nested(body[1:]), '    ')}"
        if kind == "toctree":
            opts = dict(c[0][2])
            if "hidden" in opts:
                return ""
            out = [f"**{opts['caption']}**"] if "caption" in opts else []
            links = []
            for entry in plain_text(body[-1]["c"], self, sep="\n").split("\n"):
                m = re.fullmatch(r"(.*?)\s*<(.*)>", entry)
                title, target = (m[1], m[2]) if m else (None, entry)
                if target.startswith("http"):
                    links.append(f"-   [{title}]({target})")
                else:
                    text = f"{title} <{target}>" if title else target
                    links.append("-   " + self.role("doc", text))
            return "\n\n".join([*out, "\n".join(links)])
        self.problem(f"unhandled directive {classes}")
        return self.blocks(body)

    def cell(self, cell) -> str:
        parts = []
        for b in cell[4]:
            if b["t"] in ("Para", "Plain"):
                parts.append(self.inlines(b["c"], table=True).replace(SP, " "))
            elif b["t"] == "BulletList":
                lis = "".join(
                    f"<li>{self.inlines(i[0]['c'], table=True).replace(SP, ' ')}</li>"
                    for i in b["c"]
                )
                parts.append(f"<ul>{lis}</ul>")
                self.problem("list inside a table cell")
            else:
                parts.append(self.block(b).replace("\n", "<br>").replace(SP, " "))
                self.problem(f"{b['t']} inside a table cell")
        return "<br><br>".join(parts)

    def table(self, c) -> str:
        _, caption, _, head, bodies, _ = c
        rows = [[self.cell(x) for x in r[1]] for r in head[1]]
        body = [[self.cell(x) for x in r[1]] for b in bodies for r in b[2] + b[3]]
        ncol = max(len(r) for r in rows + body)
        if not rows:
            rows = [[""] * ncol]
        lines = ["| " + " | ".join(rows[0]) + " |", "|" + " --- |" * ncol]
        lines += ["| " + " | ".join(r) + " |" for r in rows[1:] + body]
        out = "\n".join(lines)
        if caption[1]:
            out = f"**{self.inlines(caption[1][0]['c']).replace(SP, ' ')}**\n\n{out}"
        return out

    # -- Driver -----------------------------------------------------------------
    def parse(self, rst: str) -> list:
        proc = subprocess.run(
            ["pandoc", "-f", "rst-smart", "-t", "json"],
            input=rst,
            capture_output=True,
            text=True,
            check=True,
        )
        for line in proc.stderr.splitlines():
            if line.strip():
                self.problem("pandoc: " + line)
        return json.loads(proc.stdout)["blocks"]

    def token(self, s: str) -> str:
        self.tokens.append(s)
        return f"QZ{len(self.tokens) - 1}ZQ"

    def prepare(self, rst: str) -> str:
        rst = re.sub(
            r"^(\s*)\.\. mermaid::", r"\1.. code-block:: mermaid", rst, flags=re.M
        )

        def csv(m):
            return f"{self.token('{{ read_csv(' + repr(m[1]) + ') }}')}\n"

        rst = re.sub(
            r"^\.\. csv-table::.*\n +:file: (.*)\n(?: +:.*\n)*", csv, rst, flags=re.M
        )

        def label(m):
            anchor = make_id(m[2])
            # A heading whose own ID is the label's needs no extra anchor.
            nxt = [
                ln
                for ln in rst[m.end() :].splitlines()
                if ln.strip()
                and not re.match(r"([=\-^~#*\"'+])\1+\s*$", ln)
                and not ln.strip().startswith(".. _")
            ]
            if nxt and md_slug(nxt[0]) == anchor:
                return ""
            return f"{m[1]}{self.token(f'<a id="{anchor}"></a>')}\n"

        rst = re.sub(r"^( *)\.\. _([^:`\n]+):[ ]*$\n?", label, rst, flags=re.M)

        def include(m):
            return f"{m[1]}{self.token('INCLUDE ' + ' '.join(m[0].split()))}\n"

        return re.sub(
            r"^( *)\.\. include::.*\n(?:\1 +:.*\n)*", include, rst, flags=re.M
        )

    def finish(self, md: str) -> str:
        md = re.sub(r"QZ(\d+)ZQ", lambda m: self.tokens[int(m[1])], md)
        return re.sub(r"\n{3,}", "\n\n", md).strip("\n") + "\n"

    def convert(self, rst: str) -> str:
        return self.finish(self.blocks(self.parse(self.prepare(rst))))

    SKELETON = '=\nT\n=\n\nA\n^\n\nB\n-\n\nC\n~\n\nD\n"\n\n'.replace(
        "=\nT\n=", "===\nT\n==="
    )

    def convert_jinja(self, text: str) -> str:
        """Convert the prose between the lines that hold only Jinja tags."""
        text = re.sub(r"\{#.*?#\}", lambda m: self.token(m[0]), text, flags=re.S)
        out, chunk = [], []

        def flush():
            body = "\n".join(chunk)
            chunk.clear()
            if not body.strip():
                return
            lines = [ln for ln in body.splitlines() if ln.strip()]
            pad = min(len(ln) - len(ln.lstrip()) for ln in lines)
            body = "\n".join(ln[pad:] for ln in body.splitlines())
            body = re.sub(r"\{\{.*?\}\}|\{%.*?%\}", lambda m: self.token(m[0]), body)
            blocks = self.parse(self.SKELETON + self.prepare(body) + "\n")
            out.append(self.blocks(blocks[5:]))

        for line in text.splitlines():
            if re.fullmatch(r"\s*(\{%.*?%\}\s*)+", line):
                flush()
                out.append(line.strip())
            else:
                chunk.append(line)
        flush()
        return self.finish("\n\n".join(out))


def esc(s: str) -> str:
    s = re.sub(r"([\\`*\[\]])", r"\\\1", s)
    s = re.sub(r"(?<![A-Za-z0-9])_|_(?![A-Za-z0-9_])", r"\\_", s)
    return s.replace("<", "&lt;")


def plain_text(xs, conv, sep=" ") -> str:
    out = []
    for x in xs:
        t, c = x["t"], x.get("c")
        if t == "Str":
            out.append(c)
        elif t == "Space":
            out.append(" ")
        elif t == "SoftBreak":
            out.append(sep)
        elif t == "Code":
            out.append(c[1])
        elif t in ("Emph", "Strong"):
            out.append(plain_text(c, conv, sep))
        elif t in ("Link", "Span", "Quoted"):
            out.append(plain_text(c[1], conv, sep))
    return "".join(out)


def indent(s: str, pad: str) -> str:
    return "\n".join(pad + ln if ln.strip() else "" for ln in s.split("\n"))


def fill(s: str, first=0, width=WIDTH) -> str:
    """Wrap at breakable spaces, never starting a line with block syntax."""
    words = [w for w in s.split(SP) if w]
    lines, cur = [], ""
    for w in words:
        blocky = re.match(r"([#>+\-:=|!]|\d+[.)]$)", w)
        if cur and len(cur) + 1 + len(w) > width and not blocky:
            lines.append(cur)
            cur = w
        else:
            cur = f"{cur} {w}" if cur else w
    lines.append(cur)
    if re.match(r"([#+-]|\d+[.)])(\s|$)", lines[0]):
        lines[0] = "\\" + lines[0]
    return "\n".join(lines)


def py_ref(refs, kind, target, title, warn) -> str:
    """Render a Python role as an autoref when its target exists, else as code."""
    short = target.startswith("~")
    target = target.lstrip("~!.")
    name = title or (target.rsplit(".", 1)[-1] if short else target)
    if kind in ("func", "meth") and not title:
        target, name = target.removesuffix("()"), name.removesuffix("()")
    if target in refs["objects"]:
        return f"[`{name}`][]" if name == target else f"[`{name}`][{target}]"
    warn(f"unresolved {kind} {target}")
    return f"`{name}`"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("refs")
    p.add_argument("src", type=Path)
    p.add_argument("dest", type=Path)
    p.add_argument("--docname")
    p.add_argument("--jinja", action="store_true")
    a = p.parse_args()
    conv = Converter(json.loads(Path(a.refs).read_text()), a.docname or a.src.stem)
    text = a.src.read_text()
    a.dest.write_text(conv.convert_jinja(text) if a.jinja else conv.convert(text))
    print("\n".join(conv.problems), file=sys.stderr)


if __name__ == "__main__":
    main()
