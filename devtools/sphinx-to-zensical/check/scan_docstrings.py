"""Find docstring text that Markdown would mangle, or RST that wasn't converted.

Usage: python scan_docstrings.py SRC_DIR
"""

import ast
import re
import sys
from pathlib import Path

CHECKS = {
    "rst list": r"^\s*#\. ",
    "rst role": r":(ref|func|class|meth|const|mod|attr|obj|doc|data|exc|issue|pr|user|py:\w+):",
    "rst table": r"^\s*(\+-{3,}|={3,} +={3,})",
    "rst double colon": r"::\s*$",
    "code touches word": r"\w§x|x§(?!s\b)\w",
    "html-like": r"<[A-Za-z_][^>\n]*>",
    "bold dunder": r"(?<![\w`.])__\w+?__(?!\w)|(?<!\w)__\w+_\b(?=>)",
    "stray star": r"(?<![\w*(\[=, ])\*\w+[^*\n]*\w\*(?!\*)|\"\*\w",
    "section name": r"^\s*(Return|Params|Parameters|Arguments|Raise|Yield|Arg|Outputs?|Inputs?):\s*$|^\s*:(param|returns?|type|rtype)\b",
}


def strip_code(doc: str) -> str:
    """Blank out fenced blocks, doctests and code spans, keeping the line numbers."""
    blank = lambda m: re.sub(r"[^\n]", " ", m[0])  # noqa: E731
    doc = re.sub(r"^\s*(```|~~~).*?^\s*\1", blank, doc, flags=re.S | re.M)
    doc = re.sub(r"^\s*>>> .*?(?=\n\s*\n|\Z)", blank, doc, flags=re.S | re.M)
    return doc


for path in sorted(Path(sys.argv[1]).rglob("*.py")):
    source = path.read_text()
    if re.search(r"^<<<<<<< ", source, re.M):  # Left for the worklist.
        continue
    tree = ast.parse(source)
    for node in ast.walk(tree):
        body = getattr(node, "body", None)
        if not isinstance(body, list):
            continue
        for st in body:
            if not (
                isinstance(st, ast.Expr)
                and isinstance(st.value, ast.Constant)
                and isinstance(st.value.value, str)
            ):
                continue
            doc = strip_code(st.value.value)
            spans = re.sub(
                r"`[^`]+`", lambda m: "§" + re.sub(r"[^\n]", "x", m[0][1:-1]) + "§", doc
            )
            for name, rx in CHECKS.items():
                text = doc if name == "rst role" else spans
                for m in re.finditer(rx, text, re.M):
                    n = text.count(
                        "\n", 0, m.start() + (len(m[0]) - len(m[0].lstrip()))
                    )
                    print(
                        f"{path}:{st.lineno + n}: {name}: {st.value.value.splitlines()[n].strip()[:110]}"
                    )
            for para in re.split(r"\n\s*\n", doc):
                if para.count("`") % 2:
                    n = doc[: doc.index(para)].count("\n")
                    print(
                        f"{path}:{st.lineno + n}: odd backticks: {para.strip().splitlines()[0][:110]}"
                    )
