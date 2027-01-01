# /// script
# [tool.marimo.display]
# theme = "dark"
# ///

import marimo

__generated_with = "0.26.1"
app = marimo.App(
    width="medium",
    app_title="PUDL docs: from Sphinx to Zensical",
    css_file="one-dark.css",
)


@app.cell(hide_code=True)
def imports():
    import html
    import json
    import re
    import tomllib
    from collections import Counter, defaultdict

    import marimo as mo

    return Counter, defaultdict, html, json, mo, re, tomllib


@app.cell(hide_code=True)
def load_data(json, mo, tomllib):
    folder = mo.notebook_dir()
    data = json.loads((folder / "report_data.json").read_text())
    follow_ups = tomllib.loads((folder / "follow_ups.toml").read_text())["item"]
    return data, follow_ups


@app.cell(hide_code=True)
def define_causes():
    KINDS = {
        "worse": "Worse in the new site",
        "better": "Better in the new site",
        "edited": "We changed the content",
        "form": "Same content, shown differently",
    }
    # Kind, name and explanation of each cause that prepare_data.py assigns.
    CAUSES = {
        "shadowed": ("worse", "Links to a different object", "The link works, but goes to something nearby with the same name. Most are names of tables. They led to the data dictionary, and now lead to the Python function that makes the table, or even back to the docstring they're in."),
        "lost_link": ("worse", "Links that are now plain code", "Zensical couldn't find these names, so they were written without a link."),
        "inherited": ("better", "Values instead of a repeated sentence", "Sphinx repeated a parent class's docstring on every subclass, such as 27 copies of \"Name of the PUDL database table that this table transformer produces\". Zensical shows what the subclass sets it to, such as `table_id = TableIdFerc1.STEAM_PLANTS`, and describes it once, on the parent."),
        "pydantic": ("better", "Pydantic's own docs are gone", "Sphinx copied text about Pydantic into our API reference, with Markdown in it that it couldn't render, such as `[ConfigDict][pydantic.config.ConfigDict]`."),
        "markup": ("better", "Broken RST that readers could see", "Mistakes such as `:ref:` or stray backticks, which Sphinx showed as text, and parameter lists it didn't recognize."),
        "numbering": ("better", "Numbers that Sphinx dropped", 'Mostly the numbers in FERC account groups, such as the "1." in "1. Intangible Plant". Sphinx took them for lists.'),
        "restored": ("better", "Text only the new site shows", "Mostly descriptions of attributes that Sphinx left out."),
        "new_link": ("better", "New links", "Names of tables, functions and issues that weren't links before."),
        "docs": ("edited", "Docs about the docs", "The instructions for writing and building docs, and the code that generates pages."),
        "edited": ("edited", "Corrected docstrings", "Docstrings that referred to code that no longer exists, described the wrong parameters, or explained how we read the Sphinx site."),
        "links": ("edited", "Dead links to other sites", "Addresses that no longer worked, which we updated or removed."),
        "retargeted": ("edited", "Links with a new address", "Mostly Dagster's documentation, which has moved, and malformed links to issues."),
        "other": ("edited", "Small one-off changes", "Changes that no rule recognized. Each one was read, and the mistakes among them were fixed."),
        "constants": ("form", "Values of long constants", "Sphinx hid them in a box that opens. Zensical shows them next to the name."),
        "sponsors": ("form", "GitHub user names", "They link to the person's profile, instead of their sponsorship page."),
        "types": ("form", "Types in docstrings", "The types of return values and attributes appear in a different place."),
        "urls": ("form", "GitHub addresses", "Sphinx shortened some of them, for example to `catalyst-cooperative/pudl`."),
        "link_text": ("form", "Links with different text", "The same address, with different words or a longer address as the link."),
        "punctuation": ("form", "Punctuation", "Quotes, colons, and markers of list items and headings."),
    }  # fmt: skip
    return CAUSES, KINDS


@app.cell(hide_code=True)
def count_differences(CAUSES, Counter, KINDS, data, defaultdict):
    def section(page):
        for prefix, name in (
            ("autoapi/", "Python API"),
            ("data_dictionaries/", "Data dictionary"),
            ("data_sources/", "Data sources"),
            ("dev/", "Developer docs"),
        ):
            if page.startswith(prefix):
                return name
        return "Guides and other pages"

    # Causes of the differences in each docstring, or each page outside of the API reference.
    item_causes = {
        (page, name): {c for row in item["rows"] for c in row["causes"]}
        | {link[3] for link in item["links"]}
        for page, r in data["pages"].items()
        for name, item in r["items"].items()
    }
    affected = Counter(c for causes in item_causes.values() for c in causes)

    compared = defaultdict(int)
    for _page, _objects in data["compared"].items():
        compared[section(_page)] += _objects if _page.startswith("autoapi/") else 1
    differing = Counter(section(page) for page, _ in item_causes)

    # Each page or docstring counts once in the charts, under the first kind that applies.
    def main_cause(causes):
        return min(
            causes, key=lambda c: (list(KINDS).index(CAUSES[c][0]), -affected[c])
        )

    main_causes = {k: main_cause(causes) for k, causes in item_causes.items() if causes}
    return affected, compared, differing, item_causes, main_causes, section


@app.cell(hide_code=True)
def title(CAUSES, Counter, data, main_causes, mo):
    _by_kind = Counter(CAUSES[c][0] for c in main_causes.values())
    _lost = len([p for p in data["missing_pages"] if "_version" not in p])
    _headings = sum(
        len(ids)
        for p, ids in data["lost_anchors"].items()
        if not p.endswith("_schedules_accounts.html")
    )
    _tiles = [
        (_lost, f"pages of content lost, out of {len(data['compared'])}"),
        (
            _by_kind["worse"],
            f"pages or docstrings got worse, but old links to {_headings} headings no longer scroll to them",
        ),
        (_by_kind["better"], "pages or docstrings got better"),
        ("29 s", "to build the whole site, instead of 3 min 2 s"),
    ]
    mo.vstack(
        [
            mo.md(
                """
                # PUDL docs: from Sphinx to Zensical

                We converted all of PUDL's documentation from reStructuredText (RST) to Markdown, and now
                build the site with [Zensical](https://zensical.org) instead of Sphinx. This report covers
                what changed, what worked well, how the two sites still differ, and what's left to do.

                The work is on the local `sphinx-to-zensical-v2` branch, and includes `docs-subpackage` as of December 31, 2026. It hasn't been pushed or deployed yet.
                """
            ),
            mo.Html(
                '<div class="tiles">'
                + "".join(
                    f'<div class="tile"><b>{n}</b><span>{t}</span></div>'
                    for n, t in _tiles
                )
                + "</div>"
            ),
        ],
        gap=1.5,
    )


@app.cell(hide_code=True)
def chart_style(html):
    def squares(items, per_row, label, pitch=9, height=7):
        """Draw one mark for each (CSS class, tooltip). Items without a tooltip share a path."""
        width = pitch - 2
        plain, marks = [], []
        for n, (css, tip) in enumerate(items):
            x, y = n % per_row * pitch, n // per_row * (height + 2)
            if tip:
                marks.append(
                    f'<rect class="{css}" x="{x}" y="{y}" width="{width}" height="{height}" rx="1"><title>{html.escape(tip)}</title></rect>'
                )
            else:
                plain.append(f"M{x} {y}h{width}v{height}h-{width}z")
        w = min(len(items), per_row) * pitch - 2
        h = -(-len(items) // per_row) * (height + 2) - 2
        return (
            f'<svg role="img" aria-label="{html.escape(label)}" width="{w}" height="{h}" viewBox="0 0 {w} {h}">'
            f'<path class="is-same" d="{"".join(plain)}"/>{"".join(marks)}</svg>'
        )

    return (squares,)


@app.cell(hide_code=True)
def whole_site_chart(
    CAUSES,
    Counter,
    KINDS,
    compared,
    data,
    defaultdict,
    html,
    main_causes,
    mo,
    section,
    squares,
):
    # Names of everything that differs, by the block that it's drawn in.
    def _block(page):
        if not page.startswith("autoapi/"):
            return section(page)
        package = ".".join(page.removeprefix("autoapi/").split("/")[:2])
        return package.removesuffix(".index.html")

    _sizes = Counter()
    for _page, _objects in data["compared"].items():
        _sizes[_block(_page)] += _objects if _page.startswith("autoapi/") else 1
    _marks = defaultdict(list)
    for (_page, _name), _cause in main_causes.items():
        _marks[_block(_page)].append((_cause, _name or _page))

    _kinds = list(KINDS)

    def _draw(block):
        marks = sorted(_marks[block], key=lambda m: (_kinds.index(CAUSES[m[0]][0]), m))
        items = [
            (f"is-{CAUSES[c][0]}", f"{name}: {CAUSES[c][1].lower()}")
            for c, name in marks
        ]
        size = _sizes[block]
        same = (size - len(items)) / size
        items += [("is-same", "")] * (size - len(items))
        per_row = max(10, round((size * 1.7) ** 0.5))
        label = f"{block}: {same:.0%} of {size} are identical"
        return f"<figure><figcaption><b>{html.escape(block)}</b> {size:,}</figcaption>{squares(items, per_row, label)}</figure>"

    _pages = [b for b in _sizes if not b.startswith("pudl")]
    _code = [b for b, _ in _sizes.most_common() if b.startswith("pudl")]
    _total = sum(compared.values())
    _by_kind = Counter(CAUSES[c][0] for c in main_causes.values())
    _busiest, _n = Counter(
        _block(k[0]) for k, c in main_causes.items() if CAUSES[c][0] == "better"
    ).most_common(1)[0]
    _legend = "".join(
        f'<span><i class="is-{k}"></i>{label} <b>{n:,}</b></span>'
        for k, label, n in (
            ("same", "Identical", _total - len(main_causes)),
            ("worse", "Worse", _by_kind["worse"]),
            ("better", "Better", _by_kind["better"]),
            ("form", "Just different", _by_kind["edited"] + _by_kind["form"]),
        )
    )
    mo.Html(
        f"""
        <div class="units">
        <h2>{1 - len(main_causes) / _total:.0%} of the docs came through without a single change</h2>
        <p>Each square is one of {_total - compared["Python API"]} pages, or one of {compared["Python API"]:,} docstrings. Point at a colored square to see its name and what differs.
        Of the {_by_kind["better"]} that got better, {_n} are in <code>{_busiest}</code>.</p>
        <div class="legend">{_legend}</div>
        <h3>Pages</h3><div class="blocks">{"".join(map(_draw, _pages))}</div>
        <h3>Docstrings, by package</h3><div class="blocks">{"".join(map(_draw, _code))}</div>
        </div>
        """
    )


@app.cell(hide_code=True)
def causes_chart(CAUSES, Counter, KINDS, html, main_causes, mo, squares):
    _counts = Counter(main_causes.values())
    _by_kind = Counter(CAUSES[c][0] for c in main_causes.values())
    _names = {}
    for (_page, _name), _cause in sorted(main_causes.items()):
        _names.setdefault(_cause, []).append(_name or _page)

    # Every row has the same scale, and never wraps, so that lengths can be compared.
    def _row(cause, kind):
        n, name = _counts[cause], CAUSES[cause][1]
        marks = [(f"is-{kind}", item) for item in _names[cause]]
        bar = squares(marks, n, f"{name}: {n}", pitch=5, height=12)
        return f'<div class="row"><span>{html.escape(name)}</span>{bar}<b>{n}</b></div>'

    _body = ""
    for _kind, _label in KINDS.items():
        if not _by_kind[_kind]:
            continue
        _rows = "".join(
            _row(c, _kind) for c, _ in _counts.most_common() if CAUSES[c][0] == _kind
        )
        _body += f'<section><h3><i class="is-{_kind}"></i>{_label} <b>{_by_kind[_kind]}</b></h3>{_rows}</section>'
    _worse = _by_kind["worse"] or "none"
    mo.Html(
        f"""
        <div class="units">
        <h2>Of the {len(main_causes)} that differ, {_worse} got worse, and {_by_kind["better"]} got better</h2>
        <p>The same marks as above, sorted by why they differ. Each is counted once: as worse if any part of it is, or else as better if any part of it is.
        What counts as better or worse is our own judgment. There are examples of each cause below.</p>
        {_body}
        </div>
        """
    )


@app.cell(hide_code=True)
def build_time_chart(mo):
    _rows = "".join(
        f'<div class="row"><span>{name}</span><div class="bar" style="width: {seconds / 182 * 600:.0f}px"></div><b>{label}</b></div>'
        for name, seconds, label in (
            ("Sphinx", 182, "3 min 2 s"),
            ("Zensical", 29, "29 s"),
        )
    )
    mo.Html(
        f"""
        <div class="units">
        <h2>The site builds in less than a sixth of the time</h2>
        <p>Medians of three clean builds each, on the same laptop, on January 1, 2027. The runs of each were within 6 seconds. Both include the API reference.
        While writing, an edited page now appears in the browser after about 3 seconds. We had no live preview before.</p>
        <section>{_rows}</section>
        </div>
        """
    )


@app.cell(hide_code=True)
def how_it_was_done(mo):
    mo.md("""
    ## What we did

    | Part of the docs | How it was converted |
    | --- | --- |
    | Hand-written pages | A script, using Pandoc to read the RST and Sphinx's own records to find where each link went. Oddly formatted passages were fixed by hand. |
    | Docstrings, comments, and table and column descriptions | A second script. A comparison of the parsed code in all 221 changed files showed that only text changed. |
    | Data dictionary, data source and FERC pages | The code and page layouts that generate them were rewritten by hand, and are now together in `pudl.docs`. |
    | Links between pages, tables and Python code | Converted by the scripts, with the full name of each Python object. The build now fails if any link is broken. |
    | Pixi tasks, CI, deployment and Zenodo releases | Changed by hand to use Zensical. **The deployment and release workflows haven't run yet.** |

    The commits are meant to be read in order. The first one only renames files, so that `git log --follow`
    still works. The second has the code and configuration that were written by hand, and the third has
    everything that the scripts converted. The docs don't build until then.

    **We can run it again.** This is the second conversion, made after more PRs changed the RST docs. The
    scripts reapply the corrections from the first one, and list whatever they can't settle. This time that was
    eight small items, plus three files with merge conflicts. We then
    ran it once more, to write the full names of Python objects in links, and it left nothing to settle. How it works is described in the README in
    `devtools/sphinx-to-zensical/`.

    ## What worked well

    - **Speed.** The build takes less than a sixth of the time, and there's a live preview.
    - **Existing links still work.** Pages keep their addresses, and those that moved redirect. So do links to
      individual tables in the data dictionary.
    - **Links to other projects.** Names such as `pandas.DataFrame` still become links to their documentation.
      This covers 16 projects.
    - **Comparing the built sites.** It turned up real mistakes, which we fixed. They included broken links,
      missing spaces, mangled examples and missing private methods.
    - **Old problems came to light.** About 70 docstrings referred to code that no longer exists, 35 described
      parameters that don't exist, and a dozen or so links to other sites were dead. Almost all are fixed.
    - **Markdown for agents.** Every page still has a Markdown copy, listed in `llms.txt`. Zensical has this built in.
    - **Descriptions are easier to read elsewhere.** Table and column descriptions no longer contain Sphinx
      syntax, which used to show up in Parquet metadata.
    """)


@app.cell(hide_code=True)
def diff_markup(CAUSES, KINDS, html, re):
    def code(text):
        """Escape text, and show the parts in backticks as code."""
        return re.sub(r"`([^`]+)`", r"<code>\1</code>", html.escape(text, quote=False))

    def tag(cause):
        kind, name, _ = CAUSES[cause]
        return f'<span class="tag is-{kind}" title="{KINDS[kind]}">{name}</span>'

    def details(label, note, body, css="", tags=()):
        return (
            f'<details class="{css}"><summary><span>{label}</span> <small>{note}</small>{"".join(map(tag, tags))}</summary>'
            f'<div class="body">{body}</div></details>'
        )

    def diff_table(item, cause=None):
        """Old and new text and links, optionally only those with one cause."""
        rows = [
            f"<tr><td><div>{r['old']}</div></td><td><div>{r['new']}</div></td></tr>"
            for r in item["rows"]
            if cause is None or cause in r["causes"]
        ]
        links = [x for x in item["links"] if cause is None or x[3] == cause]
        rows += [
            "<tr>"
            + "".join(
                f"<td>{html.escape(f'{text} → {url}') if url else ''}</td>"
                for url in (old, new)
            )
            + "</tr>"
            for text, old, new, _ in links
        ]
        return (
            f'<table class="diff"><tr><th>Sphinx</th><th>Zensical</th></tr>{"".join(rows)}</table>'
            if rows
            else ""
        )

    def plural(n, noun):
        return f"{n:,} {noun}{'' if n == 1 else 's'}"

    return code, details, diff_table, plural


@app.cell(hide_code=True)
def differences_by_cause(
    CAUSES,
    KINDS,
    affected,
    code,
    data,
    details,
    diff_table,
    html,
    item_causes,
    mo,
):
    EXAMPLES = 5

    def _examples(cause):
        found = [k for k, causes in item_causes.items() if cause in causes]
        # The shortest ones are the easiest to understand.
        tables = {
            k: diff_table(data["pages"][k[0]]["items"][k[1]], cause) for k in found
        }
        shown = sorted(found, key=lambda k: len(tables[k]))[:EXAMPLES]
        note = (
            f"<p>The {EXAMPLES} shortest of {len(found)}:</p>"
            if len(found) > EXAMPLES
            else ""
        )
        return note + "".join(
            f"<p><code>{html.escape(name or page)}</code></p>{tables[page, name]}"
            for page, name in shown
        )

    _parts = []
    for _kind, _label in KINDS.items():
        _causes = sorted(
            (c for c in CAUSES if CAUSES[c][0] == _kind and affected[c]),
            key=lambda c: -affected[c],
        )
        if not _causes:
            continue
        _parts.append(mo.md(f"### {_label}"))
        _parts.append(
            mo.Html(
                '<div class="report">'
                + "".join(
                    details(
                        CAUSES[c][1],
                        f"{affected[c]} pages or docstrings"
                        if affected[c] > 1
                        else "1 page or docstring",
                        f"<p>{code(CAUSES[c][2])}</p>{_examples(c)}",
                        f"is-{_kind}",
                    )
                    for c in _causes
                )
                + "</div>"
            )
        )
    mo.vstack(
        [
            mo.md(
                "## How the two sites still differ\n\nOpen a cause for an explanation and examples. The next section has every difference."
            ),
            *_parts,
        ]
    )


@app.cell(hide_code=True)
def missing_things(Counter, data, details, html, mo, plural):
    _missing = [o for r in data["pages"].values() for o in r["missing"]]
    _special = [o for o in _missing if o.rsplit(".", 1)[-1].startswith("__")]
    _generators = [o for o in _missing if o.startswith("pudl.docs.")]
    _rest = sorted(set(_missing) - set(_special) - set(_generators))
    _names = lambda names: (
        "<p>" + ", ".join(f"<code>{html.escape(n)}</code>" for n in names) + "</p>"
    )  # noqa: E731
    _anchors = data["lost_anchors"]
    _ferc = {
        p: a for p, a in _anchors.items() if p.endswith("_schedules_accounts.html")
    }
    _public = {p: a for p, a in _anchors.items() if p not in _ferc}
    mo.vstack(
        [
            mo.md(
                """
                ### Pages and entries that are gone

                These have no counterpart in the new site, so they aren't counted above.

                - **Pages:** highlighted source code (`_modules/`), the general and Python module indexes, Sphinx's
                  search page, and the API page for `pudl._version`. The source code of each function is still shown
                  in the API reference.
                - **Downloads:** addresses with a hash in them (`_downloads/<hash>/`). The files have moved to addresses
                  that won't change, such as `data_sources/ferc1/<name>.pdf`.
                """
            ),
            mo.Html(
                '<div class="report">'
                + details(
                    "Entries in the API reference",
                    plural(len(_missing), "entry").replace("entrys", "entries"),
                    f"<p><b>{len(_special)} special attributes and methods</b>, mostly Pydantic's internals:</p>"
                    + _names(sorted(Counter(o.rsplit(".", 1)[-1] for o in _special)))
                    + f"<p><b>{len(_generators)} in <code>pudl.docs</code></b>, which we rewrote:</p>{_names(_generators)}"
                    + f"<p><b>{len(_rest)} others:</b></p>{_names(_rest)}",
                    "is-form",
                )
                + details(
                    "Links to headings",
                    f"{plural(sum(map(len, _public.values())), 'heading')} on {plural(len(_public), 'page')}",
                    "<p>A link to one of these opens the right page, but doesn't scroll to the heading. They're the sponsor levels on the home page. That text comes from the README, where GitHub would show a heading's ID, so we've left them.</p>"
                    + "".join(
                        f"<p>{html.escape(p)}: "
                        + ", ".join(f"<code>#{html.escape(i)}</code>" for i in a)
                        + "</p>"
                        for p, a in _public.items()
                    )
                    + f"<p>Another {sum(map(len, _ferc.values()))} are on the FERC schedule and account pages. Those haven't been published yet, and the link targets that the pages describe all work.</p>",
                    "is-worse",
                )
                + "</div>"
            ),
        ]
    )


@app.cell(hide_code=True)
def every_difference(
    compared,
    data,
    defaultdict,
    details,
    diff_table,
    differing,
    html,
    item_causes,
    mo,
    plural,
    re,
    section,
):
    def _page(page, label):
        items = data["pages"][page]["items"]
        if not page.startswith("autoapi/"):
            return details(
                label, "", diff_table(items[""]), tags=sorted(item_causes[page, ""])
            )
        objects = "".join(
            details(
                html.escape(name.removeprefix(label + ".")),
                "",
                diff_table(item),
                tags=sorted(item_causes[page, name]),
            )
            for name, item in items.items()
        )
        return details(label, plural(len(items), "docstring"), objects)

    _sections = defaultdict(list)
    for _p, _r in data["pages"].items():
        if _r["items"]:
            _sections[section(_p)].append(_p)

    _body = ""
    for _name in (
        "Guides and other pages",
        "Data sources",
        "Data dictionary",
        "Developer docs",
        "Python API",
    ):
        if _name == "Python API":
            # One more level: pudl.transform, pudl.metadata and so on.
            packages = defaultdict(list)
            for _p in _sections[_name]:
                module = re.sub(
                    r"/index\.html$", "", _p.removeprefix("autoapi/")
                ).replace("/", ".")
                packages[".".join(module.split(".")[:2])].append((_p, module))
            _inner = "".join(
                details(
                    package,
                    f"{plural(len(modules), 'module')}, {plural(sum(len(data['pages'][p]['items']) for p, _ in modules), 'docstring')}",
                    "".join(_page(p, m) for p, m in modules),
                )
                for package, modules in sorted(packages.items())
            )
            _unit = "docstring"
        else:
            _inner = "".join(
                _page(
                    p,
                    p.removesuffix(".html")
                    .removeprefix("dev/")
                    .removeprefix("data_sources/")
                    .removeprefix("data_dictionaries/"),
                )
                for p in _sections[_name]
            )
            _unit = "page"
        _body += details(
            _name, f"{differing[_name]:,} of {plural(compared[_name], _unit)}", _inner
        )

    mo.vstack(
        [
            mo.md(
                """
                ## Every difference

                Red marks words that are only in the Sphinx site, and green marks words that are only in the
                Zensical site. The labels show the causes from the previous section.
                """
            ),
            mo.Html(f'<div class="report">{_body}</div>'),
        ]
    )


@app.cell(hide_code=True)
def whats_left(code, details, follow_ups, mo):
    _stages = {
        "merge": ("Before merging", ""),
        "decide": ("Questions for the team", ""),
        "later": (
            "Technical debt",
            "None of these block the merge. Each could become an issue.",
        ),
    }
    _parts = [
        mo.md(
            "## What's left to do\n\nOpen an item to see why it matters, and when it would be done."
        )
    ]
    for _stage, (_label, _note) in _stages.items():
        _items = [i for i in follow_ups if i["stage"] == _stage]
        _parts.append(mo.md(f"### {_label} ({len(_items)})\n\n{_note}"))
        _parts.append(
            mo.Html(
                '<div class="report">'
                + "".join(
                    details(
                        code(i["title"]),
                        "",
                        f"<p>{code(i['why'])}</p><p><b>Done when:</b> {code(i['done'])}</p>",
                    )
                    for i in _items
                )
                + "</div>"
            )
        )
    mo.vstack(_parts)


@app.cell(hide_code=True)
def method(mo):
    mo.md("""
    ## How the comparison works

    A script reads both built sites, and reduces each page to an outline of its headings, paragraphs, lists,
    tables, code, images and links. Docstrings are compared one by one, because the two tools lay out the API
    reference differently. It compares everything, so the same input always gives the same result.

    The Sphinx site was built from the `docs-subpackage` branch on December 31, 2026. The Zensical site was built
    from the `sphinx-to-zensical-v2` branch, which converts that same version of the docs.

    **It ignores** line wrapping, curly quotes and dashes, navigation, headers and footers, generated lists of
    subpages, the order of tabs, and types and signatures in the API reference. **It doesn't check** how pages
    look, or whether they work on a phone. Those were only checked by eye, on a few pages.

    **The causes** are assigned by rules, based on the words that differ. They were checked by reading examples,
    so a few differences may be in the wrong group.

    **Ideas for the charts** came from these projects:

    - [Homeland Security presence in Minnesota](https://www.startribune.com/how-ice-numbers-compare-to-twin-cities-largest-police-forces/601562617?utm_source=gift),
      Minnesota Star Tribune ([found here](https://www.dataviz-inspiration.com/pie)): one mark for each real thing.
    - [How Apple's supply chain evolves](https://www.cw.com.tw/graphics/how-apples-supply-chain-evolves/),
      CommonWealth Magazine ([found here](https://www.dataviz-inspiration.com/circularPacking)): a few highlights on gray, in groups.
    - [The Disappearing Days of Silence](https://public.tableau.com/app/profile/mariia.pushakrova/viz/TheDisappearingDaysofSilence/Dashboard),
      Mariia Pushkarova ([found here](https://www.dataviz-inspiration.com/heatmap)): many small grids, side by side.
    - [More Texas students complete journey through college](https://www.texastribune.org/2025/12/18/texas-college-completion-income-gap/),
      Texas Tribune ([found here](https://www.dataviz-inspiration.com/sankey)): the same marks, sorted again by outcome.
    - [Shareholder Report](https://www.visualcinnamon.com/portfolio/adyen-report-2019/),
      Nadieh Bremer ([found here](https://www.dataviz-inspiration.com)): grids in order of size, each with its count.

    References found via [dataviz-inspiration.com](https://www.dataviz-inspiration.com) (Yan Holtz, CC BY 4.0).

    To update the report, run `build.sh`, next to this notebook. What's left to do is listed in `follow_ups.toml`.
    """)


if __name__ == "__main__":
    app.run()
