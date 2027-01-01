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
    import plotly.graph_objects as go

    return Counter, defaultdict, go, html, json, mo, re, tomllib


@app.cell(hide_code=True)
def load_data(json, mo, tomllib):
    folder = mo.notebook_dir()
    data = json.loads((folder / "report_data.json").read_text())
    follow_ups = tomllib.loads((folder / "follow_ups.toml").read_text())["item"]
    return data, follow_ups


@app.cell(hide_code=True)
def define_causes():
    KINDS = {
        "worse": ("Worse in the new site", "#d9662a"),
        "better": ("Better in the new site", "#6d9e4d"),
        "edited": ("We changed the content", "#3b8fd9"),
        "form": ("Same content, shown differently", "#6f7888"),
    }
    # Kind, name and explanation of each cause that prepare_data.py assigns.
    CAUSES = {
        "shadowed": ("worse", "Links to a different object", "The link works, but goes to something nearby with the same name. Most are names of tables. They led to the data dictionary, and now lead to the Python function that makes the table, or even back to the docstring they're in."),
        "lost_link": ("worse", "Links that are now plain code", "Seven names from Dagster and nine mentions of `build_foreign_keys`. Zensical looked for them in the wrong place, so they were written without a link."),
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
def count_differences(Counter, data, defaultdict):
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
    return affected, compared, differing, item_causes, section


@app.cell(hide_code=True)
def title(compared, data, differing, mo):
    _pages = sum(n for s, n in compared.items() if s != "Python API")
    _same_pages = _pages - sum(n for s, n in differing.items() if s != "Python API")
    _objects = compared["Python API"]
    _same = _objects - differing["Python API"]
    _tiles = [
        ("42 s", "to build the whole site, down from 3 min 14 s"),
        (
            f"{len([p for p in data['missing_pages'] if '_version' not in p])}",
            f"pages of content lost, out of {len(data['compared'])}",
        ),
        (
            f"{_same / _objects:.0%}",
            f"of {_objects:,} Python docstrings and their links are identical",
        ),
        (
            f"{_same_pages} of {_pages}",
            "other pages are identical. We've explained the differences in the rest.",
        ),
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
def chart_style(go):
    def bar_chart(traces, height, **layout):
        figure = go.Figure(traces)
        figure.update_layout(
            template="plotly_dark",
            barmode="stack",
            bargap=0.45,
            height=height,
            margin={"l": 8, "r": 24, "t": 40, "b": 8},
            paper_bgcolor="#181b20",
            plot_bgcolor="#181b20",
            font={"family": "PT Sans, sans-serif", "size": 14, "color": "#c5cbd6"},
            hoverlabel={
                "bgcolor": "#282c34",
                "bordercolor": "#3b424e",
                "font": {"color": "#eceff4"},
            },
            legend={
                "orientation": "h",
                "x": 0,
                "y": 1.02,
                "yanchor": "bottom",
                "traceorder": "normal",
            },
            dragmode=False,
        )
        figure.update_xaxes(gridcolor="#282c34", zeroline=False, fixedrange=True)
        figure.update_yaxes(
            automargin=True,
            ticks="outside",
            ticklen=8,
            tickcolor="#181b20",
            fixedrange=True,
        )
        figure.update_layout(**layout)
        return figure

    BLANK = {"config": {"displayModeBar": False}}
    return BLANK, bar_chart


@app.cell(hide_code=True)
def build_time_chart(BLANK, bar_chart, go, mo):
    _chart = bar_chart(
        go.Bar(
            y=["Zensical", "Sphinx"],
            x=[42, 194],
            orientation="h",
            width=0.5,
            marker={"color": ["#3b8fd9", "#6f7888"], "cornerradius": 4},
            text=["42 s", "3 min 14 s"],
            textposition="outside",
            cliponaxis=False,
            hovertemplate="%{y}: %{x} seconds<extra></extra>",
        ),
        height=170,
        margin={"l": 8, "r": 90, "t": 8, "b": 8},
        xaxis={"title": "seconds", "gridcolor": "#282c34", "fixedrange": True},
    )
    mo.vstack(
        [
            mo.md(
                """
                ## At a glance

                ### Time to build the site

                Both builds include the API reference, and were measured once on the same laptop on December 26.
                While writing, an edited page now appears in the browser after about 3 seconds. We had no live
                preview before.
                """
            ),
            mo.ui.plotly(_chart, **BLANK),
        ]
    )


@app.cell(hide_code=True)
def sections_chart(BLANK, bar_chart, compared, differing, go, mo):
    _names = sorted(compared, key=lambda s: differing[s] / compared[s])
    _same = [compared[s] - differing[s] for s in _names]
    _differ = [differing[s] for s in _names]
    _unit = ["docstrings" if s == "Python API" else "pages" for s in _names]
    _gap = {"line": {"color": "#181b20", "width": 2}}
    _chart = bar_chart(
        [
            go.Bar(
                name=name,
                y=_names,
                x=[100 * v / compared[s] for v, s in zip(values, _names, strict=True)],
                customdata=list(
                    zip(values, [compared[s] for s in _names], _unit, strict=True)
                ),
                orientation="h",
                marker={"color": color, **_gap},
                text=[
                    f"{v:,} {u}" if 100 * v / compared[s] > 18 else ""
                    for v, s, u in zip(values, _names, _unit, strict=True)
                ],
                textposition="inside",
                insidetextanchor="middle",
                textfont={"color": "#ffffff"},
                hovertemplate="%{y}<br>%{customdata[0]:,} of %{customdata[1]:,} %{customdata[2]} (%{x:.0f}%)<extra>"
                + name
                + "</extra>",
            )
            for name, values, color in (
                ("Identical", _same, "#4b5464"),
                ("Different", _differ, "#3b8fd9"),
            )
        ],
        height=290,
        xaxis={
            "ticksuffix": "%",
            "range": [0, 100],
            "gridcolor": "#282c34",
            "fixedrange": True,
        },
    )
    mo.vstack(
        [
            mo.md(
                """
                ### How much of the site is the same

                A page or docstring only counts as identical if all of its words, punctuation, code, tables,
                images and links are. One changed comma makes it different.
                """
            ),
            mo.ui.plotly(_chart, **BLANK),
        ]
    )


@app.cell(hide_code=True)
def causes_chart(BLANK, CAUSES, KINDS, affected, bar_chart, go, mo):
    _order = [
        c
        for k in KINDS
        for c in sorted(
            (c for c in CAUSES if CAUSES[c][0] == k), key=lambda c: -affected[c]
        )
    ]
    _chart = bar_chart(
        [
            go.Bar(
                name=label,
                y=[CAUSES[c][1] for c in _order if CAUSES[c][0] == kind],
                x=[affected[c] for c in _order if CAUSES[c][0] == kind],
                orientation="h",
                marker={"color": color, "cornerradius": 4},
                text=[affected[c] for c in _order if CAUSES[c][0] == kind],
                textposition="outside",
                cliponaxis=False,
                hovertemplate="%{y}<br>%{x} pages or docstrings<extra></extra>",
            )
            for kind, (label, color) in KINDS.items()
        ],
        height=620,
        yaxis={
            "categoryorder": "array",
            "categoryarray": [CAUSES[c][1] for c in reversed(_order)],
            "automargin": True,
            "fixedrange": True,
        },
        xaxis={
            "gridcolor": "#282c34",
            "fixedrange": True,
        },
    )
    mo.vstack(
        [
            mo.md(
                """
                ### Why the rest is different

                Many pages differ for more than one reason, so these add up to more than the number of pages.
                Only the first group is something readers lose.
                Open the causes further down for explanations and examples.
                """
            ),
            mo.ui.plotly(_chart, **BLANK),
        ]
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
    | Links between pages, tables and Python code | Converted by the scripts. The build now fails if any of them is broken. |
    | Pixi tasks, CI, deployment and Zenodo releases | Changed by hand to use Zensical. **The deployment and release workflows haven't run yet.** |

    The commits are meant to be read in order. The first one only renames files, so that `git log --follow`
    still works. The second has the code and configuration that were written by hand, and the third has
    everything that the scripts converted. The docs don't build until then.

    **We can run it again.** This is the second conversion, made after more PRs changed the RST docs. The
    scripts reapply the corrections from the first one, and list whatever they can't settle. This time that was
    eight small items, plus three files with merge conflicts. How it works is described in the README in
    `devtools/sphinx-to-zensical/`.

    ## What worked well

    - **Speed.** The build takes less than a quarter of the time, and there's a live preview.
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
        return f'<span class="tag is-{kind}" title="{KINDS[kind][0]}">{name}</span>'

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
    for _kind, (_label, _) in KINDS.items():
        _causes = sorted(
            (c for c in CAUSES if CAUSES[c][0] == _kind and affected[c]),
            key=lambda c: -affected[c],
        )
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
                    "<p>A link to one of these opens the right page, but doesn't scroll to the heading.</p>"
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
        "merge": ("Before merging", "is-edited", ""),
        "decide": ("Questions for the team", "is-worse", ""),
        "later": (
            "Technical debt",
            "is-form",
            "None of these block the merge. Each could become an issue.",
        ),
    }
    _parts = [
        mo.md(
            "## What's left to do\n\nOpen an item to see why it matters, and when it would be done."
        )
    ]
    for _stage, (_label, _css, _note) in _stages.items():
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
                        _css,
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

    To update the report, run `build.sh`, next to this notebook. What's left to do is listed in `follow_ups.toml`.
    """)


if __name__ == "__main__":
    app.run()
