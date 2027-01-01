"""Tools for making charts and notebooks that look like they belong together.

* :mod:`pudl.viz.theme` -- the colors and fonts we use, and how we write numbers
* :mod:`pudl.viz.distributions` -- interactive charts of distributions and their limits
* :mod:`pudl.viz.ridges` -- small ridgelines and histograms for use in HTML tables
* ``notebook.css`` -- a dark theme for `marimo <https://marimo.io>`__ notebooks

Nothing here depends on marimo, so these also work in scripts and other notebooks. To use
the theme in a marimo notebook, give marimo the path to the stylesheet from the directory
that contains the notebook, and turn on its dark mode. For example, at the top of
``notebooks/example.py``:

.. code-block:: python

    # /// script
    # [tool.marimo.display]
    # theme = "dark"
    # ///
    import marimo

    app = marimo.App(css_file="../src/pudl/viz/notebook.css")

Submodules aren't imported here, because most of PUDL doesn't need Plotly.
"""
