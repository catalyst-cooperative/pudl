"""Charts of distributions, with limits that can be dragged.

``devtools/dbt-distribution-ui/tests/chart_widget_test.py`` has examples of the data that
these need. :func:`pudl.validate.quantile_tests.edit_constraint_rows` applies their edits.
"""

from pathlib import Path

import traitlets
from anywidget import AnyWidget


class QuantileCharts(AnyWidget):
    """Charts with limits that can be dragged. See quantile-charts.js for how it works."""

    _esm = Path(__file__).parent / "quantile-charts.js"
    _css = Path(__file__).parent / "quantile-charts.css"
    chart_data = traitlets.Dict().tag(sync=True)
    edits = traitlets.List().tag(sync=True)
    n_applied = 0  # The number of the last edit that has been applied

    def clear(self):
        """Stop showing any charts."""
        self.chart_data = {
            **self.chart_data,
            "applied": self.n_applied,
            "charts": [],
        }
