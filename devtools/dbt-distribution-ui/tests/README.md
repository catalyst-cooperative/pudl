# Tests of the quantile notebooks

These test the two notebooks in the directory above, and the Python and JavaScript that they
use. The calculations in `pudl.validate` and the charts in `pudl.viz` have their own tests, in
`tests/unit`.

Run everything from the top of the repository. It takes about a minute:

```bash
pixi run -e dev pytest --no-cov -n 4 devtools/dbt-distribution-ui/tests
```

| Files | What they test | What they need |
| ----- | -------------- | -------------- |
| `notebook_helpers_test.py`, `explorer_server_test.py` | The Python modules | |
| `static_checks_test.py` | Mistakes that marimo and ruff can find | |
| `editor_notebook_test.py`, `explorer_notebook_test.py` | Every cell of each notebook, and the functions that agents call | |
| `quantile-charts.test.js`, which `javascript_test.py` runs | The calculations in the editable charts | Node |
| `chart_widget_test.py` | Using the editable charts with a mouse and keyboard | Chrome |
| `editor_browser_test.py`, `explorer_browser_test.py` | Using the whole notebooks, and what they save | Chrome |
| `real_data_test.py` | Every quantile test in dbt, with random mistakes | `--real-data` and our data in `$PUDL_OUTPUT` |

- Tests that need Node or Chrome are skipped if it isn't installed. Set `$CHROME_PATH` if
  Chrome is somewhere unusual.
- Nothing here changes your files. The notebooks run from temporary copies, with a small dbt
  project and made-up data. See `Project` in `conftest.py`.
- If a test that uses a browser fails, its output says where to find a screenshot.
- Run the tests with `--real-data` after changing the statistics or the explorer's charts. That
  takes a few minutes.

None of our pixi tasks or CI workflows run these yet.
