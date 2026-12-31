"""Wrap DBT invocations so we can get custom behavior."""

import io
import json
import logging
import os
import re
from collections import Counter
from contextlib import chdir, contextmanager, redirect_stdout
from pathlib import Path
from typing import NamedTuple, cast

import dagster as dg
import duckdb
from dbt.artifacts.schemas.results import TestStatus
from dbt.artifacts.schemas.run import RunExecutionResult, RunResult
from dbt.cli.main import dbtRunner, dbtRunnerResult
from dbt.contracts.graph.nodes import GenericTestNode

from pudl import PUDL_DBT_PATH
from pudl.logging_helpers import get_logger
from pudl.metadata.classes import DATAPACKAGES
from pudl.workspace.setup import PudlPaths

DBT_SOURCES = tuple(DATAPACKAGES)
"""Names of the dbt sources: one per datapackage, each validated against its own set
of Parquet outputs."""

DEFAULT_DBT_SOURCE = "pudl"
"""The dbt source validated when none is specified."""

ALL_DBT_SOURCES = "*"
"""Selector value meaning every dbt source."""

DBT_UNIT_TESTS_PATH = "tests/unit_tests"
"""Path, relative to the dbt project, of the unit tests of our dbt macros."""

logger = get_logger(__name__)


@contextmanager
def _preserve_logging_propagation():
    """Restore logging propagation settings after a dbt invocation.

    Invoking dbt via dbtRunner triggers Dagster's logging initialization, which
    resets ``logging.getLogger("dagster").propagate`` to ``False``. This context
    manager saves and restores the setting so callers don't experience unexpected
    side effects on the global logging configuration.
    """
    dagster_logger = logging.getLogger("dagster")
    original_propagate = dagster_logger.propagate
    try:
        yield
    finally:
        dagster_logger.propagate = original_propagate


class NodeContext(NamedTuple):
    """Associate a node's *name* with information describing what went wrong."""

    name: str
    context: str

    def pretty_print(self):
        """Nice output for logging to stdout."""
        return f"{self.name}:\n\n{self.context}"


class BuildResult(NamedTuple):
    """Combine overall result with any useful failure context."""

    success: bool
    failure_contexts: list[NodeContext]
    status_counts: dict[str, int]
    """Number of dbt nodes (tests and seeds) with each result status, e.g. ``pass``."""

    def format_failure_contexts(self) -> str:
        """Nice legible output for logs."""
        return "\n=====\n".join(ctx.pretty_print() for ctx in self.failure_contexts)


def install_dbt_deps(dbt: dbtRunner | None = None) -> dbtRunner:
    """Ensure dbt package dependencies are installed in the project directory."""
    if dbt is None:
        dbt = dbtRunner()

    with chdir(PUDL_DBT_PATH):
        dbt.invoke(["deps"])

    return dbt


def __get_failed_nodes(results: RunExecutionResult) -> list[GenericTestNode]:
    """Get test node output from tests that failed."""
    failed_nodes = []
    for res in results:
        if res.status == TestStatus.Fail:
            assert isinstance(res, RunResult)  # Only RunResults carry a node.
            assert isinstance(res.node, GenericTestNode)  # dbt tests are test nodes.
            failed_nodes.append(res.node)
    return failed_nodes


def _strip_dbt_timestamps(dbt_output: str) -> str:
    """Remove the timestamp that dbt puts at the start of each log message.

    Only the first line of a multi-line message (e.g. one that includes a test's
    description) has a timestamp, so the other lines need to be left alone.
    """
    return re.sub(r"^\d{2}:\d{2}:\d{2} ", "", dbt_output, flags=re.MULTILINE)


def __get_quantile_contexts(
    nodes: list[GenericTestNode], dbt: dbtRunner, dbt_dir: Path
) -> list[NodeContext]:
    """Run debug_quantile_constraints macro for failed quantile constraints.

    This is a little tricky because the macro output is just logged to
    stdout, and not stored in the dbt.invoke result. So, for each node, we:

    * redirect stdout
    * run the macro based on node information
    * parse stdout to get the context

    Also, if a node has multiple parents, we don't know which table to pass into
    ``debug_quantile_constraints`` so we just skip it.
    """
    contexts = []
    for node in nodes:
        parents = node.depends_on.nodes
        if len(parents) != 1:
            logger.warning(
                f"Found {len(parents)} parents for {node.name}, expected 1. Skipping"
            )
            continue

        # Parent IDs look like ``source.<project>.<source_name>.<table>``. The macro
        # defaults to the ``pudl`` source, which doesn't contain e.g. FERC EQR tables.
        *_, source_name, table_name = parents[0].split(".")
        cmd = [
            "run-operation",
            "debug_quantile_constraints",
            "--target",
            "etl-full",
            "--no-use-colors",
            "--args",
            json.dumps(
                {"table": table_name, "test": node.name, "source_name": source_name}
            ),
        ]
        buffer = io.StringIO()
        with chdir(dbt_dir), redirect_stdout(buffer):
            dbt.invoke(cmd)

        context_lines = buffer.getvalue().split("\n")
        no_header = "\n".join(context_lines[3:])
        contexts.append(
            NodeContext(name=node.name, context=_strip_dbt_timestamps(no_header))
        )
    return contexts


def __get_compiled_sql_contexts(nodes: list[GenericTestNode]) -> list[NodeContext]:
    """Run the compiled SQL against duckdb to get failure contexts."""
    contexts = []
    duckdb_path = PudlPaths().output_file("pudl_dbt_tests.duckdb")
    with duckdb.connect(duckdb_path) as con:
        for node in nodes:
            if node.compiled_code is None:
                raise ValueError(f"dbt test {node.name} has no compiled SQL.")
            con.execute(node.compiled_code)
            node_df = con.fetchdf()
            # tabulate can raise on pd.NA, so normalize nulls to a sentinel string.
            node_head = node_df.head(20).astype(object)
            node_head = node_head.where(node_head.notna(), "NULL")
            node_str = node_head.to_markdown(maxcolwidths=40, index=False)
            if node_str is None:
                logger.warning(f"Couldn't format data for node {node.name}.")
                continue
            if node_df.shape[0] > 20:
                node_str += f"\n(of {node_df.shape[0]})"
            contexts.append(NodeContext(name=node.name, context=node_str))
    return contexts


def build_with_context(
    node_selection: str,
    dbt_target: str,
    node_exclusion: str | None = None,
    parquet_base_path: str | None = None,
) -> BuildResult:
    """Run the DBT build and get failure information back.

    * run the DBT build using our selection, returning test failures
    * split the test failures by type - for most, we will just run the compiled
      SQL, but other tests such as the weighted quantile tests need extra
      handling
    * get contexts for various test failure types
    * print out test failure context
    """
    cli_args = ["--target", dbt_target, "--select", node_selection]
    if node_exclusion is not None:
        cli_args += ["--exclude", node_exclusion]
    if parquet_base_path:
        # These will live on for the full python process, but won't persist beyond that
        os.environ["PARQUET_BASE_PATH"] = parquet_base_path

    dbt = install_dbt_deps()

    with _preserve_logging_propagation(), chdir(PUDL_DBT_PATH):
        dbt.invoke(["deps"])
        dbt.invoke(["seed"])
        build_output: dbtRunnerResult = dbt.invoke(["build"] + cli_args)
        build_results = cast(RunExecutionResult, build_output.result)

    failed_nodes = __get_failed_nodes(build_results)

    weighted_quantile_failures, compiled_sql_failures = [], []
    for node in failed_nodes:
        # Don't rely on the name of the node, since tests can be given custom names.
        if node.test_metadata.name == "expect_quantile_constraints":
            weighted_quantile_failures.append(node)
        else:
            compiled_sql_failures.append(node)

    weighted_quantile_contexts = __get_quantile_contexts(
        weighted_quantile_failures, dbt=dbt, dbt_dir=PUDL_DBT_PATH
    )
    compiled_sql_contexts = __get_compiled_sql_contexts(compiled_sql_failures)

    status_counts = Counter(
        str(getattr(res.status, "value", res.status)) for res in build_results
    )

    return BuildResult(
        success=build_output.success,
        failure_contexts=compiled_sql_contexts + weighted_quantile_contexts,
        status_counts=dict(status_counts),
    )


def dagster_to_dbt_selection(
    selection: str, defs: dg.Definitions, manifest=None
) -> str:
    """Translate dagster asset selection to db node selection.

    We use the dbt manifest to determine which sources are defined in dbt so
    that we can map them to dagster assets. So, we need to generate a fresh dbt
    manifest via ``dbt parse`` whenever we run this function.

    * turn asset selection into asset keys
    * turn asset keys into node names
    * turn node names into selection string
    """
    asset_keys = dg.AssetSelection.from_string(selection).resolve(
        defs.resolve_asset_graph()
    )
    asset_names = {asset_key.to_user_string() for asset_key in asset_keys}

    if manifest is None:
        manifest_path = PUDL_DBT_PATH / "target" / "manifest.json"
        with _preserve_logging_propagation(), chdir(PUDL_DBT_PATH):
            dbt = dbtRunner()
            dbt.invoke(["parse"])

        with manifest_path.open("r") as f:
            manifest = json.load(f)

    # all dagster assets are treated as sources so we only have to look here.
    dbt_node_selectors = [
        f"source:{s['source_name']}.{s['name']}"
        for s in manifest["sources"].values()
        if s["name"] in asset_names
    ]
    return " ".join(dbt_node_selectors)
