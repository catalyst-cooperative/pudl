"""A basic CLI to autogenerate dbt data test configurations."""

import itertools
import json
import re
import sys
from collections import namedtuple
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TextIO

import click
import duckdb
import pandas as pd
import yaml

from pudl import PUDL_DBT_PATH
from pudl.dagster.build import build_defs
from pudl.dbt_schema import DbtSchema, DbtTable, merge_schema
from pudl.logging_helpers import configure_root_logger, get_logger
from pudl.metadata.classes import Resource, all_resources
from pudl.validate.dbt import (
    ALL_DBT_SOURCES,
    DBT_SOURCES,
    DBT_UNIT_TESTS_PATH,
    DEFAULT_DBT_SOURCE,
    build_with_context,
    dagster_to_dbt_selection,
)
from pudl.validate.quantile_generation import SKILL_NAME, get_skill_version
from pudl.validate.quantile_review import format_review, review_quantile_test
from pudl.validate.quantile_suggestions import DEFAULT_MARGIN, MONEY_MARGIN
from pudl.validate.quantile_tests import QuantileTest, load_quantile_tests
from pudl.workspace.setup import PudlPaths

logger = get_logger(__name__)


ALL_TABLES = [r.name for r in all_resources()]


def insert_data_source(parent_dir: Path, table_name: str) -> Path:
    """Convert parent_dir and table_name to parent_dir/data_source/table_name.

    Table name must have <layer>_<source>__<...> format.
    """
    # 2026-05 TODO: consider using pudl.metadata.description machinery here instead of a regex
    match = re.match(r"_?([a-zA-Z0-9]+)_([a-zA-Z0-9]+)__", table_name)
    if not match:
        raise ValueError(f"{table_name} has no data source segment.")
    data_source = match.group(2)
    dbt_source = Resource.from_id(table_name).dbt_source
    return parent_dir / dbt_source / data_source / table_name


UpdateResult = namedtuple("UpdateResult", ["success", "message"])


def _get_row_count_csv_path() -> Path:
    return PUDL_DBT_PATH / "seeds" / "etl_full_row_counts.csv"


def _get_existing_row_counts() -> pd.DataFrame:
    return pd.read_csv(
        _get_row_count_csv_path(),
        dtype={"partition": "string", "table_name": "string"},
    ).fillna(value="")


def _calculate_row_counts(
    table_name: str,
    partition_expr: str | None = None,
) -> pd.DataFrame:
    parquet_path = str(PudlPaths().parquet_path(table_name))

    if partition_expr is None:
        partition_expr_sql = "''"
        group_by_clause = ""
    else:
        partition_expr_sql = partition_expr
        group_by_clause = f"GROUP BY {partition_expr_sql}"

    row_count_query = f"""
SELECT
    CAST(COALESCE(CAST({partition_expr_sql} AS VARCHAR), '') AS VARCHAR) AS partition,
    COUNT(*) AS row_count
FROM read_parquet('{parquet_path}', union_by_name=true) {group_by_clause}
    """  # noqa: S608

    row_count_rel = duckdb.sql(row_count_query)
    # duckdb.sql() is typed Optional because non-SELECT statements return None.
    assert row_count_rel is not None
    return (
        row_count_rel.df()
        .assign(table_name=table_name)
        .astype({"partition": "string", "table_name": "string"})
        .loc[:, ["table_name", "partition", "row_count"]]
    )


def _combine_row_counts(existing: pd.DataFrame, new: pd.DataFrame) -> pd.DataFrame:
    return (
        pd.concat([existing, new])
        .drop_duplicates(subset=["partition", "table_name"], keep="last")
        .sort_values(["table_name", "partition"])
    )


def _write_row_counts(row_counts: pd.DataFrame):
    csv_path = _get_row_count_csv_path()
    row_counts.to_csv(csv_path, index=False)


def update_row_counts(
    table_name: str,
    dbt_root: Path,
    clobber: bool = False,
) -> UpdateResult:
    """Generate updated row counts per partition and write to csv file within dbt project."""
    schema_path = insert_data_source(dbt_root / "models", table_name) / "schema.yml"
    schema = DbtSchema.from_yaml(schema_path)
    if not schema.sources or not schema.sources[0].tables:
        raise ValueError(f"{schema_path} does not define any source tables.")
    table = schema.sources[0].tables[0]

    partition_expressions = _extract_row_count_partitions(table)
    if len(partition_expressions) > 1:
        raise ValueError(
            f"Only a single row counts test per table is supported, "
            f"but found {len(partition_expressions)} in {table_name}."
        )

    has_test = bool(partition_expressions)
    existing = _get_existing_row_counts()
    has_existing_row_counts = table_name in existing["table_name"].to_numpy()

    if not has_test and not has_existing_row_counts:
        return UpdateResult(
            success=True,
            message=f"No row count test defined for {table_name}, and no row counts found, nothing to update.",
        )

    if not has_test and not clobber:
        return UpdateResult(
            success=False,
            message=f"Row counts exist for {table_name}, but no row count test is defined. Use clobber to remove.",
        )

    if has_existing_row_counts and not clobber:
        return UpdateResult(
            success=False,
            message=f"Row counts for {table_name} already exist. Use clobber to overwrite.",
        )

    # At this point, we know row counts can be written: either because no row counts
    # exist yet, or because clobber is set.

    # In any case, we remove the old row counts for the table we are refreshing
    filtered = existing[existing["table_name"] != table_name]
    old = existing[existing["table_name"] == table_name]

    # At this point, there is no test defined but there are row counts, and overwrite is allowed, so
    # we want to remove the row counts for this table
    if not has_test:
        # Remove outdated entry
        _write_row_counts(filtered)
        return UpdateResult(
            success=True,
            message=f"Removed {len(existing) - len(filtered)} outdated row counts for {table_name} (no test defined).",
        )

    partition_expr = partition_expressions[0]  # TODO: support multiple partitions
    new = _calculate_row_counts(table_name, partition_expr)

    # Make old and new row counts comparable so we can detect changes
    row_count_idx = ["table_name", "partition"]
    if (
        old.sort_values(by=row_count_idx)
        .reset_index(drop=True)
        .equals(new.sort_values(by=row_count_idx).reset_index(drop=True))
    ):
        return UpdateResult(
            success=True,
            message=f"Row counts for {table_name} are unchanged.",
        )

    # Finally, we reach the case where there are actual row counts to update:
    combined = _combine_row_counts(filtered, new)
    _write_row_counts(combined)

    return UpdateResult(
        success=True,
        message=f"Successfully updated row counts for {table_name}, partitioned by {partition_expr}.",
    )


def maybe_schema_from_path(path: Path) -> DbtSchema:
    """Load DbtSchema that may or may not be located at specified path.

    If file is empty or does not exist, returns blank schema.
    """
    if not path.exists():
        return DbtSchema()
    with path.open("r") as f:
        if f.read().strip() == "":
            return DbtSchema()
    return DbtSchema.from_yaml(path)


def update_table_schema(
    table_name: str,
    dbt_root: Path,
) -> UpdateResult:
    """Generate and write out a schema.yaml file defining a new or updated table for dbt.

    Incorporates handwritten models and data tests in corresponding schema.human.yml files,
    if present.
    """
    schema_inputs = insert_data_source(dbt_root / "schema_inputs", table_name)
    schema_inputs.mkdir(parents=True, exist_ok=True)
    human_path = schema_inputs / "schema.human.yml"
    human_schema = maybe_schema_from_path(human_path)

    machine_schema = DbtSchema.from_table_name(table_name)

    merged_schema = merge_schema(machine_schema, human_schema)
    model_outputs = insert_data_source(dbt_root / "models", table_name)
    model_outputs.mkdir(parents=True, exist_ok=True)
    merged_path = model_outputs / "schema.yml"
    merged_schema.to_yaml(merged_path)

    return UpdateResult(
        success=True,
        message=f"Successfully generated schema {table_name}.",
    )


def _log_update_result(result: UpdateResult):
    if result.success:
        logger.info(result.message)
    else:
        logger.error(result.message)


def _extract_row_count_partitions(table: DbtTable) -> list[str | None]:
    """Extract partition columns from check_row_counts_per_partition tests in a DbtTable.

    A bare ``check_row_counts_per_partition`` string entry (no ``arguments:``) relies
    on the test's default ``partition_expr`` of ``None``, so it counts as a row-counts
    test with no partition expression.
    """
    partitions: list[str | None] = []

    if table.data_tests:
        for test in table.data_tests:
            if isinstance(test, str):
                if test == "check_row_counts_per_partition":
                    partitions.append(None)
                continue
            if "check_row_counts_per_partition" not in test:
                continue
            test_def = test.get("check_row_counts_per_partition")
            if isinstance(test_def, dict):
                partitions.append(test_def.get("arguments", {}).get("partition_expr"))
            else:
                partitions.append(None)

    return partitions


@dataclass
class TableUpdateArgs:
    """Define a single class to collect the args for all table update commands."""

    tables: list[str]
    schema: bool = False
    row_counts: bool = False
    clobber: bool = False


@click.command
@click.argument(
    "tables",
    nargs=-1,
)
@click.option(
    "--schema/--no-schema",
    default=False,
    help="Update source table schema.yml configs.",
)
@click.option(
    "--row-counts/--no-row-counts",
    default=False,
    help="Update source table row count expectations.",
)
@click.option(
    "--clobber/--no-clobber",
    default=False,
    help="Overwrite existing table schema config and row counts. Otherwise, the script will fail if destructive changes are made.",
)
def update_tables(
    tables: list[str],
    clobber: bool,
    schema: bool,
    row_counts: bool,
):
    """Add or update dbt schema configs and row count expectations for PUDL tables.

    The ``tables`` argument can be a single table name, a list of table names, or
    'all'. If 'all' the script will update configurations for for all PUDL tables.

    If ``--clobber`` is set, existing configurations for tables will be overwritten.
    if this does not result in deletions.
    """
    args = TableUpdateArgs(
        tables=list(tables),
        schema=schema,
        row_counts=row_counts,
        clobber=clobber,
    )

    tables = args.tables
    if "all" in tables:
        tables = ALL_TABLES
    elif len(bad_tables := [name for name in tables if name not in ALL_TABLES]) > 0:
        raise RuntimeError(
            f"The following table(s) could not be found in PUDL metadata: {bad_tables}"
        )

    for table_name in tables:
        if args.schema:
            _log_update_result(
                update_table_schema(
                    table_name=table_name,
                    dbt_root=PUDL_DBT_PATH,
                )
            )
        if args.row_counts:
            _log_update_result(
                update_row_counts(
                    table_name=table_name,
                    dbt_root=PUDL_DBT_PATH,
                    clobber=args.clobber,
                )
            )


def _source_selection(source: str | None) -> str:
    """Translate a ``--source`` choice into a dbt node selection.

    ``None`` means the default source, ``pudl``. ``"*"`` selects every node. The
    ``pudl`` selection also includes the unit tests of our dbt macros, which don't
    depend on any source and so would otherwise never be run.
    """
    if source == ALL_DBT_SOURCES:
        return "*"
    source = source or DEFAULT_DBT_SOURCE
    selection = f"source:{source}+"
    if source == "pudl":
        # A space is dbt's union operator.
        selection += f" path:{DBT_UNIT_TESTS_PATH}"
    return selection


@click.command()
@click.option(
    "--select",
    help="dbt selector for the asset(s) you want to validate. Syntax "
    "documentation at https://docs.getdbt.com/reference/node-selection/syntax",
)
@click.option(
    "--asset-select",
    "-a",
    help=(
        "*DAGSTER* selector for the asset(s) you want to validate. "
        "This gets translated into a dbt selection. For example, you can "
        "use '+key:\"out_eia__yearly_generators\"' to validate "
        "out_eia_yearly_generators and its upstream assets. Syntax "
        "documentation at https://docs.dagster.io/guides/build/assets/asset-selection-syntax/reference "
    ),
)
@click.option(
    "--source",
    "-s",
    type=click.Choice([*DBT_SOURCES, ALL_DBT_SOURCES]),
    help=(
        "dbt source to validate when neither --select nor --asset-select is given: "
        "everything downstream of the source's tables (for 'pudl', plus the unit "
        "tests of our dbt macros). Defaults to 'pudl'. Pass "
        "'ferceqr' to validate the (large) FERC EQR tables instead, or '*' to "
        "validate every source."
    ),
)
@click.option(
    "--exclude",
    help="dbt selector for the asset(s) you want to exclude from validation. Syntax "
    "documentation at https://docs.getdbt.com/reference/node-selection/syntax",
)
@click.option(
    "--dry-run/--no-dry-run",
    default=False,
    help="If dry, will print out the parameters we would pass to dbt, but not "
    "actually run the validation tests. Defaults to not-dry.",
)
@click.option(
    "--override-target",
    help=(
        "Name of the target to use instead of etl-full. "
        "Not used for normal development and updates; generally only needed "
        "for local debugging of remote CI failures."
    ),
)
@click.option(
    "--parquet-base-path",
    help=(
        "Base path containing the Parquet files to validate, overriding the "
        "default of $PUDL_OUTPUT/parquet. Useful for validating outputs that "
        "live outside the local PUDL output directory, e.g. a remote nightly "
        "build or another worktree's outputs."
    ),
)
def validate(
    select: str | None = None,
    asset_select: str | None = None,
    source: str | None = None,
    exclude: str | None = None,
    dry_run: bool = False,
    override_target: str | None = None,
    parquet_base_path: str | None = None,
) -> None:
    """Validate a selection of dbt nodes.

    Wraps the ``dbt build`` command line so we can annotate the result with the
    actual data that was returned from the test query.

    Understands how to translate Dagster asset selection syntax into dbt node
    selections via the --asset-select flag.

    Default behavior if you do not pass `--asset-select`, `--select` or `--source` is
    to validate the ``pudl`` source. The FERC EQR tables are only validated if you ask
    for them with `--source ferceqr`, and everything is validated with `--source "*"`.

    Usage examples:

    Run all the checks for one asset:

        $ dbt_helper validate --asset-select "key:out_eia__yearly_generators"

    Run the checks for the FERC EQR tables (not run by default, since they are large):

        $ dbt_helper validate --source ferceqr

    Run the checks for every source:

        $ dbt_helper validate --source "*"

    Run the checks for one specific dbt node:

        $ dbt_helper validate --select "source:pudl_validation_tests.pudl.out_eia__yearly_generators"

    Run checks for an asset and all its upstream dependencies:

        $ dbt_helper validate --asset-select "+key:out_eia__yearly_generators"

    Exclude the row count tests:

        $ dbt_helper validate --asset-select "+key:out_eia__yearly_generators" --exclude "*check_row_counts*"

    Validate Parquet files that live somewhere other than $PUDL_OUTPUT/parquet:

        $ dbt_helper validate --asset-select "key:out_eia__yearly_generators" --parquet-base-path /path/to/parquet



    """
    if source is not None and (select is not None or asset_select is not None):
        raise click.UsageError(
            "You can't pass --source together with --select or --asset-select."
        )
    if select is not None:
        if asset_select is not None:
            raise click.UsageError(
                "You can't pass --select and --asset-select at the same time."
            )
        node_selection = select
    else:
        if asset_select is not None:
            node_selection = dagster_to_dbt_selection(asset_select, build_defs())
        else:
            node_selection = _source_selection(source)

    build_params = {
        "node_selection": node_selection,
        "node_exclusion": exclude,
        "dbt_target": override_target if override_target else "etl-full",
        "parquet_base_path": parquet_base_path.rstrip("/")
        if parquet_base_path is not None
        else None,
    }

    if dry_run:
        click.echo(
            f"Dry run - would build with these params: {json.dumps(build_params)}"
        )
        return

    test_result = build_with_context(**build_params)
    if not test_result.success:
        raise AssertionError(
            f"failure contexts:\n{test_result.format_failure_contexts()}"
        )


@click.command()
@click.argument("table")
@click.argument("column")
@click.option("--group-by", help="Column containing the categories.")
@click.option("--weight-column", help="Column to weight the records by.")
@click.option("--row-condition", help="SQL that selects which records to include.")
@click.option(
    "--test",
    "test_name",
    help="Name of an existing test. Its settings and limits are used, unless you give "
    "different ones.",
)
@click.option(
    "--constraints",
    "constraints_file",
    type=click.File(),
    help="YAML file of limits to review, or - for standard input. It's written in the "
    "same way as the constraints of a test in schema.human.yml.",
)
@click.option(
    "--category",
    "categories",
    multiple=True,
    help="Only describe this category. Can be used more than once.",
)
@click.option(
    "--entity",
    help="Column that says which company, facility or place records come from. We choose "
    "one if you don't.",
)
@click.option(
    "--explain",
    "ranges",
    type=(str, float, float),
    multiple=True,
    metavar="CATEGORY LOW HIGH",
    help="Show which entities and years are behind one range of values, like a peak or a "
    "tail. Can be used more than once. Use '' as the category if there's no --group-by.",
)
@click.option(
    "--margin",
    type=click.FloatRange(min=0),
    help="How much room to leave in the suggested limits, as a share of how much the "
    "quantile varies between random halves of the years. By default, it's "
    f"{MONEY_MARGIN} for columns in dollars, and {DEFAULT_MARGIN} for others. Use more for "
    "other things that change a lot.",
)
@click.option(
    "--parquet-base-path",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    help="Directory containing the Parquet files, if it isn't $PUDL_OUTPUT/parquet.",
)
def review_quantiles(
    table: str,
    column: str,
    group_by: str | None,
    weight_column: str | None,
    row_condition: str | None,
    test_name: str | None,
    constraints_file: TextIO | None,
    categories: tuple[str, ...],
    entity: str | None,
    ranges: tuple[tuple[str, float, float], ...],
    margin: float | None,
    parquet_base_path: Path | None,
):
    """Describe a distribution, and suggest or check limits on its quantiles.

    This helps to write and review expect_quantile_constraints tests. It uses the full ETL
    outputs in $PUDL_OUTPUT/parquet. It suggests limits based on how much each quantile
    varies between years. If there are limits to review, it also shows how much room they
    leave for normal changes, and which errors they would catch.

    Usage examples:

    Describe the data for a new test:

        $ dbt_helper review-quantiles core_eia861__yearly_energy_efficiency
        weighted_average_life_years --group-by customer_class
        --weight-column incremental_life_cycle_energy_savings_mwh

    Review an existing test:

        $ dbt_helper review-quantiles out_eia__yearly_boilers efficiency_100pct_load
        --test out_eia__yearly_boilers__efficiency_100pct_load__boiler_fuel_code_1__quantiles
    """
    settings: dict[str, Any] = {"constraints": {}}
    if test_name:
        tests = itertools.chain(*load_quantile_tests(PUDL_DBT_PATH).values())
        test = next((test for test in tests if test.name == test_name), None)
        if test is None or (test.table, test.column) != (table, column):
            raise click.UsageError(f"{table}.{column} has no test named {test_name}.")
        settings = dict(test.to_dbt()["arguments"])
    new_settings = {
        "group_by": group_by,
        "weight_column": weight_column,
        "row_condition": row_condition,
        "constraints": yaml.safe_load(constraints_file) if constraints_file else None,
    }
    settings |= {k: v for k, v in new_settings.items() if v is not None}
    sections = review_quantile_test(
        QuantileTest.from_dbt(table, column, {"arguments": settings})
        if settings["constraints"]
        # Without any limits, this isn't a valid test yet.
        else QuantileTest.model_construct(table=table, column=column, **settings),
        PUDL_DBT_PATH,
        parquet_path=parquet_base_path,
        categories=categories,
        entity_column=entity,
        ranges=[(category or None, low, high) for category, low, high in ranges],
        margin=margin,
    )
    click.echo(format_review(sections))
    if version := get_skill_version(PUDL_DBT_PATH.parent):
        click.echo(f"\nVersion of the {SKILL_NAME} skill: {version}")


@click.group(
    context_settings={"help_option_names": ["-h", "--help"]},
)
def main() -> int:
    """Script for auto-generating dbt configuration and migrating existing tests.

    This CLI currently provides the following sub-commands:

    update-tables: which can update or create a dbt table (model) schema.yml file under
    the ``dbt/models`` repo. These configuration files tell dbt about the structure of
    the table and what data tests are specified for it. The script can also generate or
    update the expected row counts for existing tables, assuming they have been
    materialized to parquet files and are sitting in your $PUDL_OUTPUT directory.

    validate: run validation tests for a selection of dbt nodes.

    review-quantiles: describe the distribution of a column, and check how well some limits
    on its quantiles would work.

    Run ``dbt_helper {command} --help`` for detailed usage on each command.
    """
    return 0


main.add_command(update_tables)
main.add_command(validate)
main.add_command(review_quantiles)

# Alias for callers that import dbt_helper by name (e.g. integration tests).
dbt_helper = main


if __name__ == "__main__":
    configure_root_logger()
    sys.exit(main())
