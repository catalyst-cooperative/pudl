import json
import logging
import os
import zipfile
from collections.abc import Callable
from pathlib import Path

import polars as pl
import pytest
from pudl_diff.dataset import PudlDiffDataset

from pudl import diff
from pudl.deploy.pudl import PARQUET_DATAPACKAGE_NAME
from pudl.workspace.setup import PudlPaths

logger = logging.getLogger(__name__)


@pytest.fixture(name="pudl_test_paths", scope="session", autouse=True)
def unit_pudl_test_paths(
    tmp_path_factory,
    request,
    pudl_test_paths: PudlPaths,
) -> PudlPaths:
    """Apply unit-test-specific path safety on top of ``pudl_test_paths``.

    ``pudl_test_paths`` in ``test/conftest.py`` is the canonical path setup fixture.
    This unit-test fixture only enforces one additional rule: always use a temporary
    ``PUDL_OUTPUT`` even when ``--live-pudl-output`` is passed.
    """
    if not request.config.getoption("--live-pudl-output"):
        return pudl_test_paths

    pudl_tmpdir = tmp_path_factory.mktemp("pudl")
    out_tmp = (pudl_tmpdir / "output").resolve()
    out_tmp.mkdir()

    PudlPaths.set_path_overrides(output_dir=str(out_tmp))
    os.environ["PUDL_OUTPUT"] = str(out_tmp)
    logger.info(
        f"Unit tests ignore --live-pudl-output and use temporary PUDL_OUTPUT: {out_tmp}"
    )

    return PudlPaths(
        pudl_input=pudl_test_paths.pudl_input,
        pudl_output=out_tmp,
    )


@pytest.fixture(autouse=True)
def suppress_sqlalchemy_pool_noise():
    """Suppress SQLAlchemy NullPool teardown errors from Dagster's ephemeral instance.

    build_asset_context() and build_output_context() create Dagster ephemeral instances
    backed by their own internal SQLite databases. After the tests complete there's a
    conflict between Dagster's teardown code and the SQLAlchemy teardown code that
    results in something trying to access a closed SQLite connection, which is logged at
    ERROR level. This doesn't actually cause a problem. It seems to be some kind of race
    condition.

    This autouse fixture (which applies to all the Dagster unit tests by virtue of its
    location in the pytest directory structure) preemptively suppressive non-CRITICAL
    logging output from sqlalchemy.pool, which is where the error is logged, to avoid
    cluttering the test output with scary SQLite errors. Logging suppression with a
    context manager in the tests themselves doesn't work because the error is logged
    after the test has completed.
    """
    sa_pool_logger = logging.getLogger("sqlalchemy.pool")
    original_level = sa_pool_logger.level
    sa_pool_logger.setLevel(logging.CRITICAL)
    yield
    sa_pool_logger.setLevel(original_level)


@pytest.fixture
def write_diff_dataset() -> Callable[..., PudlDiffDataset]:
    """A factory for writing small PUDL Diff datasets to compare.

    The returned function is called as ``write(root, ys)``. It writes to the directory
    ``root`` a table ``t`` and the datapackage descriptor for it, and
    returns the dataset. ``ys`` are the values of the table's string column ``y``, one
    per row, and its integer primary key ``x`` numbers the rows from zero. So datasets
    written with different ``ys`` differ. ``git_tags`` are the tags recorded in the
    descriptor, which is named ``descriptor_name``. A ``primary_key`` that names no
    column makes a table that can't be compared.
    """

    def write(
        root: Path,
        ys: list[str],
        git_tags: list[str] | None = None,
        primary_key: str = "x",
        descriptor_name: str = PARQUET_DATAPACKAGE_NAME,
    ) -> PudlDiffDataset:
        root.mkdir(parents=True, exist_ok=True)
        resource = {
            "name": "t",
            "schema": {
                "fields": [
                    {"name": "x", "type": "integer"},
                    {"name": "y", "type": "string"},
                ],
                "primaryKey": [primary_key],
            },
        }
        descriptor = {"resources": [resource], "git_tags": git_tags}
        (root / descriptor_name).write_text(json.dumps(descriptor))
        pl.DataFrame({"x": list(range(len(ys))), "y": ys}).write_parquet(
            root / "t.parquet"
        )
        return PudlDiffDataset(root, descriptor_name=descriptor_name)

    return write


@pytest.fixture
def publish_baseline(mocker) -> Callable[[PudlDiffDataset], None]:
    """Stand in a local dataset for whatever baseline a PUDL Diff asks to read.

    Reports still record the requested root as the baseline's location, so tests can
    check which baseline was chosen without reading from the public buckets. Like a
    published dataset, the stand-in also has a ``pudl_parquet.zip`` archive of itself,
    made when it's published.
    """

    def publish(baseline: PudlDiffDataset) -> None:
        root = Path(str(baseline.root))
        if root.is_dir():
            with zipfile.ZipFile(root / "pudl_parquet.zip", "w") as zf:
                for path in root.glob("*.parquet"):
                    zf.write(path, arcname=path.name)
                descriptor = root / baseline.descriptor_name
                if descriptor.exists():
                    zf.write(descriptor, arcname="datapackage.json")
        mocker.patch.object(
            diff,
            "public_dataset",
            side_effect=lambda root: PudlDiffDataset(
                baseline.root,
                descriptor_name=baseline.descriptor_name,
                display_root=root,
            ),
        )

    return publish
