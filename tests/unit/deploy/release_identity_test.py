"""Tests for stamping and verifying the release identity of build outputs."""

import json
import sqlite3
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pytest_mock import MockerFixture

from pudl.deploy.release_identity import (
    DATASOURCES_TABLE,
    ReleaseIdentity,
    _stamp_datasources_parquet,
    collect_build_info,
    stamp_descriptor,
    stamp_release_metadata,
    verify_release_metadata,
)

SHA = "8d43dadf5" + "0" * 31
BUILD_ID = "branch-2026-11-10-1806-8d43dadf5-main"
BUILD_VERSION = "2026.11.1.dev36"
BUILD_TAG = "branch-2026-11-10-1806-8d43dadf5-main"


def _stable() -> ReleaseIdentity:
    return ReleaseIdentity.create("v2026.12.0", "stable", BUILD_ID, BUILD_VERSION)


def _nightly() -> ReleaseIdentity:
    return ReleaseIdentity.create(
        "nightly-2026-11-10", "nightly", BUILD_ID, BUILD_VERSION
    )


@pytest.fixture
def build_outputs(tmp_path: Path) -> Path:
    """Build outputs as a dev-version branch build would leave them."""
    parquet_dir = tmp_path / "parquet"
    parquet_dir.mkdir()
    rows = {
        "datasource": ["eia860", "ferc1"],
        "partitions": ["{}", "{}"],
        "doi": ["a", "b"],
        "pudl_git_sha": [SHA, SHA],
        "pudl_git_tag": [BUILD_TAG, BUILD_TAG],
    }
    parquet_file = parquet_dir / f"{DATASOURCES_TABLE}.parquet"
    schema = pa.schema(
        [
            pa.field("datasource", pa.dictionary(pa.int32(), pa.string())),
            pa.field("partitions", pa.string(), metadata={"description": "parts"}),
            pa.field("doi", pa.string()),
            pa.field("pudl_git_sha", pa.string()),
            pa.field("pudl_git_tag", pa.string(), metadata={"description": "tag"}),
        ],
        metadata={"pudl": "keep-me"},
    )
    pq.write_table(pa.table(rows, schema=schema), parquet_file)

    sqlite_conn = sqlite3.connect(tmp_path / "pudl.sqlite")
    duckdb_conn = duckdb.connect(str(tmp_path / "pudl.duckdb"))
    for conn in (sqlite_conn, duckdb_conn):
        conn.execute(
            f"CREATE TABLE {DATASOURCES_TABLE} (datasource TEXT PRIMARY KEY, "
            "pudl_git_sha TEXT, pudl_git_tag TEXT)"
        )
        conn.execute(
            f"INSERT INTO {DATASOURCES_TABLE} VALUES "  # noqa: S608
            f"('eia860', '{SHA}', '{BUILD_TAG}'), ('ferc1', '{SHA}', '{BUILD_TAG}')"
        )
    sqlite_conn.commit()
    sqlite_conn.close()
    duckdb_conn.close()

    descriptor = {
        "version": BUILD_VERSION,
        "git_sha": SHA,
        "git_tags": [BUILD_TAG],
        "build": {"version": BUILD_VERSION, "git_tag": BUILD_TAG},
        "sources": [
            {
                "name": "eia860",
                "documentation": (
                    "https://docs.catalyst.coop/pudl/en/nightly/"
                    "data_sources/eia860.html"
                ),
            },
            {"name": "eia861"},
        ],
        "resources": [
            {"name": DATASOURCES_TABLE, "bytes": 1, "hash": "sha256:stale"},
        ],
    }
    (parquet_dir / "datapackage.json").write_text(json.dumps(descriptor))
    return tmp_path


def _all_tags(local_path: Path) -> dict[str, set[str]]:
    sqlite_conn = sqlite3.connect(local_path / "pudl.sqlite")
    tags = {
        "sqlite": {
            r[0]
            for r in sqlite_conn.execute(
                f"SELECT pudl_git_tag FROM {DATASOURCES_TABLE}"  # noqa: S608
            )
        }
    }
    sqlite_conn.close()
    with duckdb.connect(str(local_path / "pudl.duckdb"), read_only=True) as conn:
        tags["duckdb"] = {
            r[0]
            for r in conn.execute(
                f"SELECT pudl_git_tag FROM {DATASOURCES_TABLE}"  # noqa: S608
            ).fetchall()
        }
    table = pq.read_table(local_path / "parquet" / f"{DATASOURCES_TABLE}.parquet")
    tags["parquet"] = set(table["pudl_git_tag"].to_pylist())
    return tags


def test_stable_identity_takes_version_from_tag() -> None:
    """A stable release's version comes from its tag, not from the build."""
    identity = _stable()
    assert identity.version == "2026.12.0"
    assert identity.docs_slug == "v2026.12.0"
    assert identity.marker_name == "stable-2026-11-10-1806-8d43dadf5-v2026-12-0"


def test_nightly_identity_keeps_build_version() -> None:
    """Non-release deployments keep the build's version and branch-name suffix."""
    identity = _nightly()
    assert identity.version == BUILD_VERSION
    assert identity.docs_slug == "nightly"
    assert identity.marker_name == "nightly-2026-11-10-1806-8d43dadf5-main"


@pytest.mark.parametrize(
    ("tag", "deploy_type"),
    [
        ("nightly-2026-12-11", "stable"),
        ("v2026.12", "stable"),
        ("v2026.12.0rc1", "stable"),
        ("v2026.12.0", "nightly"),
        ("nightly-2026-12-11", "branch"),
        ("branch-2026-12-11-1806-8d43dadf5-x", "nightly"),
    ],
)
def test_identity_rejects_tags_that_dont_match_deploy_type(
    tag: str, deploy_type: str
) -> None:
    """Each deployment type only accepts its own kind of tag."""
    with pytest.raises(ValueError, match="not valid for a"):
        ReleaseIdentity.create(tag, deploy_type, BUILD_ID, BUILD_VERSION)  # type: ignore[bad-argument-type]


def test_identity_rejects_unknown_deploy_type() -> None:
    """Only stable, nightly and branch deployments exist."""
    with pytest.raises(ValueError, match="deploy_type"):
        ReleaseIdentity.create("v2026.12.0", "weekly", BUILD_ID, BUILD_VERSION)  # type: ignore[bad-argument-type]


def test_identity_rejects_malformed_build_id() -> None:
    """Build IDs that don't look like PUDL builds are an error."""
    with pytest.raises(ValueError, match="unexpected format"):
        ReleaseIdentity.create("v2026.12.0", "stable", "2026-07-04-abc-main", "1")


def test_identity_rejects_empty_version() -> None:
    """A non-stable identity needs a version to record."""
    with pytest.raises(ValueError, match="non-empty version"):
        ReleaseIdentity.create("nightly-2026-12-11", "nightly", BUILD_ID, "")


def test_stable_identity_rejects_version_that_isnt_its_tag() -> None:
    """Constructing a stable identity directly can't smuggle in a dev version."""
    with pytest.raises(ValueError, match="must have version"):
        ReleaseIdentity(
            git_tag="v2026.12.0",
            deploy_type="stable",
            version=BUILD_VERSION,
            build_id=BUILD_ID,
        )


def test_stamp_descriptor_preserves_build_identity() -> None:
    """Stamping sets the release identity but keeps what the build recorded."""
    descriptor = {
        "version": BUILD_VERSION,
        "git_tags": [BUILD_TAG],
        "build": {"git_tag": BUILD_TAG},
        "sources": [
            {
                "name": "ferc1",
                "documentation": (
                    "https://docs.catalyst.coop/pudl/en/nightly/data_sources/ferc1.html"
                ),
            }
        ],
    }
    stamp_descriptor(descriptor, _stable())
    assert descriptor["version"] == "2026.12.0"
    assert descriptor["git_tags"] == [BUILD_TAG, "v2026.12.0"]
    assert descriptor["build"] == {
        "git_tag": BUILD_TAG,
        "version": BUILD_VERSION,
        "build_id": BUILD_ID,
    }
    assert descriptor["sources"][0]["documentation"] == (
        "https://docs.catalyst.coop/pudl/en/v2026.12.0/data_sources/ferc1.html"
    )


def test_stamp_parquet_requires_the_datasources_file(tmp_path: Path) -> None:
    """Stamping fails clearly if the datasources file or column isn't there."""
    with pytest.raises(FileNotFoundError, match=DATASOURCES_TABLE):
        _stamp_datasources_parquet(tmp_path, "v2026.12.0")
    pq.write_table(
        pa.table({"datasource": ["eia860"]}), tmp_path / f"{DATASOURCES_TABLE}.parquet"
    )
    with pytest.raises(ValueError, match="no pudl_git_tag column"):
        _stamp_datasources_parquet(tmp_path, "v2026.12.0")


def test_stamp_release_metadata_stamps_every_format(build_outputs: Path) -> None:
    """A stable stamp rewrites the descriptor, the table in all 3 formats, and marker."""
    identity = _stable()
    parquet_file = build_outputs / "parquet" / f"{DATASOURCES_TABLE}.parquet"
    schema_before = pq.read_schema(parquet_file)
    stamp_release_metadata(build_outputs, identity)
    verify_release_metadata(build_outputs, identity, SHA)

    assert _all_tags(build_outputs) == {
        "parquet": {"v2026.12.0"},
        "sqlite": {"v2026.12.0"},
        "duckdb": {"v2026.12.0"},
    }
    # The stamped file keeps its exact schema, including field and table metadata.
    assert pq.read_schema(parquet_file).equals(schema_before, check_metadata=True)
    assert (build_outputs / identity.marker_name).read_text() == BUILD_ID

    descriptor = json.loads(
        (build_outputs / "parquet" / "datapackage.json").read_text()
    )
    assert descriptor["version"] == "2026.12.0"
    assert descriptor["resources"][0]["bytes"] == parquet_file.stat().st_size


def test_verify_requires_stamping(build_outputs: Path) -> None:
    """Unstamped outputs fail verification, reporting every disagreement."""
    with pytest.raises(AssertionError) as exc_info:
        verify_release_metadata(build_outputs, _stable(), SHA)
    message = str(exc_info.value)
    for expected in ("datapackage version", "git_tags", "stale", "parquet", "marker"):
        assert expected in message


def test_verify_catches_wrong_tag_commit(build_outputs: Path) -> None:
    """The deployed tag must point at the commit the build was made from."""
    identity = _stable()
    stamp_release_metadata(build_outputs, identity)
    with pytest.raises(AssertionError, match="points at"):
        verify_release_metadata(build_outputs, identity, "1" * 40)


def test_collect_build_info_omits_unknowns(mocker: MockerFixture) -> None:
    """Only the build facts that are actually known are recorded."""
    mocker.patch.dict("os.environ", {"BUILD_ID": "abc", "GIT_TAG": ""}, clear=True)
    assert collect_build_info("2026.1.0") == {"version": "2026.1.0", "build_id": "abc"}
