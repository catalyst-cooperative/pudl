"""Identify, stamp and verify the release identity of PUDL build outputs.

A PUDL build can't know what it will be deployed as. Builds are found by the commit
their tag points at, so a build of a commit on ``main`` -- a nightly build, or a
manually dispatched branch build that happened to run on ``main`` -- can later be
deployed under a different tag, such as a ``v2026.12.0`` release tag applied to that
same commit. So everything that depends on the deployed identity -- the datapackage
``version``, the version-specific docs URLs, the deployed git tag recorded in the data
itself, and the provenance marker file -- is stamped at deploy time, from the
:class:`ReleaseIdentity` of the deployment.

What a build does know (its commit, its ID, and the version hatch-vcs computed) is
recorded at build time by :func:`collect_build_info`, and preserved in the ``build``
block of the datapackage descriptor when it is stamped. See "Build and Release
Identifiers" in ``docs/dev/nightly_data_builds.rst`` for what each identifier means.
"""

import json
import os
import re
import sqlite3
import subprocess
from pathlib import Path
from typing import Literal

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel, ConfigDict, model_validator

import pudl
from pudl.helpers import run_git
from pudl.logging_helpers import get_logger

logger = get_logger(__name__)

type DeployType = Literal["stable", "nightly", "branch"]
"""The kinds of deployment. See :class:`pudl.deploy.pudl.DeploymentType`."""

type ShaTagPair = tuple[str, str]
"""A ``(pudl_git_sha, pudl_git_tag)`` pair as recorded in the datasources table."""

type ShaTagPairsByFormat = dict[str, set[ShaTagPair]]
"""The distinct :data:`ShaTagPair` values found in each output format."""

DATASOURCES_TABLE = "core_pudl__codes_datasources"
"""The table that records which git commit and tag generated the data."""

DOCS_URL_VERSION_PATTERN = re.compile(r"(https://docs\.catalyst\.coop/pudl/en/)[^/]+/")
"""Matches the docs site URL prefix, capturing everything up to the version slug."""

_BUILD_ID_PATTERN = re.compile(
    r"^(?P<type>nightly|branch|stable)-"
    r"(?P<timestamp>\d{4}-\d{2}-\d{2}-\d{4})-"
    r"(?P<sha>[a-f0-9]{9})-(?P<suffix>.+)$"
)
"""Matches build IDs like ``nightly-2026-11-10-1806-8d43dadf5-main``.

The build IDs are created in ``.github/workflows/build-pudl.yml``.
"""

_RELEASE_TAG_PATTERN = re.compile(r"^v(?P<version>\d{4}\.\d{1,2}\.\d{1,2})$")
"""Matches versioned release tags like ``v2026.12.0``, capturing the version."""

_TAG_PATTERNS: dict[str, re.Pattern[str]] = {
    "stable": _RELEASE_TAG_PATTERN,
    "nightly": re.compile(r"^nightly-\d{4}-\d{2}-\d{2}$"),
    "branch": re.compile(r"^branch-\d{4}-\d{2}-\d{2}-\d{4}-.+$"),
}
"""Which git tags are acceptable for each deployment type."""


def docs_version_slug(version: str | None = None) -> str:
    """Return the Sphinx documentation version slug for a PUDL version string.

    All non-release versions should have a .devN suffix (e.g. ``v2026.5.1.dev6``) in
    which case we point at the nightly docs. Otherwise we check that the version matches
    our basic version pattern and if so we point at the versioned docs.

    ``0.0.0`` is a special case which means no version could be obtained via hatch-vcs
    and is treated as a dev version.
    """
    if version is None or "dev" in version or version == "0.0.0":
        return "nightly"

    if not version.startswith("20"):
        raise ValueError(
            f"Unexpected version format in datapackage compilation: {version}"
        )
    # importlib.metadata versions derived from our tags do NOT include the leading 'v'.
    # Prefix with 'v' to match the version slug format used in the PUDL docs URLs.
    return f"v{version}"


################################################################################
# Build-time identity
################################################################################


def get_build_git_sha() -> str | None:
    """Return the full commit hash of the checked-out code, or None if unavailable."""
    try:
        return run_git(["rev-parse", "HEAD"]).strip() or None
    except subprocess.CalledProcessError, OSError:
        return None


def get_build_git_tag() -> str | None:
    """Return the git tag the *build* was launched for, or None.

    Reads the ``GIT_TAG`` environment variable that the ``build-pudl`` workflow passes
    to the build container. That is the tag the build was launched with: ``nightly-*``
    for a nightly build, ``branch-*`` for a manually dispatched build, or the ``v20*``
    tag for a build triggered by a release tag push. It is unset for local runs.

    This is only meaningful while the ETL is running. The ``deploy-pudl`` workflow also
    sets ``GIT_TAG``, but to the tag being *deployed*, which can differ from the tag the
    build was launched with. The deploy code should take the deployed tag from the
    :class:`~pudl.deploy.pudl.DeploymentPlan` instead, and stamps it over whatever the
    build recorded.
    """
    return os.environ.get("GIT_TAG") or None


def collect_build_info(version: str | None) -> dict[str, str]:
    """Collect what the running build knows about itself, omitting unknown values.

    Args:
        version: The version of PUDL that is running, as computed by hatch-vcs.

    Returns:
        A dictionary with any of ``version``, ``build_id`` (``BUILD_ID``),
        ``build_ref`` (``BUILD_REF``) and ``git_tag`` (``GIT_TAG``) that are known.
    """
    info = {
        "version": version,
        "build_id": os.environ.get("BUILD_ID"),
        "build_ref": os.environ.get("BUILD_REF"),
        "git_tag": get_build_git_tag(),
    }
    return {key: value for key, value in info.items() if value}


################################################################################
# Deploy-time identity
################################################################################


class ReleaseIdentity(BaseModel):
    """The identity a set of build outputs is being deployed under.

    Every attribute is validated on creation, so an instance is always internally
    consistent: the tag has the shape its ``deploy_type`` requires, the build ID looks
    like a PUDL build ID, and a stable release's version is its tag.
    """

    model_config = ConfigDict(frozen=True)

    git_tag: str
    """The deployed git tag, e.g. ``v2026.12.0``, ``nightly-2026-12-11`` or
    ``branch-2026-12-11-1806-8d43dadf5-my-branch``."""

    deploy_type: DeployType
    """``"stable"``, ``"nightly"`` or ``"branch"``."""

    version: str
    """The PUDL version to record. For a stable deployment this is the tag without its
    leading ``v``. Otherwise it is the version the build computed."""

    build_id: str
    """The ID of the build the outputs came from, e.g.
    ``branch-2026-11-10-1806-8d43dadf5-main``."""

    @model_validator(mode="after")
    def _validate_identity_is_consistent(self) -> ReleaseIdentity:
        """Check that the tag, build ID and version suit the deployment type.

        ``deploy_type`` itself is validated by its ``Literal`` type.

        Raises:
            ValueError: If ``git_tag`` doesn't have the shape that ``deploy_type``
                requires, ``build_id`` doesn't look like a PUDL build ID, ``version``
                is empty, or a stable deployment's ``version`` isn't its tag without
                the leading ``v``. Pydantic reports this as a ``ValidationError``,
                which is a subclass of ``ValueError``.
        """
        tag_pattern = _TAG_PATTERNS[self.deploy_type]
        if tag_pattern.match(self.git_tag) is None:
            raise ValueError(
                f"Git tag {self.git_tag!r} is not valid for a {self.deploy_type} "
                f"deployment (expected pattern {tag_pattern.pattern!r})."
            )
        if _BUILD_ID_PATTERN.match(self.build_id) is None:
            raise ValueError(f"Build ID {self.build_id!r} has an unexpected format.")
        if not self.version:
            raise ValueError("A release identity needs a non-empty version.")
        if self.deploy_type == "stable" and self.version != self.git_tag[1:]:
            raise ValueError(
                f"Stable release {self.git_tag!r} must have version "
                f"{self.git_tag[1:]!r}, not {self.version!r}."
            )
        return self

    @classmethod
    def create(
        cls,
        git_tag: str,
        deploy_type: DeployType,
        build_id: str,
        build_version: str,
    ) -> ReleaseIdentity:
        """Derive the identity of a deployment of ``build_id`` as ``git_tag``.

        Args:
            git_tag: The tag being deployed.
            deploy_type: ``"stable"``, ``"nightly"`` or ``"branch"``.
            build_id: ID of the build being deployed.
            build_version: Version recorded in the build's datapackage descriptor. It
                is only used for non-stable deployments; a stable release's version
                is its tag.

        Raises:
            ValueError: If the resulting identity isn't valid. See
                :meth:`_validate_identity_is_consistent`.
        """
        version = git_tag[1:] if deploy_type == "stable" else build_version
        return cls(
            git_tag=git_tag,
            deploy_type=deploy_type,
            version=version,
            build_id=build_id,
        )

    @property
    def docs_slug(self) -> str:
        """The docs site version slug matching this identity's version."""
        return docs_version_slug(self.version)

    @property
    def marker_name(self) -> str:
        """Name of the provenance marker file distributed with the outputs.

        Built from the build ID, with its type prefix replaced by the deployment
        type, and for stable releases its trailing branch name replaced by the
        sanitized release tag, e.g. ``stable-2026-11-10-1806-8d43dadf5-v2026-11-0``.
        Downstream consumers look for ``stable-*`` to find a release's marker.
        """
        match = _BUILD_ID_PATTERN.match(self.build_id)
        assert match is not None  # noqa: S101 (validated on creation)
        suffix = match.group("suffix")
        if self.deploy_type == "stable":
            suffix = re.sub(r"[^A-Za-z0-9-]", "-", self.git_tag)
        timestamp, sha = match.group("timestamp"), match.group("sha")
        return f"{self.deploy_type}-{timestamp}-{sha}-{suffix}"


def stamp_descriptor(descriptor: dict, identity: ReleaseIdentity) -> None:
    """Stamp a datapackage descriptor with a deployment's identity, in place.

    Like the other descriptor enrichment functions (``_enrich_sources`` and
    ``_enrich_resources`` in :mod:`pudl.dagster.assets.core.datapackage`), this
    modifies ``descriptor`` in place and returns nothing. The descriptor is a plain
    dictionary loaded from JSON that is only ever stamped once, immediately before
    it is written back out.

    ``version`` is set from the identity, every docs URL is pointed at the docs for
    that version, and the deployed tag is added to ``git_tags``. The build's own
    identity is preserved in the ``build`` block, without overwriting anything the
    build already recorded there.

    Args:
        descriptor: The descriptor the build wrote. It is modified in place.
        identity: The identity to stamp.
    """
    build = descriptor.get("build", {})
    build.setdefault("version", descriptor.get("version"))
    build.setdefault("build_id", identity.build_id)
    descriptor["build"] = {k: v for k, v in build.items() if v is not None}

    descriptor["version"] = identity.version
    for source in descriptor.get("sources", []):
        if "documentation" in source:
            source["documentation"] = DOCS_URL_VERSION_PATTERN.sub(
                rf"\g<1>{identity.docs_slug}/", source["documentation"]
            )
    git_tags = descriptor.setdefault("git_tags", [])
    if identity.git_tag not in git_tags:
        git_tags.append(identity.git_tag)


def _stamp_datasources_parquet(parquet_dir: Path, git_tag: str) -> Path:
    """Set ``pudl_git_tag`` in the datasources table's Parquet file.

    Only :data:`DATASOURCES_TABLE` is ever modified. The file is rewritten with the
    schema (including its metadata) it already had and with the standard PUDL Parquet
    compression.

    This uses ``pyarrow`` rather than ``polars`` because a Polars round trip is lossy:
    it drops the table and column descriptions and the primary key that PUDL stores in
    the Parquet schema metadata, and changes the column types (e.g. ``string`` becomes
    ``large_string``). Replacing a single column of the Arrow table leaves everything
    else exactly as the build wrote it.

    Args:
        parquet_dir: The directory of PUDL Parquet outputs containing the file
            ``{DATASOURCES_TABLE}.parquet``.
        git_tag: The tag to record in every row of the table.

    Returns:
        The path of the rewritten file.

    Raises:
        FileNotFoundError: If the datasources table's Parquet file isn't in
            ``parquet_dir``.
        ValueError: If the file has no ``pudl_git_tag`` column.
    """
    parquet_file = parquet_dir / f"{DATASOURCES_TABLE}.parquet"
    if not parquet_file.is_file():
        raise FileNotFoundError(f"Can't stamp {DATASOURCES_TABLE}: no {parquet_file}.")
    table = pq.read_table(parquet_file)
    index = table.schema.get_field_index("pudl_git_tag")
    if index == -1:
        raise ValueError(
            f"{parquet_file} has no pudl_git_tag column; found {table.schema.names}."
        )
    field = table.schema.field(index)
    values = pa.array([git_tag] * table.num_rows, type=field.type)
    table = table.set_column(index, field, values)
    pq.write_table(
        table,
        parquet_file,
        compression=pudl.PARQUET_COMPRESSION,
        compression_level=pudl.PARQUET_COMPRESSION_LEVEL,
    )
    return parquet_file


def _stamp_datasources_sqlite(db_file: Path, git_tag: str) -> None:
    """Set ``pudl_git_tag`` in every row of the datasources table in a SQLite file.

    Args:
        db_file: The SQLite database containing :data:`DATASOURCES_TABLE`.
        git_tag: The tag to record in every row of the table.

    Raises:
        sqlite3.Error: If the table or column doesn't exist.
        ValueError: If the table has no rows to update.
    """
    conn = sqlite3.connect(db_file)
    try:
        with conn:  # commits on success
            cursor = conn.execute(
                f"UPDATE {DATASOURCES_TABLE} SET pudl_git_tag = ?",  # noqa: S608
                [git_tag],
            )
            updated = cursor.rowcount
    finally:
        conn.close()
    if updated < 1:
        raise ValueError(f"No rows in {DATASOURCES_TABLE} in {db_file} to stamp.")


def _stamp_datasources_duckdb(db_file: Path, git_tag: str) -> None:
    """Set ``pudl_git_tag`` in every row of the datasources table in a DuckDB file.

    Args:
        db_file: The DuckDB database containing :data:`DATASOURCES_TABLE`.
        git_tag: The tag to record in every row of the table.

    Raises:
        duckdb.Error: If the table or column doesn't exist.
        ValueError: If the table has no rows to update.
    """
    with duckdb.connect(str(db_file)) as conn:
        result = conn.execute(
            f"UPDATE {DATASOURCES_TABLE} SET pudl_git_tag = ?",  # noqa: S608
            [git_tag],
        ).fetchone()
    updated = result[0] if result else 0
    if updated < 1:
        raise ValueError(f"No rows in {DATASOURCES_TABLE} in {db_file} to stamp.")


def _read_datasources_sha_and_tag(local_path: Path) -> ShaTagPairsByFormat:
    """Read the distinct commits and tags recorded in the datasources table.

    The same table is distributed as Parquet, SQLite and DuckDB, and all three must
    agree, so each is read independently.

    Args:
        local_path: The directory of outputs, containing ``parquet/``, ``pudl.sqlite``
            and ``pudl.duckdb``.

    Returns:
        The set of distinct ``(pudl_git_sha, pudl_git_tag)`` pairs found in each of
        the ``"parquet"``, ``"sqlite"`` and ``"duckdb"`` formats.
    """
    query = f"SELECT DISTINCT pudl_git_sha, pudl_git_tag FROM {DATASOURCES_TABLE}"  # noqa: S608
    pairs: ShaTagPairsByFormat = {}
    parquet = pq.read_table(
        local_path / "parquet" / f"{DATASOURCES_TABLE}.parquet",
        columns=["pudl_git_sha", "pudl_git_tag"],
    )
    pairs["parquet"] = {
        (row["pudl_git_sha"], row["pudl_git_tag"]) for row in parquet.to_pylist()
    }
    conn = sqlite3.connect(local_path / "pudl.sqlite")
    try:
        pairs["sqlite"] = set(conn.execute(query).fetchall())
    finally:
        conn.close()
    with duckdb.connect(str(local_path / "pudl.duckdb"), read_only=True) as dconn:
        pairs["duckdb"] = set(dconn.execute(query).fetchall())
    return pairs


def stamp_release_metadata(local_path: Path, identity: ReleaseIdentity) -> None:
    """Stamp downloaded build outputs with the identity they're deployed under.

    Must run before the outputs are zipped, so the stamped datapackage is also the one
    inside the zip archives. Rewrites the datapackage descriptor, the deployed tag in
    :data:`DATASOURCES_TABLE` in the parquet, SQLite and DuckDB outputs (refreshing
    that parquet file's size and hash in the descriptor), and writes the marker file.

    Args:
        local_path: Directory holding the downloaded raw build outputs.
        identity: The identity to stamp.
    """
    # Imported here: the datapackage module pulls in Dagster, which the rest of the
    # deploy code shouldn't need just to be imported.
    from pudl.dagster.assets.core.datapackage import _file_stats  # noqa: PLC0415

    parquet_dir = local_path / "parquet"
    descriptor_path = parquet_dir / "datapackage.json"
    descriptor = json.loads(descriptor_path.read_text())
    stamp_descriptor(descriptor, identity)

    logger.info(f"Stamping outputs as {identity.git_tag} ({identity.version}).")
    parquet_file = _stamp_datasources_parquet(parquet_dir, identity.git_tag)
    _stamp_datasources_sqlite(local_path / "pudl.sqlite", identity.git_tag)
    _stamp_datasources_duckdb(local_path / "pudl.duckdb", identity.git_tag)

    [resource] = [r for r in descriptor["resources"] if r["name"] == DATASOURCES_TABLE]
    resource.update(_file_stats(parquet_file))
    descriptor_path.write_text(json.dumps(descriptor, indent=2))

    (local_path / identity.marker_name).write_text(identity.build_id)


def _descriptor_problems(
    local_path: Path, identity: ReleaseIdentity, tag_sha: str
) -> list[str]:
    """List the ways the stamped datapackage descriptor disagrees with the deployment.

    Checks the descriptor's version, docs URLs, git tags and commit against the
    identity and the commit its tag points at, and that the size and hash it records
    for the datasources Parquet file match the file on disk.

    Args:
        local_path: Directory of outputs already stamped by
            :func:`stamp_release_metadata`.
        identity: The identity the outputs were stamped with.
        tag_sha: The full commit hash that ``identity.git_tag`` points at.

    Returns:
        A description of each disagreement. Empty if there are none.
    """
    from pudl.dagster.assets.core.datapackage import _file_stats  # noqa: PLC0415

    parquet_dir = local_path / "parquet"
    descriptor = json.loads((parquet_dir / "datapackage.json").read_text())
    problems: list[str] = []

    if descriptor.get("version") != identity.version:
        problems.append(
            f"datapackage version is {descriptor.get('version')!r}, "
            f"expected {identity.version!r}"
        )
    for source in descriptor.get("sources", []):
        url = source.get("documentation")
        if url and f"/pudl/en/{identity.docs_slug}/" not in url:
            problems.append(
                f"source {source['name']} docs URL is not for {identity.docs_slug}"
            )
    if identity.git_tag not in descriptor.get("git_tags", []):
        problems.append(f"{identity.git_tag} is missing from datapackage git_tags")
    if descriptor.get("git_sha") != tag_sha:
        problems.append(
            f"datapackage git_sha is {descriptor.get('git_sha')!r} but "
            f"{identity.git_tag} points at {tag_sha!r}"
        )

    [resource] = [r for r in descriptor["resources"] if r["name"] == DATASOURCES_TABLE]
    actual = _file_stats(parquet_dir / f"{DATASOURCES_TABLE}.parquet")
    if (resource.get("bytes"), resource.get("hash")) != (
        actual["bytes"],
        actual["hash"],
    ):
        problems.append(f"{DATASOURCES_TABLE} size/hash in datapackage is stale")

    return problems


def verify_release_metadata(
    local_path: Path, identity: ReleaseIdentity, tag_sha: str
) -> None:
    """Check that stamped outputs agree with each other and with the deployment.

    Args:
        local_path: Directory of outputs already stamped by
            :func:`stamp_release_metadata`.
        identity: The identity the outputs were stamped with.
        tag_sha: The full commit hash that ``identity.git_tag`` points at.

    Raises:
        AssertionError: If anything disagrees, listing every disagreement.
    """
    problems = _descriptor_problems(local_path, identity, tag_sha)

    expected_pair = {(tag_sha, identity.git_tag)}
    for fmt, pairs in _read_datasources_sha_and_tag(local_path).items():
        if pairs != expected_pair:
            problems.append(
                f"{DATASOURCES_TABLE} in {fmt} has (sha, tag) {pairs}, "
                f"expected {expected_pair}"
            )

    if not (local_path / identity.marker_name).is_file():
        problems.append(f"marker file {identity.marker_name} is missing")

    if problems:
        raise AssertionError(
            "Stamped outputs are inconsistent:\n- " + "\n- ".join(problems)
        )
