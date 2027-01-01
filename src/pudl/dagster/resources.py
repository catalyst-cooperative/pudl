"""Dagster resources for PUDL.

This module defines the configurable resources that PUDL assets depend on at runtime,
such as data configuration, datastore access, and other run-scoped helpers, along with
the default resource mapping used by the assembled code location. Add
[`dagster.ConfigurableResource`][] classes and configured singleton instances here
when they provide external services or shared runtime context to assets and jobs. Keep
asset logic out of this module; it should focus on dependency injection and default
resource wiring.

For the underlying Dagster concept, see
https://docs.dagster.io/guides/build/external-resources
"""

import json
import os
import tempfile
import zipfile
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import dagster as dg
import requests
import yaml
from pydantic import field_validator
from upath import UPath

from pudl import PUDL_SETTINGS_PATH, logging_helpers
from pudl.helpers import env_var_is_true
from pudl.settings import GlobalDataConfig
from pudl.workspace.datastore import Datastore, ZenodoDoiSettings
from pudl.workspace.setup import PudlPaths

DEFAULT_FERCEQR_DEPLOYMENT_CONFIG_PATH = (
    PUDL_SETTINGS_PATH / "ferceqr_deployment_targets.yml"
)

FERCEQR_ALLOW_DOWNLOADS_ENV_VAR = "PUDL_FERCEQR_ALLOW_DOWNLOADS"
"""Environment variable opting a run in to downloading raw FERC EQR archives."""


logger = logging_helpers.get_logger(__name__)


class PudlPathsResource(dg.ConfigurableResource):
    """Load the input/output paths used by Dagster-managed PUDL runs.

    Explicit Dagster resource config takes precedence. Any unset field falls back to
    the current process environment so `dg` runs, local `.env` files, test fixtures,
    and container-provided environment variables all share a single typed entry point.
    """

    pudl_input: str = dg.EnvVar("PUDL_INPUT")
    pudl_output: str = dg.EnvVar("PUDL_OUTPUT")

    def create_resource(self, context) -> PudlPaths:
        """Create validated runtime path settings for the current Dagster run."""
        del context  # Required by Dagster's hook signature; intentionally unused here.
        return PudlPaths(pudl_input=self.pudl_input, pudl_output=self.pudl_output)


class FercXbrlRuntimeSettings(dg.ConfigurableResource):
    """Encodes runtime settings for the ferc_to_sqlite graphs."""

    xbrl_num_workers: None | int = None
    xbrl_batch_size: int = 50
    xbrl_loglevel: str = "INFO"


class GlobalDataConfigResource(dg.ConfigurableResource):
    """Load validated PUDL data configuration from a shared ETL YAML file."""

    global_data_config_path: str = str(PUDL_SETTINGS_PATH / "etl_full.yml")

    def create_resource(self, context) -> GlobalDataConfig:
        """Create runtime data configuration from the configured YAML file."""
        del context  # Required by Dagster's hook signature; intentionally unused here.
        return GlobalDataConfig.from_yaml(self.global_data_config_path)


class ZenodoDoiSettingsResource(dg.ConfigurableResource):
    """Load the canonical Zenodo DOI settings for Dagster-managed runs.

    Two configuration paths are supported:

    * **Inline defaults** (`zenodo_dois_path=None`): uses the canonical Zenodo DOIs
      that are hardcoded as defaults in
      [`ZenodoDoiSettings`][pudl.workspace.datastore.ZenodoDoiSettings]. This is the
      normal production path — no extra config file is needed.
    * **Path override** (`zenodo_dois_path="..."`): loads DOIs from an external YAML
      file, allowing deployments or tests to substitute different DOIs without modifying
      the source code.
    """

    zenodo_dois_path: str | None = None

    def create_resource(self, context) -> ZenodoDoiSettings:
        """Create runtime DOI settings, optionally from an override YAML file."""
        del context  # Required by Dagster's hook signature; intentionally unused here.
        if self.zenodo_dois_path is None:
            return ZenodoDoiSettings()
        return ZenodoDoiSettings.from_yaml(self.zenodo_dois_path)


class DatastoreResource(dg.ConfigurableResource):
    """Dagster resource to interact with Zenodo archives."""

    zenodo_dois: dg.ResourceDependency[ZenodoDoiSettings]
    pudl_paths: dg.ResourceDependency[PudlPaths]
    cloud_cache_path: str = "s3://pudl.catalyst.coop/zenodo"
    use_local_cache: bool = True

    def create_resource(self, context) -> Datastore:
        """Create a configured datastore runtime object."""
        del context  # Required by Dagster's hook signature; intentionally unused here.
        ds_kwargs: dict[str, Any] = {
            "cloud_cache_path": self.cloud_cache_path,
            "zenodo_dois": self.zenodo_dois,
        }

        if self.use_local_cache:
            ds_kwargs["local_cache_path"] = self.pudl_paths.pudl_input
        return Datastore(**ds_kwargs)


class FercEqrArchiveResource(dg.ConfigurableResource):
    """Configure which archived FERC EQR filings are available for extraction.

    The default value of `path` points to the published archive of FERC EQR filings on
    GCS which is what we use in production. For testing or development, this can be
    overridden to point to a local path with a subset of the archive.

    FERC EQR is far too large to archive on Zenodo, so only the Frictionless metadata --
    including a per-quarter md5 checksum -- is archived there. Each downloaded quarterly
    archive is verified against that metadata, giving EQR the same integrity guarantee
    that Zenodo-hosted datasets get from
    [`Datastore.get_resources`][pudl.workspace.datastore.Datastore.get_resources]. Only
    the hash is checked, not where they came from: developers routinely point `path` at
    a local cache of archives pulled from GCS, which is fine as long as the contents
    match.

    Downloading from remote storage is gated behind the
    [`FERCEQR_ALLOW_DOWNLOADS_ENV_VAR`][pudl.dagster.resources.FERCEQR_ALLOW_DOWNLOADS_ENV_VAR]
    environment variable. Extracting every quarter transfers ~100GB and this resource
    caches nothing between runs, so opting in has to be deliberate. The variable is read
    each time an archive is opened, so the gate applies on every launch path. It must be
    set in the environment hosting the Dagster code server, since run workers inherit
    their environment from it -- exporting it partway through a `dg dev` session has no
    effect until the code server reloads.
    """

    datastore: dg.ResourceDependency[Datastore]
    path: str = dg.EnvVar("PUDL_FERCEQR_ARCHIVE_PATH")

    @property
    def allow_downloads(self) -> bool:
        """Whether this run may download raw FERC EQR archives from remote storage."""
        return env_var_is_true(FERCEQR_ALLOW_DOWNLOADS_ENV_VAR)

    @property
    def upath(self) -> UPath:
        """Return UPath pointing to archive base path."""
        return UPath(self.path)

    @contextmanager
    def open_quarter_archive(self, year_quarter: str) -> Generator[zipfile.ZipFile]:
        """Download CSV to a temporary directory to avoid reading into memory."""
        # Any non-local protocol means bytes cross the network: gs://, s3://, http://,
        # etc. A bare path or file:// URI copies nothing, so the gate doesn't apply.
        if self.upath.protocol not in ("", "file") and not self.allow_downloads:
            raise RuntimeError(
                f"Refusing to download FERC EQR archives from {self.path!r} because "
                f"{FERCEQR_ALLOW_DOWNLOADS_ENV_VAR} is not set to a true value. "
                "Extracting many quarters transfers ~100GB to ephemeral storage, and "
                "this resource caches nothing between runs. Either set "
                f"{FERCEQR_ALLOW_DOWNLOADS_ENV_VAR}=true in the environment hosting "
                "the Dagster code server, or download the archives manually and point "
                "PUDL_FERCEQR_ARCHIVE_PATH at that local directory."
            )

        zip_name = f"ferceqr-{year_quarter}.zip"
        remote_path = self.upath / zip_name

        # Look up the expected checksum before downloading anything, so a quarter
        # missing from the published metadata fails at once instead of after a
        # multi-gigabyte transfer.
        descriptor = self.datastore.get_datapackage_descriptor("ferceqr")
        try:
            descriptor.get_checksum(zip_name)
        except KeyError as err:
            raise RuntimeError(
                f"{zip_name} has no checksum in the Zenodo metadata for FERC EQR "
                f"({descriptor.doi}). Update the metadata archive and the ferceqr DOI "
                "in zenodo_dois.yml before extracting this quarter."
            ) from err

        # Create temp directory to download zip to
        with (
            tempfile.TemporaryDirectory() as tmp_dir,
        ):
            # Stream the download to disk. Recent quarterly archives are 3-4 GB and many
            # partition runs start at once, so `read_bytes()` (which holds the whole
            # archive in memory first) can exhaust the VM's RAM.
            local_path = Path(tmp_dir) / zip_name
            remote_path.fs.get_file(
                remote_path.path,
                str(local_path),
                concurrency=8,  # default 4: parallel ranged reads per file
            )
            # Raises ChecksumMismatchError on mismatch. This guarantees that year_quarter
            # zipfiles exactly match those described by the datapackage in the zenodo
            # metadata archive pointed to by the current DOI
            descriptor.validate_file_checksum(zip_name, local_path)
            logger.info(f"Verified {zip_name} checksum against {descriptor.doi}.")
            # Yield open zipfile
            with zipfile.ZipFile(local_path) as zf:
                yield zf


class FercEqrDeploymentTargetConfig(dg.Config):
    """A single deployment destination for FERC EQR outputs.

    `path` is a UPath-compatible string: an absolute local directory path, `file://`
    URI, `gs://` URI, or `s3://` URI.  `storage_options` is unpacked as
    `**kwargs` when constructing the `UPath`, allowing per-target fsspec
    settings such as `requester_pays=True` for requester-pays GCS buckets.
    """

    path: str
    storage_options: dict[str, Any] = {}
    append_build_id: bool = False

    @field_validator("path")
    @classmethod
    def validate_path(cls, value: str) -> str:  # noqa: C901
        """Validate deployment targets as remote URLs or local directories."""
        normalized_value = value.strip()
        if not normalized_value:
            raise ValueError("Deployment target path cannot be empty.")

        if normalized_value.startswith(("s3://", "gs://")):
            parsed_path = urlparse(normalized_value)
            if parsed_path.scheme not in {"s3", "gs"} or not parsed_path.netloc:
                raise ValueError(
                    "Deployment target path must be a valid s3:// or gs:// URL."
                )
            return normalized_value

        if normalized_value.startswith("file://"):
            parsed_path = urlparse(normalized_value)
            if parsed_path.scheme != "file" or parsed_path.netloc not in {
                "",
                "localhost",
            }:
                raise ValueError(
                    "Deployment target path must be a valid file:// URI with an absolute local path."
                )
            local_path = Path(parsed_path.path)
        else:
            if "://" in normalized_value:
                raise ValueError(
                    "Deployment target path must be a valid s3:// URL, gs:// URL, "
                    "file:// URI, or local filesystem path."
                )
            local_path = Path(normalized_value)
        if not local_path.is_absolute():
            raise ValueError(
                "Local deployment target paths must be absolute filesystem paths."
            )
        if not local_path.exists():
            raise ValueError(
                f"Local deployment target path {local_path} does not exist."
            )
        if not local_path.is_dir():
            raise ValueError(
                f"Local deployment target path {local_path} is not a directory."
            )
        if not os.access(local_path, os.W_OK):
            raise ValueError(
                f"Local deployment target path {local_path} is not writable."
            )
        return normalized_value


class FercEqrDeploymentResource(dg.ConfigurableResource):
    """One or more deployment destinations for FERC EQR outputs.

    Deployment targets can be provided directly as structured config or loaded from a
    YAML file. Direct `deployment_targets` take precedence. When neither explicit
    targets nor a deployment config path are provided, deployment is skipped.
    """

    deployment_targets: list[FercEqrDeploymentTargetConfig] = []
    deployment_config_path: str | None = None

    @classmethod
    def from_yaml(cls, deployment_config_path: str | Path) -> FercEqrDeploymentResource:
        """Create a FERC EQR deployment resource from a YAML config file."""
        yaml_data = yaml.safe_load(Path(deployment_config_path).read_text()) or {}
        resource = cls.model_validate(yaml_data)
        return resource

    def configured_targets(self) -> list[FercEqrDeploymentTargetConfig]:
        """Return deployment-target config with explicit overrides taking precedence."""
        if self.deployment_targets:
            return self.deployment_targets

        deployment_config_path = self.deployment_config_path
        if deployment_config_path is None:
            deployment_config_path = dg.EnvVar(
                "PUDL_FERCEQR_DEPLOYMENT_CONFIG_PATH"
            ).get_value(default=None)
        if deployment_config_path is None:
            return []

        return self.from_yaml(
            deployment_config_path=deployment_config_path
        ).deployment_targets

    def resolved_targets(self) -> list[UPath]:
        """Return the list of `UPath` deployment destinations.

        Each configured target is converted to a `UPath` using its
        provided `storage_options`.
        """
        resolved_targets: list[UPath] = []
        for target in self.configured_targets():
            resolved_target = UPath(target.path, **target.storage_options)
            if target.append_build_id:
                build_id = os.getenv("BUILD_ID")
                if not build_id:
                    raise ValueError(
                        "BUILD_ID must be set for deployment targets with append_build_id enabled."
                    )
                resolved_target = resolved_target / build_id
            resolved_targets.append(resolved_target)

        return resolved_targets


class ZulipNotificationResource(dg.ConfigurableResource):
    """Send notifications to Zulip streams via the Zulip API."""

    base_url: str = "https://catalyst-cooperative.zulipchat.com"
    bot_email: str = "build-status-bot@catalyst-cooperative.zulipchat.com"
    api_key: str = dg.EnvVar("ZULIP_API_KEY")
    timeout_seconds: int = 30

    def send_stream_message(
        self,
        *,
        stream: str,
        topic: str,
        content: str,
        file_path: str | Path | None = None,
    ) -> dict:
        """Send a message to a Zulip stream topic and return the API response.

        Optionally upload a file and attach a download link to the message content.

        Sends are best-effort: all failures are logged as warnings and returned in the
        result dict so callers can inspect them, but no exception is raised. This
        ensures a notification hiccup never crashes an asset.
        """
        # Optionally upload a file and embed a Markdown link in the content.
        if file_path is not None:
            try:
                with Path(file_path).open("rb") as f:
                    upload_response = requests.post(
                        f"{self.base_url}/api/v1/user_uploads",
                        auth=(self.bot_email, self.api_key),
                        files={"file": f},
                        timeout=self.timeout_seconds,
                    )
                    upload_response.raise_for_status()
                    upload_payload = upload_response.json()
                if upload_payload.get("result") == "success":
                    file_url = upload_payload.get("url") or upload_payload.get(
                        "uri", ""
                    )
                    filename = upload_payload.get("filename", "attachment")
                    link = f"[{filename}]({self.base_url}{file_url})"
                    content = f"{content}\n\n{link}"
                else:
                    logger.warning(
                        f"Zulip file upload returned error: {upload_payload}"
                    )
            except Exception as e:
                logger.warning(f"Zulip file upload failed: {e}")

        try:
            response = requests.post(
                f"{self.base_url}/api/v1/messages",
                auth=(self.bot_email, self.api_key),
                data={
                    "type": "stream",
                    "to": stream,
                    "topic": topic,
                    "content": content,
                },
                timeout=self.timeout_seconds,
            )
            response.raise_for_status()
        except requests.RequestException as e:
            logger.warning(f"Zulip notification failed (request error): {e}")
            return {"result": "error", "msg": str(e)}

        try:
            payload = response.json()
        except json.JSONDecodeError as e:
            logger.warning(
                f"Zulip returned 200 with invalid JSON body: {e}. "
                f"Message was almost certainly delivered."
            )
            return {
                "result": "error",
                "msg": f"invalid JSON: {e}",
                # Include the raw response for debugging
                "response_text": response.text,
            }

        if payload.get("result") != "success":
            logger.warning(f"Zulip notification returned error payload: {payload}")
        return payload


global_data_config_resource = GlobalDataConfigResource.configure_at_launch()
pudl_paths_resource = PudlPathsResource.configure_at_launch()
zenodo_doi_settings_resource = ZenodoDoiSettingsResource()
datastore_resource = DatastoreResource(
    zenodo_dois=zenodo_doi_settings_resource,
    pudl_paths=pudl_paths_resource,
)
ferc_xbrl_runtime_settings = FercXbrlRuntimeSettings()
ferceqr_archive = FercEqrArchiveResource(datastore=datastore_resource)
ferceqr_deployment_targets = FercEqrDeploymentResource()
zulip_notification_resource = ZulipNotificationResource()

default_resources: dict[str, Any] = {
    "datastore": datastore_resource,
    "global_data_config": global_data_config_resource,
    "pudl_paths": pudl_paths_resource,
    "ferceqr_archive": ferceqr_archive,
    "runtime_settings": ferc_xbrl_runtime_settings,
    "zenodo_dois": zenodo_doi_settings_resource,
    "ferceqr_deployment_targets": ferceqr_deployment_targets,
    "zulip_notification": zulip_notification_resource,
}

__all__ = [
    "FERCEQR_ALLOW_DOWNLOADS_ENV_VAR",
    "DatastoreResource",
    "FercEqrArchiveResource",
    "FercEqrDeploymentTargetConfig",
    "FercEqrDeploymentResource",
    "FercXbrlRuntimeSettings",
    "GlobalDataConfigResource",
    "PudlPathsResource",
    "ZulipNotificationResource",
    "ZenodoDoiSettingsResource",
    "datastore_resource",
    "default_resources",
    "ferceqr_archive",
    "ferceqr_deployment_targets",
    "ferc_xbrl_runtime_settings",
    "global_data_config_resource",
    "pudl_paths_resource",
    "zulip_notification_resource",
    "zenodo_doi_settings_resource",
]
