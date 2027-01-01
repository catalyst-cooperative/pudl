"""Datastore manages file retrieval for PUDL datasets."""

import hashlib
import io
import json
import re
import zipfile
from collections import defaultdict
from collections.abc import Iterator, Mapping
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated, Any, Self

import frictionless
import requests
import yaml
from pydantic import HttpUrl, StringConstraints
from pydantic_settings import BaseSettings, SettingsConfigDict
from requests.adapters import HTTPAdapter
from upath import UPath
from urllib3.util.retry import Retry

import pudl.logging_helpers
from pudl import PUDL_SETTINGS_PATH
from pudl.helpers import retry
from pudl.workspace import resource_cache
from pudl.workspace.resource_cache import PudlResourceKey, UPathCache

logger = pudl.logging_helpers.get_logger(__name__)

ZenodoDoi = Annotated[
    str,
    StringConstraints(
        strict=True, min_length=16, pattern=r"(10\.5072|10\.5281)/zenodo.([\d]+)"
    ),
]


def get_zenodo_dois_path() -> Path:
    """Return the canonical packaged Zenodo DOI settings path."""
    return PUDL_SETTINGS_PATH / "zenodo_dois.yml"


class ChecksumMismatchError(ValueError):
    """Resource checksum (md5) does not match."""


class DatapackageDescriptor:
    """A simple wrapper providing access to datapackage.json contents."""

    def __init__(self, datapackage_json: dict, dataset: str, doi: ZenodoDoi):
        """Constructs DatapackageDescriptor.

        Args:
          datapackage_json: parsed datapackage.json describing this datapackage.
          dataset: The name (an identifying string) of the dataset.
          doi: A versioned Digital Object Identifier for the dataset.
        """
        self.datapackage_json = datapackage_json
        self.dataset = dataset
        self.doi = doi
        self._validate_datapackage(datapackage_json)

    def _get_resource_metadata(self, name: str) -> dict:
        for res in self.datapackage_json["resources"]:
            if res["name"] == name:
                return res
        raise KeyError(f"Resource {name} not found for {self.dataset}/{self.doi}")

    def get_resource_path(self, name: str) -> str:
        """Returns zenodo url that holds contents of given named resource."""
        resource_path = self._get_resource_metadata(name).get("path", False)
        if not resource_path:
            raise KeyError(
                f"Resource {name} does not have a valid path for {self.dataset}/{self.doi}"
            )
        return resource_path

    def get_checksum(self, name: str) -> str:
        """Return the expected md5 checksum of the named resource.

        Raises:
            KeyError: if the datapackage has no resource with this name.
        """
        return self._get_resource_metadata(name)["hash"]

    def get_download_size(self) -> int:
        """Returns the total download size of all the resources in MB."""
        total_bytes = 0
        for res in self.datapackage_json["resources"]:
            total_bytes += res["bytes"]
        return int(total_bytes / 1_000_000)

    def validate_checksum(self, name: str, content: bytes) -> None:
        """Verify that in-memory content matches the checksum of a named resource.

        Raises:
            ChecksumMismatchError: if the content does not match the expected checksum.
        """
        expected_checksum = self.get_checksum(name)
        m = hashlib.md5()  # noqa: S324 Unfortunately md5 is required by Zenodo
        m.update(content)
        if m.hexdigest() != expected_checksum:
            raise ChecksumMismatchError(
                f"Checksum for resource {name} does not match. "
                f"Expected {expected_checksum}, got {m.hexdigest()}"
            )

    def validate_file_checksum(self, name: str, path: str | Path) -> None:
        """Verify that a file on disk matches the checksum for a named resource.

        Hashes the file incrementally instead of reading it into memory, so it can be
        used on resources too large to buffer like the multi-gigabyte quarterly FERC
        EQR archives, which are streamed to local disk before being opened.

        Args:
            name: name of the resource as it appears in this datapackage descriptor.
            path: local path to the file whose contents should be checked.

        Raises:
            ChecksumMismatchError: if the digest does not match the expected checksum.
        """
        expected_checksum = self.get_checksum(name)
        with Path(path).open("rb") as f:
            # Unfortunately md5 is required by Zenodo.
            digest = hashlib.file_digest(f, "md5").hexdigest()
        if digest != expected_checksum:
            raise ChecksumMismatchError(
                f"Checksum for resource {name} does not match. "
                f"Expected {expected_checksum}, got {digest}"
            )

    def _matches(self, res: dict, **filters: Any):
        for k, v in filters.items():
            if str(v) != str(v).lower():
                logger.warning(
                    f"Resource filter values should be all lowercase: {k}={v}"
                )
        parts = res.get("parts", {})
        # Each selected file should match for all partitions specified.
        matches = [self._match_from_partition(parts, k, v) for k, v in filters.items()]
        return all(matches)

    def _match_from_partition(self, parts: dict[str, str], k: str, v: str | list[str]):
        value = parts.get(k)
        if isinstance(
            value, list
        ):  # If partitions are list, match whole list if it contains desired element
            return any(str(part).lower() == str(v).lower() for part in value)
        return str(value).lower() == str(v).lower()

    def get_resources(
        self: Self, name: str | None = None, **filters: Any
    ) -> Iterator[PudlResourceKey]:
        """Returns series of PudlResourceKey identifiers for matching resources.

        Args:
            name: if specified, find resource(s) with this name.
            filters (dict): if specified, find resource(s) matching these key=value
                constraints. The constraints are matched against the 'parts' field of
                the resource entry in the datapackage.json.
        """
        for res in self.datapackage_json["resources"]:
            if name and res["name"] != name:
                continue
            if self._matches(res, **filters):
                yield PudlResourceKey(
                    dataset=self.dataset, doi=self.doi, name=res["name"]
                )

    def get_partitions(self, name: str | None = None) -> dict[str, set[Any]]:
        """Return mapping of known partition keys to their allowed known values."""
        partitions: dict[str, set[Any]] = defaultdict(set)
        for res in self.datapackage_json["resources"]:
            if name and res["name"] != name:
                continue
            for k, v in res.get("parts", {}).items():
                if isinstance(v, list):
                    partitions[k] |= set(v)  # Add all items from list
                else:
                    partitions[k].add(v)
        return partitions

    def get_partition_filters(self, **filters: Any) -> Iterator[dict[str, str]]:
        """Returns list of all known partition mappings.

        This can be used to iterate over all resources as the mappings can be directly
        used as filters and should map to unique resource.

        Args:
            filters: additional constraints for selecting relevant partitions.
        """
        for res in self.datapackage_json["resources"]:
            if self._matches(res, **filters):
                yield dict(res.get("parts", {}))

    def _validate_datapackage(self, datapackage_json: dict):
        """Checks the correctness of datapackage.json metadata.

        Throws ValueError if invalid.
        """
        report = frictionless.Package.validate_descriptor(datapackage_json)
        if not report.valid:
            msg = f"Found {len(report.errors)} datapackage validation errors:\n"
            for e in report.errors:
                msg = msg + f"  * {e}\n"
            raise ValueError(msg)

    def get_json_string(self) -> str:
        """Exports the underlying json as normalized (sorted, indented) json string."""
        return json.dumps(self.datapackage_json, sort_keys=True, indent=4)


class ZenodoDoiSettings(BaseSettings):
    """Digital Object Identifiers pointing to currently used Zenodo archives."""

    censusdp1tract: ZenodoDoi
    censuspep: ZenodoDoi
    eia176: ZenodoDoi
    eia191: ZenodoDoi
    eia757a: ZenodoDoi
    eia860: ZenodoDoi
    eia860m: ZenodoDoi
    eia861: ZenodoDoi
    eia923: ZenodoDoi
    eia930: ZenodoDoi
    eiaaeo: ZenodoDoi
    eiaapi: ZenodoDoi
    epacamd_eia: ZenodoDoi
    epacems: ZenodoDoi
    epamats: ZenodoDoi
    ferc1: ZenodoDoi
    ferc2: ZenodoDoi
    ferc6: ZenodoDoi
    ferc60: ZenodoDoi
    ferc714: ZenodoDoi
    ferceqr: ZenodoDoi
    ferccid: ZenodoDoi
    gridpathratoolkit: ZenodoDoi
    nrelatb: ZenodoDoi
    phmsagas: ZenodoDoi
    rus7: ZenodoDoi
    rus12: ZenodoDoi
    sec10k: ZenodoDoi
    vcerare: ZenodoDoi

    model_config = SettingsConfigDict(
        env_prefix="pudl_zenodo_doi_", env_file=".env", extra="ignore"
    )

    def __init__(self, **data: Any):
        """Initialize ZenodoDoiSettings, loading from default YAML if no data provided.

        Args:
            **data: Field values to initialize the settings with. If empty, loads
                from the default zenodo_dois.yml configuration file. If partial data
                is provided, it will be merged with defaults from the YAML file.
        """
        # Load defaults from YAML file
        default_path = get_zenodo_dois_path()
        with default_path.open() as f:
            yaml_data = yaml.safe_load(f)

        # Merge provided data with defaults (provided data takes precedence)
        yaml_data.update(data)
        super().__init__(**yaml_data)

    def get_doi(self, dataset: str) -> ZenodoDoi:
        """Look up configured DOI by dataset.

        Throws a KeyError if dataset not configured.
        """
        return dict(self)[dataset]

    @classmethod
    def from_yaml(cls, path: str | Path) -> ZenodoDoiSettings:
        """Create a ZenodoDoiSettings instance from a YAML file path.

        Args:
            path: Path to a YAML file.

        Returns:
            A ZenodoDoiSettings object with DOIs loaded from the YAML file.
        """
        with Path(path).open() as f:
            yaml_data = yaml.safe_load(f)
        return cls(**yaml_data)


class ZenodoFetcher:
    """API for fetching datapackage descriptors and resource contents from zenodo."""

    _descriptor_cache: dict[str, DatapackageDescriptor]
    zenodo_dois: ZenodoDoiSettings
    timeout: float

    def __init__(
        self: Self, zenodo_dois: ZenodoDoiSettings | None = None, timeout: float = 100.0
    ):
        """Constructs ZenodoFetcher instance."""
        if not zenodo_dois:
            self.zenodo_dois = ZenodoDoiSettings()
        else:
            self.zenodo_dois = zenodo_dois

        self.timeout = timeout

        retries = Retry(
            backoff_factor=2,
            total=10,
            status_forcelist=[429, 500, 502, 503, 504],
            backoff_max=300,
        )
        adapter = HTTPAdapter(max_retries=retries)
        self.http = requests.Session()
        self.http.mount("http://", adapter)
        self.http.mount("https://", adapter)
        # As of 01/2026, Zenodo rejects all Python requests with no custom user agent.
        # We add this to note where our project's requests are originating from.
        self.http.headers.update(
            {
                "User-Agent": f"pudl/{version('catalystcoop.pudl')} (https://github.com/catalyst-cooperative/pudl)"
            }
        )
        self._descriptor_cache = {}

    def get_doi(self: Self, dataset: str) -> ZenodoDoi:
        """Returns DOI for given dataset."""
        try:
            doi = self.zenodo_dois.__getattribute__(dataset)
        except AttributeError as err:
            raise AttributeError(f"No Zenodo DOI found for dataset {dataset}.") from err
        return doi

    def get_known_datasets(self: Self) -> list[str]:
        """Returns list of supported datasets."""
        return [name for name, doi in sorted(self.zenodo_dois)]

    def _get_url(self: Self, doi: ZenodoDoi) -> HttpUrl:
        """Construct a Zenodo depsition URL based on its Zenodo DOI."""
        match = re.search(r"(10\.5072|10\.5281)/zenodo.([\d]+)", doi)

        if match is None:
            raise ValueError(f"Invalid Zenodo DOI: {doi}")

        doi_prefix = match.groups()[0]
        zenodo_id = match.groups()[1]
        if doi_prefix == "10.5072":
            api_root = "https://sandbox.zenodo.org/api"
        elif doi_prefix == "10.5281":
            api_root = "https://zenodo.org/api"
        else:
            raise ValueError(f"Invalid Zenodo DOI: {doi}")
        return HttpUrl(f"{api_root}/records/{zenodo_id}/files")

    def _fetch_from_url(self: Self, url: HttpUrl) -> requests.Response:
        logger.info(f"Retrieving {url} from zenodo")
        response = self.http.get(str(url), timeout=self.timeout)
        if response.status_code == requests.codes.ok:
            logger.debug(f"Successfully downloaded {url}")
            return response
        raise ValueError(f"Could not download {url}: {response.text}")

    def get_descriptor(self: Self, dataset: str) -> DatapackageDescriptor:
        """Returns class:`DatapackageDescriptor` for given dataset."""
        doi = self.get_doi(dataset)
        if doi not in self._descriptor_cache:
            dpkg = self._fetch_from_url(self._get_url(doi))
            for f in dpkg.json()["entries"]:
                if f["key"] == "datapackage.json":
                    resp = self._fetch_from_url(f["links"]["content"])
                    self._descriptor_cache[doi] = DatapackageDescriptor(
                        resp.json(), dataset=dataset, doi=doi
                    )
                    break
            else:
                raise RuntimeError(
                    f"Zenodo datapackage for {dataset}/{doi} does not contain valid datapackage.json"
                )
        return self._descriptor_cache[doi]

    def get_resource(self: Self, res: PudlResourceKey) -> bytes:
        """Given resource key, retrieve contents of the file from zenodo."""
        desc = self.get_descriptor(res.dataset)
        url = desc.get_resource_path(res.name)
        if url.startswith("gs://"):
            raise ValueError(
                f"Resource {res.name} is stored in GCS ({desc.get_resource_path(res.name)}). ZenodoFetcher cannot retrieve it."
            )
        content = self._fetch_from_url(HttpUrl(url)).content
        desc.validate_checksum(res.name, content)
        return content


class Datastore:
    """Handle connections and downloading of Zenodo Source archives."""

    def __init__(
        self,
        local_cache_path: str | Path | UPath | None = None,
        cloud_cache_path: str | UPath | None = "s3://pudl.catalyst.coop/zenodo",
        timeout: float = 15.0,
        zenodo_dois: ZenodoDoiSettings | None = None,
    ):
        """Datastore manages input data retrieval for PUDL datasets.

        Requires at least one of local_cache_path or cloud_cache_path to be provided.

        Args:
            local_cache_path: if provided,
                [`UPathCache`][pudl.workspace.resource_cache.UPathCache] pointed at
                Zenodo archives stored in this directory will be used with this
                Datastore. Can
                be: a local Path object, a string describing a local path, a file://
                URL, or a UPath object with file:// scheme.
            cloud_cache_path: if provided, retrieve data from cloud object storage
                using [`UPathCache`][pudl.workspace.resource_cache.UPathCache] with the
                provided storage path. Can be: a string describing a s3:// or gs:// URL
                or a UPath object with s3 or gs scheme. The path is expected to have the
                format: {gs,s3}://bucket[/path_prefix]
            timeout: connection timeouts (in seconds) to use when connecting to Zenodo
                servers.
            zenodo_dois: canonical DOI settings to use when resolving dataset
                versions. If not provided, defaults are loaded from packaged settings.

        Raises:
            ValueError: if neither local_cache_path nor cloud_cache_path is provided.
            ValueError: if local_cache_path or cloud_cache_path has unsupported scheme.
        """
        self._cache = resource_cache.LayeredCache()
        self._datapackage_descriptors: dict[str, DatapackageDescriptor] = {}
        # If you want to extract a file to *disk* instead of memory, it helps
        # to have a temporary directory that sticks around until the Datastore
        # object is deleted
        self.temporary_extraction_dir = TemporaryDirectory()

        assert local_cache_path is not None or cloud_cache_path is not None, (
            "At least one of local_cache_path or cloud_cache_path must be provided."
        )
        if local_cache_path is not None:
            # Convert to UPath with explicit file:// protocol if needed
            local_upath = UPath(local_cache_path).resolve()
            if local_upath.protocol == "":
                # Local filesystem path without scheme - add file:// protocol
                local_upath = UPath(f"file://{local_cache_path}")

            if local_upath.protocol != "file":
                raise ValueError(
                    f"Unsupported local storage scheme: {local_upath.protocol}. "
                    "Only 'file' scheme is supported for local_cache_path."
                )

            logger.info(f"Adding local cache layer at {local_upath}")
            self._cache.add_cache_layer(UPathCache(local_upath))

        if cloud_cache_path is not None:
            # Convert to UPath
            cloud_upath = UPath(cloud_cache_path)

            # Get supported cloud protocols (everything except 'file')
            supported_cloud_protocols = UPathCache.supported_protocols - {"file"}

            if cloud_upath.protocol not in supported_cloud_protocols:
                raise ValueError(
                    f"Unsupported cloud storage scheme: {cloud_upath.protocol}. "
                    f"Supported protocols: {', '.join(supported_cloud_protocols)}"
                )

            logger.info(
                f"Adding {cloud_upath.protocol.upper()} cache layer at {cloud_upath}"
            )
            try:
                self._cache.add_cache_layer(UPathCache(cloud_upath))
            except RuntimeError as e:
                logger.info(
                    f"Unable to initialize cache at {cloud_upath}. "
                    f"Falling back to Zenodo if necessary. Error was: {e}"
                )

        self._zenodo_fetcher = ZenodoFetcher(
            zenodo_dois=zenodo_dois,
            timeout=timeout,
        )

    @property
    def zenodo_dois(self) -> ZenodoDoiSettings:
        """Expose the DOI settings used by this datastore instance."""
        return self._zenodo_fetcher.zenodo_dois

    def get_doi(self, dataset: str) -> ZenodoDoi:
        """Return the configured DOI for a dataset."""
        return self._zenodo_fetcher.get_doi(dataset)

    def get_known_datasets(self) -> list[str]:
        """Returns list of supported datasets."""
        return self._zenodo_fetcher.get_known_datasets()

    def get_datapackage_descriptor(self, dataset: str) -> DatapackageDescriptor:
        """Fetch datapackage descriptor for dataset either from cache or Zenodo."""
        doi = self._zenodo_fetcher.get_doi(dataset)
        if doi not in self._datapackage_descriptors:
            res = PudlResourceKey(dataset, doi, "datapackage.json")
            if self._cache.contains(res):
                self._datapackage_descriptors[doi] = DatapackageDescriptor(
                    json.loads(self._cache.get(res).decode("utf-8")),
                    dataset=dataset,
                    doi=doi,
                )
            else:
                desc = self._zenodo_fetcher.get_descriptor(dataset)
                self._datapackage_descriptors[doi] = desc
                self._cache.add(res, bytes(desc.get_json_string(), "utf-8"))
        return self._datapackage_descriptors[doi]

    def get_resources(
        self,
        dataset: str,
        filters: Mapping[str, Any] | None = None,
        *,
        cached_only: bool = False,
        skip_optimally_cached: bool = False,
    ) -> Iterator[tuple[PudlResourceKey, bytes]]:
        """Return content of the matching resources.

        Args:
            dataset: name of the dataset to query.
            filters: only return resources that match the key-value mapping in their
                metadata["parts"].
            cached_only: if True, only retrieve resources that are present in the cache.
            skip_optimally_cached: if True, only retrieve resources that are not optimally
                cached. This triggers attempt to optimally cache these resources.

        Yields:
            (PudlResourceKey, io.BytesIO) holding content for each matching resource
        """
        desc = self.get_datapackage_descriptor(dataset)
        for res in desc.get_resources(**(filters or {})):
            if desc.get_resource_path(res.name).startswith("gs://"):
                logger.info(
                    f"Resource {res.name} is stored in GCS ({desc.get_resource_path(res.name)}). Skipping download."
                )
                continue

            if self._cache.is_optimally_cached(res) and skip_optimally_cached:
                logger.info(f"{res} is already optimally cached.")
                continue
            if self._cache.contains(res):
                contents = self._cache.get(res)
                logger.info(f"Retrieved {res} from cache.")
                if not self._cache.is_optimally_cached(res):
                    logger.info(f"{res} was not optimally cached yet, adding.")
                    self._cache.add(res, contents)
                yield (res, contents)
            elif not cached_only:
                logger.info(f"Retrieved {res} from zenodo.")
                contents = self._zenodo_fetcher.get_resource(res)
                self._cache.add(res, contents)
                yield (res, contents)

    def remove_from_cache(self, res: PudlResourceKey) -> None:
        """Remove given resource from the associated cache."""
        self._cache.delete(res)

    def get_unique_resource(self, dataset: str, **filters: Any) -> bytes:
        """Returns content of a resource assuming there is exactly one that matches."""
        res = self.get_resources(dataset, filters)
        try:
            _, content = next(res)
        except StopIteration as err:
            raise KeyError(f"No resources found for {dataset}: {filters}") from err
        try:
            next(res)
        except StopIteration:
            return content
        raise KeyError(f"Multiple resources found for {dataset}: {filters}")

    def get_zipfile_resource(self, dataset: str, **filters: Any) -> zipfile.ZipFile:
        """Retrieves unique resource and opens it as a ZipFile."""

        def retryable() -> zipfile.ZipFile:
            resource_bytes = self.get_unique_resource(dataset, **filters)
            resource = io.BytesIO(resource_bytes)
            md5sum = hashlib.file_digest(resource, "md5").hexdigest()
            logger.info(
                f"Got resource {dataset=}, {filters=}, {md5sum=}, "
                f"{len(resource_bytes)} bytes; turning into ZipFile"
            )
            return zipfile.ZipFile(resource)

        return retry(retryable, retry_on=(zipfile.BadZipFile,))

    def get_zipfile_file_names(self, zip_file: zipfile.ZipFile):
        """Given a zipfile, return a list of the file names in it."""
        return zipfile.ZipFile.namelist(zip_file)


def validate_cache(
    dstore: Datastore, datasets: list[str], partition: dict[str, int | str]
) -> None:
    """Validate elements in the datastore cache.

    Delete invalid entries from cache.
    """
    for single_ds in datasets:
        num_total = 0
        num_invalid = 0
        descriptor = dstore.get_datapackage_descriptor(single_ds)
        for res, content in dstore.get_resources(
            single_ds, partition, cached_only=True
        ):
            try:
                num_total += 1
                descriptor.validate_checksum(res.name, content)
            except ChecksumMismatchError:
                num_invalid += 1
                logger.warning(
                    f"Resource {res} has invalid checksum. Removing from cache."
                )
                dstore.remove_from_cache(res)
        logger.info(
            f"Checked {num_total} resources for {single_ds}. Removed {num_invalid}."
        )


def fetch_resources(
    dstore: Datastore,
    datasets: list[str],
    partition: dict[str, int | str],
    cloud_cache_path: str,
    bypass_local_cache: bool,
) -> None:
    """Retrieve all matching resources and store them in the cache."""
    for single_ds in datasets:
        for res, contents in dstore.get_resources(
            single_ds, partition, skip_optimally_cached=True
        ):
            logger.info(f"Retrieved {res}.")
            # If the cloud_cache_path is specified and we don't want
            # to bypass the local cache, populate the local cache.
            if cloud_cache_path and not bypass_local_cache:
                dstore._cache.add(res, contents)
