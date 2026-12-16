"""Fetch EPA (CAMD) facility & unit attributes from the EASEY bulk-files API.

The bulk-files API serves one prepackaged CSV per data year
(``facility/facility-{year}.csv``). These are the same facility/unit attribute
records exposed by the ``facilities-mgmt/facilities/attributes`` REST endpoint,
but as a single download per year with no pagination. Data is cached as Parquet
under ``$PUDL_INPUT/epa_easey/``.

Each year's file contains only the units active that year, so the full unit
universe (including retired units) is the union across years — see
:func:`fetch_and_cache_years` and :func:`list_facility_files`.

The API key is read from the ``EPA_API_KEY`` environment variable and sent via
the ``x-api-key`` request header.
"""

from __future__ import annotations

import json
import os
import time
from io import StringIO
from pathlib import Path

import pandas as pd
import requests

from pudl.helpers import simplify_columns
from pudl.workspace.setup import PudlPaths

EASEY_BASE = "https://api.epa.gov/easey"
BULK_FILES_URL = f"{EASEY_BASE}/camd-services/bulk-files"
FACILITY_FILE_URL = f"{EASEY_BASE}/bulk-files/facility/facility-{{year}}.csv"
#: CEMS-era start; the bulk catalog also has 1980/1985/1990, which predate CEMS.
DEFAULT_START_YEAR = 1995
TIMEOUT = 300


def get_api_key() -> str:
    """Return the CAMD/EASEY API key from the environment."""
    key = os.environ.get("EPA_API_KEY")
    if not key or key == "YOUR_API_KEY":
        raise RuntimeError(
            "EPA API key not found. Set the EPA_API_KEY environment variable. "
            "Get a key at https://www.epa.gov/airmarkets/cam-api-portal."
        )
    return key


def _headers(api_key: str | None) -> dict:
    return {"x-api-key": api_key or get_api_key()}


def _http_get(
    url: str, *, headers: dict, params: dict | None = None, max_retries: int = 5
) -> requests.Response:
    """GET a resource, retrying transient failures and failing fast on 4xx."""
    for attempt in range(max_retries):
        try:
            resp = requests.get(url, params=params, headers=headers, timeout=TIMEOUT)
        except requests.RequestException as exc:
            if attempt == max_retries - 1:
                raise RuntimeError(f"Failed to fetch {url}: {exc}") from exc
            time.sleep(min(2**attempt, 30))
            continue

        if resp.status_code == 200:
            return resp

        # 4xx (except 429 rate-limit) is a permanent error: fail fast.
        if resp.status_code < 500 and resp.status_code != 429:
            try:
                msg = resp.json().get("error", {}).get("message", resp.text)
            except ValueError:
                msg = resp.text
            raise RuntimeError(f"HTTP {resp.status_code}: {msg}")

        # 429 / 5xx are transient: retry, honoring Retry-After where present.
        if attempt == max_retries - 1:
            try:
                msg = resp.json().get("error", {}).get("message", resp.text)
            except ValueError:
                msg = resp.text
            raise RuntimeError(
                f"HTTP {resp.status_code} after {max_retries} attempts: {msg}"
            )

        retry_after = resp.headers.get("Retry-After")
        try:
            delay = (
                float(retry_after) if retry_after is not None else min(2**attempt, 30)
            )
        except ValueError:
            delay = min(2**attempt, 30)
        time.sleep(delay)

    raise RuntimeError(f"Failed to fetch {url} after {max_retries} attempts")


def _facility_files_cache_path() -> Path:
    return PudlPaths().pudl_input / "epa_easey" / "facility_files.json"


def _load_facility_files(path: Path) -> dict[int, str]:
    return {int(k): v for k, v in json.loads(path.read_text()).items()}


def list_facility_files(
    api_key: str | None = None,
    force: bool = False,
    max_age_hours: int = 168,
) -> dict[int, str]:
    """Return ``{year: s3_path}`` for every bulk ``Facility`` data file.

    The listing is cached to ``$PUDL_INPUT/epa_easey/facility_files.json`` and
    reused for ``max_age_hours``; if the API is unavailable, a stale cache is
    returned rather than raising.
    """
    cache = _facility_files_cache_path()
    if (
        not force
        and cache.exists()
        and time.time() - cache.stat().st_mtime < max_age_hours * 3600
    ):
        return _load_facility_files(cache)

    try:
        resp = _http_get(BULK_FILES_URL, headers=_headers(api_key))
        items = resp.json().get("items", [])
        files = {
            int(item["metadata"]["year"]): item["s3Path"]
            for item in items
            if item.get("metadata", {}).get("dataType") == "Facility"
        }
        cache.parent.mkdir(parents=True, exist_ok=True)
        cache.write_text(json.dumps({str(k): v for k, v in files.items()}, indent=2))
        return files
    except Exception:
        if cache.exists():
            return _load_facility_files(cache)
        raise


def fetch_facility_attributes(year: int, api_key: str | None = None) -> pd.DataFrame:
    """Download one year's prepackaged facility/unit attributes CSV."""
    resp = _http_get(FACILITY_FILE_URL.format(year=year), headers=_headers(api_key))
    df = pd.read_csv(StringIO(resp.content.decode("utf-8-sig")))
    return simplify_columns(df)


def cache_path(year: int) -> Path:
    """Return the local cache location for one year of attributes."""
    return PudlPaths().pudl_input / "epa_easey" / f"facility_attributes_{year}.parquet"


def save_facility_attributes(df: pd.DataFrame, year: int) -> Path:
    """Write one year of attributes to the cache and return its path."""
    path = cache_path(year)
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
    return path


def load_or_fetch_facility_attributes(year: int, force: bool = False) -> pd.DataFrame:
    """Return cached attributes for a year, fetching and caching if needed."""
    path = cache_path(year)
    if path.exists() and not force:
        return pd.read_parquet(path)

    df = fetch_facility_attributes(year)
    save_facility_attributes(df, year)
    return df


def fetch_and_cache_years(
    start_year: int = DEFAULT_START_YEAR, force: bool = False
) -> list[int]:
    """Fetch/cache every available facility year at or after ``start_year``.

    Returns the full list of years fetched (files discovered via the bulk API).
    """
    files = list_facility_files()
    years = sorted(y for y in files if y >= start_year)
    for year in years:
        load_or_fetch_facility_attributes(year, force=force)
    return years
