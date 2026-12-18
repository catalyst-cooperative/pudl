"""Extract EPA CAMPD facility/unit attribute data."""

from io import StringIO

import pandas as pd
from dagster import asset

import pudl.helpers
import pudl.logging_helpers
from pudl.metadata.classes import DataSource

logger = pudl.logging_helpers.get_logger(__name__)


@asset(required_resource_keys={"datastore"})
def raw_epacampdfacility__facility_attributes(context) -> pd.DataFrame:
    """Extract raw EPA CAMPD facility/unit attribute data from the datastore.

    One CSV per year (``epacampdfacility-{year}.csv``) is read from the
    ``epacampdfacility`` Zenodo archive and concatenated into a single DataFrame
    with a ``report_year`` column.
    """
    datastore = context.resources.datastore
    years = DataSource.from_id("epacampdfacility").working_partitions["years"]

    frames = []
    for year in years:
        with datastore.get_zipfile_resource("epacampdfacility", year=year) as zf:
            raw = zf.read(f"epacampdfacility-{year}.csv").decode("utf-8-sig")
        df = pudl.helpers.simplify_columns(pd.read_csv(StringIO(raw)))
        df = df.rename(columns={"year": "report_year"})
        frames.append(df)
        logger.info(f"Extracted {year}: {len(df):,} rows")

    return pd.concat(frames, ignore_index=True)
