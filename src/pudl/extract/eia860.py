"""Retrieve data from EIA Form 860 spreadsheets for analysis.

This modules pulls data from EIA's published Excel spreadsheets.

This code is for use analyzing EIA Form 860 data.
"""

import pandas as pd
from dagster import AssetOut, Output, multi_asset

import pudl.extract.eia860m
import pudl.logging_helpers
from pudl.extract import excel
from pudl.extract.extractor import raw_df_factory
from pudl.helpers import remove_leading_zeros_from_numeric_strings
from pudl.workspace.datastore import Datastore

logger = pudl.logging_helpers.get_logger(__name__)

#: Pages whose raw (un-cleaned) generator/boiler IDs are preserved for the
#: EPA-EIA crosswalk, which matches on the original identifiers.
RAW_ID_PAGES: frozenset[str] = frozenset(
    {"generator_existing", "generator_retired", "boiler_generator_assn"}
)


class Extractor(excel.ExcelExtractor):
    """Extractor for the excel dataset EIA860."""

    def __init__(self, ds: Datastore):
        """Initialize the module.

        Args:
            ds: Initialized datastore.
        """
        super().__init__(ds, excel.ExcelMetadata("eia860"))

    def process_raw(self, df: pd.DataFrame, page: str, **partition):
        """Apply necessary pre-processing to the dataframe.

        * Rename columns based on our compiled spreadsheet metadata
        * Add report_year if it is missing
        * Add a flag indicating if record came from EIA 860, or EIA 860M
        * Fix any generator_id values with leading zeroes.
        * Preserve the raw (un-cleaned) generator_id/boiler_id for the pages
          the EPA-EIA crosswalk matches on.
        """
        df = df.rename(columns=self._metadata.get_column_map(page, **partition))
        if "report_year" not in df.columns:
            df["report_year"] = list(partition.values())[0]
        self.cols_added = ["report_year"]
        # Eventually we should probably make this a transform
        for col in ["generator_id", "boiler_id"]:
            if col in df.columns:
                if page in RAW_ID_PAGES:
                    df[f"{col}_raw"] = df[col]
                    self.cols_added.append(f"{col}_raw")
                df = remove_leading_zeros_from_numeric_strings(df=df, col_name=col)
        df = self.add_data_maturity(df, page, **partition)
        return df

    @staticmethod
    def get_dtypes(page: str, **partition):
        """Returns dtypes for plant id columns."""
        return {
            "Plant ID": pd.Int64Dtype(),
            "Plant Id": pd.Int64Dtype(),
        }


# TODO (bendnorman): Add this information to the metadata
RAW_EIA860_TABLE_NAMES = {
    "raw_eia860__boiler_cooling",
    "raw_eia860__boiler_generator_assn",
    "raw_eia860__boiler_info",
    "raw_eia860__boiler_mercury",
    "raw_eia860__boiler_nox",
    "raw_eia860__boiler_particulate",
    "raw_eia860__boiler_so2",
    "raw_eia860__boiler_stack_flue",
    "raw_eia860__cooling_equipment",
    "raw_eia860__emission_control_strategies",
    "raw_eia860__emissions_control_equipment",
    "raw_eia860__fgd_equipment",
    "raw_eia860__fgp_equipment",
    "raw_eia860__generator",
    "raw_eia860__generator_existing",
    "raw_eia860__generator_proposed",
    "raw_eia860__generator_retired",
    "raw_eia860__generator_energy_storage_existing",
    "raw_eia860__generator_energy_storage_proposed",
    "raw_eia860__generator_energy_storage_retired",
    "raw_eia860__generator_solar_existing",
    "raw_eia860__generator_solar_retired",
    "raw_eia860__generator_wind_existing",
    "raw_eia860__generator_wind_retired",
    "raw_eia860__multifuel_existing",
    "raw_eia860__multifuel_proposed",
    "raw_eia860__multifuel_retired",
    "raw_eia860__ownership",
    "raw_eia860__plant",
    "raw_eia860__stack_flue_equipment",
    "raw_eia860__utility",
}


raw_eia860__all_dfs = raw_df_factory(Extractor, name="eia860")


# TODO (bendnorman): Figure out type hint for context keyword and multi_asset return
@multi_asset(
    outs={
        table_name: AssetOut(is_required=False)
        for table_name in sorted(RAW_EIA860_TABLE_NAMES)
    },
    can_subset=True,
    required_resource_keys={"datastore", "global_data_config"},
)
def extract_eia860(context, raw_eia860__all_dfs, raw_eia860m__all_dfs):
    """Extract raw EIA data from excel sheets into dataframes.

    Args:
        context: dagster keyword that provides access to resources and config.

    Returns:
        A tuple of extracted EIA dataframes.
    """
    eia_data_config = context.resources.global_data_config.pudl.eia
    selected_outputs = set(context.selected_output_names)

    # Intersect the requested outputs with the three generator tables that EIA-860M
    # can supplement (existing, proposed, retired). Strip the "raw_eia860__" prefix
    # first so the names match the keys used by the 860M append function.
    selected_eia860m_appendable_tables = {
        output_name.removeprefix("raw_eia860__")
        for output_name in selected_outputs
        if output_name.startswith("raw_eia860__")
    } & {"generator_existing", "generator_proposed", "generator_retired"}

    # EIA-860M only augments the generator tabs that overlap with annual EIA-860.
    # When subsetting this multi-asset, only append 860M data if the user requested at
    # least one of those appendable raw outputs.
    # Use the already-extracted raw_eia860m asset and filter it to the months specified
    # in the EIA-860M data config rather than re-extracting 860M here. This makes the
    # provenance explicit in the DAG.
    if eia_data_config.eia860.eia860m and selected_eia860m_appendable_tables:
        # year-months to include from the EIA-860M raw asset (e.g., ["2024-05"])
        eia860m_months = set(eia_data_config.eia860.eia860m_year_months)

        # Filter each 860M page to only include rows from the requested months.
        eia860m_raw_dfs = {}
        for page, df in raw_eia860m__all_dfs.items():
            mask = df["report_date"].dt.strftime("%Y-%m").isin(eia860m_months)
            eia860m_raw_dfs[page] = df.loc[mask]

        raw_eia860__all_dfs = pudl.extract.eia860m.append_eia860m(
            eia860_raw_dfs=raw_eia860__all_dfs, eia860m_raw_dfs=eia860m_raw_dfs
        )

    # create descriptive table_names
    raw_eia860__all_dfs = {
        "raw_eia860__" + table_name: df
        for table_name, df in raw_eia860__all_dfs.items()
    }
    raw_eia860__all_dfs = dict(sorted(raw_eia860__all_dfs.items()))

    return (
        Output(output_name=table_name, value=df)
        for table_name, df in raw_eia860__all_dfs.items()
        if table_name in selected_outputs
    )
