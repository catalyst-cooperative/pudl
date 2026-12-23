"""Dagster asset loading and grouping for PUDL.

This module is responsible for collecting asset-definition modules into the grouped
asset sets that the PUDL code location exposes. Define group registries, package-level
asset lists, and helper utilities for working with loaded asset definitions here. Keep
individual asset implementations in the submodules that own them so this file remains a
thin registry and assembly layer.

Submodules in this package should define only assets that don't fit well into the
pre-existing categorization of assets that PUDL uses, mostly oriented around the
layer of processing being applied in the ETL (raw, core, output) or the source dataset
(e.g. eia860, ferc714). If an asset doesn't fit neatly into those categories, add it
to this package.

For the underlying Dagster concept, see https://docs.dagster.io/guides/build/assets
"""

import itertools

import dagster as dg

import pudl.analysis
import pudl.extract
import pudl.output
import pudl.transform
from pudl.dagster.assets.core import eiaapi_electricity, glue, static, unmapped_ids
from pudl.dagster.assets.core.datapackage import build_datapackage_asset
from pudl.dagster.assets.deploy import ferceqr as deploy_ferceqr
from pudl.dagster.assets.output.databases import (
    build_pudl_duckdb_asset,
    build_pudl_sqlite_asset,
)
from pudl.dagster.assets.raw import ferc_to_sqlite
from pudl.metadata.classes import FERCEQR_PACKAGE, PUDL_PACKAGE

raw_module_groups = {
    "raw_ferc_to_sqlite": [ferc_to_sqlite],
    "raw_censuspep": [pudl.extract.censuspep],
    "raw_eia176": [pudl.extract.eia176],
    "raw_eia191": [pudl.extract.eia191],
    "raw_eia757a": [pudl.extract.eia757a],
    "raw_eia860": [pudl.extract.eia860],
    "raw_eia860m": [pudl.extract.eia860m],
    "raw_eia861": [pudl.extract.eia861],
    "raw_eia923": [pudl.extract.eia923],
    "raw_eia930": [pudl.extract.eia930],
    "raw_eiaaeo": [pudl.extract.eiaaeo],
    "raw_epamats": [pudl.extract.epamats],
    "raw_epacampdfacility": [pudl.extract.epacampdfacility],
    "raw_ferc1": [pudl.extract.ferc1],
    "raw_ferc714": [pudl.extract.ferc714],
    "raw_ferccid": [pudl.extract.ferccid],
    "raw_gridpathratoolkit": [pudl.extract.gridpathratoolkit],
    "raw_nrelatb": [pudl.extract.nrelatb],
    "raw_phmsagas": [pudl.extract.phmsagas],
    "raw_rus7": [pudl.extract.rus7],
    "raw_sec10k": [pudl.extract.sec10k],
    "raw_vcerare": [pudl.extract.vcerare],
    "raw_ferceqr": [pudl.extract.ferceqr],
    "raw_rus12": [pudl.extract.rus12],
}

core_module_groups = {
    "core_assn": [glue],
    "core_unmapped_ids": [unmapped_ids],
    "core_censusdp1tract": [
        pudl.extract.censusdp1tract,
        pudl.output.censusdp1tract,
    ],
    "core_censuspep": [pudl.transform.censuspep],
    "core_codes": [static],
    "core_eia": [pudl.transform.eia],
    "core_eiaaeo": [pudl.transform.eiaaeo],
    "core_eiaapi_electricity": [eiaapi_electricity],
    "core_eia176": [pudl.transform.eia176],
    "core_eia191": [pudl.transform.eia191],
    "core_eia860": [pudl.transform.eia860, pudl.transform.eia860m],
    "core_eia861": [pudl.transform.eia861],
    "core_eia923": [pudl.transform.eia923],
    "core_eia930": [pudl.transform.eia930],
    "core_epacampdfacility": [pudl.transform.epacampdfacility],
    "core_epacems": [pudl.transform.epacems],
    "core_epamats": [pudl.transform.epamats],
    "core_ferc1": [pudl.transform.ferc1],
    "core_ferc714": [pudl.transform.ferc714],
    "core_ferccid": [pudl.transform.ferccid],
    "core_ferceqr": [pudl.transform.ferceqr],
    "core_gridpathratoolkit": [pudl.transform.gridpathratoolkit],
    "core_sec10k": [pudl.transform.sec10k],
    "core_nrelatb": [pudl.transform.nrelatb],
    "core_vcerare": [pudl.transform.vcerare],
    "core_phmsagas": [pudl.transform.phmsagas],
    "core_rus7": [pudl.transform.rus7],
    "core_rus12": [pudl.transform.rus12],
}

out_module_groups = {
    "eia_ferc1_record_linkage": [
        pudl.analysis.plant_parts_eia,
        pudl.analysis.record_linkage.eia_ferc1_record_linkage,
    ],
    "out_allocate_gen_fuel": [pudl.analysis.allocate_gen_fuel],
    "out_derived_gen_attributes": [pudl.analysis.mcoe],
    "out_eia": [
        pudl.output.eia,
        pudl.output.eia860,
        pudl.output.eia923,
        pudl.output.eia930,
        pudl.output.eiaapi,
    ],
    "out_epacems": [pudl.analysis.operational_characteristics],
    "out_ferc1": [
        pudl.output.ferc1,
        pudl.analysis.record_linkage.classify_plants_ferc1,
    ],
    "out_respondents_ferc714": [pudl.output.ferc714],
    "out_rus": [pudl.output.rus],
    "out_sec10k": [pudl.output.sec10k],
    "out_service_territory_eia861": [pudl.analysis.service_territory],
    "out_state_demand_ferc714": [pudl.analysis.state_demand],
}

ferceqr_deployment_assets = {"ferceqr_deployment": [deploy_ferceqr]}

all_asset_modules = (
    raw_module_groups
    | core_module_groups
    | out_module_groups
    | ferceqr_deployment_assets
)

_base_assets = list(
    itertools.chain.from_iterable(
        dg.load_assets_from_modules(
            modules,
            group_name=group_name,
            include_specs=True,
        )
        for group_name, modules in all_asset_modules.items()
    )
)

# IO manager keys that write canonical parquet outputs.  Assets using any of
# these are included as upstream dependencies of the datapackage asset.
_PARQUET_IO_MANAGER_KEYS: frozenset[str] = frozenset({"parquet_io_manager"})


def _find_parquet_asset_keys(assets) -> list[dg.AssetKey]:
    """Return the keys of every asset that writes to a parquet-based IO manager."""
    keys: list[dg.AssetKey] = []
    for asset_def in assets:
        if isinstance(asset_def, dg.AssetsDefinition):
            for spec in asset_def.specs:
                if (
                    asset_def.get_io_manager_key_for_asset_key(spec.key)
                    in _PARQUET_IO_MANAGER_KEYS
                ):
                    keys.append(spec.key)
        elif (
            isinstance(asset_def, dg.AssetSpec)
            and asset_def.metadata.get("dagster/io_manager_key")
            in _PARQUET_IO_MANAGER_KEYS
        ):
            # Bare AssetSpec objects (e.g. raw FERC table reads backed by SQLite IO
            # managers) expose their IO manager key directly on the spec.  None of
            # them currently use parquet IO managers, so this branch is a no-op as
            # of May 2026, but handling them explicitly means we won't have to
            # remember to update this code should that ever change.
            keys.append(asset_def.key)
    return keys


def _find_sql_asset_keys(assets) -> list[dg.AssetKey]:
    """Return the parquet asset keys for tables written to pudl.sqlite / pudl.duckdb.

    Keys are returned topologically sorted by foreign key dependency. That ordering only
    holds because ``to_sql()`` includes foreign keys by default. Every SQL table must
    also be materialized as a Parquet file, since the databases are built directly from
    the Parquet outputs. Otherwise this raises at import time.
    """
    parquet_key_by_table = {
        key.path[-1]: key for key in _find_parquet_asset_keys(assets)
    }
    sql_tables = [table.name for table in PUDL_PACKAGE.to_sql().sorted_tables]
    if missing := set(sql_tables) - parquet_key_by_table.keys():
        raise ValueError(
            "Every table with create_database_schema=True must be written to a "
            f"Parquet file, but these have no Parquet-writing asset: {sorted(missing)}"
        )
    return [parquet_key_by_table[table] for table in sql_tables]


_sql_asset_keys = _find_sql_asset_keys(_base_assets)
_ferceqr_table_names = {resource.name for resource in FERCEQR_PACKAGE.resources}
default_assets = _base_assets + [
    build_datapackage_asset(
        package=PUDL_PACKAGE,
        parquet_asset_keys=_find_parquet_asset_keys(_base_assets),
        asset_name="pudl_datapackage",
    ),
    build_datapackage_asset(
        package=FERCEQR_PACKAGE,
        parquet_asset_keys=[
            spec.key
            for asset_def in _base_assets
            if isinstance(asset_def, dg.AssetsDefinition)
            for spec in asset_def.specs
            if spec.key.to_user_string() in _ferceqr_table_names
        ],
        asset_name="ferceqr_datapackage",
        group_name="ferceqr_deployment",
        # TODO(#5733): partitioning is per asset, not per package.
        partitioned=True,
    ),
    build_pudl_sqlite_asset(_sql_asset_keys),
    build_pudl_duckdb_asset(_sql_asset_keys),
]


def get_keys_from_assets(asset_def) -> list[dg.AssetKey]:
    """Get a list of asset keys for an asset definition or spec."""
    if isinstance(asset_def, dg.AssetsDefinition):
        return list(asset_def.keys)
    if isinstance(asset_def, dg.AssetSpec):
        return [asset_def.key]
    return []


asset_keys = list(
    itertools.chain.from_iterable(
        get_keys_from_assets(asset_def) for asset_def in default_assets
    )
)


__all__ = [
    "all_asset_modules",
    "asset_keys",
    "core_module_groups",
    "default_assets",
    "ferceqr_deployment_assets",
    "get_keys_from_assets",
    "out_module_groups",
    "raw_module_groups",
]
