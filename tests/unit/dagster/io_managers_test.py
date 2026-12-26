"""Test Dagster IO Managers."""

import json
import logging
from importlib.metadata import version
from pathlib import Path

import duckdb
import geopandas as gpd  # noqa: ICN002
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.types as pa_types
import pytest
import sqlalchemy as sa
from dagster import AssetKey, DagsterInstance, build_input_context, build_output_context
from dagster._core.execution.context.input import InputContext
from dagster._core.execution.context.output import OutputContext
from shapely.geometry import Point

import pudl
from pudl.dagster.io_managers import (
    FercDbfSqliteIOManager,
    FercXbrlSqliteIOManager,
    PudlParquetIOManager,
)
from pudl.dagster.provenance import (
    FERC_TO_SQLITE_METADATA_KEY,
    FercSqliteProvenanceRecord,
)
from pudl.helpers import get_parquet_table
from pudl.metadata.classes import Resource
from pudl.settings import (
    Ferc1DataConfig,
    FercToSqliteDataConfig,
    GlobalDataConfig,
    PudlDataConfig,
)
from pudl.workspace.datastore import ZenodoDoiSettings


def test_ferc_dbf_io_manager_uses_injected_pudl_data_config(mocker):
    """The migrated FERC DBF IO manager should read years from injected data config."""
    ferc1_config = Ferc1DataConfig(years=[2020, 2021])
    pudl_data_config = PudlDataConfig(ferc1=ferc1_config)
    ferc_to_sqlite_config = FercToSqliteDataConfig()
    global_data_config: GlobalDataConfig = GlobalDataConfig(
        pudl=pudl_data_config,
        ferc_to_sqlite=ferc_to_sqlite_config,
    )
    zenodo_dois = ZenodoDoiSettings()
    manager: FercDbfSqliteIOManager = FercDbfSqliteIOManager(
        global_data_config=global_data_config,
        pudl_paths=mocker.MagicMock(),
        zenodo_dois=zenodo_dois,
        dataset="ferc1",
    )
    mocker.patch.object(
        FercDbfSqliteIOManager, "metadata", new_callable=mocker.PropertyMock
    )
    query = mocker.patch.object(
        FercDbfSqliteIOManager,
        "_query",
        return_value=pd.DataFrame({"sched_table_name": ["f1_respondent_id"]}),
    )
    instance = mocker.MagicMock(spec=DagsterInstance)
    instance.is_ephemeral = False

    instance.get_latest_materialization_event.return_value = mocker.MagicMock(
        asset_materialization=mocker.MagicMock(
            metadata={
                FERC_TO_SQLITE_METADATA_KEY: FercSqliteProvenanceRecord(
                    dataset="ferc1",
                    data_format="dbf",
                    status="complete",
                    years=ferc_to_sqlite_config.get_dataset_years("ferc1", "dbf"),
                    zenodo_doi=zenodo_dois.get_doi("ferc1"),
                    sqlite_path=Path("test-data/ferc1_dbf.sqlite"),
                    ferc_xbrl_extractor_version=version(
                        "catalystcoop.ferc_xbrl_extractor"
                    ),
                    source="local_new",
                ).model_dump(mode="json")
            }
        )
    )
    context: InputContext = build_input_context(
        asset_key=AssetKey("raw_ferc1_dbf__f1_respondent_id"),
        instance=instance,
    )

    observed: pd.DataFrame = manager.load_input(context)

    assert observed["sched_table_name"].eq("f1_respondent_id").all()
    query.assert_called_once_with(
        "f1_respondent_id",
        ferc1_config.dbf_years,
    )


def test_ferc_sqlite_io_manager_teardown_disposes_engine(mocker):
    """``teardown_after_execution`` should dispose and drop the cached engine.

    Leaving the cached engine (and its pooled ``sqlite3`` connections) open triggers
    ``ResourceWarning: unclosed database`` when the interpreter finally collects it.
    """
    manager: FercDbfSqliteIOManager = FercDbfSqliteIOManager(
        global_data_config=GlobalDataConfig(
            pudl=PudlDataConfig(), ferc_to_sqlite=FercToSqliteDataConfig()
        ),
        pudl_paths=mocker.MagicMock(),
        zenodo_dois=ZenodoDoiSettings(),
        dataset="ferc1",
    )
    engine = sa.create_engine("sqlite://")
    # Pydantic permits mutating PrivateAttr fields on frozen models; pyrefly
    # doesn't yet model that exception.
    manager._engine = engine  # type: ignore[read-only]  # noqa: SLF001
    manager._metadata = mocker.MagicMock()  # type: ignore[read-only]  # noqa: SLF001
    dispose = mocker.spy(engine, "dispose")

    manager.teardown_after_execution(mocker.MagicMock())

    dispose.assert_called_once()
    assert manager._engine is None  # noqa: SLF001
    assert manager._metadata is None  # noqa: SLF001

    # A second teardown (e.g. nested context managers) must be a no-op.
    manager.teardown_after_execution(mocker.MagicMock())


def test_ferc_xbrl_io_manager_uses_injected_pudl_data_config(mocker):
    """The migrated FERC XBRL IO manager should pass years from injected data config."""
    ferc1_config = Ferc1DataConfig(years=[2021])
    pudl_data_config = PudlDataConfig(ferc1=ferc1_config)
    ferc_to_sqlite_config = FercToSqliteDataConfig()
    global_data_config: GlobalDataConfig = GlobalDataConfig(
        pudl=pudl_data_config,
        ferc_to_sqlite=ferc_to_sqlite_config,
    )
    zenodo_dois = ZenodoDoiSettings()
    manager: FercXbrlSqliteIOManager = FercXbrlSqliteIOManager(
        global_data_config=global_data_config,
        pudl_paths=mocker.MagicMock(),
        zenodo_dois=zenodo_dois,
        dataset="ferc1",
    )
    mocker.patch.object(
        FercXbrlSqliteIOManager, "metadata", new_callable=mocker.PropertyMock
    )
    query = mocker.patch.object(
        FercXbrlSqliteIOManager,
        "_query",
        return_value=pd.DataFrame(
            {"report_year": [2021], "sched_table_name": ["plant_in_service"]}
        ),
    )
    instance = mocker.MagicMock(spec=DagsterInstance)
    instance.is_ephemeral = False
    instance.get_latest_materialization_event.return_value = mocker.MagicMock(
        asset_materialization=mocker.MagicMock(
            metadata={
                FERC_TO_SQLITE_METADATA_KEY: FercSqliteProvenanceRecord(
                    dataset="ferc1",
                    data_format="dbf",
                    status="complete",
                    years=ferc_to_sqlite_config.get_dataset_years("ferc1", "xbrl"),
                    zenodo_doi=zenodo_dois.get_doi("ferc1"),
                    sqlite_path=Path("test-data/ferc1_dbf.sqlite"),
                    ferc_xbrl_extractor_version=version(
                        "catalystcoop.ferc_xbrl_extractor"
                    ),
                    source="local_new",
                ).model_dump(mode="json")
            }
        )
    )
    context: InputContext = build_input_context(
        asset_key=AssetKey("raw_ferc1_xbrl__plant_in_service_duration"),
        instance=instance,
    )

    observed: pd.DataFrame = manager.load_input(context)

    assert observed["report_year"].eq(2021).all()
    assert observed["sched_table_name"].eq("plant_in_service").all()
    query.assert_called_once_with(
        "plant_in_service_duration",
        ferc1_config.xbrl_years,
    )


def test_ferc_dbf_io_manager_rejects_stale_provenance(mocker, caplog):
    """The migrated FERC DBF IO manager should fail fast on stale prerequisites."""
    pudl_data_config = PudlDataConfig(ferc1=Ferc1DataConfig(years=[2020, 2021]))
    ferc_to_sqlite_config = FercToSqliteDataConfig()
    global_data_config: GlobalDataConfig = GlobalDataConfig(
        pudl=pudl_data_config,
        ferc_to_sqlite=ferc_to_sqlite_config,
    )
    zenodo_dois = ZenodoDoiSettings()

    manager: FercDbfSqliteIOManager = FercDbfSqliteIOManager(
        global_data_config=global_data_config,
        pudl_paths=mocker.MagicMock(),
        zenodo_dois=zenodo_dois,
        dataset="ferc1",
    )
    mocker.patch.object(
        FercDbfSqliteIOManager, "metadata", new_callable=mocker.PropertyMock
    )
    query = mocker.patch.object(FercDbfSqliteIOManager, "_query")
    stale_metadata = {
        FERC_TO_SQLITE_METADATA_KEY: FercSqliteProvenanceRecord(
            dataset="ferc1",
            data_format="dbf",
            status="complete",
            years=ferc_to_sqlite_config.get_dataset_years("ferc1", "dbf"),
            zenodo_doi="stale DOI",
            sqlite_path=Path("test-data/ferc1_dbf.sqlite"),
            source="local_new",
        ).model_dump(mode="json")
    }
    instance = mocker.MagicMock(spec=DagsterInstance)
    instance.is_ephemeral = False
    instance.get_latest_materialization_event.return_value = mocker.MagicMock(
        asset_materialization=mocker.MagicMock(metadata=stale_metadata)
    )
    context: InputContext = build_input_context(
        asset_key=AssetKey("raw_ferc1_dbf__f1_respondent_id"),
        instance=instance,
    )

    with (
        pytest.raises(RuntimeError, match="provenace metadata is not compatible"),
        caplog.at_level(logging.WARNING),
    ):
        manager.load_input(context)
        assert "Zenodo DOI mismatch" in caplog.text

    query.assert_not_called()


def test_ferc_dbf_io_manager_requires_provenance_metadata(mocker):
    """The migrated FERC DBF IO manager should fail fast when no provenance exists."""
    pudl_data_config = PudlDataConfig.model_validate({"ferc1": {"years": [2020, 2021]}})
    ferc_to_sqlite_config = FercToSqliteDataConfig()
    global_data_config: GlobalDataConfig = GlobalDataConfig(
        pudl=pudl_data_config,
        ferc_to_sqlite=ferc_to_sqlite_config,
    )
    zenodo_dois = ZenodoDoiSettings()

    manager: FercDbfSqliteIOManager = FercDbfSqliteIOManager(
        global_data_config=global_data_config,
        pudl_paths=mocker.MagicMock(),
        zenodo_dois=zenodo_dois,
        dataset="ferc1",
    )
    mocker.patch.object(
        FercDbfSqliteIOManager, "metadata", new_callable=mocker.PropertyMock
    )
    query = mocker.patch.object(FercDbfSqliteIOManager, "_query")
    instance = mocker.MagicMock(spec=DagsterInstance)
    instance.is_ephemeral = False
    instance.get_latest_materialization_event.return_value = None
    context: InputContext = build_input_context(
        asset_key=AssetKey("raw_ferc1_dbf__f1_respondent_id"),
        instance=instance,
    )

    with pytest.raises(RuntimeError, match="No Dagster provenance metadata"):
        manager.load_input(context)

    query.assert_not_called()


def test_report_year_fixing_instant():
    instant_df: pd.DataFrame = pd.DataFrame.from_records(
        [
            {
                "entity_id": "123",
                "date": "2020-07-01",
                "report_year": 3021,
                "factoid": "replace report year with date year",
            },
        ]
    )
    observed: pd.Series = FercXbrlSqliteIOManager.refine_report_year(
        instant_df, xbrl_years=[2021, 2022]
    ).report_year
    expected = pd.Series([2020])
    assert (observed == expected).all()


def test_report_year_fixing_duration():
    duration_df: pd.DataFrame = pd.DataFrame.from_records(
        [
            {
                "entity_id": "123",
                "start_date": "2004-01-01",
                "end_date": "2004-12-31",
                "report_year": 3021,
                "factoid": "filter out since the report year is out of bounds",
            },
            {
                "entity_id": "123",
                "start_date": "2021-01-01",
                "end_date": "2021-12-31",
                "report_year": 3021,
                "factoid": "replace report year with date year",
            },
        ]
    )
    observed: pd.Series = FercXbrlSqliteIOManager.refine_report_year(
        duration_df, xbrl_years=[2021, 2022]
    ).report_year
    expected: pd.Series = pd.Series([2021])
    assert (observed == expected).all()


@pytest.mark.parametrize(
    "df, match",
    [
        (
            pd.DataFrame.from_records(
                [
                    {"entity_id": "123", "report_year": 3021, "date": ""},
                ]
            ),
            "date has null values",
        ),
        (
            pd.DataFrame.from_records(
                [
                    {
                        "entity_id": "123",
                        "report_year": 3021,
                        "start_date": "",
                        "end_date": "2020-12-31",
                    },
                ]
            ),
            "start_date has null values",
        ),
        (
            pd.DataFrame.from_records(
                [
                    {
                        "entity_id": "123",
                        "report_year": 3021,
                        "start_date": "2020-06-01",
                        "end_date": "2021-05-31",
                    },
                ]
            ),
            "start_date and end_date are in different years",
        ),
        (
            pd.DataFrame.from_records(
                [
                    {
                        "entity_id": "123",
                        "report_year": 3021,
                    },
                ]
            ),
            "Attempted to read a non-instant, non-duration table",
        ),
    ],
)
def test_report_year_fixing_bad_values(df, match):
    with pytest.raises(ValueError, match=match):
        FercXbrlSqliteIOManager.refine_report_year(df, xbrl_years=[2021, 2022])


# ---------------------------------------------------------------------------
# GeoDataFrame / GeoParquet tests for PudlParquetIOManager
# ---------------------------------------------------------------------------


@pytest.fixture
def minimal_geo_resource() -> Resource:
    """Minimal PUDL Resource with a geometry column for IO manager tests."""
    return Resource(
        name="test_geo",
        schema={
            "fields": [
                {"name": "geo_id", "type": "integer", "description": "geo id"},
                {"name": "report_date", "type": "date", "description": "date"},
                {"name": "name", "type": "string", "description": "name"},
                {
                    "name": "kind",
                    "type": "string",
                    "description": "kind",
                    "constraints": {"enum": ["a", "b"]},
                },
                {"name": "area", "type": "number", "description": "area"},
                {"name": "geometry", "type": "geometry", "description": "shape"},
            ],
            "primary_key": ["geo_id"],
        },
        description="Test geo resource",
    )


@pytest.fixture
def geo_parquet_output_path(
    tmp_path: Path, minimal_geo_resource: Resource, mocker
) -> Path:
    """Write a small GeoDataFrame through PudlParquetIOManager; return the file path."""
    mocker.patch(
        "pudl.dagster.io_managers.Resource.from_id",
        return_value=minimal_geo_resource,
    )
    mock_paths = mocker.MagicMock()
    out_path = tmp_path / "test_geo.parquet"
    mock_paths.parquet_path.return_value = out_path

    manager = PudlParquetIOManager(pudl_paths=mock_paths)
    gdf = gpd.GeoDataFrame(
        {
            "geo_id": pd.array([1, 2], dtype="Int64"),
            "report_date": pd.to_datetime(["2020-01-01", "2021-01-01"]),
            "name": pd.array(["x", None], dtype="string"),
            "kind": ["a", "b"],
            "area": [1.5, 2.5],
            "geometry": gpd.GeoSeries(
                [Point(0.0, 0.0), Point(1.0, 1.0)], crs="EPSG:4326"
            ),
        }
    )
    context: OutputContext = build_output_context(asset_key=AssetKey("test_geo"))
    manager.handle_output(context, gdf)
    return out_path


def test_parquet_io_manager_writes_geodataframe(geo_parquet_output_path: Path) -> None:
    """PudlParquetIOManager should write a GeoDataFrame to a Parquet file."""
    assert geo_parquet_output_path.exists()
    assert geo_parquet_output_path.stat().st_size > 0


def test_geoparquet_output_has_valid_geo_metadata(
    geo_parquet_output_path: Path,
) -> None:
    """Written file must carry spec-compliant GeoParquet 1.1.0 metadata with PROJJSON CRS."""
    raw_meta = pq.read_metadata(geo_parquet_output_path).metadata
    assert b"geo" in raw_meta, "GeoParquet 'geo' metadata key is missing"

    geo = json.loads(raw_meta[b"geo"].decode())
    assert geo.get("version") == "1.1.0"
    assert geo["primary_column"] == "geometry"
    col_meta = geo["columns"]["geometry"]
    assert col_meta["encoding"] == "WKB"

    # CRS must be a PROJJSON dict, not a WKT string — required by DuckDB >= 1.5.
    crs = col_meta["crs"]
    assert isinstance(crs, dict), (
        "CRS must be PROJJSON dict, not WKT string (DuckDB 1.5 compatibility)"
    )
    # $schema must point to the PROJJSON schema — presence distinguishes PROJJSON
    # from an arbitrary dict (e.g. a raw authority dict).
    assert crs.get("$schema", "").startswith("https://proj.org/schemas/"), (
        f"CRS '$schema' is not a PROJJSON schema URL: {crs.get('$schema')!r}"
    )
    # GeographicCRS is the correct PROJJSON type for EPSG:4326 (WGS 84).
    assert crs.get("type") == "GeographicCRS", (
        f"Expected PROJJSON type 'GeographicCRS', got {crs.get('type')!r}"
    )
    # Top-level 'id' must identify EPSG:4326 so consumers can resolve the CRS.
    crs_id = crs.get("id", {})
    assert crs_id.get("authority") == "EPSG", (
        f"Expected CRS authority 'EPSG', got {crs_id.get('authority')!r}"
    )
    assert crs_id.get("code") == 4326, (
        f"Expected CRS code 4326, got {crs_id.get('code')!r}"
    )
    # Coordinate system must be ellipsoidal (lat/lon axes), not projected (x/y).
    cs = crs.get("coordinate_system", {})
    assert cs.get("subtype") == "ellipsoidal", (
        f"Expected ellipsoidal coordinate system, got {cs.get('subtype')!r}"
    )


def test_geoparquet_roundtrip_via_geopandas(geo_parquet_output_path: Path) -> None:
    """gpd.read_parquet() must restore the original CRS and geometry column."""
    gdf = gpd.read_parquet(geo_parquet_output_path)
    assert gdf.crs is not None
    assert gdf.crs.to_epsg() == 4326
    assert gdf.geometry.name == "geometry"
    assert len(gdf) == 2


def test_geoparquet_readable_by_pandas(geo_parquet_output_path: Path) -> None:
    """pd.read_parquet() must not raise even though it cannot reconstruct geometries."""
    df = pd.read_parquet(geo_parquet_output_path)
    assert "geometry" in df.columns
    assert len(df) == 2


def test_geoparquet_readable_by_polars(geo_parquet_output_path: Path) -> None:
    """pl.read_parquet() must not raise; geometry column appears as Binary."""
    df = pl.read_parquet(geo_parquet_output_path)
    assert "geometry" in df.columns
    assert len(df) == 2


def test_geoparquet_duckdb_recognizes_geometry_column(
    geo_parquet_output_path: Path,
) -> None:
    """DuckDB >= 1.5 with the spatial extension must expose geometry as GEOMETRY type."""
    con = duckdb.connect()
    con.load_extension("spatial")
    schema = con.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{geo_parquet_output_path}')"  # noqa: S608
    ).df()
    geo_row = schema[schema["column_name"] == "geometry"]
    assert not geo_row.empty
    col_type: str = geo_row["column_type"].iloc[0]
    assert col_type.startswith("GEOMETRY"), (
        f"Expected GEOMETRY type but got {col_type!r}. "
        "This likely means the geo metadata CRS format is unreadable by DuckDB."
    )


def test_parquet_io_manager_rejects_unsupported_output_type(
    tmp_path: Path, minimal_geo_resource: Resource, mocker
) -> None:
    """handle_output must raise TypeError for objects that are not DataFrame/GDF/LazyFrame."""
    mocker.patch(
        "pudl.dagster.io_managers.Resource.from_id",
        return_value=minimal_geo_resource,
    )
    mock_paths = mocker.MagicMock()
    mock_paths.parquet_path.return_value = tmp_path / "test_geo.parquet"
    manager = PudlParquetIOManager(pudl_paths=mock_paths)
    context: OutputContext = build_output_context(asset_key=AssetKey("test_geo"))
    with pytest.raises(TypeError, match="PudlParquetIOManager only supports"):
        # Deliberately passing an unsupported type to check the runtime TypeError.
        manager.handle_output(context, {"not": "a dataframe"})  # type: ignore[bad-argument-type]


def test_geoparquet_output_is_zstd_compressed(geo_parquet_output_path: Path) -> None:
    """Geometry tables are zstd-compressed, like PUDL's other Parquet outputs."""
    row_group = pq.read_metadata(geo_parquet_output_path).row_group(0)

    assert {row_group.column(i).compression for i in range(row_group.num_columns)} == {
        "ZSTD"
    }


@pytest.mark.parametrize(
    ("kind", "writer", "level_constant"),
    [
        ("pandas", (pd.DataFrame, "to_parquet"), "PARQUET_COMPRESSION_LEVEL"),
        ("polars", (pl.LazyFrame, "sink_parquet"), "PARQUET_COMPRESSION_LEVEL"),
        (
            "geopandas",
            (gpd.GeoDataFrame, "to_parquet"),
            "PARQUET_GEOMETRY_COMPRESSION_LEVEL",
        ),
    ],
)
def test_parquet_io_manager_compression(
    kind: str, writer: tuple[type, str], level_constant: str, tmp_path: Path, mocker
) -> None:
    """Every output path writes with the codec and level set centrally in ``pudl``.

    Geometry tables compress much better, so they have their own, higher level. The
    level isn't recorded in the Parquet file, so this sets the constants to unusual
    values and checks what each underlying writer was called with, along with the codec
    of the file it wrote.
    """
    mocker.patch("pudl.PARQUET_COMPRESSION_LEVEL", 7)
    mocker.patch("pudl.PARQUET_GEOMETRY_COMPRESSION_LEVEL", 11)
    fields = [{"name": "id", "type": "integer", "description": "id"}]
    if kind == "geopandas":
        fields.append({"name": "geometry", "type": "geometry", "description": "shape"})
    resource = Resource(
        name="test_compression",
        schema={"fields": fields, "primary_key": ["id"]},
        description="Test compression resource",
    )
    mocker.patch("pudl.dagster.io_managers.Resource.from_id", return_value=resource)
    out_path = tmp_path / "test_compression.parquet"
    mock_paths = mocker.MagicMock()
    mock_paths.parquet_path.return_value = out_path
    spy = mocker.spy(*writer)
    ids = pd.array([1, 2], dtype="Int64")
    obj = {
        "pandas": lambda: pd.DataFrame({"id": ids}),
        "polars": lambda: pl.LazyFrame({"id": [1, 2]}),
        "geopandas": lambda: gpd.GeoDataFrame(
            {"id": ids, "geometry": gpd.GeoSeries([Point(0, 0), Point(1, 1)], crs=4326)}
        ),
    }[kind]()

    PudlParquetIOManager(pudl_paths=mock_paths).handle_output(
        build_output_context(asset_key=AssetKey("test_compression")), obj
    )

    assert spy.call_args.kwargs["compression"] == pudl.PARQUET_COMPRESSION
    assert spy.call_args.kwargs["compression_level"] == getattr(pudl, level_constant)
    row_group = pq.read_metadata(out_path).row_group(0)
    assert row_group.column(0).compression == pudl.PARQUET_COMPRESSION.upper()


def test_geoparquet_output_has_pudl_pyarrow_types(
    geo_parquet_output_path: Path, minimal_geo_resource: Resource
) -> None:
    """Non-geometry columns must be written with the PUDL PyArrow types.

    In particular dates must be ``date32`` rather than the ``timestamp`` that pandas'
    ``datetime64`` would otherwise produce. Enums must be string dictionaries, though
    the index width is whatever pandas' ``Categorical`` yields (int8) rather than the
    int32 of the PUDL PyArrow schema.
    """
    on_disk = pq.read_schema(geo_parquet_output_path)
    expected = minimal_geo_resource.to_pyarrow()
    assert on_disk.names == expected.names
    for name in expected.names:
        if name == "kind":
            assert pa_types.is_dictionary(on_disk.field(name).type)
            assert on_disk.field(name).type.value_type == pa.string()
        elif name != "geometry":
            assert on_disk.field(name).type == expected.field(name).type, name


def test_geoparquet_output_readable_by_polars_with_pudl_dtypes(
    geo_parquet_output_path: Path, minimal_geo_resource: Resource
) -> None:
    """Polars must see the PUDL dtypes (Date, Binary geometry) in the written file."""
    schema = pl.scan_parquet(geo_parquet_output_path).collect_schema()
    assert schema["report_date"] == pl.Date
    assert schema["geometry"] == pl.Binary


def test_geoparquet_roundtrip_through_get_parquet_table(
    geo_parquet_output_path: Path, minimal_geo_resource: Resource, mocker
) -> None:
    """Reading a written geo table back yields PUDL pandas dtypes and the CRS."""
    mock_paths = mocker.MagicMock()
    mock_paths.parquet_path.return_value = geo_parquet_output_path
    gdf = get_parquet_table("test_geo", paths=mock_paths)
    assert isinstance(gdf, gpd.GeoDataFrame)
    assert gdf.crs is not None
    assert gdf.crs.to_epsg() == 4326
    assert gdf["report_date"].dtype == "datetime64[us]"
    assert gdf["report_date"].dt.year.tolist() == [2020, 2021]
    assert isinstance(gdf["kind"].dtype, pd.CategoricalDtype)
