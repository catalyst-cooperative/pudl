# `pudl.analysis.spatial`

Spatial operations for demand allocation.

## `check_gdf(gdf)`

Check that GeoDataFrame contains (Multi)Polygon geometries with non-zero area.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gdf` | `GeoDataFrame` | GeoDataFrame. | *required* |

Raises:

| Type | Description |
| --- | --- |
| `TypeError` | Object is not a GeoDataFrame. |
| `AttributeError` | GeoDataFrame has no geometry. |
| `TypeError` | Geometry is not a GeoSeries. |
| `ValueError` | Geometry contains null geometries. |
| `ValueError` | Geometry contains non-(Multi)Polygon geometries. |
| `ValueError` | Geometry contains (Multi)Polygon geometries with zero area. |
| `ValueError` | MultiPolygon contains Polygon geometries with zero area. |

## `dissolve(gdf, by, func, how='union')`

Dissolve layer by aggregating features based on common attributes.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gdf` | `GeoDataFrame` | GeoDataFrame with non-empty (Multi)Polygon geometries. | *required* |
| `by` | `Iterable[str]` | Names of columns to group features by. | *required* |
| `func` | `Callable \| str \| list \| dict` | Aggregation function for data columns (see [`pd.DataFrame.groupby`](<https://pandas.pydata.org/pandas-docs/stable/reference/api/pandas.DataFrame.groupby.html#pandas.DataFrame.groupby>)). | *required* |
| `how` | `Literal['union', 'first'] \| Callable[[GeoSeries], BaseGeometry]` | Aggregation function for geometry column. Either 'union' ([`gpd.GeoSeries.union_all`](<https://geopandas.org/en/stable/docs/reference/api/geopandas.GeoSeries.union_all.html#geopandas.GeoSeries.union_all>)), 'first' (first geometry in group), or a function aggregating multiple geometries into one. | `'union'` |

Returns:

| Type | Description |
| --- | --- |
| `GeoDataFrame` | GeoDataFrame with dissolved geometry and data columns, and grouping columns set as the index. |

## `explode(gdf, ratios=None)`

Explode MultiPolygon to multiple Polygon geometries.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gdf` | `GeoDataFrame` | GeoDataFrame with non-zero-area (Multi)Polygon geometries. | *required* |
| `ratios` | `Iterable[str] \| None` | Names of columns to rescale by the area fraction of the Polygon relative to the MultiPolygon. If provided, MultiPolygon cannot self-intersect. By default, the original value is used unchanged. | `None` |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | Geometry contains self-intersecting MultiPolygon. |

Returns:

| Type | Description |
| --- | --- |
| `GeoDataFrame` | GeoDataFrame with each Polygon as a separate row in the GeoDataFrame. The index is the number of the source row in the input GeoDataFrame. |

## `get_data_columns(df)`

Return list of columns, ignoring geometry.

## `overlay(*gdfs, how='intersection', ratios=None)`

Overlay multiple layers incrementally.

When a feature from one layer overlaps the feature of another layer, the area of overlap is split into two geometrically-identical features: one for each of the original overlapping features. Each split feature contains the attributes of the original feature.

TODO: To identify the source of output features, the user can ensure that each layer contains a column to index by. Alternatively, tuples of indices of the overlapping feature from each layer (null if none) could be returned as the index.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gdfs` | `GeoDataFrame` | GeoDataFrames with non-empty (Multi)Polygon geometries assumed to contain no self-overlaps (see [`self_union`](<#pudl.analysis.spatial.self_union>)). Names of (non-geometry) columns cannot be used more than once. Any index columns are ignored. | `()` |
| `how` | `Literal['intersection', 'union', 'identity', 'symmetric_difference', 'difference']` | Spatial overlay method (see [`gpd.overlay`](<https://geopandas.org/en/stable/docs/reference/api/geopandas.overlay.html#geopandas.overlay>)). | `'intersection'` |
| `ratios` | `Iterable[str] \| None` | Names of columns to rescale by the area fraction of the split feature relative to the original. By default, the original value is used unchanged. | `None` |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | Duplicate column names in layers. |
| `ValueError` | Fewer than two layers provided. |

Returns:

| Type | Description |
| --- | --- |
| `GeoDataFrame` | GeoDataFrame with the geometries and attributes resulting from the overlay. |

## `polygonize(geom)`

Convert geometry to (Multi)Polygon.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `geom` | `BaseGeometry` | Geometry to convert to (Multi)Polygon. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `Polygon \| MultiPolygon` | Geometry converted to (Multi)Polygon, with all zero-area components removed. |

Raises:

| Type | Description |
| --- | --- |
| `ValueError` | Geometry has zero area. |

## `self_union(gdf, ratios=None)`

Calculate the geometric union of a feature layer with itself.

Areas of overlap are split into two or more geometrically-identical features: one for each of the original overlapping features. Each split feature contains the attributes of the original feature.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `gdf` | `GeoDataFrame` | GeoDataFrame with non-zero-area MultiPolygon geometries. | *required* |
| `ratios` | `Iterable[str] \| None` | Names of columns to rescale by the area fraction of the split feature relative to the original. By default, the original value is used unchanged. | `None` |

Returns:

| Type | Description |
| --- | --- |
| `GeoDataFrame` | GeoDataFrame representing the union of the input features with themselves. Its index contains tuples of the index of the original overlapping features. |

Raises:

| Type | Description |
| --- | --- |
| `NotImplementedError` | MultiPolygon geometries are not yet supported. |
