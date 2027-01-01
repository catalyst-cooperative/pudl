# `pudl.scripts.pudl_service_territories`

CLI for compiling historical utility and balancing area service territory geometries.

## `main(entity_type, dissolve, output_dir, limit_by_state, years, logfile, loglevel)`

Compile historical utility and balancing area service territory geometries.

This script produces GeoParquet files describing the historical service territories of utilities and balancing authorities based on data reported in the EIA Form 861 and county geometries from the US Census DP1 geodatabase.

See: [https://geoparquet.org/](<https://geoparquet.org/>) for more on the GeoParquet file format.

Usage examples:

pudl\_service\_territories --entity-type balancing\_authority --dissolve --limit-by-state pudl\_service\_territories --entity-type utility
