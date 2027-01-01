# `pudl.scripts.pudl_datastore`

CLI for managing raw data inputs to the PUDL data processing pipeline.

## `_KNOWN_DATASETS = sorted(ZenodoDoiSettings.model_fields)`

## `_parse_key_values(ctx, param, values)`

Parse key-value pairs into a Python dictionary.

Transforms a command line argument of the form: k1=v1,k2=v2,k3=v3... into: {k1:v1, k2:v2, k3:v3, ...}

## `_print_partitions(dstore, datasets)`

Print known partition keys and values for each of the datasets.

## `main(datasets, all_datasets, validate, list_partitions, partition, cloud_cache_path, bypass_local_cache, logfile, loglevel)`

Manage the raw data inputs to the PUDL data processing pipeline.

Download the raw FERC Form 2 data:

pudl\_datastore ferc2

Download the raw FERC Form 2 data only for 2021:

pudl\_datastore ferc2 --partition year=2021

Re-download the raw FERC Form 2 data for 2021 even if you already have it:

pudl\_datastore ferc2 --partition year=2021 --bypass-local-cache

Validate all California EPA CEMS data in the local datastore:

pudl\_datastore epacems --validate --partition state=ca

List the available partitions in the EIA-860 and EIA-923 datasets:

pudl\_datastore eia860 eia923 --list-partitions

Download all known datasets (e.g. in automation):

pudl\_datastore --all
