# `pudl.scripts.update_zenodo_dois`

Script to check each DOI in zenodo\_dois.yml against Zenodo's /versions/latest endpoint.

If there is a more current DOI, update to the latest one. This can be used to avoid having to hand-update DOI values, and eventually to auto-update records that don't require hand mapping to extract in PUDL.

## `logger = get_logger(__name__)`

## `get_latest_record_id(record_id)`

Get ID of the latest version of any Zenodo record.

Given the ID of any Zenodo record, this will return the record ID and DOI of the latest version associated with the same concept DOI.

## `main(ctx, datasets)`

Auto-update Zenodo DOIs to the latest value. Use 'all' to update all DOIs.

## `update_yaml_dois(yaml_file, datasets)`

Check all DOIs and update to latest record versions.
