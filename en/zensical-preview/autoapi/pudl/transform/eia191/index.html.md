# `pudl.transform.eia191`

Transform EIA Form 191 monthly underground natural gas storage data.

## `logger = get_logger(__name__)`

## `core_eia191__monthly_gas_storage(raw_eia191__data)`

Transform raw EIA-191 monthly underground natural gas storage data.

One row per storage reservoir per month, identified by the EIA-assigned reservoir id and report\_date.

Transformations include:

- Combine `year` and `month` into a single `report_date` column.
- Normalize free-text string columns with [`pudl.helpers.simplify_strings`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/helpers.html#pudl.helpers.simplify_strings>) (lower-case, strip whitespace, remove non-standard characters).
- Pass `base_gas_mcf`, `working_gas_capacity_mcf`, and `total_field_capacity_mcf` through as reported. These are operator self-reports under a loose EIA definition and are not additively consistent: `total` does not reliably equal `working + base` (\~23% of rows differ). Do not assume additivity.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `raw_eia191__data` | `DataFrame` | Concatenated raw CSV data from the PUDL EIA-191 Zenodo archive (RP8 monthly dataset, 2014–present). | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | Cleaned monthly gas storage DataFrame with a combined report\_date column. |
