# `pudl.output.eia860`

Denormalized versions of the EIA 860 tables.

## `out_eia860__yearly_emissions_control_equipment(core_eia860__scd_emissions_control_equipment, _out_eia__plants_utilities)`

A denormalized version of the EIA 860 emission control equipment table.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `core_eia860__scd_emissions_control_equipment` | `DataFrame` | EIA 860 emissions control equipment table. | *required* |
| `_out_eia__plants_utilities` | `DataFrame` | Denormalized table containing plant and utility names and IDs. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A denormalized version of the EIA 860 emissions control equipment table. |

## `out_eia860__yearly_ownership(_out_eia__plants_utilities, core_eia860__scd_ownership, core_pudl__assn_eia_pudl_utilities)`

A denormalized version of the EIA 860 ownership table.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `_out_eia__plants_utilities` | `DataFrame` | Denormalized table containing plant and utility names and IDs. | *required* |
| `core_eia860__scd_ownership` | `DataFrame` | EIA 860 ownership table. | *required* |
| `core_pudl__assn_eia_pudl_utilities` | `DataFrame` | Table of associations between EIA utility IDs and PUDL Utility IDs. | *required* |

Returns:

| Type | Description |
| --- | --- |
| `DataFrame` | A denormalized version of the EIA 860 ownership table. |
