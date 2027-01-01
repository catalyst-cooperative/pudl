# `pudl.output.eiaapi`

Interim and output tables derived from the EIA Bulk Electricity data.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `_out_eia__monthly_state_fuel_prices(core_eia__yearly_fuel_receipts_costs_aggs)`

Get state-level average fuel costs from EIA's bulk electricity data.

This data is used to fill in missing fuel prices in the [`core_eia923__fuel_receipts_costs`](<https://docs.catalyst.coop/pudl/en/zensical-preview/data_dictionaries/pudl_db.html#core-eia923-fuel-receipts-costs>) table. It was created as a drop-in replacement for data we were previously obtaining from EIA's unreliable API.
