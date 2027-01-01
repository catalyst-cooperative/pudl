# PUDL Usage Warnings

The following warnings apply to one or more tables in PUDL. This page tabulates general information about how each warning is applied. Specific information about how a warning applies to a particular table is recorded in the Additional Details section for the table in the PUDL Data Dictionary.

## Aggregation hazard

Some columns contain subtotals; use caution when choosing columns to aggregate.

## Derived values

Contains columns derived from inputs and not originally present in sources.

## Discontinued by the source

The original data is no longer being collected or reported in this way.

## Discontinued by us

PUDL does not currently update its copy of this data.

If you would be interested in funding additional updates to this data, get in touch!

## Early release

May contain early release data.

EIA releases some of its annual data early for immediate access to individual plant and generator level data. The data has not been fully edited and is inappropriate for use in aggregation. Data for certain plants may be excluding pending validation.

## Estimated values

Contains estimated values.

## Experimental Work-In-Progress

This table is experimental and/or a work in progress and may change in the future.

## FERC

FERC data is notoriously difficult to extract cleanly, and often contains free-form strings, non-labeled total rows and lack of IDs. See [Notable Irregularities](<https://docs.catalyst.coop/pudl/en/latest/data_sources/ferc1.html#notable-irregularities>) for details.

## Free text

Contains columns which may appear categorical, but are actually free text.

## Harvested

Data has been drawn from several EIA sources which are not always consistent with each other, and PUDL chooses the most consistent or relevant value to facilitate cross-referencing even if that means some values will differ from the raw sources. See [Harvesting](<https://docs.catalyst.coop/pudl/en/latest/data_dictionaries/usage_warnings.html#harvested>) for details, and see [Entity Resolution Methodology](<https://docs.catalyst.coop/pudl/en/latest/methodology/entity_resolution.html>) for a fuller conceptual overview.

When there are multiple values reported for the same entity, in most cases, PUDL chooses the most consistent value reported which is found in at least 70% of available entries, and if no value occurs more than 70% of the time, PUDL fills in a null value. Internally, we refer to this process as **harvesting**.

The 70% threshold is the default, and we use different rules for columns with additional requirements:

- Latitude and longitude are particularly noisy, and 70% consistency is not attainable very often. We use the 70% threshold when possible, but for records that don't meet the threshold, we do a second pass after rounding latitude and longitude to the nearest tenth of a degree.
- Generator operating date has an unusual pattern of missingness that permits the most recently reported operating date to be reliable when 70% consistency cannot otherwise be reached.
- We set the consistency threshold to 0% for a few columns so that we always get a value: Plant name, utility name and prime mover code.

## Harvested borrower names

Borrower name data has been drawn from reported values over multiple years and tables of data which are not always consistent with each other. PUDL chooses the most consistent borrower name to facilitate cross-referencing even if that means some values will differ from the raw sources.

## Harvesting ingredients

This table is meant for forensic purposes only. It contains all values which were used to choose canonical or golden-record. See [Entity Resolution Methodology](<https://docs.catalyst.coop/pudl/en/latest/methodology/entity_resolution.html>) for a fuller conceptual overview.

## Imputed values

Contains rows where missing values were imputed.

## Incomplete ID coverage

Not all IDs are present.

## Irregular years

Some years use a slightly different data definition.

## Known discrepancies

Contains known calculation discrepancies.

## Low coverage

Table has known low coverage - either geographic or temporal or otherwise.

## Missing years

Some years are missing from the data record.

## Mixed aggregations

Some entries contain aggregates that do not match the table type.

## Month as date

Date column arbitrarily uses the first of the month.

## Multiple inputs

Contains information from multiple raw inputs.

## No leap year

Date column disregards leap years to comply with Actual/365 (Fixed) standard.

## Outliers

Outliers present.

## Redacted values

Some values have been redacted.

## Scale hazard

Large table; do not attempt to open with Excel.
