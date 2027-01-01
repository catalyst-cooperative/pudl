# `pudl.transform.ferc`

Module for shared helpers for FERC Form transforms.

## `logger = pudl.logging_helpers.get_logger(__name__)`

## `__apply_diffs(duped_groups)`

Take the latest reported non-null value for each group.

## `__best_snapshot(duped_groups)`

Take the row that has most non-null values out of each group.

## `__compare_dedupe_methodologies(applied_diffs, best_snapshot, xbrl_context_cols)`

Compare deduplication methodologies.

By cross-referencing these we can make sure that the apply-diff methodology isn't doing something unexpected.

The main things we want to keep tabs on are: whether apply-diff is adding more than expected differences compared to best-snapshot and whether or not apply-diff is giving us more values than best-snapshot.

## `filter_for_freshest_data_xbrl(xbrl_table, primary_keys, compare_methods=False)`

Get most updated values for each XBRL context.

An XBRL context includes an entity ID, the time period the data applies to, and other dimensions such as utility type. Each context has its own ID, but they are frequently redefined with the same contents but different IDs - so we identify them by their actual content.

Each row in our SQLite database includes all the facts for one context/filing pair.

If one context is represented in multiple filings, we take the most recently-reported non-null value.

This means that if a utility reports a non-null value, then later either reports a null value for it or simply omits it from the report, we keep the old non-null value, which may be erroneous. This appears to be fairly rare, affecting \< 0.005% of reported values.

## `get_primary_key_raw_xbrl(sched_table_name, ferc_form, pudl_paths)`

Get the primary key for a raw XBRL table from the XBRL datapackage.

If the sched\_table\_name does not exist in the datapackage, an empty list will be returned. This is expected often because we attempt to grab both the instant and the duration raw tables, despite those not always existing in the original data.
