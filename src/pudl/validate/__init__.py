"""PUDL data validation tooling.

This subpackage provides a home for all PUDL data validation logic, organized by
validation framework and approach:

* :mod:`pudl.validate.dbt` -- wrappers around dbt invocations for custom behavior
* :mod:`pudl.validate.distribution_summaries` -- what's in the parts of a distribution
* :mod:`pudl.validate.distributions` -- distributions of values, and their statistics
* :mod:`pudl.validate.quality` -- bespoke data quality checking utilities
* :mod:`pudl.validate.quantile_checks` -- whether limits on some quantiles would work well
* :mod:`pudl.validate.quantile_drafts` -- unsaved changes to quantile constraints
* :mod:`pudl.validate.quantile_generation` -- how quantile constraints were generated
* :mod:`pudl.validate.quantile_mistakes` -- how common mistakes can be before tests fail
* :mod:`pudl.validate.quantile_review` -- a report for choosing quantile constraints
* :mod:`pudl.validate.quantile_suggestions` -- limits that allow for normal variation
* :mod:`pudl.validate.quantile_tests` -- how quantile tests are defined in our dbt schemas
* :mod:`pudl.validate.table_context` -- which columns of a table matter, and what they mean

Submodules are exported here so callers can use the namespace-qualified idiom::

    from pudl.validate import quality as pv
    pv.no_null_rows(df)
"""
