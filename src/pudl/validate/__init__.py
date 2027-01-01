"""PUDL data validation tooling.

This subpackage provides a home for all PUDL data validation logic, organized by
validation framework and approach:

* [`pudl.validate.dbt`][] -- wrappers around dbt invocations for custom behavior
* [`pudl.validate.quality`][] -- bespoke data quality checking utilities

Submodules are exported here so callers can use the namespace-qualified idiom:

```python
from pudl.validate import quality as pv
pv.no_null_rows(df)
```
"""
