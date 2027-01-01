# `pudl.validate`

PUDL data validation tooling.

This subpackage provides a home for all PUDL data validation logic, organized by validation framework and approach:

- [`pudl.validate.dbt`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/validate/dbt.html#pudl.validate.dbt>) -- wrappers around dbt invocations for custom behavior
- [`pudl.validate.quality`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/validate/quality.html#pudl.validate.quality>) -- bespoke data quality checking utilities

Submodules are exported here so callers can use the namespace-qualified idiom:

```python
from pudl.validate import quality as pv
pv.no_null_rows(df)
```
