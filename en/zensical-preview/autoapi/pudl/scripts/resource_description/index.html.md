# `pudl.scripts.resource_description`

Tiny CLI for showing table descriptions without building the full docs.

## `main(ctx, name)`

Compute and display the description components for a resource.

These components are used to build the full resource description which goes into the data dictionary, datapackage, and other downstream applications.

Useful when adding a new table, if you have the top-level structure installed in [`pudl.metadata.resources`](<https://docs.catalyst.coop/pudl/en/zensical-preview/autoapi/pudl/metadata/resources/index.html#pudl.metadata.resources>) but don't yet have public documentation written.
