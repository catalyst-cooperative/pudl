# Frictionless Data Package v2 profile

`datapackage_v2_profile.json` is an unmodified copy of
<https://datapackage.org/profiles/2.0/datapackage.json>, the JSON Schema (draft-07)
for a Data Package descriptor. It is self-contained: it has no `$ref`s, and it inlines
the Data Resource, Table Schema, and Table Dialect profiles, so validating a
descriptor against it also validates every resource, schema, field, key, and dialect
in the package.

It is vendored because `frictionless.Package.metadata_validate()` checks against
Frictionless's own bundled profile, which is more permissive than the standard (for
example it accepts `"primaryKey": []`), and fetching the official profile at check
time would make the descriptor asset checks depend on the network.

The profile is published by the Frictionless Data project under the Unlicense. To
update it, download the file again from the URL above and replace this copy.
