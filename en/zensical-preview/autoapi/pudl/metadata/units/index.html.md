# `pudl.metadata.units`

PUDL unit registry built on top of Pint's default registry.

Extends Pint with energy-industry units (MMBtu, Mcf, MMcf, TBtu), reactive power (VAr), and a currency dimension (USD). All PUDL code that needs to parse or validate unit strings should import PUDL\_UNIT\_REGISTRY from here rather than constructing a bare UnitRegistry.

Unit strings used in field metadata follow Pint expression syntax with a slash-with-spaces convention for compound units, e.g. `MMBtu / MWh`, `USD / MWh`, `short_ton / hour`.

## `PUDL_UNIT_DEFINITIONS = ['MMBtu = 1e6 * BTU = MMBTU', 'Mcf = 1000 * cubic_foot', 'MMcf = 1e6 * cubic_foot', 'TBtu = 1e12 * BTU', 'VAr = watt = volt_ampere_reactive', 'MVAr = 1e6 * VAr', 'USD = [currency]']`

## `PUDL_UNIT_REGISTRY = pint.UnitRegistry()`

## `unit_registry_to_frictionless()`

Return a JSON-serializable dict describing PUDL's custom unit definitions.

The returned dict is suitable for embedding as `unit_registry` in a Frictionless datapackage descriptor. Consumers can reconstruct the registry by calling `pint.UnitRegistry().define(unit_def)` for each definition string.
