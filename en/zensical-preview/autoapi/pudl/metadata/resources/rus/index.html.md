# `pudl.metadata.resources.rus`

Table definitions for the RUS tables.

## `RESOURCE_METADATA = {'core_rus__codes_investment_types': {'description': {'additional_summary_text': 'investment types.'}, 'schema': {'fields': ['code', 'description'], 'primary_key': ['code'], 'foreign_key_rules': {'fields': [['investment_type_code']]}}, 'encoder': CODE_METADATA['core_rus__codes_investment_types'], 'field_namespace': 'rus', 'sources': ['rus7', 'rus12'], 'etl_group': 'static_rus'}, 'core_rus__codes_fuel_types': {'description': {'additional_summary_text': 'fuel types in RUS.'}, 'schema': {'fields': ['code', 'description'], 'primary_key': ['code'], 'foreign_key_rules': {'fields': [['fuel_type_code']]}}, 'encoder': CODE_METADATA['core_rus__codes_fuel_types'], 'field_namespace': 'rus', 'sources': ['rus7', 'rus12'], 'etl_group': 'static_rus'}}`
