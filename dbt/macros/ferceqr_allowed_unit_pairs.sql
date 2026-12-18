{# The (product_name, unit) pairs that the FERC EQR data dictionary and our
dimensional analysis allow, for use as the parent table of a foreign_key test with
group_by. ``unit_column`` is ``units`` or ``rate_units``.

The pairs are built from two seeds, which are the place to read and edit the rules:

* ``ferceqr_unit_classes`` says which class (energy, power, ...) each unit belongs to.
* ``ferceqr_product_unit_classes`` says which classes each product may use, or ``any``.

Only units in the data dictionary version that the field metadata accepts (v3.5) are
included. This is a macro, not a model, because dbt only builds the models downstream of
the sources it's asked to validate, and this relation depends on seeds alone.

The seeds are passed in as ``ref()``s, rather than called here, so that dbt sees the
dependency when it parses the test. For example::

    pk_table_name: >-
      {{ ferceqr_allowed_unit_pairs('rate_units',
      ref('ferceqr_product_unit_classes'), ref('ferceqr_unit_classes')) }} #}
{% macro ferceqr_allowed_unit_pairs(unit_column, product_classes_relation, unit_classes_relation) %}
(
    SELECT DISTINCT
        product_classes.product_name,
        unit_classes.unit
    FROM {{ product_classes_relation }} AS product_classes
    INNER JOIN {{ unit_classes_relation }} AS unit_classes
        ON
            unit_classes.unit_column = product_classes.unit_column
            AND unit_classes.dictionary_version = 'v3.5'
            AND (
                product_classes.allowed_unit_class = 'any'
                OR product_classes.allowed_unit_class = unit_classes.unit_class
            )
    WHERE product_classes.unit_column = '{{ unit_column }}'
)
{% endmacro %}
