{% test expect_crosswalk_matches_seed(model, seed_name, report_year, max_mismatches) %}
with new_crosswalk as (
    select
        plant_id_epa,
        emissions_unit_id_epa,
        generator_id_epa,
        plant_id_eia,
        boiler_id,
        generator_id
    from {{ model }}
    where report_year = {{ report_year }}
),
old_crosswalk as (
    select
        plant_id_epa,
        emissions_unit_id_epa,
        generator_id_epa,
        plant_id_eia,
        boiler_id,
        generator_id
    from {{ ref(seed_name) }}
    where coalesce(match_type_gen, '') not like '%Manual%'
      and coalesce(match_type_boiler, '') not like '%Manual%'
      and (plant_id_epa, emissions_unit_id_epa) in (
          select plant_id_epa, emissions_unit_id_epa from new_crosswalk
      )
),
only_new as (
    select * from new_crosswalk
    except
    select * from old_crosswalk
),
only_old as (
    select * from old_crosswalk
    except
    select * from new_crosswalk
),
mismatches as (
    select * from only_new
    union all
    select * from only_old
)
select * from mismatches
where (select count(*) from mismatches) > {{ max_mismatches }}
{% endtest %}
