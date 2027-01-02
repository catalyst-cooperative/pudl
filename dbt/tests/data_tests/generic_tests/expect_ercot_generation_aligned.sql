{% test expect_ercot_generation_aligned(model) %}
{{ config(enabled=(target.name == 'etl-full')) }}

-- The fast ETL does not include overlapping CEMS and EIA-930 years.
with cems_generation as (
    select operating_datetime_utc as t, sum(gross_load_mw) as mw
    from {{ source('pudl', 'core_epacems__hourly_emissions') }}
    where year = 2022 and state = 'TX'
        and plant_id_eia in (
            select plant_id_eia from {{ source('pudl', 'out_eia__yearly_plants') }}
            where year(report_date) = 2022 and balancing_authority_code_eia = 'ERCO'
        )
    group by t
), eia_generation as (
    select datetime_utc as t, sum(net_generation_reported_mwh) as mwh
    from {{ model }}
    where balancing_authority_code_eia = 'ERCO'
        and generation_energy_source in ('gas', 'coal')
        and datetime_utc >= timestamp '2021-12-31'
        and datetime_utc < timestamp '2023-01-03'
    group by t
)
select * from ({{ compare_hourly_generation('cems_generation', 'eia_generation', 8000) }})
{% endtest %}
