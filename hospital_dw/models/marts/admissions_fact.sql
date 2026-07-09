{{ config(
    materialized='incremental',
    unique_key='adm_fact_id',
    incremental_strategy='merge'
) }}

with date_dim as (
    select date_surr_id, full_date from {{ ref('date_dim') }}
),

time_dim as (
    select time_surr_id, full_time from {{ ref('time_dim') }}
),

locations_dim as (
    select location_surr_id, location_name from {{ ref('locations_dim') }}
)

select
    {{dbt_utils.generate_surrogate_key([
        'a.adm_id',
    ])}} as adm_fact_id,
    a.adm_id,
    
    {{dbt_utils.generate_surrogate_key([
        'a.adm_type',
        'a.insurance',
        'a.marital_status',
        'a.religion',
        'a.ethnicity'
    ])}} as adm_context_surr_id,
    
    p.patient_surr_id,

    coalesce(d_admit.date_surr_id, -1) as admit_date_surr_id,
    coalesce(d_disch.date_surr_id, -1) as disch_date_surr_id,
    coalesce(d_death.date_surr_id, -1) as death_date_surr_id,
    coalesce(d_erin.date_surr_id, -1) as er_in_date_surr_id,
    coalesce(d_erout.date_surr_id, -1) as er_out_date_surr_id,
    
    coalesce(t_admit.time_surr_id, -1) as admit_time_surr_id,
    coalesce(t_disch.time_surr_id, -1) as disch_time_surr_id,
    coalesce(t_death.time_surr_id, -1) as death_time_surr_id,
    coalesce(t_erin.time_surr_id, -1) as er_in_time_surr_id,
    coalesce(t_erout.time_surr_id, -1) as er_out_time_surr_id,
    
    coalesce(l_admit.location_surr_id, "-1") as admit_location_surr_id,
    coalesce(l_disch.location_surr_id, "-1") as disch_location_surr_id,
    
    a.los_hospital,
    a.hrs_adm_to_death,
    a.hrs_adm_to_er,
    a.hrs_in_er,
    a.hospital_expire_flag,
    a.stg_updated_at,
    current_timestamp() as last_updated_at,

from {{ ref('int_admissions') }} a

inner join {{ ref('patients_dim') }} p
    on a.patient_id = p.patient_id
    and p.valid_to is null

left join date_dim d_admit on d_admit.full_date = a.admit_date
left join date_dim d_disch on d_disch.full_date = a.disch_date
left join date_dim d_death on d_death.full_date = a.death_date
left join date_dim d_erin  on d_erin.full_date  = a.er_in_date
left join date_dim d_erout on d_erout.full_date = a.er_out_date

left join time_dim t_admit on t_admit.full_time = a.admit_time
left join time_dim t_disch on t_disch.full_time = a.disch_time
left join time_dim t_death on t_death.full_time = a.death_time
left join time_dim t_erin  on t_erin.full_time  = a.er_in_time
left join time_dim t_erout on t_erout.full_time = a.er_out_time

left join locations_dim l_admit on l_admit.location_name = a.admit_location
left join locations_dim l_disch on l_disch.location_name = a.disch_location


{% if is_incremental() %}
where a.stg_updated_at > (
    select coalesce(max(stg_updated_at), '1970-01-01 00:00:00') 
    from {{ this }}
)
{% endif %}