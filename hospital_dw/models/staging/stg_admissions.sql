{{ config(
    materialized='incremental',
    unique_key='adm_id',
    incremental_strategy='merge',
    partition_by={
        "field": "stg_updated_at",
        "data_type": "timestamp"
    },
    cluster_by=['adm_id'] 
) }}

with source_data as (
    select * from {{ source('bq_raw_hospital', 'admissions') }}
    {% if is_incremental() %}
      where updated_at > (select coalesce(max(updated_at), '1970-01-01 00:00:00') 
    from {{ this }}
)
    {% endif %}
),

deduped as (
    select 
        *,
        row_number() over (partition by hadm_id order by updated_at desc) as rn
    from source_data
)

select 
    hadm_id as adm_id,
    subject_id as patient_id,
    DATE(admittime) as admit_date,
    DATE(dischtime) as disch_date,
    DATE(deathtime) as death_date,
    DATE(edregtime) as er_in_date,
    DATE(edouttime) as er_out_date,
    TIME(admittime) as admit_time,
    TIME(dischtime) as disch_time,
    TIME(deathtime) as death_time,
    TIME(edregtime) as er_in_time,
    TIME(edouttime) as er_out_time,
    admission_location as admit_location,
    discharge_location as disch_location,
    admission_type as adm_type,
    insurance,
    marital_status,
    religion,
    ethnicity,
    hospital_expire_flag,
    updated_at,
    updated_at as stg_updated_at

from deduped
where rn = 1 