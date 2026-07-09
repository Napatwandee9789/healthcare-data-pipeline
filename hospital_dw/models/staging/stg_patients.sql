{{ config(
    materialized='incremental',
    unique_key='patient_id',
    incremental_strategy='merge',
    merge_update_columns = ['expire_flag', 'updated_at', 'stg_updated_at'],
    partition_by={
        "field": "stg_updated_at",
        "data_type": "timestamp"
    } 
) }}

with source_data as (
    select * from {{ source('bq_raw_hospital', 'patients') }}
    {% if is_incremental() %}
      where updated_at > (select coalesce(max(updated_at), '1970-01-01 00:00:00') 
    from {{ this }}
)
    {% endif %}
),

deduped as (
    select 
        *,
        row_number() over (partition by subject_id order by updated_at desc) as rn
    from source_data
)

select
    subject_id as patient_id,
    gender,
    dob as date_of_birth,
    expire_flag,
    updated_at,
    updated_at as stg_updated_at
from deduped
where rn = 1 