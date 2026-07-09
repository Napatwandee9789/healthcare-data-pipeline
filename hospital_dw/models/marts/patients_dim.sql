{{ config(
    materialized='incremental',
    unique_key='patient_surr_id',
    incremental_strategy='merge',
) }}

select
    {{dbt_utils.generate_surrogate_key([
        'patient_id',
        'dbt_valid_from'
    ])}} as patient_surr_id,
    patient_id,
    gender,
    date_of_birth,
    expire_flag,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    current_timestamp() as loaded_at
from {{ ref('patient_snapshot') }}

{% if is_incremental() %}
  where dbt_updated_at > (select coalesce(max(loaded_at), '1970-01-01 00:00:00') 
    from {{ this }}
)
{% endif %}

