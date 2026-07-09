{{config(materialized='incremental',
    unique_key= 'adm_context_surr_id',
    incremental_strategy='merge'
   )}}

with adm_context as (
    select distinct adm_type, insurance, marital_status, religion, ethnicity
    from {{ ref('stg_admissions') }}
    {% if is_incremental() %}
      where stg_updated_at > (select coalesce(max(stg_updated_at), '1970-01-01 00:00:00') 
    from {{ this }}
)
    {% endif %}
)

select
    {{dbt_utils.generate_surrogate_key([
        'adm_type',
        'insurance',
        'marital_status',
        'religion',
        'ethnicity'
    ])}} as adm_context_surr_id,
    adm_type,
    insurance,
    marital_status,
    religion,
    ethnicity,
    current_timestamp() as loaded_at
from adm_context