{{config(materialized='table')}}

select *,
    {{ dbt_utils.generate_surrogate_key(['icd9_code']) }} as icd9_surr_id,
    current_timestamp() as loaded_at
from {{ ref('stg_d_icd_diagnoses') }}
