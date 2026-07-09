{{config(materialized='incremental',
    unique_key= 'diagnose_fact_id',
    incremental_strategy='merge',
    )}}

with diagnoses as (
    select *
    from {{ ref('stg_diagnoses_icd') }}
    {% if is_incremental() %}
      where updated_at > (select coalesce(max(updated_at), '1970-01-01 00:00:00') 
    from {{ this }})
    {% endif %}
)

select
    {{dbt_utils.generate_surrogate_key([
        'd.row_id',
    ])}} as diagnose_fact_id,
    {{dbt_utils.generate_surrogate_key([
        'a.adm_type',
       'a.insurance',
        'a.marital_status',
        'a.religion',
        'a.ethnicity'
    ])}} as adm_context_surr_id,
    p.patient_surr_id,
    d.adm_id,
    d.seq_num,
    d.icd9_code,
    d_icd.icd9_surr_id,
    d_icd.short_title,
    d.updated_at,
    current_timestamp() as loaded_at
from diagnoses d
inner join {{ ref('patients_dim') }} p
    on d.patient_id = p.patient_id
    and p.valid_to is null
inner join {{ ref('stg_admissions') }} a
    on d.adm_id = a.adm_id
inner join {{ ref('d_icd_diagnoses_dim') }} d_icd
    on d.icd9_code = d_icd.icd9_code

