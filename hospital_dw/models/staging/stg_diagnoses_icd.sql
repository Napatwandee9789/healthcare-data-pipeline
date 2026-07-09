{{config(materialized='view')}}

with source_data as (
    select * from {{source('bq_raw_hospital', 'diagnoses_icd')}}
)

select
row_id,
subject_id as patient_id,
hadm_id as adm_id,
seq_num,
icd9_code,
updated_at
from source_data