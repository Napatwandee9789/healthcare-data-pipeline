{{config(materialized='view')}}

with source_data as (
    select * from {{source('bq_raw_hospital', 'd_icd_diagnoses')}}
)

select
icd9_code,
short_title,
long_title
from source_data