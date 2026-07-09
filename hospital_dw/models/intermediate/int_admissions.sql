{{config(materialized='view', tags=['admissions'])}}

select *,
CAST(TIME_DIFF(disch_time, admit_time, MINUTE) as float64) / 60 as los_hospital,
CAST(TIME_DIFF(er_out_time, er_in_time, MINUTE) as float64) / 60 as hrs_in_er,
CAST(TIME_DIFF(death_time, admit_time, MINUTE) as float64) / 60 as hrs_adm_to_death,
CAST(TIME_DIFF(er_in_time, admit_time, MINUTE) as float64) / 60 as hrs_adm_to_er


from {{ ref('stg_admissions') }}