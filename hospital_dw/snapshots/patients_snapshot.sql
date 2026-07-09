-- BigQuery จะสร้างตาราง snapshot จริงเพื่อไว้เปรียบเทียบข้อมูลย้อนหลัง (SCD Type 2) ให้เราเอาไปทำ Data Mart ต่อได้
{% snapshot patient_snapshot %}

{{
    config(
        
        unique_key='patient_id',
        strategy='check',
        check_cols=['expire_flag'],
        invalidate_hard_deletes=False
        
    )
}}

select
    patient_id,
    gender,
    date_of_birth,
    expire_flag,
    updated_at,
    stg_updated_at
    
from {{ ref('stg_patients') }}
where stg_updated_at > timestamp_sub(current_timestamp(), interval 7 day)

{% endsnapshot %}

