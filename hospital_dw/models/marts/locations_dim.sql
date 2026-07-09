{{ config(
    materialized='incremental',
    unique_key='location_surr_id',
    incremental_strategy='merge',
   
) }}

with admit_locations as (
    select distinct admit_location as location_name
    from {{ ref('stg_admissions') }}
    {% if is_incremental() %}
      where updated_at > timestamp_sub(current_timestamp(), interval 2 day)
    {% endif %}
),

disch_locations as (
    select distinct disch_location as location_name
    from {{ ref('stg_admissions') }}
    {% if is_incremental() %}
      where updated_at > timestamp_sub(current_timestamp(), interval 2 day)
    {% endif %}
),

all_locations as (
    select location_name from admit_locations
    union distinct
    select location_name from disch_locations
)

select
    case 
        when location_name is null then '-1'
        else {{ dbt_utils.generate_surrogate_key(['location_name']) }}
    end as location_surr_id,
    coalesce(location_name, 'N/A') as location_name,
    current_timestamp() as loaded_at

from all_locations