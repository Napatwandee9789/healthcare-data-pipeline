{{ config(materialized='table') }}

with timestamp_array as (
    select ts
    from unnest(generate_timestamp_array(
        timestamp(current_date()), 
        timestamp_add(timestamp(current_date()), interval 1439 minute), 
        interval 1 minute
    )) as ts
),

time_array as (

    select extract(time from ts) as time
    from timestamp_array
),

calendar_time_base as (
    select

        cast(format_time('%H%M', time) as int64) as time_surr_id,
        time as full_time,
        extract(hour from time) as hour,
        extract(minute from time) as minute,
        
        case 
            when extract(hour from time) between 6 and 11 then 'Morning'
            when extract(hour from time) between 12 and 16 then 'Afternoon'
            when extract(hour from time) between 17 and 20 then 'Evening'
            else 'Night'
        end as time_of_day
    from time_array
)

select 
    -1 as time_surr_id, 
    cast(null as time) as full_time,
    cast(null as int64) as hour,
    cast(null as int64) as minute,
    'N/A' as time_of_day,
    current_timestamp() as loaded_at

union all 

select 
    time_surr_id,
    full_time,
    hour,
    minute,
    time_of_day,
    current_timestamp() as loaded_at
from calendar_time_base