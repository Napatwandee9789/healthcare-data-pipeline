{{ config(materialized='table') }}

with date_array as (
    select date
    from unnest(generate_date_array('2000-01-01', '2500-12-31', interval 1 day)) as date
),

calendar_base as (
    select
        cast(format_date('%Y%m%d', date) as int64) as date_surr_id,
        date as full_date,
        extract(year from date) as year,
        extract(quarter from date) as quarter,
        extract(month from date) as month,
        format_date('%B', date) as month_name,
        extract(day from date) as day,
        extract(dayofweek from date) as day_of_week,
        format_date('%A', date) as day_name,
        case when extract(dayofweek from date) in (1, 7) then true else false end as is_weekend
    from date_array
)

select 
    -1 as date_surr_id,
    cast(null as date) as full_date,
    cast(null as int64) as year,
    cast(null as int64) as quarter,
    cast(null as int64) as month,
    'N/A' as month_name,
    cast(null as int64) as day,
    cast(null as int64) as day_of_week,
    'N/A' as day_name,
    false as is_weekend,
    current_timestamp() as loaded_at

union all

select *,
current_timestamp() as loaded_at
from calendar_base