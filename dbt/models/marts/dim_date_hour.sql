with all_hours as (
    select distinct date_trunc('hour', event_time) as hour_ts
    from {{ ref('stg_flight_states') }}
    where event_time is not null

    union

    select distinct date_trunc('hour', event_time) as hour_ts
    from {{ ref('stg_flight_alerts') }}
    where event_time is not null
)

select
    hour_ts as date_hour_key,
    cast(hour_ts as date) as flight_date,
    year(hour_ts) as year_num,
    month(hour_ts) as month_num,
    day(hour_ts) as day_num,
    hour(hour_ts) as hour_of_day,
    day_of_week(hour_ts) as day_of_week
from all_hours
