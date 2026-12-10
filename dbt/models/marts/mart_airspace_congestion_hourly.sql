with state_grid as (
    select
        date_trunc('hour', event_time) as date_hour_key,
        cast(floor(latitude / 2.0) * 2.0 as integer) as lat_grid,
        cast(floor(longitude / 2.0) * 2.0 as integer) as lon_grid,
        count(distinct icao24) as active_aircraft_count,
        count(*) as telemetry_events,
        round(avg(altitude_ft), 2) as avg_altitude_ft,
        round(avg(speed_knots), 2) as avg_speed_knots
    from {{ ref('stg_flight_states') }}
    where event_time is not null
    group by 1, 2, 3
),

alert_grid as (
    select
        date_trunc('hour', event_time) as date_hour_key,
        cast(floor(latitude / 2.0) * 2.0 as integer) as lat_grid,
        cast(floor(longitude / 2.0) * 2.0 as integer) as lon_grid,
        count(*) as total_alerts,
        sum(case when alert_type = 'EMERGENCY_SQUAWK' then 1 else 0 end) as emergency_squawk_count,
        sum(case when alert_type = 'RAPID_DESCENT' then 1 else 0 end) as rapid_descent_count,
        sum(case when alert_type = 'HOLDING_PATTERN' then 1 else 0 end) as holding_pattern_count
    from {{ ref('stg_flight_alerts') }}
    where event_time is not null
    group by 1, 2, 3
)

select
    s.date_hour_key,
    s.lat_grid,
    s.lon_grid,
    s.active_aircraft_count,
    s.telemetry_events,
    s.avg_altitude_ft,
    s.avg_speed_knots,
    coalesce(a.total_alerts, 0) as total_alerts,
    coalesce(a.emergency_squawk_count, 0) as emergency_squawk_count,
    coalesce(a.rapid_descent_count, 0) as rapid_descent_count,
    coalesce(a.holding_pattern_count, 0) as holding_pattern_count
from state_grid as s
left join alert_grid as a
    on s.date_hour_key = a.date_hour_key
    and s.lat_grid = a.lat_grid
    and s.lon_grid = a.lon_grid
