{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='segment_id'
    )
}}

with filtered_states as (
    select
        icao24,
        callsign,
        origin_country,
        event_time,
        latitude,
        longitude,
        altitude_ft,
        speed_knots,
        on_ground
    from {{ ref('stg_flight_states') }}
    where event_time is not null
    {% if is_incremental() %}
      and event_time >= (
          select coalesce(max(segment_end_ts) - interval '2' hour, timestamp '1970-01-01 00:00:00')
          from {{ this }}
      )
    {% endif %}
),

ordered_states as (
    select
        *,
        lag(event_time) over (
            partition by icao24, callsign
            order by event_time
        ) as prev_event_time,
        lag(on_ground) over (
            partition by icao24, callsign
            order by event_time
        ) as prev_on_ground,
        lag(latitude) over (
            partition by icao24, callsign
            order by event_time
        ) as prev_lat,
        lag(longitude) over (
            partition by icao24, callsign
            order by event_time
        ) as prev_lon
    from filtered_states
),

session_flags as (
    select
        *,
        case
            when prev_event_time is null then 1
            when date_diff('second', prev_event_time, event_time) > 1800 then 1
            when on_ground <> prev_on_ground then 1
            else 0
        end as is_new_segment
    from ordered_states
),

sessionized as (
    select
        *,
        sum(is_new_segment) over (
            partition by icao24, callsign
            order by event_time
            rows between unbounded preceding and current row
        ) as segment_seq,
        case
            when prev_lat is null or prev_lon is null then 0.0
            when is_new_segment = 1 then 0.0
            else 2.0 * 6371.0 * asin(
                least(
                    1.0,
                    sqrt(
                        power(sin(radians(latitude - prev_lat) / 2.0), 2)
                        + cos(radians(prev_lat))
                        * cos(radians(latitude))
                        * power(sin(radians(longitude - prev_lon) / 2.0), 2)
                    )
                )
            )
        end as step_distance_km
    from session_flags
)

select
    to_hex(
        md5(
            to_utf8(
                concat(
                    icao24,
                    '|',
                    callsign,
                    '|',
                    cast(min(event_time) as varchar)
                )
            )
        )
    ) as segment_id,
    icao24,
    callsign,
    max(origin_country) as origin_country,
    min(event_time) as segment_start_ts,
    max(event_time) as segment_end_ts,
    date_trunc('hour', min(event_time)) as date_hour_key,
    round(cast(date_diff('second', min(event_time), max(event_time)) as double) / 60.0, 2)
        as duration_minutes,
    count(*) as telemetry_points,
    round(sum(step_distance_km), 2) as total_distance_km,
    round(max(altitude_ft), 2) as max_altitude_ft,
    round(avg(speed_knots), 2) as avg_speed_knots,
    bool_or(on_ground) as touched_ground
from sessionized
group by icao24, callsign, segment_seq
