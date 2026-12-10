with current_aircraft as (
    select
        icao24,
        operator,
        operator_icao
    from {{ ref('dim_aircraft') }}
    where is_current = true
),

daily_segments as (
    select
        cast(segment_start_ts as date) as flight_date,
        coalesce(ac.operator, 'Unknown Operator') as operator,
        coalesce(ac.operator_icao, 'UNK') as operator_icao,
        count(distinct seg.icao24) as active_aircraft_count,
        count(*) as total_segments,
        round(sum(seg.total_distance_km), 2) as total_distance_km,
        round(avg(seg.max_altitude_ft), 2) as avg_max_altitude_ft
    from {{ ref('fct_flight_segments') }} as seg
    left join current_aircraft as ac
        on seg.icao24 = ac.icao24
    group by 1, 2, 3
),

daily_alerts as (
    select
        cast(al.event_time as date) as flight_date,
        coalesce(ac.operator, 'Unknown Operator') as operator,
        coalesce(ac.operator_icao, 'UNK') as operator_icao,
        count(*) as alert_count
    from {{ ref('stg_flight_alerts') }} as al
    left join current_aircraft as ac
        on al.icao24 = ac.icao24
    group by 1, 2, 3
)

select
    s.flight_date,
    s.operator,
    s.operator_icao,
    s.active_aircraft_count,
    s.total_segments,
    s.total_distance_km,
    s.avg_max_altitude_ft,
    coalesce(a.alert_count, 0) as alert_count,
    round(
        100.0 * cast(coalesce(a.alert_count, 0) as double) / nullif(s.total_segments, 0),
        2
    ) as alerts_per_100_segments
from daily_segments as s
left join daily_alerts as a
    on s.flight_date = a.flight_date
    and s.operator = a.operator
    and s.operator_icao = a.operator_icao
