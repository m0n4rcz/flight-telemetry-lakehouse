-- Singular data quality test ensuring physical telemetry bounds in Gold segments
select
    segment_id,
    icao24,
    max_altitude_ft,
    avg_speed_knots,
    duration_minutes
from {{ ref('fct_flight_segments') }}
where max_altitude_ft > 60000
   or avg_speed_knots < 0
   or duration_minutes < 0
