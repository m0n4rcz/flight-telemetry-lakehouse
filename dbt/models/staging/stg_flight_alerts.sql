select
    alert_id,
    lower(trim(icao24)) as icao24,
    coalesce(nullif(upper(trim(callsign)), ''), 'UNKNOWN') as callsign,
    alert_type,
    severity,
    description,
    latitude,
    longitude,
    altitude_ft,
    vertical_rate,
    squawk,
    event_time,
    alert_ts
from {{ source('silver', 'flight_alerts') }}
