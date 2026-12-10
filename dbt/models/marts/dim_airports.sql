select
    iata_code,
    icao_code,
    airport_name,
    city,
    country,
    latitude,
    longitude,
    timezone,
    loaded_at
from {{ ref('stg_airports') }}
