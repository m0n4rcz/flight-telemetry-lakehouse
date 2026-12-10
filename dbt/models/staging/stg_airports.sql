select
    upper(trim(iata_code)) as iata_code,
    upper(trim(icao_code)) as icao_code,
    trim(airport_name) as airport_name,
    trim(city) as city,
    trim(country) as country,
    cast(latitude as double) as latitude,
    cast(longitude as double) as longitude,
    trim(timezone) as timezone,
    loaded_at
from {{ source('bronze', 'ref_airports') }}
