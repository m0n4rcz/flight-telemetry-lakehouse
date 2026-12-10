select
    dbt_scd_id as aircraft_sk,
    icao24,
    registration,
    manufacturer,
    model,
    operator,
    operator_icao,
    owner,
    built_year,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    (dbt_valid_to is null) as is_current
from {{ ref('snap_aircraft') }}
