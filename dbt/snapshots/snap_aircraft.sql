{% snapshot snap_aircraft %}

{{
    config(
        target_schema='silver',
        unique_key='icao24',
        strategy='check',
        check_cols=['operator', 'operator_icao', 'owner', 'registration'],
    )
}}

select
    lower(trim(icao24)) as icao24,
    trim(registration) as registration,
    trim(manufacturer) as manufacturer,
    trim(model) as model,
    trim(operator) as operator,
    upper(trim(operator_icao)) as operator_icao,
    trim(owner) as owner,
    cast(built_year as integer) as built_year,
    loaded_at
from {{ source('bronze', 'ref_aircraft') }}

{% endsnapshot %}
