{{
  config(
    materialized = 'incremental',
    unique_key = ['time', 'latitude', 'longitude'],
    on_schema_change = 'append_new_columns',
  )
}}

select
    cast(time as timestamp)        as observation_time,
    cast(latitude as double)       as latitude,
    cast(longitude as double)      as longitude,
    cast(temperature_2m as double) as temperature_celsius,
    cast(precipitation as double)  as precipitation_mm,
    cast(windspeed_10m as double)  as windspeed_kmh,
    cast(weathercode as integer)   as wmo_weather_code,
    _loaded_at,
    _source,
    _batch_id

from {{ source('bronze_raw', 'weather_forecast') }}

{% if is_incremental() %}
where _loaded_at > (select max(_loaded_at) from {{ this }})
{% endif %}