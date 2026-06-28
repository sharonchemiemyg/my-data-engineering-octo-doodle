{{
  config(
    materialized = 'incremental',
    unique_key = 'surrogate_key',
  )
}}

with obs as (
    select * from {{ ref('silver_weather_observations') }}
    {% if is_incremental() %}
    where _loaded_at > (select max(_loaded_at) from {{ this }})
    {% endif %}
),

dates as (select * from {{ ref('dim_date') }}),

daily as (
    select
        observation_date,
        latitude,
        longitude,
        avg(temperature_celsius)           as avg_temp_celsius,
        min(temperature_celsius)           as min_temp_celsius,
        max(temperature_celsius)           as max_temp_celsius,
        sum(precipitation_mm)              as total_precipitation_mm,
        avg(windspeed_kmh)                 as avg_windspeed_kmh,
        max(windspeed_kmh)                 as max_windspeed_kmh,
        approx_most_frequent(wmo_weather_code, 1)[1]    as dominant_weather_code,
        approx_most_frequent(weather_description, 1)[1] as dominant_weather_description,
        count(*)                           as observation_count,
        max(_loaded_at)                    as _loaded_at
    from obs
    group by observation_date, latitude, longitude
)

select
    {{ dbt_utils.generate_surrogate_key(['observation_date', 'latitude', 'longitude']) }} as surrogate_key,
    d.date_key,
    daily.observation_date,
    daily.latitude,
    daily.longitude,
    daily.avg_temp_celsius,
    daily.min_temp_celsius,
    daily.max_temp_celsius,
    daily.total_precipitation_mm,
    daily.avg_windspeed_kmh,
    daily.max_windspeed_kmh,
    daily.dominant_weather_code,
    daily.dominant_weather_description,
    daily.observation_count,
    daily._loaded_at

from daily
left join dates d on d.full_date = daily.observation_date