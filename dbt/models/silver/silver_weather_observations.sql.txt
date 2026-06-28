{{
  config(
    materialized = 'incremental',
    unique_key = 'surrogate_key',
  )
}}

with source as (
    select * from {{ ref('bronze_weather_forecast') }}
    {% if is_incremental() %}
    where _loaded_at > (select max(_loaded_at) from {{ this }})
    {% endif %}
),

wmo_codes as (
    select *
    from (values
        (0,  'Clear sky'),
        (1,  'Mainly clear'),   (2, 'Partly cloudy'),  (3, 'Overcast'),
        (45, 'Fog'),            (48, 'Depositing rime fog'),
        (51, 'Light drizzle'),  (53, 'Moderate drizzle'), (55, 'Dense drizzle'),
        (61, 'Slight rain'),    (63, 'Moderate rain'),    (65, 'Heavy rain'),
        (71, 'Slight snow'),    (73, 'Moderate snow'),    (75, 'Heavy snow'),
        (80, 'Slight showers'),(81, 'Moderate showers'), (82, 'Violent showers'),
        (95, 'Thunderstorm'),   (96, 'Thunderstorm with hail')
    ) as t(code, description)
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['observation_time', 'latitude', 'longitude']) }} as surrogate_key,
        observation_time,
        date_trunc('day', observation_time) as observation_date,
        date_trunc('hour', observation_time) as observation_hour,
        latitude,
        longitude,
        temperature_celsius,
        precipitation_mm,
        windspeed_kmh,
        wmo_weather_code,
        coalesce(w.description, 'Unknown') as weather_description,
        case
            when temperature_celsius < 0   then 'freezing'
            when temperature_celsius < 10  then 'cold'
            when temperature_celsius < 20  then 'mild'
            when temperature_celsius < 30  then 'warm'
            else 'hot'
        end as temperature_band,
        _loaded_at,
        _batch_id
    from source s
    left join wmo_codes w on w.code = s.wmo_weather_code
    where observation_time is not null
)

select * from final