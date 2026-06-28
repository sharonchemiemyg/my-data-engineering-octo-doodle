{{
  config(
    materialized = 'incremental',
    unique_key = ['rate_date', 'from_currency', 'to_currency'],
    on_schema_change = 'append_new_columns',
  )
}}

with raw as (
    select
        cast(date as date)  as rate_date,
        base                as from_currency,
        rates               as rates_json,
        _loaded_at,
        _source,
        _batch_id
    from {{ source('bronze_raw', 'exchange_rates') }}
    {% if is_incremental() %}
    where _loaded_at > (select max(_loaded_at) from {{ this }})
    {% endif %}
),

unpivoted as (
    select
        rate_date,
        from_currency,
        currency_code                              as to_currency,
        cast(rate_value as double)                 as rate,
        _loaded_at,
        _source,
        _batch_id
    from raw
    cross join unnest(
        cast(json_parse(rates_json) as map(varchar, double))
    ) as t(currency_code, rate_value)
)

select * from unpivoted