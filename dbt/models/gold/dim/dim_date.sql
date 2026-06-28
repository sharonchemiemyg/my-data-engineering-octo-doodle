{{
  config(materialized = 'table')
}}

with date_spine as (
    {{ dbt_utils.date_spine(
        datepart    = "day",
        start_date  = "cast('2020-01-01' as date)",
        end_date    = "cast('2030-12-31' as date)"
    ) }}
),

final as (
    select
        cast(date_day as integer format 'YYYYMMDD')   as date_key,
        date_day                                        as full_date,
        year(date_day)                                 as year,
        quarter(date_day)                              as quarter,
        month(date_day)                                as month,
        format_datetime(date_day, 'MMMM')             as month_name,
        format_datetime(date_day, 'MMM')               as month_name_short,
        day(date_day)                                  as day_of_month,
        day_of_week(date_day)                          as day_of_week,
        format_datetime(date_day, 'EEEE')             as day_name,
        format_datetime(date_day, 'EEE')               as day_name_short,
        week(date_day)                                 as week_of_year,
        day_of_year(date_day)                          as day_of_year,
        case when day_of_week(date_day) in (6, 7) then true else false end as is_weekend,
        concat(cast(year(date_day) as varchar), '-Q', cast(quarter(date_day) as varchar)) as year_quarter,
        concat(cast(year(date_day) as varchar), '-W', lpad(cast(week(date_day) as varchar), 2, '0')) as year_week
    from date_spine
)

select * from final