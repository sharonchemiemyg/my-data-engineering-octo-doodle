{% test volume_anomaly(model, column_name, date_column, lookback_days=7, threshold_pct=50) %}

with daily_counts as (
    select
        {{ date_column }}            as metric_date,
        count({{ column_name }})     as row_count
    from {{ model }}
    where {{ date_column }} >= current_date - interval '{{ lookback_days + 1 }}' day
    group by 1
),

rolling as (
    select
        metric_date,
        row_count,
        avg(row_count) over (
            order by metric_date
            rows between {{ lookback_days }} preceding and 1 preceding
        ) as rolling_avg
    from daily_counts
),

today as (
    select *
    from rolling
    where metric_date = current_date - interval '1' day
)

select *
from today
where rolling_avg is not null
  and abs(row_count - rolling_avg) / nullif(rolling_avg, 0) * 100 > {{ threshold_pct }}

{% endtest %}