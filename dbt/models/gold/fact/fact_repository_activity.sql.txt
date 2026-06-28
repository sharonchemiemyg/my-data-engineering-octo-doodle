{{
  config(
    materialized = 'incremental',
    unique_key = 'surrogate_key',
  )
}}

with events as (
    select * from {{ ref('silver_github_events') }}
    {% if is_incremental() %}
    where _loaded_at > (select max(_loaded_at) from {{ this }})
    {% endif %}
),

dates  as (select * from {{ ref('dim_date') }}),
repos  as (select * from {{ ref('dim_repository') }}),

daily as (
    select
        event_date,
        repo_name,
        count(*)                                          as total_events,
        count(case when event_category = 'commit'       then 1 end) as push_events,
        sum(coalesce(commit_count, 0))                    as total_commits,
        count(case when event_category = 'pull_request' then 1 end) as pr_events,
        count(case when event_category = 'issue'        then 1 end) as issue_events,
        count(case when event_category = 'star'         then 1 end) as star_events,
        count(case when event_category = 'fork'         then 1 end) as fork_events,
        count(case when event_category = 'comment'      then 1 end) as comment_events,
        count(distinct actor_login)                       as unique_contributors,
        max(_loaded_at)                                   as _loaded_at
    from events
    group by event_date, repo_name
)

select
    {{ dbt_utils.generate_surrogate_key(['event_date', 'repo_name']) }} as surrogate_key,
    d.date_key,
    r.repository_key,
    daily.event_date,
    daily.repo_name,
    daily.total_events,
    daily.push_events,
    daily.total_commits,
    daily.pr_events,
    daily.issue_events,
    daily.star_events,
    daily.fork_events,
    daily.comment_events,
    daily.unique_contributors,
    daily._loaded_at

from daily
left join dates d on d.full_date = daily.event_date
left join repos r on r.repo_name = daily.repo_name