{{
  config(
    materialized = 'incremental',
    unique_key = 'event_id',
  )
}}

with source as (
    select * from {{ ref('bronze_github_events') }}
    {% if is_incremental() %}
    where _loaded_at > (select max(_loaded_at) from {{ this }})
    {% endif %}
),

final as (
    select
        event_id,
        event_type,
        created_at,
        date_trunc('day',  created_at) as event_date,
        date_trunc('week', created_at) as event_week,
        actor_login,
        actor_id,
        repo_name,
        repo_id,
        repo_owner,
        repo_slug,
        case event_type
            when 'PushEvent'              then 'commit'
            when 'PullRequestEvent'       then 'pull_request'
            when 'IssuesEvent'            then 'issue'
            when 'IssueCommentEvent'      then 'comment'
            when 'WatchEvent'             then 'star'
            when 'ForkEvent'              then 'fork'
            when 'CreateEvent'            then 'create'
            when 'DeleteEvent'            then 'delete'
            when 'ReleaseEvent'           then 'release'
            else 'other'
        end as event_category,
        case when event_type = 'PushEvent'
            then cast(json_extract_scalar(event_payload_raw, '$.size') as integer)
            else null
        end as commit_count,
        _loaded_at,
        _batch_id
    from source
    where event_id is not null
)

select * from final