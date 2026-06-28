{{
  config(
    materialized = 'incremental',
    unique_key = ['event_id'],
    on_schema_change = 'append_new_columns',
  )
}}

select
    id                                       as event_id,
    type                                     as event_type,
    cast(created_at as timestamp)            as created_at,
    json_extract_scalar(actor,   '$.login')  as actor_login,
    json_extract_scalar(actor,   '$.id')     as actor_id,
    json_extract_scalar(repo,    '$.name')   as repo_name,
    json_extract_scalar(repo,    '$.id')     as repo_id,
    _pp_owner                                as repo_owner,
    _pp_repo                                 as repo_slug,
    payload                                  as event_payload_raw,
    _loaded_at,
    _source,
    _batch_id

from {{ source('bronze_raw', 'github_repo_events') }}

{% if is_incremental() %}
where _loaded_at > (select max(_loaded_at) from {{ this }})
{% endif %}