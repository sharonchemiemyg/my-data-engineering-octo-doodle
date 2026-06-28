{{
  config(materialized = 'table')
}}

with repos as (
    select distinct
        repo_name,
        repo_id,
        repo_owner,
        repo_slug
    from {{ ref('silver_github_events') }}
    where repo_name is not null
)

select
    {{ dbt_utils.generate_surrogate_key(['repo_name']) }} as repository_key,
    repo_id         as github_repo_id,
    repo_name,
    repo_owner,
    repo_slug,
    concat('https://github.com/', repo_name) as repo_url
from repos