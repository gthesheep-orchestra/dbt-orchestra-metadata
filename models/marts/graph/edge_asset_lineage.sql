{{
    config(
        enabled=var('create_context_graph', false),
        materialized='table',
        post_hook="{{ create_orchestra_context_graph(this) }}"
    )
}}

-- One row per asset -> asset dependency, resolved from dim_assets' upstream
-- external_ids to asset_ids within the same account. BigQuery only
-- (json_value_array), like the graph it feeds.

with assets as (

    select asset_id, account_id, external_id, upstream_dependencies
    from {{ ref('dim_assets') }}

),

asset_keys as (

    select account_id, external_id, min(asset_id) as asset_id
    from assets
    group by 1, 2

),

dependencies as (

    select
        assets.asset_id as downstream_asset_id,
        assets.account_id,
        upstream_external_id
    from assets
    cross join unnest(json_value_array(assets.upstream_dependencies)) as upstream_external_id

)

select distinct
    upstream.asset_id as upstream_asset_id,
    dependencies.downstream_asset_id
from dependencies
inner join asset_keys as upstream
    on dependencies.account_id = upstream.account_id
    and dependencies.upstream_external_id = upstream.external_id
