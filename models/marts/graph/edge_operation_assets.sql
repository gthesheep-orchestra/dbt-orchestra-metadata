{{
    config(
        enabled=var('create_context_graph', false),
        materialized='table'
    )
}}

-- Links each operation to the asset it built or tested. Reads staging, not
-- fct_operations, so rows loaded before asset_external_id existed still link.
-- Two assets can share an external_id; min(asset_id) picks one so each
-- operation gets exactly one edge.

with assets as (

    select account_id, external_id, min(asset_id) as asset_id
    from {{ ref('dim_assets') }}
    group by 1, 2

)

select
    operations.operation_id,
    assets.asset_id
from {{ ref('stg_orchestra__operations') }} as operations
inner join assets
    on operations.account_id = assets.account_id
    and operations.asset_external_id = assets.external_id
