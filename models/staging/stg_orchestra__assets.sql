with source as (

    select * from {{ source('orchestra', 'assets') }}

),

upstream as (

    select
        _dlt_parent_id,
        {{ json_array_agg('value', '_dlt_list_idx') }} as upstream_dependencies
    from ({{ dlt_child_table(source('orchestra', 'assets__upstream_dependencies'), 'value') }}) as dependencies
    group by 1

),

downstream as (

    select
        _dlt_parent_id,
        {{ json_array_agg('value', '_dlt_list_idx') }} as downstream_dependencies
    from ({{ dlt_child_table(source('orchestra', 'assets__downstream_dependencies'), 'value') }}) as dependencies
    group by 1

),

joined as (

    select
        source.*,
        upstream.upstream_dependencies,
        downstream.downstream_dependencies
    from source
    left join upstream on source._dlt_id = upstream._dlt_parent_id
    left join downstream on source._dlt_id = downstream._dlt_parent_id

),

renamed as (

    select
        -- ids
        asset_id,
        external_id,
        {{ source_column_or_null(source('orchestra', 'assets'), 'account_id') }} as account_id,

        -- attributes
        asset_name,
        asset_type,
        integration,
        status as asset_status,

        -- dependencies, as JSON arrays of asset external_ids
        upstream_dependencies,
        downstream_dependencies,

        -- metrics
        row_count,
        bytes as size_bytes,
        case
            when bytes is not null then bytes / 1073741824.0  -- 1024^3
        end as size_gb,

        -- timestamps. dlt sometimes infers this as STRING instead of TIMESTAMP
        -- (e.g. from early null/malformed loads), so cast defensively rather
        -- than assume the source column is already typed as TIMESTAMP.
        {{ safe_cast_timestamp('created_in_integration') }} as created_at_utc,

        -- asset type flags
        asset_type in ('TABLE', 'VIEW') as is_database_object,
        asset_type in ('DASHBOARD', 'DASHBOARD_VIEWS', 'WORKBOOK') as is_bi_asset,
        asset_type in ('DATASET', 'QUERIES') as is_query_asset,

        -- dlt metadata
        _dlt_load_id,
        _dlt_id

    from joined

)

select * from renamed
