{#
  BigQuery property graph over the marts. Recreated by edge_asset_lineage's
  post_hook so it always matches the tables it wraps; dbt has no
  property-graph materialization. Fact tables double as edge tables where
  they already hold both keys. Backticked name: project ids can hold hyphens.
#}
{% macro create_orchestra_context_graph(lineage_relation) -%}
create or replace property graph
`{{ lineage_relation.database }}.{{ lineage_relation.schema }}.orchestra_context_graph`
node tables (
    {{ ref('dim_pipelines') }} as pipeline key (pipeline_id),
    {{ ref('fct_pipeline_runs') }} as pipeline_run key (pipeline_run_id),
    {{ ref('fct_task_runs') }} as task_run key (task_run_id),
    {{ ref('fct_operations') }} as operation key (operation_id),
    {{ ref('dim_integrations') }} as integration key (integration_key),
    {{ ref('dim_assets') }} as asset key (asset_id),
    {{ ref('fct_incidents') }} as incident key (incident_id)
)
edge tables (
    {{ ref('fct_pipeline_runs') }} as run_of
        key (pipeline_run_id)
        source key (pipeline_run_id) references pipeline_run (pipeline_run_id)
        destination key (pipeline_id) references pipeline (pipeline_id)
        label run_of no properties,
    {{ ref('fct_task_runs') }} as part_of
        key (task_run_id)
        source key (task_run_id) references task_run (task_run_id)
        destination key (pipeline_run_id) references pipeline_run (pipeline_run_id)
        label part_of no properties,
    {{ ref('fct_task_runs') }} as uses
        key (task_run_id)
        source key (task_run_id) references task_run (task_run_id)
        destination key (integration_key) references integration (integration_key)
        label uses no properties,
    {{ ref('fct_operations') }} as executed_in
        key (operation_id)
        source key (operation_id) references operation (operation_id)
        destination key (task_run_id) references task_run (task_run_id)
        label executed_in no properties,
    {{ ref('edge_operation_assets') }} as materialises
        key (operation_id)
        source key (operation_id) references operation (operation_id)
        destination key (asset_id) references asset (asset_id)
        label materialises no properties,
    {{ ref('fct_incidents') }} as raised_on
        key (incident_id)
        source key (incident_id) references incident (incident_id)
        destination key (pipeline_id) references pipeline (pipeline_id)
        label raised_on no properties,
    {{ lineage_relation }} as feeds
        key (upstream_asset_id, downstream_asset_id)
        source key (upstream_asset_id) references asset (asset_id)
        destination key (downstream_asset_id) references asset (asset_id)
        label feeds no properties
)
{%- endmacro %}
