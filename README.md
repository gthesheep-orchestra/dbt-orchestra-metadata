# dbt-orchestra-metadata
dbt Package for Orchestra metadata

## Development Setup

This project uses [`uv`](https://docs.astral.sh/uv/) for Python package management.

```bash
uv sync
```

That installs the default project dependencies, including `dbt-bigquery`, plus the standard development tools, for other warehouses:

```bash
uv sync --extra <warehouse_name>
```

Useful commands:

```bash
uv run dbt --version
uv run sqlfluff lint models
uv lock
```

## Optional: dbt Project Evaluator

This project includes [`dbt_project_evaluator`](https://hub.getdbt.com/dbt-labs/dbt_project_evaluator/latest/) as an optional package, but it is disabled by default.

To run it intentionally, enable it for the command and select only evaluator resources:

```bash
uv run dbt build --vars '{"run_dbt_project_evaluator": true}' --select dbt_project_evaluator
```

## Overview

This dbt package transforms Orchestra platform metadata into an analytics-ready dimensional model. It processes execution metadata from Orchestra's REST API to provide insights into pipeline orchestration, data operations, and asset lineage.

### Data Sources

The package works with data ingested from the Orchestra API via [dlt](https://dlthub.com/) (data load tool). It processes these data streams:

- **Pipeline Runs**: Execution metadata for orchestrated pipelines including status, timing, and git context
- **Task Runs**: Individual task executions within pipelines with integration-specific details
- **Operations**: Granular operation-level details including rows affected, duration, and operation types (ingestion, transformation, testing, etc.)
- **Assets**: Data asset catalog tracking tables, views, dashboards, and their upstream/downstream dependencies
- **Incidents**: Incidents raised on failures and anomalies, with their severity, status, and timelines

`pipeline_runs`, `task_runs`, and `operations` also carry an `account_id`, scoping each row to the Orchestra account that owns it.

The fact tables pick up every row dlt has loaded since their last run, including backfilled history. The daily and weekly metrics models only recompute recent periods, so after backfilling older history, rebuild them:

```bash
dbt build --full-refresh --select metrics_daily_summary metrics_weekly_sao_adoption metrics_weekly_pipeline_duration
```

A full refresh of the two weekly models keeps only their last 180 days. `metrics_weekly_model_reuse` is left out because it would keep only 30.

### Use Cases

This package enables several analytics and monitoring use cases:

**Pipeline Observability**
- Monitor pipeline success rates, failure trends, and execution duration patterns
- Identify pipelines with degrading performance or increasing failure rates
- Track which users or systems are triggering pipeline runs
- Analyze impact of git branches and commits on pipeline success

**Integration Performance Analysis**
- Compare performance across different integration types (dbt, Fivetran, Snowflake, etc.)
- Measure throughput (rows per second) for data operations
- Identify bottleneck integrations or operations in your data stack
- Track resource usage and operation duration by integration

**Data Lineage & Impact Analysis**
- Map upstream and downstream dependencies between data assets
- Identify source assets (no upstream dependencies) and terminal assets (no downstream consumers)
- Analyze data asset sizes and row counts across your data platform
- Track how assets flow through different integrations

**Operational Metrics & Reporting**
- Build executive dashboards showing data platform health
- Generate SLA reports on pipeline execution times and success rates
- Create alerts for anomalous execution patterns or failures
- Track operational metrics over time (daily/weekly/monthly aggregations)

**Resource Optimization**
- Identify long-running operations that could be optimized
- Analyze task and operation patterns to optimize pipeline scheduling
- Track which operations affect the most rows to understand data volumes

## Data Model

This package transforms Orchestra API data into a dimensional model for analytics. The diagram below shows the table structure and relationships:

```mermaid
erDiagram
    %% Source Tables
    pipeline_runs ||--o{ task_runs : "has many"
    task_runs ||--o{ operations : "has many"

    %% Staging Layer
    stg_orchestra__pipeline_runs ||--o{ stg_orchestra__task_runs : "pipeline_run_id"
    stg_orchestra__task_runs ||--o{ stg_orchestra__operations : "task_run_id"

    %% Dimension Tables
    dim_pipelines {
        string pipeline_id PK
        string pipeline_name
        int total_runs
        int successful_runs
        int failed_runs
        float success_rate_pct
        timestamp first_run_at
        timestamp last_run_at
    }

    dim_integrations {
        string integration_key PK
        string integration
        string integration_job
        int total_task_runs
        int successful_task_runs
        float task_success_rate_pct
        int total_operations
        int total_rows_affected
    }

    dim_assets {
        string asset_id PK
        string asset_name
        string asset_type
        string integration
        int upstream_dependency_count
        int downstream_dependency_count
        int row_count
        float size_gb
        boolean is_database_object
        boolean is_bi_asset
    }

    %% Fact Tables
    fct_pipeline_runs {
        string pipeline_run_id PK
        string pipeline_id FK
        string pipeline_name
        string run_status
        timestamp created_at_utc
        timestamp completed_at_utc
        int duration_seconds
        int total_tasks
        int successful_tasks
        int failed_tasks
        float task_success_rate_pct
    }

    fct_task_runs {
        string task_run_id PK
        string pipeline_run_id FK
        string pipeline_id FK
        string integration_key FK
        string task_name
        string task_status
        timestamp created_at_utc
        timestamp completed_at_utc
        int duration_seconds
        int total_operations
        int total_rows_affected
    }

    fct_operations {
        string operation_id PK
        string task_run_id FK
        string pipeline_run_id FK
        string integration_key FK
        string operation_name
        string operation_status
        string operation_type
        int rows_affected
        int duration_seconds
        float rows_per_second
    }

    fct_incidents {
        string incident_id PK
        string pipeline_id FK
        string pipeline_run_id FK
        string incident_status
        string severity
        timestamp created_at_utc
        timestamp resolved_at_utc
        int time_to_resolve_seconds
    }

    %% Fact to Dimension Relationships
    fct_pipeline_runs }o--|| dim_pipelines : "pipeline_id"
    fct_task_runs }o--|| fct_pipeline_runs : "pipeline_run_id"
    fct_task_runs }o--|| dim_integrations : "integration_key"
    fct_operations }o--|| fct_task_runs : "task_run_id"
    fct_operations }o--|| dim_integrations : "integration_key"
    fct_incidents }o--o| dim_pipelines : "pipeline_id"
```

### Layer Descriptions

**Source Layer**: Raw Orchestra API data ingested via dlt
- `pipeline_runs` - Pipeline execution metadata
- `task_runs` - Task execution within pipelines
- `operations` - Granular operation details within tasks
- `assets` - Data asset catalog with dependencies
- `incidents` - Incidents, one row each (merged incidents excluded)
- `incident_events` - Incident timelines, pointing at the pipeline runs that raised them

**Staging Layer**: Cleaned and standardized source data
- `stg_orchestra__pipeline_runs` - Renamed columns, calculated durations, status flags
- `stg_orchestra__task_runs` - Enriched task data with references to pipelines
- `stg_orchestra__operations` - Operation details with categorization flags
- `stg_orchestra__assets` - Processed asset metadata with dependency counts
- `stg_orchestra__incidents` - Incidents with status flags
- `stg_orchestra__incident_events` - Incident timeline events

**Marts Layer**:
- **Dimensions**: Reference data for analytics
  - `dim_pipelines` - Pipeline definitions with aggregated run and incident stats
  - `dim_integrations` - Integration + job combinations with metrics
  - `dim_assets` - Asset catalog with dependency analysis

- **Facts**: Event-level data for analysis
  - `fct_pipeline_runs` - Pipeline execution events with task rollups
  - `fct_task_runs` - Task execution events with operation rollups
  - `fct_operations` - Granular operation events with throughput metrics
  - `fct_incidents` - Incidents with the pipeline run that first raised them and time to resolve

- **Metrics**: Pre-aggregated marts for dashboarding (see `models/marts/metrics/schema.yml` for the full `meta.metrics` -> Lightdash mapping)
  - `metrics_daily_summary` - Daily pipeline/task/operation/incident rollup
  - `metrics_weekly_model_reuse` - Weekly dbt model build vs. reuse stats + estimated compute time saved
  - `metrics_weekly_sao_adoption` - Weekly state-aware orchestration (SAO) adoption for dbt Core tasks
  - `metrics_weekly_pipeline_duration` - Weekly pipeline run duration (avg/p50/p90)
