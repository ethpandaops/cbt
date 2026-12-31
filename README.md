<img align="left" height="120px" src="frontend/public/logo.png">
  <h1> CBT - ClickHouse Build Tool </h1>
</img>

A simple ClickHouse-focused data transformation tool that provides fast idempotent transformations with pure SQL or external scripts.

## Architecture

```
         ┌───────────────┐
         │      CBT      │
         └───────┬───────┘
                 │
        ┌────────┴────────┐
        │                 │
        ▼                 ▼
┌──────────────┐  ┌──────────────┐
│    Redis     │  │  ClickHouse  │
│              │  │              │
│ • Task Queue │  │ • Data       │
│ • Scheduling │  │ • Admin      │
└──────────────┘  └──────────────┘
```

**Multi-instance behavior:**
CBT runs as a unified binary that handles both coordination/scheduling and task execution. You can run multiple instances for high availability and increased throughput:
- All instances process transformation tasks from the queue unless filtered by tags in the `worker.tags` configuration.
- [Asynq](https://github.com/hibiken/asynq) prevents duplicate transformation tasks from being scheduled.


### Requirements

- ClickHouse
- Redis

## Configuration

CBT uses a single configuration file (`config.yaml`) for all settings.

### Default Configuration

Copy `config.example.yaml` to `config.yaml` and adjust for your environment:

```yaml
# CBT Configuration

# Logging level: panic, fatal, warn, info, debug, trace
logging: info

# Metrics server address
metricsAddr: ":9090"

# Health check server address (optional)
healthCheckAddr: ":8081"

# Pprof server address for profiling (optional)
# Uncomment to enable profiling
# pprofAddr: ":6060"

# ClickHouse configuration
clickhouse:
  # Connection URL (required)
  url: "clickhouse://localhost:9000"
  
  # Cluster configuration (optional, for distributed deployments)
  # cluster: "default"
  # localSuffix: "_local"
  
  # Admin table configuration (optional)
  # Each transformation type requires its own admin table
  # admin:
  #   incremental:
  #     database: admin          # Default: "admin"
  #     table: cbt_incremental   # Default: "cbt_incremental"
  #   scheduled:
  #     database: admin          # Default: "admin"
  #     table: cbt_scheduled     # Default: "cbt_scheduled"
  
  # Query timeout
  queryTimeout: 30s
  
  # Insert timeout
  insertTimeout: 60s
  
  # Enable debug logging for queries
  debug: false
  
  # Keep-alive interval
  keepAlive: 30s

# Redis configuration
redis:
  # Redis connection URL (required)
  url: "redis://localhost:6379/0"

# Scheduling settings
scheduler:
  # Maximum number of concurrent scheduling operations
  concurrency: 10
  
  # Admin table consolidation schedule (optional)
  # Controls how often the admin table is consolidated to optimize storage
  # Uses asynq cron format: @every duration, @hourly, @daily, or cron expression
  # Default: @every 10m
  consolidation: "@every 10m"

# Worker settings
worker:
  # Number of concurrent tasks to process
  concurrency: 10
  
  # Model tags for filtering which models this instance processes (optional)
  # Useful for running specialized instances for specific model types
  # tags:
  #   - "batch"
  #   - "analytics"

  # Seconds to wait for graceful shutdown
  shutdownTimeout: 30

# Models configuration (optional)
# Configure where to find external and transformation models
# Set default cluster and databases to use when models don't specify one
# Defaults to models/external and models/transformations if not specified
# models:
#   external:
#     # Optional: Set defaultCluster if using ClickHouse cluster functions
#     # defaultCluster: "my_cluster"
#     defaultDatabase: ethereum # optional - models without 'database' field will use this
#     paths:
#       - "models/external" # default
#       - "/additional/external/models"
#   transformations:
#     defaultDatabase: analytics # optional - models without 'database' field will use this
#     paths:
#       - "models/transformations" # default
#       - "/additional/transformation/models"
#   # Optional: Global custom environment variables for all models
#   # Available in SQL templates via {{ .env.KEY_NAME }} and in command/scripts via $KEY_NAME
#   env:
#     API_KEY: "your_api_key_here"
#     ENVIRONMENT: "production"
#   # Model overrides for environment-specific adjustments (optional)
#   # Override transformation model configurations without modifying base definitions
#   overrides:
#     # Disable specific models
#     analytics.expensive_model:
#       enabled: false
#     # Customize model settings
#     analytics.hourly_stats:
#       config:
#         interval:
#           max: 7200  # Override interval
#         schedules:
#           backfill: ""  # Disable backfill (use empty string)

# Frontend service configuration
frontend:
  # Enable or disable the frontend service
  enabled: true
  # Address to serve the frontend on
  addr: ":8080"
```

## Models

Models define your data pipelines and should be stored in your own repository or directory.

### Database and Cluster Configuration

The `database` and `cluster` fields in model configurations can be:
- **Explicitly set**: When specified in the model, it takes precedence
- **Omitted**: Falls back to defaults configured for that model type:
  - External models: Uses `models.external.defaultDatabase` and `models.external.defaultCluster`
  - Transformation models: Uses `models.transformations.defaultDatabase`
- **Required**: If no default is configured, the database field must be specified in each model

The `cluster` field is optional and only applies to external models. When set, it enables ClickHouse cluster functions in generated queries.

This allows you to centralize database and cluster configuration while still having the flexibility to override it for specific models.

When referencing models in dependencies, you can use placeholders to reference the default databases:
- `{{external}}.table_name` - Resolves to the default external database
- `{{transformation}}.table_name` - Resolves to the default transformation database

This makes your models more portable and easier to maintain when database names change.

### Model Paths

By default, CBT looks for models in `models/external` and `models/transformations`. You can configure multiple paths for each model type in your `config.yaml`:

```yaml
models:
  external:
    paths:
      - "models/external"           # Default path
      - "/shared/models/external"   # Additional shared models
      - "/team/models/external"     # Team-specific models
  transformations:
    paths:
      - "models/transformations"    # Default path
      - "/shared/transformations"   # Shared transformations
```

### Model Visibility

An external or transformation model is public unless its own file says otherwise:

```yaml
visibility: private
```

The value is `public` or `private`. Models don't inherit it from their dependencies, and overrides can't change it. A model with any other value, a key without a value, or a misspelled key doesn't load.

The API and frontend show a private model only to someone signed in with [OIDC](#sign-in-with-oidc). For anyone else it looks like a model that doesn't exist. Without OIDC, nobody sees it there.

- A public model that depends on a private one doesn't list that dependency, but its SQL is shown as written.
- The key covers CBT's API and frontend. Restrict the model's table in ClickHouse yourself, and anything else that shows model names or SQL, such as logs, metrics and tools that read CBT's Redis.

### Model Overrides

CBT supports configuration overrides for transformation models, allowing you to customize model behavior for different environments without modifying the base model definitions. This is particularly useful when pulling models from a remote/shared repository and deploying to staging or production environments with different requirements.

#### Override Configuration

Add an `overrides` section under `models` in your config to customize specific models. You can reference models in two ways:

1. **Full ID format**: `database.table` - Always works for any model
2. **Table-only format**: `table` - Works for models using the default database

```yaml
# Example with default database configured
models:
  transformations:
    defaultDatabase: "analytics"
  # Override specific transformation models (nested under models)
  overrides:
    # Full ID format - explicit and always works
    analytics.expensive_model:
      enabled: false

    # Table-only format - cleaner when using default database
    hourly_block_stats:  # Equivalent to analytics.hourly_block_stats
      config:
        interval:
          max: 7200  # Increase interval to 2 hours (staging environment)
        schedules:
          forwardfill: "@every 10m"  # Slower schedule for staging
          backfill: ""  # Disable backfill (use empty string)

    # Models with custom databases must use full ID
    custom_db.special_model:
      config:
        schedules:
          forwardfill: "@every 5m"

    # You can mix both formats
    entity_changes:  # Uses default database (analytics)
      config:
        tags:
          - "staging-only"
```

**Note**: If both formats exist for the same model, the full ID format takes precedence.

#### Override Features

Overrides apply different fields based on the transformation type:

**For Incremental Transformations:**
- **`enabled`**: Set to `false` to completely disable a model
- **`config.interval`**: Override `max` and/or `min` interval settings
- **`config.schedules`**: Override `forwardfill` and/or `backfill` schedules (set to `""` empty string to disable)
- **`config.limits`**: Set or override position limits (`min`/`max`)
- **`config.tags`**: Add additional tags (appended to existing tags)

**For Scheduled Transformations:**
- **`enabled`**: Set to `false` to completely disable a model
- **`config.schedule`**: Override the cron schedule expression
- **`config.tags`**: Add additional tags (appended to existing tags)

#### Use Cases

**Staging Environment:**
```yaml
models:
  transformations:
    defaultDatabase: "analytics"
  overrides:
    # Incremental transformation: reduce resource usage in staging (table-only format)
    heavy_aggregation:
      config:
        interval:
          max: 14400  # Process larger chunks less frequently
        schedules:
          forwardfill: "@every 30m"
          backfill: ""  # No backfill in staging (use empty string)

    # Scheduled transformation: slow down refresh rate
    exchange_rates:
      config:
        schedule: "@every 2h"  # Less frequent in staging

    # Disable production-only models (table-only format)
    production_reporting:
      enabled: false
```

**Production Environment:**
```yaml
models:
  overrides:
    # Disable debug/test models in production
    analytics.debug_tracker:
      enabled: false

    # Incremental: ensure critical models run frequently
    analytics.real_time_metrics:
      config:
        schedules:
          forwardfill: "@every 30s"
          backfill: "@every 1m"

    # Scheduled: increase refresh rate for production
    reference.user_cache:
      config:
        schedule: "@every 5m"
```

**Development Environment:**
```yaml
models:
  overrides:
    # Incremental: process limited data ranges for testing
    analytics.block_stats:
      config:
        limits:
          min: 1000000  # Start from specific position
          max: 2000000  # Stop at specific position
        schedules:
          forwardfill: "@every 5m"  # Less frequent for development

    # Scheduled: run less frequently in dev
    metrics.daily_summary:
      config:
        schedule: "@daily"
```

#### How Overrides Work

1. Models are loaded from configured paths (potentially remote/shared repositories)
2. Default databases are applied if not specified in models
3. **Overrides are applied** to matching transformation models
4. Validation ensures overridden configurations are still valid
5. The dependency graph is built with the final configurations

Models referenced in overrides that don't exist will generate warning logs but won't cause failures, making it safe to share override configurations across environments with different model sets.

### External Models

External models define source data boundaries. The `database` and `cluster` fields can be omitted if `defaultDatabase` and `defaultCluster` are configured in the models configuration.

#### Cluster Configuration

External models support optional ClickHouse cluster configuration for distributed deployments:

```yaml
models:
  external:
    # Optional: Set defaultCluster if using ClickHouse cluster functions
    # defaultCluster: "my_cluster"
    defaultDatabase: ethereum
```

Individual models can override the default cluster:

```yaml
---
cluster: my_cluster  # Optional: Falls back to models.external.defaultCluster
database: ethereum   # Optional: Falls back to models.external.defaultDatabase
table: beacon_blocks
---
```

#### Template Variables

Models support Go template syntax with the following variables:

**Data fields:**
- `{{ .clickhouse.cluster }}` - ClickHouse cluster name from global config
- `{{ .clickhouse.local_suffix }}` - Local table suffix for cluster setups
- `{{ .self.cluster }}` - Current model's cluster (if configured)
- `{{ .self.database }}` - Current model's database
- `{{ .self.table }}` - Current model's table
- `{{ .cache.is_incremental_scan }}` - Boolean indicating if this is an incremental scan
- `{{ .cache.is_full_scan }}` - Boolean indicating if this is a full scan
- `{{ .cache.previous_min }}` - Previous minimum bound (for incremental scans)
- `{{ .cache.previous_max }}` - Previous maximum bound (for incremental scans)
- `{{ .env.KEY_NAME }}` - Custom environment variables (global or model-specific)

**Helper functions:**
- `{{ .self.helpers.from }}` - Generates complete FROM clause with cluster function if configured

#### Example

```sql
---
# cluster and database are optional if defaults are configured
# cluster: my_cluster  # Falls back to models.external.defaultCluster
# database: ethereum   # Falls back to models.external.defaultDatabase
table: beacon_blocks
interval:
  type: slot
cache:  # Optional (strongly recommended): configure bounds caching to reduce queries to source data
  incremental_scan_interval: 10s  # How often to check for new data outside known bounds
  full_scan_interval: 5m          # How often to do a full table scan to verify bounds
lag: 30  # Optional: ignore last 30 positions of data to avoid incomplete data
---
SELECT
    toUnixTimestamp(min(slot_start_date_time)) as min,
    toUnixTimestamp(max(slot_start_date_time)) as max
FROM {{ .self.helpers.from }} FINAL
{{ if .cache.is_incremental_scan }}
WHERE slot_start_date_time < fromUnixTimestamp({{ .cache.previous_min }})
   OR slot_start_date_time > fromUnixTimestamp({{ .cache.previous_max }})
{{ end }}
```

The `{{ .self.helpers.from }}` helper automatically generates the appropriate FROM clause:
- **Without cluster**: `` `ethereum`.`beacon_blocks` ``
- **With cluster**: `cluster('my_cluster', `ethereum`.`beacon_blocks`)`

#### Cache Configuration

The `cache` configuration optimizes how CBT queries external data sources:

- **`incremental_scan_interval`**: Performs a lightweight query checking only for data outside the last known bounds. This avoids full table scans on large tables.
- **`full_scan_interval`**: Periodically performs a complete table scan to ensure accuracy and catch any data that might have been added within the previously known range.

When no cache exists (first run), a full scan is always performed. The cache persists in Redis without expiration, ensuring bounds are available even after restarts.

An incremental scan runs as a full scan while the cached `max` or `previous_max` is zero, for example when the table was empty at the last scan, so the first rows to arrive are picked up on the next incremental interval instead of waiting for the next full scan.

### Transformation Models

CBT supports two types of transformation models, each optimized for different use cases. All transformations must specify their type using the `type` field.

> Note: CBT does not create transformation tables and **requires** you to create them manually by design.

#### Transformation Types

##### Type 1: Incremental Transformations (`type: incremental`)

Incremental transformations process data in ordered intervals with position tracking. They maintain exact boundaries for every processed interval, support gap detection and backfilling, and validate dependency availability before processing.

**Use cases:**
- Event stream processing
- Time-series aggregations
- Any transformation requiring ordered, complete data processing

**Configuration:**
```yaml
type: incremental           # Required
database: analytics         # Optional if defaultDatabase configured
table: hourly_aggregation
interval:
  max: 3600                # Maximum interval size (required)
  min: 0                   # Minimum interval size (0 = allow partial)
  type: timestamp          # Type of interval (required)
fill:                      # Optional: Control initial fill behavior
  direction: "head"        # "head" (default) or "tail"
  allow_gap_skipping: true # true (default) or false
schedules:                 # At least one schedule required
  forwardfill: "@every 5m"
  backfill: "@every 1h"
dependencies:              # Required
  - {{external}}.source_data
tags: [aggregation]
```

**Fill Configuration Options:**

The `fill` configuration controls how incremental transformations are initially populated and how they handle gaps:

- **`fill.direction`** (default: `"head"`):
  - `"head"`: Start processing from most recent data and work backwards
    - Initial position: `maxPos - interval` (one interval back from latest available)
    - Best for: Production systems needing recent data quickly
    - Example: Start at position 9900 when max is 10000, then backfill to 0

  - `"tail"`: Start processing from oldest data and work forwards chronologically
    - Initial position: `minPos` (earliest available data)
    - Best for: Historical analysis, reproducible datasets, testing
    - Example: Start at position 0 and forward fill to current

- **`fill.allow_gap_skipping`** (default: `true`):
  - `true`: Skip over gaps in dependency data automatically
    - If position 100 has missing dependency data but 110 is available, jump to 110
    - More efficient - doesn't wait for missing historical data
    - Gaps are logged and can be backfilled later
    - Backfill works around them too, in parts of at least `interval.min`, and fills the older data behind them

  - `false`: Enforce strict sequential processing
    - Must process every position in order without gaps
    - Waits at current position if dependency data is missing
    - Required for: Tables needing guaranteed sequential ordering, stateful processing

- **`fill.buffer`** (default: `0`):
  - Stay N positions behind dependency max as a safety buffer
  - Applied to the calculated dependency max (after external lag is applied)
  - Useful for: Avoiding edge cases with recent data, adding processing delays
  - Example: If dependencies have data up to position 2000 and buffer is 20, max fill position is 1980
  - Independent of `limits.max` which sets an absolute ceiling

**Examples:**

```yaml
# Default behavior (head-first with gap skipping) - omit fill config entirely
type: incremental
# Uses: direction=head, allow_gap_skipping=true

# Historical analysis from beginning, sequential only
type: incremental
fill:
  direction: "tail"
  allow_gap_skipping: false

# Recent data first, but no gap skipping
type: incremental
fill:
  direction: "head"
  allow_gap_skipping: false

# Start from beginning but allow gaps
type: incremental
fill:
  direction: "tail"
  allow_gap_skipping: true

# Stay 20 positions behind dependency data for safety
type: incremental
fill:
  buffer: 20
```

##### Type 2: Scheduled Transformations (`type: scheduled`)

Scheduled transformations execute on a schedule without position tracking. They cannot declare dependencies (self-contained) and appear as "always available" to dependent transformations.

**Use cases:**
- Reference data updates (exchange rates, user lists)
- System health monitoring
- Report generation
- Database maintenance tasks

**Configuration:**
```yaml
type: scheduled            # Required
database: reference        # Optional if defaultDatabase configured
table: exchange_rates
schedule: "@every 1h"      # Cron expression (required)
# No dependencies allowed
# No interval configuration
tags: [reference]
```

##### Key Differences

| Feature | Incremental | Scheduled |
|---------|------------|-----------|
| Position tracking | Yes | No |
| Dependencies | Required | Not allowed |
| Interval configuration | Required | Not allowed |
| Admin table | `admin.cbt_incremental` | `admin.cbt_scheduled` |
| Template variables | Bounds, position | Execution time only |
| Use case | Data pipelines | Reference data, monitoring |

##### Mixing Transformation Types

Incremental transformations can depend on scheduled transformations. When calculating bounds, scheduled dependencies return unbounded ranges `[0, MaxUint64]`, allowing incremental transformations to proceed without waiting:

```yaml
type: incremental
table: transactions_normalized
dependencies:
  - {{transformation}}.exchange_rates  # Scheduled - always available
  - {{external}}.raw_transactions      # Incremental - bounds checked
```

#### Dependencies

Dependencies can reference other models using:
- **Explicit database references**: `database.table` (e.g., `ethereum.beacon_blocks`)
- **Default database placeholders**: 
  - `{{external}}.table` - References a table in the default external database
  - `{{transformation}}.table` - References a table in the default transformation database
- **OR groups**: `["option1", "option2", ...]` - At least one dependency from the group must be available

This allows models to reference dependencies without hardcoding database names:

```yaml
dependencies:
  - {{external}}.beacon_blocks                    # Required (AND logic)
  - ["source1.data", "source2.data"]              # At least one required (OR logic)
  - {{transformation}}.hourly_stats                # Required (AND logic)
  - ["backup1.blocks", "backup2.blocks", "backup3.blocks"]  # At least one required (OR logic)
  - custom_db.specific_table                       # Explicit database reference
```

The placeholders are replaced with actual database names from your configuration during model loading.

##### OR Dependency Groups

OR groups provide flexibility for:
- **Data source migration**: Seamlessly transition between old and new tables
- **Multi-provider redundancy**: Use data from different systems (e.g., different metrics providers)
- **Regional failover**: Automatically use available regional data sources
- **A/B testing**: Process data from multiple experimental sources

When CBT processes OR groups:
1. Members cover a range between them: one can hold the first half and another the second
2. A part that no member covers is a gap, and is skipped or waited for like any other dependency gap
3. Your SQL decides which member to read where several have data
4. Validation fails if none of the dependencies in the group has data

#### Template Variables

Models support Go template syntax. Available variables depend on the transformation type:

**Common variables (all types):**
- `{{ .clickhouse.cluster }}` - ClickHouse cluster name
- `{{ .clickhouse.local_suffix }}` - Local table suffix for cluster setups
- `{{ .self.database }}` - Current model's database
- `{{ .self.table }}` - Current model's table
- `{{ .task.direction }}` - Processing direction ("forward" or "backfill")
- `{{ .env.KEY_NAME }}` - Custom environment variables (global or model-specific)

**Incremental transformations only:**
- `{{ .bounds.start }}` - Processing interval start position
- `{{ .bounds.end }}` - Processing interval end position
- `{{ .self.interval }}` - Processing interval size
- `{{ index .dep "db" "table" "field" }}` - Access dependency data fields
- `{{ index .dep "db" "table" "helpers" "from" }}` - Access dependency FROM clause helper

**All transformations:**
- `{{ .task.start }}` - Task start timestamp (Unix)

When using placeholder dependencies (e.g., `{{external}}.beacon_blocks`), you can access them in templates using either form:
- **Placeholder form**: `{{ index .dep "{{external}}" "beacon_blocks" "database" }}`
- **Resolved form**: `{{ index .dep "ethereum" "beacon_blocks" "database" }}`

Both forms work identically, allowing your templates to be portable across different database configurations.

**Dependency fields available:**
- `{{ index .dep "db" "table" "cluster" }}` - Dependency's cluster (if configured)
- `{{ index .dep "db" "table" "database" }}` - Dependency's database
- `{{ index .dep "db" "table" "table" }}` - Dependency's table name
- `{{ index .dep "db" "table" "helpers" "from" }}` - Dependency's FROM clause helper

#### Examples

##### Incremental Transformation Example

```sql
---
type: incremental    # Required: Specifies this is an incremental transformation
database: analytics  # Optional: Falls back to models.transformations.defaultDatabase if not specified
table: block_propagation
limits:               # Optional: position boundaries for processing
  min: 1704067200    # Minimum position to process
  max: 0             # Maximum position to process (0 = no limit)
interval:
  type: block        # Type of interval (required)
  max: 3600          # Maximum interval size for processing
  min: 0             # Minimum interval size (0 = allow any partial size)
                     # min < max enables partial interval processing
                     # min = max enforces strict full intervals only
schedules:           # At least one schedule is required
  forwardfill: "@every 1m"  # How often to trigger forward processing
  backfill: "@every 5m"     # How often to scan for gaps to backfill
tags:
  - batch
  - aggregation
dependencies:
  - {{external}}.beacon_blocks  # Uses default external database
---
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) as updated_date_time,
    now64(3) as event_date_time,
    slot_start_date_time,
    slot,
    block_root,
    count(DISTINCT meta_client_name) as client_count,
    avg(propagation_slot_start_diff) as avg_propagation,
    {{ .bounds.start }} as position
FROM {{ index .dep "{{external}}" "beacon_blocks" "helpers" "from" }}
WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
GROUP BY slot_start_date_time, slot, block_root;

-- Lazy delete deuplicate old rows (optional) to allow intervals to be re-processed
DELETE FROM
  `{{ .self.database }}`.`{{ .self.table }}{{ if .clickhouse.cluster }}{{ .clickhouse.local_suffix }}{{ end }}`
{{ if .clickhouse.cluster }}
  ON CLUSTER '{{ .clickhouse.cluster }}'
{{ end }}
WHERE
  slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
  AND updated_date_time != fromUnixTimestamp({{ .task.start }})
{{ if .clickhouse.cluster }}
-- Don't wait for every replica inside the ON CLUSTER task: a replica that is
-- down fails that wait, and the stuck task can block the distributed DDL queue
SETTINGS lightweight_deletes_sync = 0
{{ end }};
```

##### Scheduled Transformation Example

```sql
---
type: scheduled      # Required: Specifies this is a scheduled transformation
database: reference  # Optional: Falls back to models.transformations.defaultDatabase if not specified
table: exchange_rates
schedule: "@every 1h"  # Cron expression for scheduling
tags:
  - reference
  - financial
# No dependencies allowed for scheduled transformations
# No interval configuration needed
---
-- Scheduled transformation SQL - runs without position tracking
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    now() as updated_at,
    'USD' as base_currency,
    'EUR' as target_currency,
    0.85 + (rand() * 0.1 - 0.05) as rate,
    {{ .task.start }} as refresh_timestamp
```

### External Script Models

Models can execute external scripts instead of SQL. The script receives environment variables with ClickHouse credentials and task context.

> Note: CBT does not create transformation tables and **requires** you to create them manually by design.

#### Environment Variables

Environment variables provided to scripts:

**Built-in variables:**
- `CLICKHOUSE_URL`: Connection URL (e.g., `clickhouse://host:9000`)
- `CLICKHOUSE_CLUSTER`: ClickHouse cluster name (if configured)
- `CLICKHOUSE_LOCAL_SUFFIX`: Local table suffix for cluster setups (if configured)
- `BOUNDS_START`, `BOUNDS_END`: Bounds for processing (incremental only)
- `TASK_START`: Task execution timestamp (Unix)
- `TASK_MODEL`: Full model identifier (database.table)
- `TASK_INTERVAL`: Interval size being processed (incremental only)
- `SELF_DATABASE`, `SELF_TABLE`: Target table info
- `DEP_<MODEL>_DATABASE`, `DEP_<MODEL>_TABLE`: Dependency info (uppercase, dots/hyphens → underscores)

**Custom environment variables:**

You can define custom environment variables at two levels:

1. **Global level** (config.yaml) - applies to all models (both transformations and external):
```yaml
models:
  external:
    paths: ["models/external"]
  transformations:
    paths: ["models/transformations"]
  # Global environment variables available to all models
  env:
    API_KEY: "your_api_key"
    ENVIRONMENT: "production"
    CUSTOM_SETTING: "value"
```

2. **Model level** (model YAML) - overrides global variables:
```yaml
type: incremental
table: my_model
exec: "python3 /app/scripts/process.py"
env:
  API_KEY: "model_specific_key"  # Overrides global
  MODEL_PARAM: "specific_value"   # Model-specific only
```

**Using environment variables:**
- **In command/script models**: Access via shell variables (e.g., `$API_KEY`)
- **In SQL templates**: Access via template variables (e.g., `{{ .env.API_KEY }}`)

Custom variables are passed to your scripts and SQL templates alongside built-in variables. Model-level variables take precedence over global variables with the same name

#### Example

```yaml
type: incremental    # Required: type field is mandatory
database: analytics  # Optional: Falls back to models.transformations.defaultDatabase if not specified
table: python_metrics
interval:
  max: 3600          # Maximum interval size for processing
  min: 0             # Allow any size partial intervals
schedules:           # At least one schedule is required
  forwardfill: "@every 5m"
  backfill: "@every 5m"
tags:
  - python
  - metrics
dependencies:
  - {{external}}.beacon_blocks  # Uses default external database
exec: "python3 /app/scripts/process_metrics.py"
```

See the [example script](./example/scripts/entity_changes.py) for a the python script.

## Quick Start

### Try the Example

The example deployment demonstrates CBT's capabilities with sample models including SQL transformations, Python scripts, and tag-based filtering.

#### What's Included
- **External Models**: `beacon_blocks`, `validator_entity` (simulated data sources)
- **SQL Transformations**:
  - `block_propagation` - Aggregates block propagation metrics
  - `block_entity` - Joins blocks with validator entities
  - `entity_network_effects` - Complex aggregation across multiple dependencies
- **Python Model**: `entity_changes` - Demonstrates external script execution with ClickHouse HTTP API
- **Data Generator**: Continuously inserts sample blockchain data
- **Chaos Generator**: Simulates data gaps and out-of-order arrivals for resilience testing
- **Web UI + REST API**: Served on ports 8080/8081 (two replicas for HA) for querying model metadata and dependencies

#### Running the Example

```bash
cd example

docker compose up -d
```

#### Verify It's Working

```bash
# Check if models are processing
docker exec cbt-clickhouse clickhouse-client -q "
  SELECT table, COUNT(*) as rows
  FROM system.tables
  WHERE database = 'analytics'
  GROUP BY table"

# View logs
docker compose logs -f

# Check admin tables for completed tasks
docker exec cbt-clickhouse clickhouse-client -q "
  SELECT database, table, COUNT(*) as runs
  FROM admin.cbt_incremental
  GROUP BY database, table
  UNION ALL
  SELECT database, table, COUNT(*) as runs
  FROM admin.cbt_scheduled
  GROUP BY database, table"

# Access the web UIs
open http://localhost:8080  # CBT Frontend UI (replica 1)
open http://localhost:8081  # CBT Frontend UI (replica 2)
open http://localhost:8082  # Asynqmon task queue dashboard
open http://localhost:8084  # Redis Commander

# Query the API to list all models (replica 1 on port 8080, replica 2 on port 8081)
curl http://localhost:8080/api/v1/models

# Get details for a specific model
curl http://localhost:8080/api/v1/models/analytics.block_propagation

# Filter models by type
curl "http://localhost:8080/api/v1/models?type=transformation"

# Filter models by database
curl "http://localhost:8080/api/v1/models?database=analytics"

# Pretty print JSON response
curl -s http://localhost:8080/api/v1/models | jq
```

## Usage

### Running CBT

```bash
# Run CBT with default config.yaml
cbt

# Run with custom config
cbt --config production.yaml
```


### Admin Table Setup

CBT tracks completed transformations in admin tables. **Each transformation type requires its own admin table:**
- **Incremental transformations**: Use `cbt_incremental` table for position tracking
- **Scheduled transformations**: Use `cbt_scheduled` table for execution tracking

### Configuration

Admin table locations are configurable in your `config.yaml`:

```yaml
clickhouse:
  url: http://localhost:8123
  admin:
    incremental:
      database: admin          # Default: "admin"
      table: cbt_incremental   # Default: "cbt_incremental"
    scheduled:
      database: admin          # Default: "admin"
      table: cbt_scheduled     # Default: "cbt_scheduled"
```

This allows running multiple CBT instances on the same cluster (e.g., `dev_admin.cbt_incremental`, `prod_admin.cbt_scheduled`).

### Single-Node Setup

For single-node ClickHouse deployments:

```sql
-- Create admin database
CREATE DATABASE IF NOT EXISTS admin;

-- Create admin table for incremental transformations
CREATE TABLE IF NOT EXISTS admin.cbt_incremental (
    updated_date_time DateTime(3) CODEC(DoubleDelta, ZSTD(1)),
    database LowCardinality(String) COMMENT 'The database name',
    table LowCardinality(String) COMMENT 'The table name',
    position UInt64 COMMENT 'The starting position of the processed interval',
    interval UInt64 COMMENT 'The size of the interval processed',
    INDEX idx_model (database, table) TYPE minmax GRANULARITY 1
) ENGINE = ReplacingMergeTree(updated_date_time)
ORDER BY (database, table, position, interval);

-- Create admin table for scheduled transformations
CREATE TABLE IF NOT EXISTS admin.cbt_scheduled (
    updated_date_time DateTime(3) CODEC(DoubleDelta, ZSTD(1)),
    database LowCardinality(String) COMMENT 'The database name',
    table LowCardinality(String) COMMENT 'The table name',
    start_date_time DateTime(3) COMMENT 'The start time of the scheduled job',
    INDEX idx_model (database, table) TYPE minmax GRANULARITY 1
) ENGINE = ReplacingMergeTree(updated_date_time)
ORDER BY (database, table);
```

### Clustered Setup

For ClickHouse clusters with replication:

```sql
-- Create admin database on all nodes
CREATE DATABASE IF NOT EXISTS admin ON CLUSTER '{cluster}';

-- INCREMENTAL TRANSFORMATIONS TABLES
-- Create local table for incremental transformations on each node
CREATE TABLE IF NOT EXISTS admin.cbt_incremental_local ON CLUSTER '{cluster}' (
    updated_date_time DateTime(3) CODEC(DoubleDelta, ZSTD(1)),
    database LowCardinality(String) COMMENT 'The database name',
    table LowCardinality(String) COMMENT 'The table name',
    position UInt64 COMMENT 'The starting position of the processed interval',
    interval UInt64 COMMENT 'The size of the interval processed',
    INDEX idx_model (database, table) TYPE minmax GRANULARITY 1
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    updated_date_time
)
ORDER BY (database, table, position, interval);

-- Create distributed table for querying incremental transformations
CREATE TABLE IF NOT EXISTS admin.cbt_incremental ON CLUSTER '{cluster}' AS admin.cbt_incremental_local
ENGINE = Distributed(
    '{cluster}',
    'admin',
    'cbt_incremental_local',
    cityHash64(database, table)
);

-- SCHEDULED TRANSFORMATIONS TABLES
-- Create local table for scheduled transformations on each node
CREATE TABLE IF NOT EXISTS admin.cbt_scheduled_local ON CLUSTER '{cluster}' (
    updated_date_time DateTime(3) CODEC(DoubleDelta, ZSTD(1)),
    database LowCardinality(String) COMMENT 'The database name',
    table LowCardinality(String) COMMENT 'The table name',
    start_date_time DateTime(3) COMMENT 'The start time of the scheduled job',
    INDEX idx_model (database, table) TYPE minmax GRANULARITY 1
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    updated_date_time
)
ORDER BY (database, table);

-- Create distributed table for querying scheduled transformations
CREATE TABLE IF NOT EXISTS admin.cbt_scheduled ON CLUSTER '{cluster}' AS admin.cbt_scheduled_local
ENGINE = Distributed(
    '{cluster}',
    'admin',
    'cbt_scheduled_local',
    cityHash64(database, table)
);
```

#### Make completed ranges visible at once

CBT decides what to process next by reading `cbt_incremental` right after a task finishes. If the row that task wrote is not visible yet, CBT processes the same range again. By default, ClickHouse inserts into a `Distributed` table in the background and does not wait for replicas, so set these in the settings profile of the user CBT connects with:

- `distributed_foreground_insert = 1` (called `insert_distributed_sync` in older versions), so the insert waits for the shard.
- `insert_quorum` set to the number of replicas per shard, so the row is on every replica a later read can reach. With two replicas, `'auto'` means the same.

With this quorum, inserts fail while a replica is down.

### Using Custom Admin Tables

If you need to use different database or table names:

1. Update your `config.yaml`:
```yaml
clickhouse:
  admin:
    incremental:
      database: custom_admin
      table: custom_incremental
    scheduled:
      database: custom_admin
      table: custom_scheduled
```

2. Create the tables using your custom names:
```sql
CREATE DATABASE IF NOT EXISTS custom_admin;

-- For incremental transformations
CREATE TABLE IF NOT EXISTS custom_admin.custom_incremental (
    -- Same schema as admin.cbt_incremental above
);

-- For scheduled transformations  
CREATE TABLE IF NOT EXISTS custom_admin.custom_scheduled (
    -- Same schema as admin.cbt_scheduled above
);
```

### Monitoring Admin Tables

Query the admin tables to monitor progress, find gaps, or debug processing issues:

#### Monitoring Incremental Transformations

```sql
-- View incremental transformation processing status
SELECT 
    database,
    table,
    count(*) as intervals_processed,
    min(position) as earliest_position,
    max(position + interval) as latest_position
FROM admin.cbt_incremental FINAL
GROUP BY database, table;

-- Find gaps in incremental processing
WITH intervals AS (
    SELECT 
        database,
        table,
        position,
        position + interval as end_pos,
        lead(position) OVER (PARTITION BY database, table ORDER BY position) as next_position
    FROM admin.cbt_incremental FINAL
)
SELECT 
    database,
    table,
    end_pos as gap_start,
    next_position as gap_end
FROM intervals
WHERE next_position > end_pos;
```

## How CBT Ensures Data Consistency

CBT uses comprehensive dependency validation to ensure data consistency across your pipelines. Before processing any interval, the system validates that all required data is available:

### Dependency Validation Rules

CBT uses a sophisticated validation system to determine when a model can process data. The system calculates a valid processing range based on all dependencies, then checks if the requested interval falls within that range.

#### How Dependency Bounds Are Calculated

1. **External Models**: Query their min/max SQL to get available data range
   - If `lag` is configured: `adjusted_max = max - lag` (to avoid incomplete recent data)
   - These bounds are cached persistently with periodic updates based on the `cache` configuration

2. **Transformation Models**: Query the admin table for processed data range
   - `min`: First processed position (earliest data available)
   - `max`: Last processed end position (latest data available)

#### Valid Range Calculation

The valid range for a model is calculated using this formula:

```
min_valid = MAX(MIN(external_mins), MAX(transformation_mins))
max_valid = MIN(all dependency maxes)
```

##### Understanding min_valid Calculation

The minimum valid position combines two different behaviors:

**1. External Dependencies: MIN(external_mins)**
- External models represent source data (e.g., could be partitioned on time, block number etc. )
- Typically external models receive new data moving forward in time and assume no backfill
- We use MIN because we can start processing from when ANY external dependency source has data
- Example: If `blocks` starts at position 1000 and `transactions` starts at 900, we can begin at 900

**2. Transformation Dependencies: MAX(transformation_mins)**  
- Transformation models are derived data that may have gaps or incomplete history
- We use MAX because we need ALL transformation dependencies to have data before we can start
- Example: If `hourly_stats` starts at 1500 and `daily_summary` starts at 2000, we consider the available data starts at 2000

**3. Final Combination: MAX(external_min, transformation_max)**
- Takes the more restrictive of the two requirements
- Ensures both conditions are satisfied:
  - At least one external source has data (external_min)
  - All transformation dependencies have data (transformation_max)

##### Understanding max_valid Calculation

**MIN(all dependency maxes)**
- Much simpler: we must stop at the earliest endpoint of ANY dependency
- Doesn't matter if it's external or transformation - if any dependency runs out of data, we must stop
- This ensures we never try to process beyond what's available
- Example: If we have maxes of [5000, 4000, 4500], we stop at 4000

##### Why This Formula?

This approach reflects real-world data pipeline behaviors:
- **External sources** are typically reliable and continuous, rarely backfilling data
- **Transformations** may be incomplete, have processing gaps, or start at different times
- The formula ensures data consistency while allowing maximum flexibility in processing ranges

#### Configured Limits

After calculating the valid range from dependencies, configured limits are applied:

```yaml
limits:
  min: 1704067200  # Don't process before this position
  max: 1735689600  # Don't process after this position
```

Final range:
- `final_min = MAX(calculated_min, configured_min)`
- `final_max = MIN(calculated_max, configured_max)`

#### Validation Flow

```mermaid
flowchart TD
    Start([Scheduled Task]) --> CalcBounds[Calculate Valid Bounds¹<br/> max_valid, min_valid]
    
    CalcBounds --> CheckMode{Forward Fill<br/>or Backfill?}
    
    CheckMode -->|Forward Fill| GetNextPos[Get Next Position]
    CheckMode -->|Backfill| ScanGaps[Scan for gap]
    
    GetNextPos --> CheckFull{"position + interval<br/><= max_valid?"}
    ScanGaps --> GapFound{Gap Found?}
    
    CheckFull -->|Yes| Process[✅ Process Full Interval]
    CheckFull -->|No| CheckPartial{allow_partial_intervals?}
    
    CheckPartial -->|No| Wait1[⏳ Wait for Dependencies]
    CheckPartial -->|Yes| CalcAvail["available = <br/>max_valid - position"]
    
    CalcAvail --> CheckMin{"available >=<br/>min_partial_interval?"}
    CheckMin -->|No| Wait2[⏳ Wait for Dependencies]
    CheckMin -->|Yes| ProcessPartial["✅ Process Partial Interval<br/>interval = available"]
    
    GapFound -->|No| Done[✅ No Gaps]
    GapFound -->|Yes| AdjustGap[Adjust interval to gap size²]
    AdjustGap --> ProcessGap[✅ Process Gap]
    
    style Start fill:#e3f2fd,stroke:#1565c0,stroke-width:2px,color:#0d47a1
    style CalcBounds fill:#f3e5f5,stroke:#6a1b9a,stroke-width:2px,color:#4a148c
    style CheckMode fill:#fff8e1,stroke:#f57f17,stroke-width:3px,color:#f57f17
    style GetNextPos fill:#e8eaf6,stroke:#3949ab,stroke-width:2px,color:#1a237e
    style CheckFull fill:#fff8e1,stroke:#f9a825,stroke-width:2px,color:#f57f17
    style CheckPartial fill:#fff8e1,stroke:#f9a825,stroke-width:2px,color:#f57f17
    style CheckMin fill:#fff8e1,stroke:#f9a825,stroke-width:2px,color:#f57f17
    style GapFound fill:#fff8e1,stroke:#f9a825,stroke-width:2px,color:#f57f17
    style Process fill:#2e7d32,stroke:#1b5e20,stroke-width:2px,color:#fff
    style ProcessPartial fill:#43a047,stroke:#2e7d32,stroke-width:2px,color:#fff
    style ProcessGap fill:#2e7d32,stroke:#1b5e20,stroke-width:2px,color:#fff
    style Done fill:#2e7d32,stroke:#1b5e20,stroke-width:2px,color:#fff
    style Wait1 fill:#ef6c00,stroke:#e65100,stroke-width:2px,color:#fff
    style Wait2 fill:#ef6c00,stroke:#e65100,stroke-width:2px,color:#fff
    style ScanGaps fill:#e8eaf6,stroke:#3949ab,stroke-width:2px,color:#1a237e
    style CalcAvail fill:#e8eaf6,stroke:#3949ab,stroke-width:2px,color:#1a237e
    style AdjustGap fill:#e8eaf6,stroke:#3949ab,stroke-width:2px,color:#1a237e
```

**¹Valid Bounds Calculation:**
- `min = MAX(MIN(external dependency mins), MAX(transformation dependency mins))`
- `max = MIN(all dependency maxes)`
- Apply configured limits if present

**²Gap Adjustment:**
- `gap_size = position - min_valid`
- `adjusted_interval = MIN(gap_size, interval)`

#### Example Scenario: Standard Validation

Consider a model with these dependencies:
- External: `ethereum.blocks` (min: 1000, max: 5000, lag: 100)
- External: `ethereum.transactions` (min: 900, max: 4900)
- Transformation: `analytics.hourly` (min: 1500, max: 4500)
- Transformation: `analytics.daily` (min: 2000, max: 4000)

**Step-by-step calculation:**

1. **Apply lag to external models:**
   - `ethereum.blocks`: max becomes 4900 (5000 - 100 lag)
   - `ethereum.transactions`: max stays 4900 (no lag)

2. **Calculate min_valid:**
   - External mins: MIN(1000, 900) = 900 ← Can start when first external has data
   - Transformation mins: MAX(1500, 2000) = 2000 ← Need all transformations
   - Final: MAX(900, 2000) = 2000 ← More restrictive requirement wins

3. **Calculate max_valid:**
   - All maxes: [4900, 4900, 4500, 4000]
   - Final: MIN(all) = 4000 ← Stop at earliest endpoint

4. **Result:** Valid range is [2000, 4000]
   - Can't start before 2000 (waiting for `analytics.daily`)
   - Must stop at 4000 (where `analytics.daily` ends)

#### Example Scenario: Partial Interval Processing

Consider a transformation with:
- **Configuration**: `interval.max: 100`, `interval.min: 20` (partial intervals enabled when min < max)
- **Current position**: 1000
- **Dependency max_valid**: 1050 (only 50 units of data available)

**Processing decision:**

1. **Full interval check**: position (1000) + interval.max (100) = 1100 > max_valid (1050) ❌
2. **Partial interval enabled**: interval.min (20) < interval.max (100) ✅
3. **Available data**: max_valid (1050) - position (1000) = 50 units
4. **Minimum check**: available (50) >= interval.min (20) ✅
5. **Result**: Process partial interval of 50 units (positions 1000-1050)

Next cycle when dependencies have more data (e.g., max_valid reaches 1150), the transformation continues from position 1050.

### Key Validation Features

- **Pull-through validation**: Workers always verify dependencies at execution time, not just at scheduling
- **OR dependency groups**: Models can specify alternative dependencies using array syntax `["option1", "option2"]`, processing continues if at least one is available
- **Lag handling**: External models with `lag` configured have their max boundary adjusted during validation to ignore recent, potentially incomplete data
- **Coverage tracking**: The admin table tracks all completed intervals, enabling precise dependency validation
- **Automatic retry**: Failed validations are automatically retried on the next schedule cycle
- **Cascade triggering**: When a model completes, all dependent models are immediately (within 5 seconds) checked for processing
- **Partial interval processing**: When `interval.min < interval.max`, forward fill can process partial intervals based on available dependency data instead of waiting for full intervals. This reduces processing lag when dependencies are incrementally updating. Set `interval.min` to control the minimum acceptable chunk size, or use `interval.min = interval.max` to enforce strict full intervals only

This validation system ensures that:
1. No model processes data before its dependencies are ready
1. Processing can automatically resume when dependencies become available
1. Data consistency is maintained even in distributed environments

## Frontend UI

CBT includes an optional web-based frontend for visualizing and managing your data transformations.

### Configuration

Enable the frontend in your `config.yaml`:

```yaml
frontend:
  enabled: true
  addr: ":8080"  # Listen address (default: :8080)
```

The frontend provides:
- Real-time visualization of transformation pipelines
- Model dependency graphs
- Transformation status monitoring
- Interactive exploration of your data models

### REST API

The frontend service also serves a REST API for querying model metadata and transformation state. There is no separate `api:` configuration block — the API is enabled with the `frontend:` block above and shares its listen address, with endpoints available under `/api/v1/*`.

#### List Models
```bash
GET /api/v1/models

Query Parameters:
- type (optional): Filter by "transformation" or "external"
- database (optional): Filter by database name

Example:
curl http://localhost:8080/api/v1/models?type=transformation&database=analytics
```

Response:
```json
{
  "models": [
    {
      "id": "analytics.block_stats",
      "type": "transformation",
      "database": "analytics",
      "table": "block_stats",
      "config": {
        "type": "incremental",
        "database": "analytics",
        "table": "block_stats"
      },
      "dependencies": ["ethereum.beacon_blocks"],
      "dependents": ["analytics.hourly_rollup"]
    }
  ],
  "total": 1
}
```

#### Get Model Details
```bash
GET /api/v1/models/{model_id}

Example:
curl http://localhost:8080/api/v1/models/analytics.block_stats
```

Response:
```json
{
  "id": "analytics.block_stats",
  "type": "transformation",
  "database": "analytics",
  "table": "block_stats",
  "config": {
    "type": "incremental",
    "interval": { "max": 3600, "min": 0 }
  },
  "dependencies": ["default.block_entity"],
  "dependents": ["analytics.hourly_rollup"]
}
```

#### API Documentation

The full OpenAPI specification is available at `/api/openapi.yaml`.

#### Development

Regenerate API code after modifying the OpenAPI spec:
```bash
make generate-api
```

## Management API

CBT includes optional management endpoints for administrative operations (e.g. deleting or consolidating admin-table records), served under `/api/v1/admin`. Enable them with the `management:` block in your `config.yaml`:

```yaml
management:
  enabled: true

  # Authentication is optional. If not configured, management endpoints are open.
  auth:
    # Bearer token auth: Authorization: Bearer <password>
    password: "change-me"

    # OpenID Connect, with any provider. See "Sign in with OIDC" below:
    oidc:
      issuer_url: "https://sso.example.com"
      client_id: "cbt"
      callback_url: "http://localhost:8080/api/v1/auth/oidc/callback"
      allowed_groups: ["data-team"]

    # GitHub OAuth auth:
    github:
      client_id: "your-github-oauth-client-id"
      client_secret: "your-github-oauth-client-secret"
      callback_url: "http://localhost:8080/api/v1/auth/github/callback"
      # Require users from this org (or set allowed_users below).
      org: "your-github-org"
      # allowed_users:
      #   - "octocat"
      # Session duration for Redis-backed login sessions (default: 24h)
      session_ttl: 24h
```

Three authentication modes are supported (and can be enabled together):

- **OIDC**: users in one of `allowed_groups` log in with any OpenID Connect provider. See [Sign in with OIDC](#sign-in-with-oidc).
- **Bearer password**: clients send `Authorization: Bearer <password>` with each request.
- **GitHub OAuth**: users log in via GitHub; access requires membership of the configured `org` or being listed in `allowed_users`. Login sessions are stored in Redis with the configured `session_ttl`.

### Sign in with OIDC

People in one of `allowed_groups` can sign in. They can use the management endpoints and see [private models](#model-visibility). GitHub and password sign-in don't show private models.

| Key | Default | |
| --- | --- | --- |
| `issuer_url` | required | Exactly as the provider's metadata has it, including a trailing slash |
| `client_id` | required | |
| `client_secret` | none | Leave it out for a public client. Sign-in always uses PKCE |
| `callback_url` | required | The full URL of `/api/v1/auth/oidc/callback`, registered with the provider |
| `allowed_groups` | required | A person needs one of them |
| `groups_claim` | `groups` | A claim with one string or a list, in the ID token or from the userinfo endpoint |
| `scopes` | `openid`, `profile` | Add the one your provider needs for groups, often `groups` |
| `session_ttl` | `24h` | CBT checks groups at sign-in, so someone who leaves a group keeps access until their session ends |

CBT needs the provider only while someone signs in. Sessions are stored in Redis, so while Redis is down nobody sees private models.

## License

MIT