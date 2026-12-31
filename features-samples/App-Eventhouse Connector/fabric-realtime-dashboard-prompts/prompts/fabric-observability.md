# Fabric observability: Fabric Signal Room

Investigate a missed refresh by comparing capacity state, job runs, query durations, and table updates. This is a **read-only app over a fixed demo**, not a live monitor. The walkthrough covers 08:00-09:00 UTC on 21 December 2026.

Follow [Getting started](../docs/getting-started.md) with a separate, writable demo KQL database. Prepare the example records there outside the app, not in the read-only Workspace Monitoring database. The app reads those records through saved queries. The capacity and items in the prompt are inventory examples, not resources to provision.

## Copy this prompt

```text
# Build a focused Fabric observability app

Build Fabric Signal Room: a read-only operational app for a data platform engineer asking, "Which Fabric item should I inspect when the morning refresh misses its window?"

The observed system must be Microsoft Fabric itself: capacities, workspaces, Pipelines, Notebooks, Lakehouses, Eventhouses and explicitly configured data tables. Do not reskin a microservice dashboard with Fabric names.

## Model the estate and its provenance

Model one provisioned F64 capacity, Commercial Analytics, containing two workspaces:
- Commercial Data: Daily sales refresh Pipeline; Curate daily orders Notebook; Sales lakehouse; configured Lakehouse table curated.daily_orders.
- Real-Time Sales: Sales analytics Eventhouse; Sales KQL database; configured KQL table SalesEvents.

Define these as inventory records. Do not provision, overload, resize or remediate workload items/capacities. Keep the storage Eventhouse separate from the observed Eventhouse.

Use a normal writable demo KQL database, not Fabric's read-only Workspace Monitoring database. Borrow only verified selected columns/types from current Microsoft Learn documentation:
- ItemJobEventLogs: job identities, states and scheduled/start/end timestamps.
- FabricDataPipelinesActivityRunsLogs: PipelineRunId, activity identities, status, timestamps and failure type.
- EventhouseQueryLogs: operation IDs, durations, statuses, query text and resource observations.
- EventhouseMetrics: named, dimensioned metrics with sum/count/min/max.
- Fabric capacity Summary/State CloudEvents from Real-Time hub: a separate source, not Workspace Monitoring or Capacity Metrics tables.

Use app-owned tables and clearly app-owned row identity and source-schema metadata. Keep inventory, dependency and table-observation records separate. No private identities, secrets, private URLs or confidential query text.

## Tell one bounded story

Use a bounded walkthrough for 21 December 2026, 08:00-09:00 UTC:
- Baseline: scheduled jobs and business queries complete normally.
- Pressure: explicit capacity State evidence says InteractiveDelay; smoothed CU utilization and workload durations rise in the same window.
- Investigation: a failed Pipeline run has an authored validation error. Do not claim capacity caused it. Show its exact parent run and three activities.
- Recovery: select 08:50-09:00 and recompute the narrower window. Explicit State evidence changes to NotOverloaded and later table-update observations fall within a configured demonstration target.

Compute displayed values from stored rows. Keep the selected UTC window visible on every investigation. Do not describe the values as benchmarks or claim a live or production feed.

## Build the investigation flow

Provide an overview with capacity/workspace/item filters, source labels, a time cursor and Baseline/Pressure/Recovery selections. Show separate cards for smoothed provisioned CU utilization, explicit capacity state, terminal/failed jobs, business-query p95 and weighted Queued ingestion latency.

Align capacity and workload trends in time, but label their independent scales. Provide a keyboard-accessible item-by-five-minute heatmap. Selection scopes the item and interval while preserving capacity-wide context as explicitly labeled context.

Open a run/activity drawer with source table, IDs, schedule/start/end times, status and sanitized diagnostics. Open business-query evidence separately. An inspector must display the actual application-authorized saved query and bound parameters, not claim to be an unrestricted KQL console.

Provide an Items & tables view with workspace/item/database/table hierarchy, entity types and per-source coverage. Clearly label configured dependencies and authored table observations. Unknown database freshness and uncollected row counts must remain unknown.

## Preserve metric meaning

Use a shared UTC start/end/cutoff, end-exclusive. Deduplicate repeated ingestion by stable RowId, and count business observations by their source-specific identity.

For jobs, keep the latest state at the cutoff; count Completed and Failed terminal jobs ending in the selected interval. In-progress is a separate as-of snapshot. Activities are not additional Pipeline runs. Schedule-to-start delay is not execution duration and is not automatically throttling delay.

Estimate query p95 from underlying per-operation durations; state whether all terminal statuses or only verified successful statuses are included. Never average precomputed p95s. Inspect native status values before mapping a new source; the current adapter's values are not a universal enum.

Compute capacity utilization as used CU milliseconds divided by provisioned CU times window milliseconds. Preserve smoothed 30-second source windows. CU above 100% alone does not establish throttling; use explicit State evidence and source-specific policies. Never label CU as CPU% or invoiced cost.

For IngestionLatencyInSeconds, divide sum(MetricSumValue) by sum(MetricCount) within a consistent dimension scope. Do not equate it with table freshness. Table age requires a separate last-successful-update observation and an explicit demo target.

Do not invent a universal TraceId. PipelineRunId-to-job identity must be verified or explicitly mapped. Capacity/time correlation is not request tracing or causal proof. Missing coverage, empty populations and errors must remain visible, never zero/healthy or an unrelated fallback.

## Prove the result

Read stored record counts back independently. Include deliberate retry duplicates and verify job counts, query counts and weighted metrics remain invariant. Reconcile one selected window and the narrower recovery window.

Exercise keyboard item/time selection, run/activity associations, query evidence, exact KQL parameters, configured assets, missing workspace coverage, both themes and a narrow viewport. Verify the app-to-deployed-connector-to-Eventhouse path; distinguish local authenticated checks from user-confirmed hosted checks and reloads.

## Authoritative starting points

- https://learn.microsoft.com/en-us/fabric/fundamentals/workspace-monitoring-overview
- https://learn.microsoft.com/en-us/fabric/fundamentals/item-job-event-logs
- https://learn.microsoft.com/en-us/fabric/data-factory/workspace-monitoring
- https://learn.microsoft.com/en-us/fabric/real-time-intelligence/monitor-logs-query
- https://learn.microsoft.com/en-us/fabric/real-time-intelligence/monitor-metrics
- https://learn.microsoft.com/en-us/fabric/real-time-hub/explore-fabric-capacity-overview-events
- https://learn.microsoft.com/en-us/fabric/enterprise/metrics-app

Verify current source schemas and tenant availability before building a live adapter. Fabric's Monitor hub, Capacity Metrics, Workspace Monitoring and Admin monitoring solve different needs; this custom workflow complements them.
```
