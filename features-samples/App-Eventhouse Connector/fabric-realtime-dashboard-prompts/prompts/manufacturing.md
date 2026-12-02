# Manufacturing Operations Command Center

Build a real-time view of production performance, equipment health, downtime, quality, and operational exceptions. The prompt discovers machine, line, work-order, telemetry, and production semantics before calculating KPIs.

## What you’ll build

- Plant, line, and machine operating-state monitoring
- Production volume, throughput, downtime, and quality views
- Machine-health, alarm, anomaly, and maintenance investigation
- OEE only when Availability, Performance, and Quality are defensible
- Live refresh, stable filters, cross-filtering, and drill-through

## Before you start

Review the [Getting started guide](../docs/getting-started.md) and make sure your Fabric App can access the intended Eventhouse. You may edit the scenario, terminology, default time range, refresh interval, or visual priorities before running the prompt.

## Copy this prompt

```text
Create a Manufacturing Operations Command Center

Build a fully functional, interactive manufacturing operations dashboard using the Eventhouse already connected to this Fabric App.

The dashboard should help plant and production teams monitor operations in real time, understand production performance, identify equipment and quality problems, and investigate individual plants, lines, machines, work orders, and production events.

1. Discover and understand the data

Before building the dashboard, examine the connected Eventhouse to identify:

- Plants, sites, production areas, lines, cells, and machines.
- Machine, asset, or equipment identifiers.
- Production runs, work orders, products, batches, and shifts.
- Machine states such as running, idle, stopped, blocked, setup, maintenance, or faulted.
- Production counts, good units, rejected units, scrap, and rework.
- Planned production time, runtime, cycle time, ideal rate, and targets.
- Downtime events, reasons, duration, and planned versus unplanned downtime.
- Sensor telemetry such as temperature, vibration, pressure, speed, current, and energy use.
- Quality inspections, defects, alarms, maintenance events, and anomaly signals.
- Timestamps, units of measure, status fields, and relationships between datasets.

Inspect representative records and profile the relevant tables.

Determine whether each dataset represents:

- High-frequency telemetry.
- A state-change event stream.
- A periodically updated machine snapshot.
- A production or quality transaction.
- A downtime interval.
- Master or reference data.
- Historical, live, or simulated data.

Identify the grain and update pattern of each dataset. Determine whether multiple records are telemetry samples, state changes, or updates to the same production entity.

Do not assume specific database, table, column, or machine-state names. Map the actual schema to manufacturing semantic roles using observed values and relationships.

Validate relationships between plants, lines, machines, work orders, and products before using them in calculations.

If multiple manufacturers or unrelated plant networks exist, select the configured organization or clearly separate them. Do not silently aggregate unrelated operations.

If the data cannot identify at least a timestamp and a plant, line, machine, work order, or production entity, create a schema and compatibility view rather than fabricated manufacturing KPIs.

2. Build the operational dashboard

Create a professional Manufacturing Operations Command Center organized around the following areas.

Plant overview

Display 4–6 of the most meaningful KPIs supported by the data, such as:

- Current production volume.
- Throughput.
- Active or running machines.
- Machines stopped, idle, or faulted.
- Availability.
- Performance.
- Quality or first-pass yield.
- Overall Equipment Effectiveness.
- Downtime.
- Scrap or defect rate.
- Production versus target.
- Active alarms or anomalies.

Only display metrics that can be calculated reliably.

Show:

- Current operating state across plants and lines.
- Recent production performance.
- The most important active exceptions.
- The last event timestamp and data freshness.
- Performance relative to a previous shift or period when the comparison is valid.

Production performance

Create an interactive production view that can include:

- Production volume and throughput over time.
- Good, rejected, scrapped, and reworked units.
- Performance by plant, line, product, shift, or work order.
- Production versus target.
- Cycle-time or run-rate trends.
- Shift comparison.
- Bottleneck lines or machines.
- Changeover duration and frequency.
- Production loss by reason.

Make a plant, line, or machine status visualization the dominant operational view. Depending on available data, use:

- A plant or line status grid.
- A factory topology view.
- A machine health matrix.
- A line-by-time heatmap.
- A ranked production performance view.

Use an actual plant topology only when reliable topology or hierarchy data exists. Do not invent physical layouts.

Equipment health

Create a machine-health view that allows users to:

- Select a plant, line, and machine.
- See the latest known machine state.
- Review available sensor trends.
- View alarms and fault events.
- Compare current readings with historical behavior.
- Identify machines with unusual readings or repeated interruptions.
- Understand recent maintenance activity.
- Review the ordered event and state timeline.

Use configured operating limits when available.

If no configured limits exist, statistical deviations may be highlighted only when enough history exists to establish a defensible baseline. Label these as observed anomalies, not confirmed faults.

Do not infer a root cause from correlation alone.

OEE, downtime, and quality

Create analysis views for supported measures such as:

- Overall Equipment Effectiveness.
- Availability, Performance, and Quality components.
- Downtime by plant, line, machine, shift, and reason.
- Planned versus unplanned downtime.
- Mean downtime or interruption duration.
- Quality yield.
- Defect and scrap trends.
- Defect categories.
- First-pass yield.
- Rework.
- Changeover performance.

Calculate OEE only when its components or a trusted precomputed OEE field exist.

When calculating OEE:

- Availability should use operating time divided by planned production time.
- Performance should use a defensible ideal-cycle-time or ideal-rate calculation.
- Quality should use good units divided by total produced units.
- OEE should be Availability × Performance × Quality.

Do not substitute elapsed clock time for planned production time without a documented reason.

Do not estimate missing OEE components. If OEE cannot be calculated, show supported alternatives such as throughput, utilization, yield, downtime, or production versus target.

Machine and event investigation

When a machine, line, work order, or alarm is selected, display available details such as:

- Plant and line.
- Machine or asset identifier.
- Current state.
- Current work order or product.
- Production counts.
- Recent sensor readings.
- Active alarms.
- Downtime history.
- Quality events.
- Maintenance events.
- Recent state changes.
- Ordered raw event details.

Enable navigation from:

Plant → Line → Machine → Work order or event

3. Dashboard design

Create a modern, information-dense interface suitable for a plant control room.

- Use a compact header and minimal filter area.
- Keep production health and active exceptions visible without scrolling.
- Make the plant, line, or machine status view visually dominant.
- Use consistent machine-state colors throughout the dashboard.
- Use accessible colors for normal, warning, critical, idle, stopped, and unknown conditions.
- Show units explicitly for sensor and production measures.
- Use appropriate precision; do not display unnecessary decimal places.
- Separate current state from historical performance.
- Avoid excessive whitespace.
- Use familiar manufacturing terminology derived from the data.
- Do not add customer branding unless it is available in the app configuration or user instructions.

Avoid empty visuals. Replace unsupported visuals with useful alternatives grounded in the available data.

4. Real-time monitoring and interactivity

Implement:

- Automatic data refresh.
- User-selectable refresh intervals of 1, 5, and 30 seconds, defaulting to 5 seconds.
- A clear last-updated timestamp.
- An ingestion-lag or stale-data indicator.
- A time-range selector with a sensible default.
- Filters for available dimensions such as plant, line, machine, shift, product, work order, machine state, alarm severity, and downtime reason.
- Dynamic KPIs that respond to filters and time range.
- Cross-visual filtering.
- Drill-down and drill-through.
- Machine and work-order selection.
- Navigation between plant overview, production, equipment health, quality, and event details.

Populate Plant, Line, Machine, and other entity selectors using stable hierarchy or dimension queries. Do not populate them only from entities active in the current live window.

Default optional filters to All.

Preserve relevant filters and selected entities during refresh.

5. Data accuracy and metric eligibility

Apply the following rules:

- Use actual data from the connected Eventhouse.
- Never fabricate machines, production targets, thresholds, downtime causes, or sensor readings.
- Use the latest valid state record for current machine status.
- Do not count telemetry samples as production events.
- Do not sum cumulative machine counters without converting them into valid increments.
- Detect counter resets before calculating changes.
- Preserve and display units of measure.
- Do not combine measurements expressed in incompatible units.
- Use the plant’s configured timezone or clearly display UTC.
- Do not mix shifts or production days without accounting for the applicable shift calendar.
- Distinguish planned and unplanned downtime only when the data supports the distinction.
- Do not classify an idle machine as failed without an explicit state or rule.
- Use targets and operating limits only when found in the data or configuration.
- Distinguish a detected statistical anomaly from a confirmed equipment fault.
- Handle late, duplicated, missing, and out-of-order events.
- Make derived KPI definitions visible or discoverable.

6. Build and validate

Inspect the existing Fabric App repository before making changes.

Reuse its supported:

- Eventhouse connection.
- Authentication and authorization.
- Fabric SDK or API clients.
- Query patterns.
- Components and visual libraries.
- Navigation.
- Deployment and app-link conventions.

Do not replace the scaffold or invent unsupported APIs.

Build incrementally:

1. Validate access to the connected Eventhouse.
2. Discover and map the schema.
3. Establish entity grain and latest-state logic.
4. Create and execute the core plant and production queries.
5. Build the overview and dominant plant or line visualization.
6. Add machine investigation, quality, downtime, and anomaly views.
7. Add refresh, filters, cross-filtering, and drill-through.
8. Integrate the dashboard into the Fabric App.

Before completing the implementation:

- Execute every generated query.
- Verify the grain and definition of every KPI.
- Validate OEE component calculations when OEE is shown.
- Verify that current-state queries return one latest state per relevant entity.
- Confirm that every visual renders without a query error.
- Verify that filters affect applicable visuals.
- Verify cross-filtering and drill-through.
- Verify that newly received telemetry or production events appear.
- Verify that refresh preserves user context where appropriate.
- Verify that the app opens the completed dashboard.
- Remove or replace empty and misleading visuals.
- Confirm that no credentials or secrets were committed.

If a query or optional visualization fails, correct it or substitute a supported alternative without abandoning the dashboard.

At completion, report:

- The discovered datasets and semantic mapping.
- The entity and event grains used.
- The dashboard pages and visuals created.
- KPI definitions and formulas.
- Omitted KPIs and the missing inputs.
- Timezone, shift, counter, and unit handling.
- The result of each validation check.

Expected outcome:

A complete Manufacturing Operations Command Center powered by the connected Eventhouse, with meaningful plant and production KPIs, machine-health investigation, real-time monitoring, and schema-aware calculations that adapt safely to the available manufacturing data.
```

## Industry-specific notes

- OEE is omitted when its required inputs or a trusted precomputed measure are unavailable.
- The prompt distinguishes telemetry samples, state changes, cumulative counters, and production events to avoid misleading totals.
- Statistical deviations are labeled as observed anomalies, not confirmed faults.

The generated dashboard is a starting point. Validate its queries, KPI definitions, security, privacy, and interactions before using it for business decisions or production workloads.
