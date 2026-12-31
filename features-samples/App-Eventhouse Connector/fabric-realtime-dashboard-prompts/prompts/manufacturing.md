# Manufacturing: Plant Control Room

Start with plant health, then drill into a line or machine to investigate downtime, quality, and sensor trends. For example, see the [plant overview](../assets/screenshots/manufacturing/03-manufacturing-plant-overview.png) and [sensor telemetry](../assets/screenshots/manufacturing/04-manufacturing-sensors-and-telemetry.png).

Follow [Getting started](../docs/getting-started.md) to connect your Fabric app to a KQL database. Confirm the source schema with your coding agent, then copy the block below into the app project.

## Copy this prompt

```text
# Create a Real-Time Manufacturing Operations Dashboard

Create a fully functional, interactive Manufacturing Operations Dashboard ("Plant Control Room") within my Fabric App, using real-time data from the connected Microsoft Fabric Eventhouse:

## Objective

Build a professional, control-room-grade dashboard that helps plant managers, production supervisors, maintenance engineers, and quality teams monitor production in real time, detect equipment and quality issues before they cause downtime or scrap, understand the root causes of lost production, and act quickly.

The dashboard should provide an at-a-glance view of plant health, surface emerging risks as they happen, and enable fast investigation from plant level down to an individual machine.

## 1. Discover and understand the data

Before creating the dashboard:

- Explore the Eventhouse schema (tables, columns, data types, materialized views, functions) and examine representative records.
- Understand the meaning of timestamps, identifiers, statuses, units of measure, and ingestion cadence (how frequently new events arrive).

Identify which datasets represent manufacturing activities, such as:
  - Machine/sensor telemetry (temperature, vibration, pressure, power, speed, current)
  - Machine state changes (running, idle, stopped, fault, setup, maintenance)
  - Production counts (good units, rejects/scrap, cycle times)
  - Quality measurements (dimensions, weights, inspection results, specification limits)
  - Alarms, events, downtime reasons, work orders, shifts, and production plans/targets
  - Asset hierarchy (plant → line/area → machine/work center)

- Infer relationships between datasets only where supported by shared identifiers and actual data (e.g., machine ID, line ID, order ID, shift).
- Determine the time grain, history depth, and latency of the data, and choose default time windows accordingly.
- Prioritize KPIs that provide actionable operational insights rather than simple record counts.

Important: Do not assume specific table names, column names, units, or data structures. Adapt all KQL queries and visualizations to the actual Eventhouse schema. Run each query and inspect its actual result shape before binding it to a visual.

## 2. Identify meaningful manufacturing KPIs

Use your knowledge of manufacturing operations (ISA-95, OEE, TPM, Lean, SPC practices) to identify the most valuable metrics supported by the available data.

Consider the following business areas:

**Production performance**

- OEE (Overall Equipment Effectiveness) and its components: Availability × Performance × Quality
- Throughput / units produced vs. plan or target, by hour, shift, line, or product
- Actual vs. ideal cycle time
- Production attainment and schedule adherence

**Equipment health and maintenance**

- Live machine status across the plant floor (running, idle, stopped, fault, maintenance)
- Sensor readings against operating limits
- Anomalies detected in telemetry (e.g., abnormal vibration or temperature)
- Predicted time until a sensor reaches its limit (predictive maintenance)
- Asset health score, MTBF, and MTTR where event history supports them

**Downtime and losses**

- Total downtime and lost production time
- Downtime by reason, ranked (Pareto) to expose the biggest loss drivers
- Machines or lines with recurring stoppages
- Micro-stops and speed losses where data granularity allows

**Quality**

- First-pass yield, scrap/reject rate, and defects by type
- Statistical Process Control (SPC): control charts with mean and control limits (UCL/LCL), and out-of-control points highlighted
- Process capability (Cp/Cpk) where specification limits are available
- Quality drift linked to equipment conditions

**Alerts and exceptions**

- Active alarms and their severity
- Anomaly and forecast-based early warnings
- Conditions requiring immediate attention, sorted by severity and recency

These are examples of potentially useful KPIs, not mandatory requirements.

Only include metrics that can be meaningfully calculated from the available data. Do not fabricate metrics, assume missing information, or use synthetic data.

When calculating KPIs, use standard manufacturing definitions (for example, OEE = Availability × Performance × Quality, using planned production time and ideal cycle time) and clearly communicate any assumptions, such as targets, shift boundaries, or ideal rates that are not present in the data.

## 3. Leverage the unique capabilities of Eventhouse and KQL

The dashboard must showcase what makes Eventhouse ideal for real-time manufacturing analytics. Where supported by the data, use:

- Time-series analysis: make-series and bin() for gap-filled trends at the right grain.
- Anomaly detection: series_decompose_anomalies() to flag abnormal sensor behavior against a learned baseline.
- Forecasting: series_decompose_forecast() or series_fit_line() to project sensor trends and estimate time until a limit breach.
- Latest state per asset: arg_max() to show the current status of every machine.
- Pre-aggregation: recommend materialized views (e.g., per-minute OEE components) and update policies for parsing and enriching raw streams, if they would materially improve performance.
- Windowed statistics: rolling averages, standard deviations, and percentiles for SPC and baselines.

For transparency and education, make the KQL behind each visual viewable from that visual (for example, a "Show KQL" toggle with a copy button), labeled with the Eventhouse capabilities it uses.

## 4. Design the dashboard

Create a visually compelling, professional dashboard optimized for a manufacturing control room. It should be clean, high-contrast, and readable from a distance, with consistent status colors (e.g., green = running, amber = idle/warning, red = stopped/fault, blue/gray = maintenance). Default to a light theme, with a toggle for dark mode.

Organize the experience into three layers:

### Plant overview

- A header showing live status (live/paused indicator, last event time, ingestion rate, and latency where available).
- 4–6 prominent KPI cards, typically: OEE with its A/P/Q breakdown against targets, units produced vs. plan, machines running, active alarms, and average asset health.
- A factory floor map: a grid of all lines and machines, each tile showing live status, key sensor values, and a health indicator. Unhealthy machines should stand out immediately.

### Operational trends and analysis

Choose appropriate visualizations based on the available data, such as:

- Live telemetry time series per line/machine, with operating limits and anomaly markers
- Throughput by hour or shift (stacked by line) against the plan/target line
- SPC control chart for a critical quality characteristic, with UCL/mean/LCL and out-of-control points highlighted
- Downtime Pareto chart (bars by reason plus a cumulative-percentage line)
- A live alerts/event stream, filterable by severity

### Machine details (drill-down)

Selecting a machine (from the floor map, a chart, or an alert) opens a detail view showing:

- All current sensor readings against their limits
- Trend charts with anomalies and a forward forecast, including the projected time to reach a limit
- Production and health statistics for the machine
- The machine's recent alerts and events
- The KQL used for this view

## 5. Enable real-time monitoring and interactivity

The dashboard must demonstrate real-time capabilities with Microsoft Fabric Eventhouse.

Implement:

- Live refresh: Automatically update data at an interval that matches the ingestion cadence, with a visible live indicator and a pause/resume control.
- Time-range selection: Allow users to explore different periods (e.g., last 15 minutes, last hour, current shift, last 24 hours).
- Interactive filtering: Provide relevant filters based on the available data, such as line, machine, product, shift, status, or alarm severity.
- Cross-visual interaction: Selections in one visual (e.g., a line, machine, or downtime reason) should filter or highlight related views.
- Drill-down: Navigate from plant-level KPIs to line, machine, and individual event records.
- Dynamic KPIs: Ensure all metrics respond correctly to filters and time-range selections.
- Resilience: Show clear loading, empty, and error states. Never hide a failed query behind an endless loading indicator.

## 6. Ensure the dashboard is meaningful and operational

Apply the following principles:

- Prioritize operational relevance over the number of visualizations.
- Highlight exceptions, anomalies, and emerging risks rather than only presenting aggregate statistics.
- Prefer actionable metrics (what is failing, where, why, and what will happen next) over generic counts.
- Use clear manufacturing terminology and business-friendly labels, with units of measure on every value.
- Ensure visualizations are connected through consistent filtering and interaction.
- Select sensible default time ranges based on the available data.
- Avoid empty or misleading visualizations; if a metric cannot be supported by the data, omit it and explain why.
- Never invent data, metrics, targets, or unsupported relationships. If no Eventhouse is connected or required data is missing, stop and ask; use clearly labeled sample data only if I explicitly approve it.
- Ensure accessibility: sufficient contrast, keyboard navigation, and text labels that do not rely on color alone.

## Expected outcome

- A fully functional, industry-specific Real-Time Manufacturing Operations Dashboard powered by the specified Eventhouse.
- The dashboard should automatically adapt to the available data, present meaningful manufacturing KPIs (OEE, throughput, downtime, quality, and equipment health), detect anomalies and predict issues before they occur, refresh as new data arrives, and provide an interactive experience for monitoring and investigating plant operations from the factory floor down to an individual machine.
- Validate the generated KQL queries and dashboard interactions against the connected Eventhouse before completing the implementation, and summarize the KPIs included, the assumptions made, and any metrics omitted due to missing data.
```

## Validate the dashboard

- Check that each machine has one latest state. Don't count telemetry samples as production events. Convert cumulative counters to increments and account for resets.
- Confirm units, time zones, and shift boundaries. Omit OEE unless you have a trusted measure or all three components: availability, performance, and quality.
- Distinguish statistical anomalies from confirmed faults. Check that refresh preserves the selected line and machine.

Next, add [Live Floor](live-floor.md) to the same app. It reuses the dashboard's machine details, queries, and status colors.
