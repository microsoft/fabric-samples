# Airline Operations Command Center

Build a real-time view of airline network health, flight activity, airport operations, and disruptions. The prompt discovers the connected Eventhouse schema before selecting KPIs, so it can adapt to different airline data models.

## What you’ll build

- Operational KPIs selected from the data that is actually available
- A live map, network grid, or operations heatmap chosen to fit the schema
- Airport, gate, flight, disruption, and event investigation views
- Live refresh, stable filters, cross-filtering, and drill-through
- Latest-state, timezone, privacy, and duplicate-event validation

## Before you start

Review the [Getting started guide](../docs/getting-started.md) and make sure your Fabric App can access the intended Eventhouse. You may edit the scenario, terminology, default time range, refresh interval, or visual priorities before running the prompt.

## Copy this prompt

```text
Create an Airline Operations Command Center

Build a fully functional, interactive airline operations dashboard using the Eventhouse already connected to this Fabric App.

The dashboard should help airline operations teams monitor flights in real time, identify disruptions, understand airport and network conditions, and investigate individual flights.

1. Discover and understand the data

Before building the dashboard, examine the connected Eventhouse to identify:

- Available airline operational datasets.
- Flight identifiers, schedules, statuses, routes, and aircraft information.
- Scheduled, estimated, and actual departure and arrival times.
- Aircraft positions and telemetry, if available.
- Airports, terminals, gates, stands, and operational milestones.
- Passenger, check-in, boarding, baggage, and turnaround events, if available.
- Delay, cancellation, diversion, maintenance, weather, and disruption events.
- Targets, service-level definitions, thresholds, timezones, and units.
- Timestamps, entity identifiers, status fields, and relationships between datasets.

Inspect representative records and profile the relevant tables before selecting metrics.

Determine whether each dataset represents:

- An immutable operational event stream.
- A mutable flight-status or entity-state table.
- A periodically updated snapshot.
- A schedule or reference dataset.
- Position or telemetry history.
- Historical, live, or simulated data.

Identify whether multiple records describe updates to the same flight, leg, aircraft, gate assignment, bag, or operational event.

Do not assume specific database, table, or column names. Map observed fields to airline business meaning using actual values, types, cardinality, and relationships.

Do not create relationships based only on similar column names. Validate joins using actual identifiers and representative records.

If multiple airlines or operating entities are present, identify the organization represented by the data or use an explicitly selected airline. Do not silently combine unrelated operations.

If the connected data does not contain recognizable airline operational information, create a clear data-compatibility report rather than presenting fabricated airline KPIs.

2. Build the operational dashboard

Create a professional Airline Operations Command Center organized around the following areas.

Operational overview

Display 4–6 of the most meaningful KPIs supported by the data, such as:

- Active and upcoming flights.
- On-time departure or arrival performance.
- Delayed, cancelled, or diverted flights.
- Average or median delay.
- Flights experiencing operational disruptions.
- Passenger or baggage processing status.
- Turnaround milestone compliance.
- Gate or aircraft utilization.
- Active operational alerts.

Select KPIs based on available data. Do not display an example KPI simply because it appears in this prompt.

Show current operational health, important changes, and conditions requiring attention. Where useful and supported, compare each KPI with an appropriate previous period and make the comparison period explicit.

Live network and flight activity

Create an interactive network view that helps users:

- Monitor active, departing, arriving, and upcoming flights.
- Understand flight status and delay trends over time.
- Compare operations by airport, route, terminal, gate, or fleet.
- Identify unusually high disruption levels.
- Highlight flights, airports, routes, or gates requiring attention.

Use an appropriate dominant visualization, such as:

- A live flight map when valid aircraft coordinates exist.
- A route or airport status map when reliable location data exists.
- An airport-by-time operations heatmap.
- A ranked disruption or performance view.
- A network operations status grid.

When a flight map is supported:

- Display the latest valid position of each active flight.
- Use clear operational status indicators.
- Refresh positions automatically.
- Support selecting individual flights.
- Highlight flights experiencing delays or disruptions.
- Show a historical trajectory only when valid location history exists.

Do not invent coordinates, geocode unreliable locations, or present airport weather as weather measured at an aircraft's current position.

Airport and gate operations

Create an airport-centric view that can include:

- Arriving and departing flights.
- Flight schedules and current delays.
- Terminal, gate, or stand assignments.
- Gate occupancy and utilization.
- Potential gate conflicts when gate and timing data support the calculation.
- Turnaround progress and milestone compliance.
- Boarding, check-in, or baggage-processing status.
- Airport weather and operational conditions.
- Disruptions affecting the airport.

Enable navigation between airport, gate, and flight details when the data supports it.

Flight investigation

When a flight is selected, display available information such as:

- Flight number, origin, destination, and current status.
- Airline, aircraft, fleet, and registration information.
- Scheduled, estimated, and actual departure and arrival times.
- Current gate, terminal, or stand.
- Current position, altitude, speed, and heading.
- Delay duration and contributing factors.
- Check-in, boarding, passenger, baggage, and turnaround milestones.
- Relevant airport weather or maintenance conditions.
- An ordered timeline of recent flight events.

Allow navigation from:

Airport or route → Flight → Operational event

Do not expose passenger names, contact details, payment information, travel-document details, or other sensitive personal data.

Disruption and fleet operations

Create an exception view for supported conditions such as:

- Delays, cancellations, and diversions.
- Weather, maintenance, gate, crew, or ground-handling disruptions.
- Routes or airports with elevated disruption levels.
- Aircraft availability or maintenance-related interruptions.
- Missed or late operational milestones.
- Stale feeds, missing events, or unexpected drops in event volume.

Use thresholds and operational classifications found in the data or application configuration. If statistical baselines are used, label exceptions as deviations from observed history rather than confirmed operational causes.

3. Dashboard design

Create a modern, professional, information-dense interface suitable for an airline operations center.

- Use a compact header and minimal filter area.
- Place the highest-value KPIs at the top.
- Make the main map, status grid, or operations heatmap visually dominant.
- Keep active disruptions visible without scrolling.
- Avoid excessive whitespace and decorative visuals.
- Use consistent typography, spacing, time formatting, and units.
- Use accessible semantic colors for normal, warning, critical, cancelled, diverted, delayed, unavailable, and unknown states.
- Use business-friendly airline terminology derived from the data.
- Apply airline-specific branding only when it is available in app configuration or user instructions.
- Clearly label the timezone used by each time-based visual.

Avoid empty visuals. If a planned visual is not supported, replace it with a useful visualization grounded in the available data.

4. Real-time monitoring and interactivity

Implement:

- Automatic data refresh.
- User-selectable refresh intervals of 1, 5, and 30 seconds, defaulting to 5 seconds.
- A clear last-updated timestamp.
- A stale-data or ingestion-lag indicator based on observed event frequency.
- A time-range selector with a sensible default derived from the data.
- Compact filters for available dimensions such as airport, terminal, gate, route, airline, fleet, aircraft, flight status, delay cause, and disruption severity.
- Dynamic KPIs that respond to the active time range and filters.
- Cross-visual filtering.
- Flight, airport, route, and gate selection.
- Drill-down and drill-through.
- Navigation between overview, network activity, airports, flights, disruptions, and event details.

Populate Airport, Route, Flight Status, and similar selectors from stable reference, latest-state, or sufficiently broad historical queries. Do not populate a selector only from records in the current live window.

Default optional filters to All unless a clear application configuration says otherwise.

Preserve relevant filter selections, selected entities, and map position during refresh.

5. Data accuracy and metric eligibility

Apply the following rules:

- Use actual data from the connected Eventhouse.
- Never generate synthetic business data to fill a visual.
- Do not count multiple updates to the same flight leg as separate flights unless they are genuinely separate business events.
- Use the latest valid record when a table represents mutable flight or entity state.
- Distinguish scheduled, estimated, and actual timestamps.
- Use a consistent timezone strategy and never silently mix local time and UTC.
- Calculate on-time performance only when compatible scheduled and actual timestamps exist and the threshold is defined or clearly disclosed.
- Do not assume D0, D15, or another on-time threshold without evidence or an explicit configuration.
- Distinguish departure performance from arrival performance.
- Calculate turnaround time only when compatible start and end milestones exist.
- Calculate gate or aircraft utilization only when valid availability and occupancy intervals exist.
- Do not infer a disruption cause from correlation alone.
- Do not present airport weather as aircraft-position weather.
- Treat position history as a trajectory only when records can be ordered for the same flight or aircraft.
- Use targets and thresholds only when present in data or application configuration.
- Handle missing, late, duplicated, corrected, and out-of-order events gracefully.
- Clearly distinguish current state from historical trends.
- Indicate when data is stale, incomplete, simulated, or unavailable.

6. Build and validate

Inspect the existing Fabric App repository before making changes.

Reuse its supported:

- Eventhouse connection.
- Authentication and authorization.
- Fabric SDK or API clients.
- Query execution patterns.
- Component and visualization libraries.
- Navigation and routing.
- Deployment and app-link conventions.

Do not replace the scaffold or invent unsupported APIs.

Build incrementally:

1. Validate access to the connected Eventhouse.
2. Discover and map the schema.
3. Establish entity grain, latest-state logic, and timezone handling.
4. Create and execute the core operational queries.
5. Build the overview and primary map, grid, or network visualization.
6. Add flight, airport, gate, disruption, and event investigation.
7. Add live refresh, filters, cross-filtering, and drill-through.
8. Integrate the completed dashboard into the Fabric App.

Before completing the implementation:

- Execute every generated query.
- Confirm that each KPI uses the intended business grain and definition.
- Verify latest-state handling for mutable flight records.
- Verify timezone consistency across calculations and visuals.
- Confirm that every visual renders without a query error.
- Verify that filters affect all applicable visuals.
- Verify that cross-filtering and drill-through work.
- Verify that refresh does not reset user context unnecessarily.
- Verify that newly received data appears.
- Verify that the app opens the completed dashboard.
- Remove or replace empty and misleading visuals.
- Confirm that sensitive passenger data is absent from default views, logs, URLs, tooltips, and generated metadata.
- Confirm that no credentials, connection strings, or secrets were added to source control.

If a query or optional visualization fails, correct it or use a supported alternative without abandoning the rest of the dashboard.

At completion, report:

- The datasets and semantic roles discovered.
- The entity and event grains used.
- The generated dashboard pages and visuals.
- The KPIs included and their definitions.
- Any requested KPIs that were omitted and why.
- Timezone and latest-state handling.
- Data-quality or compatibility limitations.
- The result of each validation check.

Expected outcome:

A complete Airline Operations Command Center powered by the connected Eventhouse, with meaningful airline operations KPIs, real-time monitoring, interactive investigation, and a design that adapts safely to the available data.
```

## Industry-specific notes

- A flight map requires valid aircraft or airport coordinates; the prompt substitutes another operational view when location data is unavailable.
- On-time performance, turnaround, and utilization are included only when their required timestamps, thresholds, and entity grains can be validated.
- Passenger personal data is excluded from default views and generated metadata.

The generated dashboard is a starting point. Validate its queries, KPI definitions, security, privacy, and interactions before using it for business decisions or production workloads.
