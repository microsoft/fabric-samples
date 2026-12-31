# Healthcare: Hospital Operations Real-Time Dashboard

Build a live operations dashboard that helps hospital leaders and unit managers see **where pressure is building right now**: which units are filling up, where patients are waiting, and which units need attention.

This template works with any healthcare data in your Eventhouse. The coding agent first discovers what your data contains, then builds the richest dashboard your data can support:

| If your data includes... | You get... |
|---|---|
| Admission, discharge and transfer events, and/or bed status | **Patient flow and capacity**: census, occupancy, available beds, admissions vs. discharges, surge alerts |
| Emergency department or queue events (arrival, triage, seen, admitted, left) | **Patient waits**: patients waiting, time to be seen, boarding, wait-time trends |
| Clinical readings (vital signs, device or monitoring data) | **Clinical monitoring**: out-of-range readings by unit, units with rising alert rates, live alert feed |
| Only timestamps, facilities and units | **Activity monitoring**: activity by hospital and unit, quiet or delayed units, unusual spikes or drops |

The dashboard combines every view your data supports, so richer data gives you a richer dashboard.

## Before you start

- Your Fabric App is created and connected to an Eventhouse. See [Getting started](../docs/getting-started.md).
- Your Eventhouse receives healthcare data continuously, or at least has recent data.
- Synthetic or de-identified data is strongly recommended for demos.

## The prompt

Copy the prompt below into your coding agent. Optionally replace the placeholders in the first section. You can leave them as they are and the agent will work them out from your data.

````text
Build a real-time Hospital Operations Command Center in this Fabric App, using the Eventhouse that is connected to the app.

## Optional inputs (leave as-is to auto-detect)
- Eventhouse / database: <EVENTHOUSE_URI_OR_DATABASE_NAME>
- Tables to focus on: <TABLE_NAMES_OR_"auto">
- Organization name for the title: <ORG_NAME_OR_"Contoso Health">

## Goal
The dashboard is for a hospital operations leader and unit charge nurses. Within 10 seconds of opening it, they must be able to answer:
1. Where is pressure building right now (which hospital, which unit)?
2. Is it getting better or worse over the last hour?
3. What specifically needs attention, and can I drill into it?
Every headline tile and visual must help answer one of these questions. Do not build a data-quality or data-feed dashboard.

## Step 1: Discover the data (do this before writing any UI)
- List the tables, columns, data types and the most recent timestamp in each table. Sample a few rows from each.
- Map columns to these healthcare concepts. Match by meaning, not only by exact name:
  - Time: event time, observation time, admit/discharge time
  - Location hierarchy: hospital / facility / site → department / unit / ward → bed / room
  - Patient flow: encounter or visit ID, event type (admit, discharge, transfer, arrival, triage, seen, left), from/to unit
  - Capacity: bed ID, bed status (occupied, available, cleaning, blocked), staffed or licensed beds
  - Waits and queues: arrival, triage, provider-seen, decision-to-admit, departure times; acuity or triage level
  - Clinical readings: heart rate, SpO2, respiratory rate, blood pressure, temperature, or any numeric measurement with a name/unit
  - Staffing: shift, role, headcount, scheduled vs. actual
- Decide which of these views the data supports (more than one is fine):
  - A. Patient flow and capacity: needs encounter/ADT events and/or bed status
  - B. Patient waits: needs arrival plus at least one later milestone time
  - C. Clinical monitoring: needs numeric clinical readings with a location
  - D. Activity monitoring: needs only time plus location (fallback)
- Write a short data mapping summary (concepts found, concepts missing, views chosen) to a `DATA_MAPPING.md` file in the repo. Show the same summary in the dashboard only inside an "About this data" info panel, never as main content.

## Step 2: Build the views the data supports
Build every supported view. Lead with the most valuable one (A, then B, then C, then D).

A. Patient flow and capacity
- Headline tiles: current census, occupancy %, available beds, admissions in the last hour, discharges in the last hour, net flow (admissions minus discharges).
- Visuals: occupancy by unit as a color-coded grid (hospital → unit), admissions vs. discharges over time, census trend, units at or above the capacity threshold.
- Derive census from events if there is no snapshot: admitted and not yet discharged within the data window. State this method in the info panel.

B. Patient waits
- Headline tiles: patients currently waiting, median time to be seen, longest current wait, patients boarding (admitted but still waiting for a bed).
- Visuals: waiting patients by unit and acuity, wait-time trend (median and 90th percentile), arrivals per hour vs. typical.

C. Clinical monitoring
- Headline tiles: out-of-range readings in the last hour, units with an alert, % of readings out of range, trend vs. the previous hour.
- Visuals: alert heatmap (unit × time), out-of-range rate by unit, live feed of the most recent out-of-range readings (time, unit, measurement, value), and a measurement selector to show each vital's distribution and trend by unit.

D. Activity monitoring (use as the main view only when A–C are not possible)
- Headline tiles: active units, units with no recent data, activity vs. the same window earlier, biggest change by unit.
- Visuals: activity by hospital and unit, activity over time, units that went quiet or spiked.
- Never use a raw total row count as a headline tile. Express activity as rate, change or comparison.

## Step 3: Attention and real-time behavior
- Add a "Needs attention" panel at the top. It ranks units by the most important signal available: occupancy over threshold, longest waits, rising alert rate, or a sudden drop or spike in activity. Each row shows the reason in plain language (e.g., "ICU · 94% occupied · +3 admissions in 30 min").
- Color states consistently: green = normal, amber = watch, red = act now.
- Put all thresholds in one config file (e.g., occupancy watch 85% / act 95%; SpO2 < 92; heart rate > 120; wait > 60 min). Label them in the UI as "illustrative thresholds, edit in config". Do not present them as clinical guidance.
- Auto-refresh with a selector (Off, 10s, 30s, 1m, 5m; default 30s) and show "Last refreshed" time. Keep filters and selections during refresh.
- Highlight changes since the last refresh (e.g., briefly flash a tile whose value changed status).

## Step 4: Interaction
- Global filters: time range (15 min, 1 h, 6 h, 24 h, 7 days; default 1 h), hospital, unit. All visuals respond to them.
- Clicking a hospital or unit in any visual filters the whole dashboard to it. Show the active selection and a clear Reset.
- Drill-down: hospital → unit → detail panel with that unit's trends and most recent events or readings.
- Organize into tabs only if there are more than ~8 visuals: Overview (attention panel + headline tiles + key visuals) first, then one tab per supported view.

## Data accuracy and privacy rules
- Use only fields that exist. Never invent metrics, fields or values. If a metric cannot be computed, leave it out of the main view and list it in the "About this data" panel with the missing field.
- Show the calculation behind every tile in a tooltip (e.g., "Occupied beds ÷ staffed beds, latest status per bed").
- Never display patient names, MRNs, dates of birth or other direct identifiers, even if they exist in the data. Show aggregates; detail feeds show unit, time and measurement only.
- Handle late or missing data honestly: show "No recent data" on a unit rather than zero.
- Display times in the user's local time zone, with UTC in tooltips.

## Design
- Clean, modern, light theme with a dark-mode toggle. Title: "<ORG_NAME> Hospital Operations Command Center". Subtitle: data window and refresh status.
- Business language everywhere: "Patients waiting", not "queue_rows"; "Out-of-range readings", not "flagged samples".
- Headline numbers large, with a trend arrow vs. the previous period.
- Fits a 1920 × 1080 screen without scrolling for the Overview tab.

## When you're done
- Run the app and confirm every visual returns data for the default time range. Fix any empty or broken visual, or remove it.
- Summarize: views built, key metrics and how each is calculated, thresholds used, and concepts not found in the data.
````

## What to expect

- **Rich data** (admissions, discharges, transfers and beds): a capacity and patient-flow command center with occupancy by unit, admissions vs. discharges, and surge alerts.
- **Readings only**: a clinical monitoring dashboard focused on out-of-range readings and units needing attention.
- **Minimal data**: an activity monitor that highlights quiet, delayed or spiking units. It's useful, but much less compelling. Consider enriching your sample data.

The agent writes `DATA_MAPPING.md` to your repo, showing how it understood your data. Check it first if the dashboard isn't what you expected.

## Customize it

- **Different audience:** change the Goal section (e.g., "for an ED charge nurse" or "for a regional network COO").
- **Your thresholds:** edit the values in Step 3, or later in the generated config file.
- **Your terminology:** add a line such as "Our units are called wards; our facilities are called campuses."

## Validate before you share

- Compare two or three headline numbers with a direct query on your Eventhouse.
- Read `DATA_MAPPING.md` and the "About this data" panel to confirm the agent's assumptions.
- Check that no patient identifiers appear anywhere, including tooltips and detail panels.

## Limitations

- Output depends on your data. Concepts the data lacks (e.g., bed status) can't be shown, and the agent is told not to invent them.
- Thresholds are illustrative, not clinical guidance.
- Census derived from events is only as complete as the data window. Patients admitted before the window starts may be missed.
- AI-generated code can vary between runs. Review the result before sharing it, and before any operational use.
