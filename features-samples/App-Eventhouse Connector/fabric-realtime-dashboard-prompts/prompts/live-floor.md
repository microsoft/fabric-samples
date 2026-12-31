# Manufacturing: Live Floor

Run this follow-up in the **same Fabric app** after [Plant Control Room](manufacturing.md). It makes an interactive floor view the home screen and links each machine to its existing detail view. Without physical coordinates, use a labeled schematic rather than a floor plan.

Keep the [Eventhouse connector and saved queries](../docs/getting-started.md) from the first step. After deployment, compare machine states and KPIs across both views for the same time range.

## Copy this prompt

```text
# Create a Live Digital Twin of the Plant Floor

Add a "Live Floor" view to my Fabric App: a living, top-down digital twin of the production floor, powered by real-time data from the connected Microsoft Fabric Eventhouse. Make it the app's home screen.

## Objective

Give anyone who opens the app an instant, visceral sense of the plant: where every machine sits, what it is doing right now, and where trouble is emerging, in a single glance and without reading a single table.

The view should feel alive. Motion, light, and flow should carry the meaning: a healthy plant hums, a struggling machine draws the eye, and a stoppage ripples across the floor. It should be the screen people stop in front of and say "wow". It must also stay clean, calm, and readable.

## 1. Understand the floor from the data

Before drawing anything:

- Explore the Eventhouse schema and identify the asset hierarchy (plant → area/line → machine), machine types, live state, telemetry, production counts, and alarms.
- Derive the floor layout from the data: group machines by line or area and order them by process flow. If the data includes physical coordinates, use them.
- If no coordinates exist, generate a clean schematic layout that follows the process flow, and label it "Schematic layout". Do not present it as a surveyed floor plan.
- Reuse the same queries, definitions, and status colors as the rest of the app, so every number on the twin matches the other screens.

Do not assume table or column names. Run each query and inspect its result shape before binding it to the scene.

## 2. Design the scene

- **Perspective:** a crisp 2.5D isometric top-down view of the whole floor, fitting one screen on load. Lines and areas appear as softly outlined zones on the floor, each with a subtle label.
- **Machines:** a distinct, minimal isometric shape per machine type (e.g., CNC cell, press, welding robot, assembly station, packaging, quality gate). Use clean geometry with no clip art.
- **Flow:** conveyors or paths link machines in process order. Small units move along them at a speed proportional to actual throughput. They slow down when a downstream machine slows down and queue up when it stops.
- **State as light:**
  - Running: a steady, gently "breathing" glow
  - Idle/warning: a slow amber pulse
  - Fault/stopped: a red beacon with a ripple that spreads across the floor at the moment of the stoppage
  - Maintenance: a muted blue/gray with a small tool badge
- **Live micro-metrics:** above each machine, a small OEE ring and one key live value (e.g., temperature, speed, or cycle time) with units, updating smoothly.
- **Plant pulse:** a slim header with live OEE, throughput vs. plan, machines running, active alarms, and the last event time, with a live/paused indicator.
- **Event ticker:** a live feed of state changes and alarms (e.g., "Press 03 stopped, hydraulic pressure low"). Clicking an event flies the camera to that machine and highlights it.

Default to a dark "control room" theme for this view, with a light-theme option. Keep the palette restrained so status colors carry the meaning.

## 3. Make it interactive

- Hovering over a machine shows a glass-style card with its live state, sensor readings against limits, OEE (A/P/Q), and its last alarm.
- Clicking a machine opens the existing machine drill-down.
- Smooth pan and zoom, with a "fit floor" reset.
- Overlay modes: Status (default), OEE heatmap, Temperature, Vibration, and Alarms. Each recolors the floor.
- "Replay the last hour" scrubs time on the floor at high speed. The flow, glows, and ripples replay as they happened.
- Filters for line, machine type, and status, consistent with the rest of the app.

## 4. Real-time behavior and craft

- Refresh at the Eventhouse ingestion cadence. Animate value and state changes with interpolation; never snap or flicker.
- Smooth on an ordinary laptop: target 60 fps, with no layout shift and no animation that blocks interaction.
- Respect "prefers-reduced-motion": keep the information, drop the motion.
- Accessible: never encode state by color alone (add icons and labels), keyboard focus for every machine, and readable contrast.
- Clear loading, empty, and error states. A machine with stale data greys out and shows "last seen".

## 5. Stay honest

- Every value on the floor comes from a validated query. Never invent machines, states, or numbers.
- If no Eventhouse is connected or required data is missing, stop and ask; use clearly labeled sample data only if I explicitly approve it.

## Expected outcome

- A stunning, living top-down twin of the plant floor that serves as the app's home screen.
- It shows layout, flow, and the live state and key metrics of every machine at a glance, with stoppages and risks impossible to miss.
- It is fully consistent with the existing dashboard, links into machine drill-downs, and runs smoothly.
- Summarize how the layout was derived, which data drives each visual element, and any assumptions made.
```
