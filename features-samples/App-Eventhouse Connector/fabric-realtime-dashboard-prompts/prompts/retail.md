# Retail: Store Operations Real-Time Dashboard

Build a live operations dashboard that helps retail leaders and store managers see **what's selling, where performance is slipping, and what needs action right now**: stores falling behind, products running out, and rising returns.

This template works with any retail data in your Eventhouse. The coding agent first discovers what your data contains, then builds the richest dashboard your data can support:

| If your data includes... | You get... |
|---|---|
| Sales or order transactions (time, store, amount) | **Sales performance**: revenue, orders, average basket, sales pace vs. the previous period, store and category rankings |
| Product or category, quantity, channel | **Product and channel mix**: top and bottom movers, category trends, online vs. in-store |
| Inventory levels or stock movements | **Inventory health**: low-stock and out-of-stock items, items at risk of running out at the current sales pace |
| Returns, refunds or cancellations | **Returns and exceptions**: return rate by store, category and product, unusual spikes |
| Footfall, staffing or store traffic | **Store productivity**: conversion, sales per visitor or per staff hour |

The dashboard combines every view your data supports, so richer data gives you a richer dashboard.

## Before you start

- Your Fabric App is created and connected to an Eventhouse. See [Getting started](../docs/getting-started.md).
- Your Eventhouse receives retail data continuously, or at least has recent data.
- Synthetic or anonymized data is recommended for demos.

## The prompt

Copy the prompt below into your coding agent. Optionally replace the placeholders in the first section. You can leave them as they are and the agent will work them out from your data.

````text
Build a real-time Retail Operations Command Center in this Fabric App, using the Eventhouse that is connected to the app.

## Optional inputs (leave as-is to auto-detect)
- Eventhouse / database: <EVENTHOUSE_URI_OR_DATABASE_NAME>
- Tables to focus on: <TABLE_NAMES_OR_"auto">
- Organization name for the title: <ORG_NAME_OR_"Contoso Retail">
- Currency: <CURRENCY_CODE_OR_"auto">

## Goal
The dashboard is for a retail operations leader and store managers. Within 10 seconds of opening it, they must be able to answer:
1. How are we doing right now, compared to earlier?
2. Which stores, categories or products are ahead or behind?
3. What needs action now (stock running out, returns spiking, a store slowing down), and can I drill into it?
Every headline tile and visual must help answer one of these questions. Do not build a data-quality or data-feed dashboard.

## Step 1: Discover the data (do this before writing any UI)
- List the tables, columns, data types and the most recent timestamp in each table. Sample a few rows from each.
- Map columns to these retail concepts. Match by meaning, not only by exact name:
  - Time: transaction, order, event or snapshot time
  - Location hierarchy: region / country → store → department or aisle
  - Sales: order or transaction ID, line amount, price, quantity, discount, channel (in-store, online, app, marketplace)
  - Product: product / SKU, category, brand
  - Inventory: on-hand quantity, reorder point, stock movement (receipt, sale, adjustment)
  - Returns: return flag, return or refund amount, reason
  - Traffic and staffing: visitors, footfall, staff on shift
- Decide which of these views the data supports (more than one is fine):
  - A. Sales performance: needs time + amount (+ store if available)
  - B. Product and channel mix: needs product/category and/or channel
  - C. Inventory health: needs stock levels or movements
  - D. Returns and exceptions: needs a return indicator or amount
  - E. Store productivity: needs traffic or staffing
- Currency: use the currency column if one exists; otherwise use the Currency input; if neither, show amounts without a symbol and note the assumption only in the "About this data" panel. Never write "currency unspecified" on a tile.
- Write a short data mapping summary (concepts found, concepts missing, views chosen) to a `DATA_MAPPING.md` file in the repo. Show the same summary in the dashboard only inside an "About this data" info panel, never as main content.

## Step 2: Build the views the data supports
Build every supported view. Lead with the most valuable one (A first).

A. Sales performance
- Headline tiles: Sales, Orders, Average order value, Units sold. Each tile shows the change vs. the previous period of the same length (e.g., "+8% vs. previous hour") with an up or down arrow.
- Visuals: sales over time with the previous period as a dotted comparison line; sales by store ranked, colored by change vs. the previous period; sales by region if regions exist.

B. Product and channel mix
- Visuals: top 10 and bottom 10 products or categories by sales, with change vs. the previous period ("biggest movers"); sales by channel over time (stacked area), not only a static donut.
- If category or channel values are almost equal, prefer the "change vs. previous period" view, since it shows movement even when totals are flat.

C. Inventory health
- Headline tiles: items out of stock, items low on stock, stores affected.
- Visuals: low-stock list (store, product, on hand, estimated hours until stock runs out at the current sales pace), out-of-stock count by store.

D. Returns and exceptions
- Headline tiles: return rate, returned value, change vs. the previous period.
- Visuals: return rate by store and by category; return rate over time with the threshold line.

E. Store productivity
- Visuals: conversion (orders ÷ visitors) or sales per staff hour by store, over time.

## Step 3: Attention and real-time behavior
- Add a "Needs attention" panel at the top. It ranks stores, categories or products by the most important signal available: sales pace well below the previous period, stock running out, return rate over threshold, or a store with no recent sales. Each row gives the reason in plain language (e.g., "London Oxford St · sales −32% vs. last hour" or "Paris Rivoli · Beauty · 3 SKUs out of stock").
- Color states consistently: green = normal, amber = watch, red = act now.
- Put all thresholds in one config file (e.g., sales pace watch −15% / act −30%; return rate watch 3% / act 5%; low stock under 10 units or under 4 hours of cover; no sales in 15 min). Label them in the UI as "illustrative thresholds, edit in config".
- Auto-refresh with a selector (Off, 10s, 30s, 1m, 5m; default 30s) and show "Last refreshed" time. Keep filters and selections during refresh.
- Highlight changes since the last refresh (e.g., briefly flash a tile or row whose status changed).
- Loading indicators must show readable text, e.g. "Updating…" (a real ellipsis character, never an escaped sequence such as \u2026). Keep showing the previous values while refreshing.

## Step 4: Interaction
- Global filters: time range (15 min, 1 h, 6 h, 24 h, 7 days; default 1 h), region, store, and category and channel if they exist. All visuals respond to them.
- Clicking a store, category, product or channel in any visual filters the whole dashboard to it. Show the active selection and a clear Reset.
- Drill-down: region → store → detail panel with that store's sales trend, top products, stock issues and recent orders.
- Organize into tabs only if there are more than ~8 visuals: Overview (attention panel + headline tiles + key visuals) first, then one tab per supported view.

## Data accuracy and privacy rules
- Use only fields that exist. Never invent metrics, fields or values. If a metric cannot be computed, leave it out of the main view and list it in the "About this data" panel with the missing field.
- Show the calculation behind every tile in a tooltip (e.g., "Sales ÷ distinct orders").
- Count orders as distinct order IDs, and sum amounts at line level without double counting. State the method in the tooltip.
- Never display customer names, emails, phone numbers, card numbers or loyalty IDs, even if they exist in the data.
- Handle late or missing data honestly: show "No recent data" for a store rather than zero sales.
- Display times in the user's local time zone, with UTC in tooltips.

## Design
- Clean, modern, light theme with a dark-mode toggle. Title: "<ORG_NAME> Retail Operations Command Center". Subtitle: data window and refresh status.
- Business language everywhere: "Sales", "Orders", "Return rate", "Average order value". Never "Recorded sales", "Distinct order IDs", "Return-flag rate" or raw column names.
- Headline numbers large, formatted with the currency symbol where known, with a trend arrow vs. the previous period.
- Fits a 1920 × 1080 screen without scrolling for the Overview tab.

## When you're done
- Run the app and confirm every visual returns data for the default time range. Fix any empty or broken visual, or remove it.
- Check that all text renders correctly (no escaped characters, no raw column names).
- Summarize: views built, key metrics and how each is calculated, thresholds used, and concepts not found in the data.
````

## What to expect

- **Sales, product, inventory and returns data:** a full store operations command center with a "Needs attention" panel flagging slow stores, stock running out and return spikes.
- **Sales transactions only:** a sales performance dashboard with period-over-period comparisons, store rankings and biggest movers.
- **Synthetic data with very even values:** totals will look flat. The "change vs. previous period" views and the attention panel still show movement, but the dashboard is more compelling with realistic data (peaks, slow stores, occasional stock-outs).

The agent writes `DATA_MAPPING.md` to your repo, showing how it understood your data. Check it first if the dashboard isn't what you expected.

## Customize it

- **Different audience:** change the Goal section (e.g., "for a single store manager" or "for an e-commerce operations team").
- **Your thresholds:** edit the values in Step 3, or later in the generated config file.
- **Your terminology:** add a line such as "Our stores are called outlets; our regions are called markets."

## Validate before you share

- Compare two or three headline numbers with a direct query on your Eventhouse.
- Read `DATA_MAPPING.md` and the "About this data" panel to confirm the agent's assumptions (especially currency and how orders are counted).
- Check that no customer identifiers appear anywhere, including tooltips and detail panels.

## Limitations

- Output depends on your data. Concepts the data lacks (e.g., inventory) can't be shown, and the agent is told not to invent them.
- Thresholds are illustrative. Tune them to your business.
- "Hours until stock runs out" is an estimate based on the recent sales pace.
- AI-generated code can vary between runs. Review the result before sharing it, and before any operational use.
