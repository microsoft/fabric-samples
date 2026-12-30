# Build operational dashboards with Microsoft Fabric Apps and Eventhouse

Use a coding agent to build a dashboard in a Fabric app with the [Eventhouse connector (preview)](https://learn.microsoft.com/en-us/fabric/apps/eventhouse-connector). The industry prompts adapt to your data. The Fabric observability walkthrough uses a fixed set of demo records.

## Choose a prompt

Open a link and copy the entire code block into your coding agent. For manufacturing, run the two prompts in order in the same project. Fabric Signal Room is a separate scenario.

| Scenario | Prompt | What you'll build |
| --- | --- | --- |
| Manufacturing, step 1 | [Plant Control Room](prompts/manufacturing.md) | Monitor production, downtime, quality, and machine health. |
| Manufacturing, step 2 | [Live Floor](prompts/live-floor.md) | Add a floor view with machine status, process flow, and drill-down. |
| Fabric observability | [Fabric Signal Room](prompts/fabric-observability.md) | Investigate a missed refresh using capacity, job, query, and table evidence. |
| Airlines | [Airline operations](prompts/airlines.md) | Monitor flights, disruptions, and airports. |
| Retail | [Store operations](prompts/retail.md) | Track sales, inventory, and returns. |
| Healthcare | [Hospital operations](prompts/healthcare.md) | Explore hospital capacity and patient flow. |

## Quick start

1. In your Fabric workspace, select **New item > App**. Run the setup command shown in Fabric and open the generated project in your preferred editor.
2. Follow [Getting started](docs/getting-started.md) to check for `eventhouse` in `npx rayfin connector types --json` and add the connector to your **KQL database** with `executeQuery`.
3. Run the selected prompt. Review the parameterized KQL saved in `rayfin/rayfin.yml`. App code calls a `queryId` with parameters, not raw KQL.
4. Deploy with `npx rayfin up`. Sign in to the deployed app, run each saved query, and compare its results with the same KQL and parameters in the source database.

> Saved queries run as the **app owner**, not the viewer. Only expose results intended for every signed-in app viewer. Filters are not access controls.

## Watch the demo

[Watch the Fabric App dashboard demo](assets/demo.mp4)

The recording demonstrates one possible result using a prepared dataset. Your dashboard may differ.

## What to expect

Depending on the available data and supported implementation, the agent may generate operational KPIs, trends, exception views, filters, drill-down, and automatic refresh. Some visuals need particular data: a flight map requires coordinates; manufacturing OEE requires valid availability, performance, and quality inputs. Unsupported metrics should be omitted, not fabricated.

## Customize and improve

Add accurate business definitions, preferred KPIs, organizational scope, or visual priorities to your prompt. Review the generated code and iterate on specific issues. These templates do not guarantee a production-ready solution.

## Repository layout

- `prompts/`: One copyable prompt per scenario or step.
- `docs/getting-started.md`: Shared instructions, limitations, and best practices.
- `assets/demo.mp4`: Recorded walkthrough.
- `assets/screenshots/`: Optional images.

## Official documentation

- [Create your first Fabric app](https://learn.microsoft.com/en-us/fabric/apps/create-app)
- [Develop apps with AI coding agents](https://learn.microsoft.com/en-us/fabric/apps/ai-agent-development-for-apps)
- [Create an app with the Eventhouse connector (preview)](https://learn.microsoft.com/en-us/fabric/apps/eventhouse-connector)
- [Connect Fabric Apps to Fabric data](https://learn.microsoft.com/en-us/fabric/apps/connectors)
- [Deploy a Fabric app](https://learn.microsoft.com/en-us/fabric/apps/deploy-app)

## Feedback

Open an issue with your scenario and observed behavior. Never include secrets or confidential data.
