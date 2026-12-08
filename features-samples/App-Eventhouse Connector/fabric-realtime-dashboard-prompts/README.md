# Build industry-specific real-time dashboards with Microsoft Fabric

Turn your Eventhouse data into an interactive operational dashboard in a Fabric App using a coding agent and a ready-to-customize industry prompt.

Choose a scenario, copy the prompt into your coding agent in Visual Studio Code, and use the generated dashboard as a starting point for your own solution. The prompts guide the agent to discover your data schema rather than assuming specific tables or columns.
 **Visual Studio Code is optional:** use a supported coding agent in your preferred development environment.

> These prompts are AI-assisted starting points, not production-certified dashboards. Results depend on your data, integration, and environment. Validate generated queries and KPIs before relying on them.

## Watch the demo

[Watch the Fabric App dashboard demo](assets/demo.mp4)

The recording demonstrates one possible result using a prepared dataset. Your dashboard may differ.

## Choose an industry

| Industry | Operational scenario | Prompt |
| --- | --- | --- |
| Airlines | Flight monitoring, disruptions, airports | [Airlines](prompts/airlines.md) |
| Retail | Store performance, inventory, fulfillment | [Retail](prompts/retail.md) |
| Manufacturing | Production, equipment health, downtime | [Manufacturing](prompts/manufacturing.md) |
| Healthcare | Hospital capacity and patient flow | [Healthcare](prompts/healthcare.md) |

## Quick start

1. In a Fabric workspace, select **New item > App**.
2. Set up the project using the instructions provided by Fabric, in a terminal or development environment of your choice.
3. Configure and verify secure Eventhouse access through an integration supported in your environment. **Eventhouse is not listed among the standard Fabric Apps connector types in current Microsoft Learn documentation.** Do not assume the standard connector command supports it.
4. Copy an industry prompt, optionally customize it, and run it with your coding agent in the existing app project.
5. Preview the app, deploy the changes, and open the deployed app link.
6. Validate the dashboard's KPIs, filters, interactions, and refresh against actual data.

See the [Getting started guide](docs/getting-started.md) for prerequisites, detailed steps, best practices, and limitations.

## What to expect

Depending on the available data and supported implementation, the agent may generate operational KPIs, trends, exception views, filters, drill-down, and automatic refresh. Some visuals need particular data: a flight map requires coordinates; manufacturing OEE requires valid availability, performance, and quality inputs. Unsupported metrics should be omitted, not fabricated.

## Customize and improve

Add accurate business definitions, preferred KPIs, organizational scope, or visual priorities to your prompt. Review the generated code and iterate on specific issues. These templates do not guarantee a production-ready solution.

## Repository layout

- `prompts/`: One Markdown prompt per industry.
- `docs/getting-started.md`: Shared instructions, limitations, and best practices.
- `assets/demo.mp4`: Recorded walkthrough.
- `assets/screenshots/`: Optional images.

## Official documentation

- [Create your first Fabric app](https://learn.microsoft.com/en-us/fabric/apps/create-app)
- [Develop apps with AI coding agents](https://learn.microsoft.com/en-us/fabric/apps/ai-agent-development-for-apps)
- [Connect Fabric Apps to Fabric data](https://learn.microsoft.com/en-us/fabric/apps/connectors)
- [Deploy a Fabric app](https://learn.microsoft.com/en-us/fabric/apps/deploy-app)

## Feedback

Open an issue with your scenario and observed behavior. Never include secrets or confidential data.
