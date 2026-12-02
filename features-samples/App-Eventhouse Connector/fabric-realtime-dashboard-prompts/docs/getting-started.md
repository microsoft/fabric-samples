# Getting started

Use these industry prompts to generate a dashboard within an existing Fabric App. The coding agent should inspect your data and build only supported KPIs and visuals.

[Back to the repository](../README.md)

## Prerequisites

- A Fabric account and workspace with permissions to create and deploy an App.
- Node.js and the required Fabric Apps / Rayfin tooling for your chosen setup path.
- A terminal and a development environment of your choice. **VS Code is not required.**
- A supported or approved coding agent with access to your app project, such as GitHub Copilot or Claude Code.
- An Eventhouse with relevant industry data and authorized, tested access from your app.


## Create and generate your dashboard

### 1. Create a Fabric App

In your Fabric workspace, choose **New item > App**, enter a name, and create it.

### 2. Set up the project

Follow the app's setup instructions or use a coding agent with terminal access to help initialize the project. Keep its generated configuration, authentication, and deployment conventions. VS Code is one possible editor, not a required part of the workflow.

### 3. Configure data access

Connect your app to the Eventhouse using an integration that is supported and authorized in your environment. Confirm that the running app can query the intended database and that the data is relevant. If no supported Eventhouse access path is available, resolve that prerequisite first. Do not put credentials or tokens into prompts or source control. [Learn more about EH Connector](https://aka.ms/fabric-eventhouse-app)

### 4. Choose and customize a prompt

Open an [industry template](../README.md#choose-an-industry), copy the full prompt, and optionally add:

- Your business scenario and organizational scope.
- Verified KPI definitions and operational thresholds.
- Preferred time ranges, refresh needs, and visual priorities.
- Known data semantics and relationships, if available.

Do not invent fields or metrics to force a particular visual.

### 5. Run the coding agent

Paste the prompt into a coding agent working on the **existing** app project. Let it inspect data, generate queries, implement visuals, and validate its work. Review its code changes and query results.

### 6. Preview and deploy

Follow your project's documented workflow. For the standard Rayfin setup, the frontend can be previewed with `npm run dev` while the backend runs in Fabric. Deploy or update the app using `npx rayfin up`, then check status using `npx rayfin up status`. Open the deployed app URL. See the [deployment guide](https://learn.microsoft.com/en-us/fabric/apps/deploy-app).


## Troubleshooting

| Symptom | Next step |
| --- | --- |
| No relevant KPIs | Confirm that the source contains relevant entities and events. |
| Empty visuals | Inspect timestamps, filters, query results, and source freshness. |
| Inflated counts | Check duplicate events, state updates, and joins. |
| Broken filters | Check parameter wiring across queries. |
| No apparent refresh | Verify that new data arrives and the refresh mechanism is supported. |
| Deployment error | Review CLI output, workspace permissions, and [deployment troubleshooting](https://learn.microsoft.com/en-us/fabric/apps/deploy-app#troubleshoot-deployment-issues). |

## Official Fabric Apps references

- [Create your first app](https://learn.microsoft.com/en-us/fabric/apps/create-app)
- [Develop apps with AI coding agents](https://learn.microsoft.com/en-us/fabric/apps/ai-agent-development-for-apps)
- [Connect to Fabric data](https://learn.microsoft.com/en-us/fabric/apps/connectors)
- [Deploy a Fabric app](https://learn.microsoft.com/en-us/fabric/apps/deploy-app)
