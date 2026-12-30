# Getting started

Use the [Eventhouse connector (preview)](https://learn.microsoft.com/en-us/fabric/apps/eventhouse-connector) to run reviewed KQL queries from a Fabric app. If your project already has the connector, check its configuration rather than adding it again.

[Back to the prompts](../README.md#choose-a-prompt)

## Prerequisites

- A workspace with Fabric capacity, at least the **Contributor** role, and **Enable Fabric App Items (preview)** turned on for you.
- Node.js 20 or later and a Rayfin CLI that lists `eventhouse` in `npx rayfin connector types --json`.
- A terminal and a development environment of your choice. **VS Code is not required.**
- A supported or approved coding agent with access to your app project, such as GitHub Copilot or Claude Code.
- The workspace ID and **KQL database item ID** (not the Eventhouse item ID). The app owner needs read access to the source data.
- Data for your scenario. For [Fabric Signal Room](../prompts/fabric-observability.md), prepare the demo records in a writable KQL database separate from the observed items. Don't write to the Workspace Monitoring database.

## Create and generate your dashboard

### 1. Create a Fabric App

In your Fabric workspace, choose **New item > App**, enter a name, and create it. Skip this step if you already have an app.

### 2. Set up the project

Run the setup command shown in Fabric and open the generated project folder. Keep the existing Fabric sign-in flow. Don't put credentials or tokens in prompts or source control.

### 3. Connect the KQL database

From the project root, add connector support and find the database. Replace the placeholders with your IDs. If several items match, confirm the database before continuing.

```bash
npm run pack:add -- connectors
npx rayfin connector search --workspace-id <workspace-id> --type eventhouse --json
```

Add the connector with only the `executeQuery` operation. `telemetry` is an example connector name.

```bash
npx rayfin connector add --type eventhouse --workspace-id <workspace-id> --item-id <kql-database-item-id> --name telemetry --operations executeQuery
```

Run the `npm install` command printed by the CLI to install the matching connector packages in the front-end workspace. Keep the generated `queryServiceUri` and `database` values in `rayfin/rayfin.yml`.

> Saved queries run with the **app owner's** source permissions and row-level security. Every signed-in app viewer can invoke every saved query with any valid parameter values. Don't use filters for data isolation or enable anonymous access.

### 4. Choose and customize a prompt

Open the [prompt list](../README.md#choose-a-prompt) and copy one code block. For manufacturing, start with [Plant Control Room](../prompts/manufacturing.md), then add [Live Floor](../prompts/live-floor.md) after verifying the first dashboard. Optionally add:

- Your business scenario and organizational scope.
- Verified KPI definitions and operational thresholds.
- Preferred time ranges, refresh needs, and visual priorities.
- Known data semantics and relationships, if available.

Do not invent fields or metrics to force a particular visual.

### 5. Run the coding agent and review saved queries

Paste the prompt into your coding agent in the existing project. Confirm the source tables and columns with the agent before it writes KQL. Use the source database for schema discovery and validation, not an unrestricted query editor in the app.

The connector starts with an empty `queries` map. Follow the [saved query example](https://learn.microsoft.com/en-us/fabric/apps/eventhouse-connector#save-a-parameterized-query) and check each query:

- Save reviewed KQL under the connector's `additionalPayload.queries` in `rayfin/rayfin.yml`. Keep filtering, aggregation, and row limits in KQL.
- Match parameter names and types in `declare query_parameters(...)` and the `parameters` map. Use `parameters: {}` for a query without parameters.
- Call `executeQuery` with the saved `queryId` and exactly the declared parameters. Never send raw KQL, a cluster address, or a database from app code. A query inspector should display the reviewed query, not execute arbitrary text.

### 6. Deploy and verify

1. Run `npx rayfin up` after each change to saved queries. Connector calls require a deployed app. Deployment alone doesn't validate the queries.
2. Open the deployed app and sign in. Run **every** saved query with known parameter values. Compare the returned rows and KPIs with the same KQL and values in the source database.
3. Check filters, row limits, drill-downs, refresh, and empty and error states. Show errors with a client request ID rather than substituting sample data.
4. Test with intended viewers, including someone without source access. Confirm that all results are appropriate for them. Review query load and refresh frequency before sharing.

## Troubleshooting

| Symptom | Next step |
| --- | --- |
| `eventhouse` isn't listed | Update the Rayfin CLI and rerun `npx rayfin connector types --json`. Stop if the type is still missing. |
| `FEATURE_NOT_ENABLED` | Stop. The connector isn't available in this region or workspace yet. |
| `QUERY_POLICY_REQUIRED` | Save at least one query and redeploy. |
| All queries fail | Check the saved query named in the error and redeploy. One invalid query can block the whole connector. |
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
