"""Check a Retail Sales deployment: the model and report references, then the data.

Environment variables: TENANT_ID, CLIENT_ID, CLIENT_SECRET, TARGET_WORKSPACE, ENVIRONMENT.
"""

import base64
import json
import os
from decimal import Decimal
from pathlib import Path

from deltalake import DeltaTable

from fabric import LAKEHOUSE, MODEL, REPORT, WORKSPACES, call, credential, items_in, sql_endpoint, wait

SETTINGS = Path(__file__).resolve().parent.parent / "items" / "Sales Settings.VariableLibrary"
DEV = "Retail Sales - Dev"
EXPECTED = {
    "East": Decimal("1640.00"),
    "North": Decimal("1200.00"),
    "South": Decimal("1055.50"),
    "West": Decimal("1204.90"),
}


def expected_target(environment):
    """Read the target from the value set in Git, or from the default value."""
    value_set = SETTINGS / "valueSets" / f"{environment}.json"
    values = json.loads((SETTINGS / "variables.json").read_text())["variables"]
    if value_set.exists():
        values += json.loads(value_set.read_text())["variableOverrides"]
    return {v["name"]: v["value"] for v in values}["sales_target"]


def definition(workspace_id, item_id):
    response = call("POST", f"{WORKSPACES}/{workspace_id}/items/{item_id}/getDefinition")
    if response.status_code == 202:
        operation = response.headers["Location"]
        wait(lambda: call("GET", operation).json()["status"], "Read definition")
        response = call("GET", f"{operation}/result")
    parts = response.json()["definition"]["parts"]
    return "\n".join(base64.b64decode(p["payload"]).decode("utf-8", "replace") for p in parts)


target = os.environ["TARGET_WORKSPACE"]
dev_id, dev = items_in(DEV)
target_id, deployed = items_in(target)
dev_sql = sql_endpoint(dev_id, dev[LAKEHOUSE])
target_sql = sql_endpoint(target_id, deployed[LAKEHOUSE])

model = definition(target_id, deployed[MODEL])
if dev_sql["id"] in model or target_sql["id"] not in model or target_sql["connectionString"] not in model:
    raise SystemExit(f"Sales Metrics doesn't read the lakehouse in {target}.")
if deployed[MODEL] not in definition(target_id, deployed[REPORT]):
    raise SystemExit(f"Regional Sales doesn't read Sales Metrics in {target}.")
print(f"Sales Metrics and Regional Sales use {target}.")

rows = DeltaTable(
    f"abfss://{target_id}@onelake.dfs.fabric.microsoft.com/{deployed[LAKEHOUSE]}/Tables/dbo/sales",
    storage_options={
        "bearer_token": credential.get_token("https://storage.azure.com/.default").token,
        "use_fabric_endpoint": "true",
    },
).to_pyarrow_table(engine="datafusion").to_pylist()

sales_target = expected_target(os.environ["ENVIRONMENT"])
if {row["sales_target"] for row in rows} != {sales_target}:
    raise SystemExit(f"The sales target isn't {sales_target:,} in every row.")

totals = {}
for row in rows:
    totals[row["region"]] = totals.get(row["region"], Decimal(0)) + row["amount"]
for region, amount in sorted(totals.items()):
    status = "On target" if amount >= sales_target else "Below target"
    print(f"  {region:<6}{amount:>10,.2f}{sales_target:>8,}  {status}")
if totals != EXPECTED:
    raise SystemExit("Net sales don't match the expected totals.")
print("Net sales and targets match.")
