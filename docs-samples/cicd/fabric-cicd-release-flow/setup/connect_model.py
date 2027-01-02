"""Point the Sales Metrics template at the lakehouse in Retail Sales - Dev.

A Direct Lake model stores the SQL analytics endpoint of its lakehouse. Those
values exist only after Terraform creates Dev, so this script looks them up and
copies the finished model and report to items/.

Run it once, after `az login`: python setup/connect_model.py
"""

import shutil
from pathlib import Path

import requests
from azure.identity import AzureCliCredential

API = "https://api.fabric.microsoft.com/v1"
DEV = "Retail Sales - Dev"
ROOT = Path(__file__).resolve().parent.parent
ITEMS = ["Sales Metrics.SemanticModel", "Regional Sales.Report"]

token = AzureCliCredential().get_token("https://api.fabric.microsoft.com/.default").token


def get(url):
    response = requests.get(url, headers={"Authorization": f"Bearer {token}"}, timeout=60)
    response.raise_for_status()
    return response.json()


def find(url, name):
    while url:
        page = get(url)
        for entry in page["value"]:
            if entry["displayName"] == name:
                return entry
        url = page.get("continuationUri")
    raise SystemExit(f"Can't find {name}.")


workspace = find(f"{API}/workspaces", DEV)["id"]
lakehouse = find(f"{API}/workspaces/{workspace}/lakehouses", "RetailSales")
endpoint = lakehouse["properties"].get("sqlEndpointProperties") or {}
if endpoint.get("provisioningStatus") != "Success":
    raise SystemExit("The SQL analytics endpoint isn't ready yet. Try again in a minute.")

for item in ITEMS:
    shutil.copytree(ROOT / "templates" / item, ROOT / "items" / item, dirs_exist_ok=True)

expressions = ROOT / "items" / ITEMS[0] / "definition" / "expressions.tmdl"
text = expressions.read_text(encoding="utf-8")
text = text.replace("<dev-sql-endpoint>", endpoint["connectionString"])
text = text.replace("<dev-sql-endpoint-id>", endpoint["id"])
expressions.write_text(text, encoding="utf-8")
print("Sales Metrics now reads RetailSales in Dev. Commit the items folder to the dev branch.")
