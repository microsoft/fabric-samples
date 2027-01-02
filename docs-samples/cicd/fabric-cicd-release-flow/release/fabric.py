"""Small Fabric REST helpers shared by deploy.py and verify.py.

Environment variables: TENANT_ID, CLIENT_ID, CLIENT_SECRET.
"""

import os
import time

import requests
from azure.identity import ClientSecretCredential

WORKSPACES = "https://api.fabric.microsoft.com/v1/workspaces"
POWER_BI = "https://api.powerbi.com/v1.0/myorg/groups"

LAKEHOUSE = ("Lakehouse", "RetailSales")
MODEL = ("SemanticModel", "Sales Metrics")
REPORT = ("Report", "Regional Sales")
PIPELINE = ("DataPipeline", "Refresh sales")

credential = ClientSecretCredential(
    os.environ["TENANT_ID"], os.environ["CLIENT_ID"], os.environ["CLIENT_SECRET"]
)


def call(method, url, body=None):
    resource = (
        "https://analysis.windows.net/powerbi/api"
        if url.startswith(POWER_BI)
        else "https://api.fabric.microsoft.com"
    )
    token = credential.get_token(f"{resource}/.default").token
    response = requests.request(
        method, url, json=body, headers={"Authorization": f"Bearer {token}"}, timeout=60
    )
    response.raise_for_status()
    return response


def pages(url):
    while url:
        page = call("GET", url).json()
        yield from page["value"]
        url = page.get("continuationUri")


def items_in(name):
    """Return the workspace ID and its items as {(type, name): id}."""
    ids = [w["id"] for w in pages(WORKSPACES) if w["displayName"] == name]
    if len(ids) != 1:
        raise SystemExit(f"Expected one workspace named {name}, found {len(ids)}.")
    items = pages(f"{WORKSPACES}/{ids[0]}/items")
    return ids[0], {(i["type"], i["displayName"]): i["id"] for i in items}


def sql_endpoint(workspace_id, lakehouse_id):
    lakehouse = call("GET", f"{WORKSPACES}/{workspace_id}/lakehouses/{lakehouse_id}").json()
    return lakehouse["properties"]["sqlEndpointProperties"]


def wait(read_status, what, minutes=20):
    deadline = time.time() + minutes * 60
    while time.time() < deadline:
        time.sleep(5)
        status = read_status()
        if status in ("Succeeded", "Completed"):
            print(f"{what}: {status}", flush=True)
            return
        if status in ("Failed", "Disabled", "Cancelled", "Deduped"):
            raise SystemExit(f"{what}: {status}")
    raise SystemExit(f"{what}: timed out")
