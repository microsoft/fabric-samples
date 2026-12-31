"""Deploy Retail Sales to one workspace with fabric-cicd.

Environment variables: TENANT_ID, CLIENT_ID, CLIENT_SECRET, TARGET_WORKSPACE, ENVIRONMENT.
"""

import os
from pathlib import Path

from fabric_cicd import FabricWorkspace, append_feature_flag, constants, publish_all_items

from fabric import (
    LAKEHOUSE, MODEL, PIPELINE, POWER_BI, WORKSPACES, call, credential, items_in, sql_endpoint, wait,
)

HERE = Path(__file__).resolve().parent
ITEMS = HERE.parent / "items"
PLAN = "Release sales"
TARGETS = {"TEST": "Retail Sales - Test", "PROD": "Retail Sales - Prod"}

environment = os.environ["ENVIRONMENT"]
target = os.environ["TARGET_WORKSPACE"]
if TARGETS.get(environment) != target:
    raise SystemExit(f"{environment} doesn't deploy to {target}. Nothing published.")

SOLUTION = ["VariableLibrary", "Lakehouse", "Notebook", "DataPipeline", "SemanticModel"]


def workspace(item_types):
    return FabricWorkspace(
        workspace_name=target,
        environment=environment,
        repository_directory=str(ITEMS),
        parameter_file_path=str(HERE / "parameter.yml"),
        item_type_in_scope=item_types,
        token_credential=credential,
    )


def is_new():
    """True when the target doesn't have the lakehouse or the model yet."""
    return not {LAKEHOUSE, MODEL} <= items_in(target)[1].keys()


def run_refresh_sales():
    workspace_id, items = items_in(target)
    job = call("POST", f"{WORKSPACES}/{workspace_id}/items/{items[PIPELINE]}/jobs/instances?jobType=Pipeline")
    wait(lambda: call("GET", job.headers["Location"]).json()["status"], "Refresh sales")


def refresh_model():
    """Sync the SQL analytics endpoint with the lakehouse, then refresh the model."""
    workspace_id, items = items_in(target)
    endpoint = sql_endpoint(workspace_id, items[LAKEHOUSE])["id"]
    sync = call("POST", f"{WORKSPACES}/{workspace_id}/sqlEndpoints/{endpoint}/refreshMetadata", {})
    if sync.status_code == 202:
        wait(lambda: call("GET", sync.headers["Location"]).json()["status"], "SQL endpoint sync")

    refreshes = f"{POWER_BI}/{workspace_id}/datasets/{items[MODEL]}/refreshes"
    call("POST", refreshes, {"type": "full"})
    wait(lambda: call("GET", f"{refreshes}?$top=1").json()["value"][0]["status"], "Sales Metrics refresh")


append_feature_flag("enable_experimental_features")
append_feature_flag("enable_bulk_publish")

if (ITEMS / f"{PLAN}.DeploymentPlan").exists():
    # The parameters look up IDs in the target, and a plan needs all of them
    # up front. A new workspace has none yet, so create the items first.
    if is_new():
        publish_all_items(workspace(SOLUTION))
    publish_all_items(workspace([*SOLUTION, "DeploymentPlan"]), deployment_plan=PLAN)
else:
    publish_all_items(workspace(SOLUTION))
    run_refresh_sales()

refresh_model()

# Publish the report last, when the model and its data are ready.
constants.FEATURE_FLAG.discard("enable_bulk_publish")
publish_all_items(workspace(["Report"]))
