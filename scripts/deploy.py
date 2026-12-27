"""
deploy.py — Fabric CI/CD deployment script.

Push notebooks, update pipeline definitions, and promote across
DEV → TST → PRD workspaces using the Microsoft Fabric REST API
via the `azure-identity` + `requests` SDK approach.

Usage:
    # Push all notebooks to DEV
    python scripts/deploy.py push --env DEV

    # Update a Data Pipeline definition
    python scripts/deploy.py update-pipeline --env DEV --pipeline "my_pipeline"

    # Promote DEV → TST
    python scripts/deploy.py promote --source DEV --target TST

    # Promote TST → PRD
    python scripts/deploy.py promote --source TST --target PRD

    # Full deploy: push + promote DEV → TST → PRD
    python scripts/deploy.py full-deploy

Environment variables (or .env file):
    FABRIC_WORKSPACE_DEV   — DEV workspace ID
    FABRIC_WORKSPACE_TST   — TST workspace ID
    FABRIC_WORKSPACE_PRD   — PRD workspace ID
    FABRIC_TENANT_ID       — Azure tenant ID (optional, for service principal)
    FABRIC_CLIENT_ID       — Service principal client ID (optional)
    FABRIC_CLIENT_SECRET   — Service principal client secret (optional)
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

try:
    from azure.identity import (
        ClientSecretCredential,
        DefaultAzureCredential,
        DeviceCodeCredential,
        InteractiveBrowserCredential,
    )
except ImportError:
    sys.exit(
        "Missing dependency: azure-identity\n"
        "Install with: pip install azure-identity"
    )

try:
    import requests
except ImportError:
    sys.exit(
        "Missing dependency: requests\n"
        "Install with: pip install requests"
    )

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

FABRIC_API_BASE = "https://api.fabric.microsoft.com/v1"
FABRIC_SCOPE = "https://api.fabric.microsoft.com/.default"
REPO_ROOT = Path(__file__).resolve().parent.parent

# Fabric item types we handle
ITEM_TYPES = {
    ".Notebook": "Notebook",
    ".Lakehouse": "Lakehouse",
    ".Warehouse": "Warehouse",
    ".SemanticModel": "SemanticModel",
    ".GraphModel": "GraphQLApi",
    ".Eventhouse": "Eventhouse",
}

ENVIRONMENTS = {
    "DEV": os.getenv("FABRIC_WORKSPACE_DEV", ""),
    "TST": os.getenv("FABRIC_WORKSPACE_TST", ""),
    "PRD": os.getenv("FABRIC_WORKSPACE_PRD", ""),
}

# ---------------------------------------------------------------------------
# Authentication
# ---------------------------------------------------------------------------


def _get_credential(device_code: bool = False):
    """Return an Azure credential — service principal, device code, or interactive."""
    tenant_id = os.getenv("FABRIC_TENANT_ID")
    client_id = os.getenv("FABRIC_CLIENT_ID")
    client_secret = os.getenv("FABRIC_CLIENT_SECRET")

    if tenant_id and client_id and client_secret:
        print("🔑 Authenticating with service principal …")
        return ClientSecretCredential(
            tenant_id=tenant_id,
            client_id=client_id,
            client_secret=client_secret,
        )

    if device_code:
        print("🔑 Authenticating via device code …")
        print("   ↳ Go to https://microsoft.com/devicelogin and enter the code below.")
        return DeviceCodeCredential()

    print("🔑 Authenticating with DefaultAzureCredential …")
    try:
        cred = DefaultAzureCredential()
        cred.get_token(FABRIC_SCOPE)
        return cred
    except Exception:
        print("   ↳ DefaultAzureCredential failed. Re-run with --device-code to log in")
        print("     with a specific account (e.g. your personal Fabric account).")
        sys.exit(1)


def _get_headers(credential) -> dict[str, str]:
    """Return HTTP headers with a valid Bearer token."""
    token = credential.get_token(FABRIC_SCOPE).token
    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }


# ---------------------------------------------------------------------------
# Fabric REST helpers
# ---------------------------------------------------------------------------


def _api(
    method: str,
    path: str,
    credential,
    *,
    body: dict | None = None,
    params: dict | None = None,
) -> requests.Response:
    """Generic Fabric REST API call with retry on 429."""
    url = f"{FABRIC_API_BASE}{path}"
    headers = _get_headers(credential)

    for attempt in range(5):
        resp = requests.request(
            method, url, headers=headers, json=body, params=params, timeout=120
        )
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 30))
            print(f"   ⏳ Rate-limited, retrying in {retry_after}s …")
            time.sleep(retry_after)
            continue
        return resp

    return resp  # type: ignore[possibly-undefined]


def _wait_for_operation(credential, workspace_id: str, operation_id: str):
    """Poll a long-running operation until it completes."""
    for _ in range(60):
        resp = _api(
            "GET",
            f"/operations/{operation_id}",
            credential,
        )
        if resp.status_code != 200:
            break
        status = resp.json().get("status", "Unknown")
        if status in ("Succeeded", "Completed"):
            print(f"   ✅ Operation completed: {status}")
            return True
        if status in ("Failed", "Cancelled"):
            print(f"   ❌ Operation failed: {status}")
            print(f"      {resp.json()}")
            return False
        time.sleep(5)
    print("   ⚠️  Operation timed out")
    return False


# ---------------------------------------------------------------------------
# Workspace helpers
# ---------------------------------------------------------------------------


def get_workspace_id(env: str) -> str:
    """Resolve workspace ID from env name."""
    ws = ENVIRONMENTS.get(env.upper(), "")
    if not ws:
        sys.exit(
            f"❌ Workspace ID not set for '{env}'.\n"
            f"Set FABRIC_WORKSPACE_{env.upper()} environment variable."
        )
    return ws


def list_workspace_items(
    credential, workspace_id: str, item_type: str | None = None
) -> list[dict[str, Any]]:
    """List all items in a workspace, optionally filtered by type."""
    params = {}
    if item_type:
        params["type"] = item_type
    resp = _api("GET", f"/workspaces/{workspace_id}/items", credential, params=params)
    resp.raise_for_status()
    return resp.json().get("value", [])


def find_item(
    credential, workspace_id: str, display_name: str, item_type: str
) -> dict | None:
    """Find an item by name and type in a workspace."""
    items = list_workspace_items(credential, workspace_id, item_type)
    for item in items:
        if item.get("displayName") == display_name:
            return item
    return None


# ---------------------------------------------------------------------------
# Push notebooks
# ---------------------------------------------------------------------------


def _read_platform_file(item_dir: Path) -> dict:
    """Read the .platform metadata for a Fabric item."""
    platform_path = item_dir / ".platform"
    if not platform_path.exists():
        return {}
    return json.loads(platform_path.read_text())


def _encode_file_b64(file_path: Path) -> str:
    """Base64-encode a file's contents."""
    return base64.b64encode(file_path.read_bytes()).decode("utf-8")


def _collect_item_parts(item_dir: Path) -> list[dict]:
    """Collect all files in an item directory as Fabric definition parts."""
    parts = []
    for file_path in sorted(item_dir.rglob("*")):
        if file_path.is_dir():
            continue
        if file_path.name == ".platform":
            continue
        relative = file_path.relative_to(item_dir)
        parts.append(
            {
                "path": str(relative).replace("\\", "/"),
                "payload": _encode_file_b64(file_path),
                "payloadType": "InlineBase64",
            }
        )
    return parts


def push_item(credential, workspace_id: str, item_dir: Path) -> bool:
    """Push a single Fabric item (notebook, semantic model, etc.)."""
    platform = _read_platform_file(item_dir)
    if not platform:
        print(f"   ⚠️  Skipping {item_dir.name} — no .platform file")
        return False

    metadata = platform.get("metadata", {})
    display_name = metadata.get("displayName", item_dir.name.rsplit(".", 1)[0])
    item_type = metadata.get("type", "")

    if not item_type:
        print(f"   ⚠️  Skipping {item_dir.name} — unknown item type")
        return False

    parts = _collect_item_parts(item_dir)
    if not parts:
        print(f"   ⚠️  Skipping {item_dir.name} — no content files")
        return False

    # Check if item already exists
    existing = find_item(credential, workspace_id, display_name, item_type)

    if existing:
        item_id = existing["id"]
        print(f"   📝 Updating {item_type} '{display_name}' ({item_id}) …")
        body = {"definition": {"parts": parts}}
        resp = _api(
            "POST",
            f"/workspaces/{workspace_id}/items/{item_id}/updateDefinition",
            credential,
            body=body,
        )
    else:
        print(f"   🆕 Creating {item_type} '{display_name}' …")
        body = {
            "displayName": display_name,
            "type": item_type,
            "definition": {"parts": parts},
        }
        resp = _api(
            "POST",
            f"/workspaces/{workspace_id}/items",
            credential,
            body=body,
        )

    if resp.status_code in (200, 201):
        print(f"   ✅ {display_name} — done")
        return True
    elif resp.status_code == 202:
        operation_id = resp.headers.get("x-ms-operation-id", "")
        if operation_id:
            return _wait_for_operation(credential, workspace_id, operation_id)
        print(f"   ✅ {display_name} — accepted")
        return True
    else:
        print(f"   ❌ {display_name} — HTTP {resp.status_code}")
        print(f"      {resp.text[:500]}")
        return False


def push_all(credential, workspace_id: str) -> None:
    """Push all Fabric items from the repo to a workspace."""
    print(f"\n🚀 Pushing all items to workspace {workspace_id} …\n")

    success, failed = 0, 0
    for item_dir in sorted(REPO_ROOT.iterdir()):
        if not item_dir.is_dir():
            continue
        # Check if this directory is a Fabric item
        suffix = "." + item_dir.name.rsplit(".", 1)[-1] if "." in item_dir.name else ""
        if suffix not in ITEM_TYPES:
            continue

        if push_item(credential, workspace_id, item_dir):
            success += 1
        else:
            failed += 1

    print(f"\n📊 Results: {success} succeeded, {failed} failed\n")


# ---------------------------------------------------------------------------
# Pipeline definitions
# ---------------------------------------------------------------------------


def update_pipeline(
    credential,
    workspace_id: str,
    pipeline_name: str,
    definition_path: str | None = None,
) -> bool:
    """Update a Data Pipeline definition in a Fabric workspace."""
    existing = find_item(credential, workspace_id, pipeline_name, "DataPipeline")

    if not existing:
        print(f"❌ Pipeline '{pipeline_name}' not found in workspace")
        return False

    item_id = existing["id"]

    if definition_path:
        payload = Path(definition_path).read_text()
        parts = [
            {
                "path": "pipeline-content.json",
                "payload": base64.b64encode(payload.encode()).decode("utf-8"),
                "payloadType": "InlineBase64",
            }
        ]
    else:
        # Look for a local pipeline definition in the repo
        local_dir = REPO_ROOT / f"{pipeline_name}.DataPipeline"
        if not local_dir.exists():
            print(f"❌ No local definition found at {local_dir}")
            return False
        parts = _collect_item_parts(local_dir)

    print(f"📝 Updating pipeline '{pipeline_name}' ({item_id}) …")
    body = {"definition": {"parts": parts}}
    resp = _api(
        "POST",
        f"/workspaces/{workspace_id}/items/{item_id}/updateDefinition",
        credential,
        body=body,
    )

    if resp.status_code in (200, 201, 202):
        print(f"✅ Pipeline '{pipeline_name}' updated")
        return True
    else:
        print(f"❌ HTTP {resp.status_code}: {resp.text[:500]}")
        return False


# ---------------------------------------------------------------------------
# Deployment pipelines — promote across environments
# ---------------------------------------------------------------------------


def _get_deployment_pipelines(credential) -> list[dict]:
    """List all deployment pipelines accessible to the caller."""
    resp = _api("GET", "/deploymentPipelines", credential)
    resp.raise_for_status()
    return resp.json().get("value", [])


def _find_deployment_pipeline(
    credential, source_ws: str, target_ws: str
) -> dict | None:
    """Find a deployment pipeline that connects two workspaces."""
    pipelines = _get_deployment_pipelines(credential)
    for pipeline in pipelines:
        pipeline_id = pipeline["id"]
        stages_resp = _api(
            "GET",
            f"/deploymentPipelines/{pipeline_id}/stages",
            credential,
        )
        if stages_resp.status_code != 200:
            continue
        stages = stages_resp.json().get("value", [])
        source_stage = None
        target_stage = None
        for stage in stages:
            ws_id = stage.get("workspaceId", "")
            if ws_id == source_ws:
                source_stage = stage
            if ws_id == target_ws:
                target_stage = stage
        if source_stage and target_stage:
            return {
                "pipeline_id": pipeline_id,
                "pipeline_name": pipeline.get("displayName", ""),
                "source_stage": source_stage,
                "target_stage": target_stage,
            }
    return None


def promote(
    credential,
    source_env: str,
    target_env: str,
    *,
    note: str = "",
    items: list[str] | None = None,
) -> bool:
    """Promote items from source to target environment via Deployment Pipelines."""
    source_ws = get_workspace_id(source_env)
    target_ws = get_workspace_id(target_env)

    print(f"\n🔄 Promoting {source_env} → {target_env} …")
    print(f"   Source workspace: {source_ws}")
    print(f"   Target workspace: {target_ws}\n")

    # Find deployment pipeline
    dp = _find_deployment_pipeline(credential, source_ws, target_ws)
    if not dp:
        print(
            "❌ No deployment pipeline found connecting these workspaces.\n"
            "   Create one in the Fabric portal first:\n"
            "   Fabric Portal → Deployment Pipelines → New Pipeline"
        )
        return False

    pipeline_id = dp["pipeline_id"]
    source_stage_id = dp["source_stage"]["id"]
    source_stage_order = dp["source_stage"]["order"]

    print(f"   📦 Using pipeline: {dp['pipeline_name']}")

    # Build deploy request
    body: dict[str, Any] = {
        "sourceStageOrder": source_stage_order,
        "isBackwardDeployment": False,
    }

    if note:
        body["note"] = note

    # If specific items requested, resolve their IDs
    if items:
        source_items = list_workspace_items(credential, source_ws)
        item_ids = []
        for item_name in items:
            for si in source_items:
                if si["displayName"] == item_name:
                    item_ids.append(
                        {"sourceItemId": si["id"], "itemType": si["type"]}
                    )
                    break
            else:
                print(f"   ⚠️  Item '{item_name}' not found in source, skipping")
        if item_ids:
            body["items"] = item_ids
        else:
            print("❌ No valid items to deploy")
            return False

    # Trigger deployment
    resp = _api(
        "POST",
        f"/deploymentPipelines/{pipeline_id}/deploy",
        credential,
        body=body,
    )

    if resp.status_code == 202:
        operation_id = resp.headers.get("x-ms-operation-id", "")
        print(f"   🚀 Deployment triggered (operation: {operation_id})")
        if operation_id:
            # Poll the deployment pipeline operation
            for _ in range(120):
                op_resp = _api(
                    "GET",
                    f"/deploymentPipelines/{pipeline_id}/operations/{operation_id}",
                    credential,
                )
                if op_resp.status_code != 200:
                    break
                status = op_resp.json().get("status", "Unknown")
                if status in ("Succeeded", "Completed"):
                    print(f"   ✅ Promotion {source_env} → {target_env} complete!")
                    return True
                if status in ("Failed", "Cancelled"):
                    print(f"   ❌ Promotion failed: {status}")
                    print(f"      {op_resp.json()}")
                    return False
                time.sleep(10)
            print("   ⚠️  Promotion timed out — check Fabric portal for status")
            return False
        return True
    else:
        print(f"❌ Deploy failed — HTTP {resp.status_code}")
        print(f"   {resp.text[:500]}")
        return False


# ---------------------------------------------------------------------------
# Full deploy: push → promote DEV → TST → PRD
# ---------------------------------------------------------------------------


def full_deploy(credential) -> None:
    """Full deployment: push to DEV, then promote DEV → TST → PRD."""
    dev_ws = get_workspace_id("DEV")

    # Step 1: Push to DEV
    push_all(credential, dev_ws)

    # Step 2: DEV → TST
    print("=" * 60)
    ok = promote(credential, "DEV", "TST", note="Automated promotion from deploy.py")
    if not ok:
        sys.exit("❌ Promotion DEV → TST failed. Stopping.")

    # Step 3: TST → PRD
    print("=" * 60)
    ok = promote(credential, "TST", "PRD", note="Automated promotion from deploy.py")
    if not ok:
        sys.exit("❌ Promotion TST → PRD failed. Stopping.")

    print("\n" + "=" * 60)
    print("🎉 Full deployment complete: DEV → TST → PRD")
    print("=" * 60)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(
        description="Fabric CI/CD — push items & promote across environments",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # push
    p_push = sub.add_parser("push", help="Push all Fabric items to a workspace")
    p_push.add_argument(
        "--env", default="DEV", choices=["DEV", "TST", "PRD"],
        help="Target environment (default: DEV)",
    )
    p_push.add_argument(
        "--item", default=None,
        help="Push only this item (directory name, e.g. transit_sm.SemanticModel)",
    )
    p_push.add_argument(
        "--device-code", action="store_true",
        help="Authenticate via device code (use when logging in with a personal account)",
    )

    # update-pipeline
    p_pipe = sub.add_parser("update-pipeline", help="Update a Data Pipeline definition")
    p_pipe.add_argument(
        "--env", default="DEV", choices=["DEV", "TST", "PRD"],
        help="Target environment (default: DEV)",
    )
    p_pipe.add_argument("--pipeline", required=True, help="Pipeline display name")
    p_pipe.add_argument("--definition", default=None, help="Path to pipeline JSON file")

    # promote
    p_promo = sub.add_parser("promote", help="Promote items between environments")
    p_promo.add_argument(
        "--source", required=True, choices=["DEV", "TST", "PRD"],
        help="Source environment",
    )
    p_promo.add_argument(
        "--target", required=True, choices=["DEV", "TST", "PRD"],
        help="Target environment",
    )
    p_promo.add_argument("--note", default="", help="Deployment note")
    p_promo.add_argument(
        "--items", nargs="*", default=None,
        help="Specific item names to promote (default: all)",
    )

    # full-deploy
    sub.add_parser(
        "full-deploy",
        help="Push to DEV, then promote DEV → TST → PRD",
    )

    args = parser.parse_args()
    device_code = getattr(args, "device_code", False)
    credential = _get_credential(device_code=device_code)

    if args.command == "push":
        workspace_id = get_workspace_id(args.env)
        item_dir = REPO_ROOT / args.item if getattr(args, "item", None) else None
        if item_dir:
            push_item(credential, workspace_id, item_dir)
        else:
            push_all(credential, workspace_id)

    elif args.command == "update-pipeline":
        workspace_id = get_workspace_id(args.env)
        update_pipeline(credential, workspace_id, args.pipeline, args.definition)

    elif args.command == "promote":
        promote(
            credential, args.source, args.target,
            note=args.note, items=args.items,
        )

    elif args.command == "full-deploy":
        full_deploy(credential)


if __name__ == "__main__":
    main()
