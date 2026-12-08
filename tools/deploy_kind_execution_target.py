#!/usr/bin/env python3
"""Create a local kind cluster and register it as an Execution Plane target.

Cluster and ExecutionTarget registration are separate commands. This tool
registers the Cluster, then explicitly creates or updates its local target.

This script:

1. Creates a kind cluster (or reuses one with the same name).
2. Applies deploy/kubernetes/execution-target/rbac.yaml (syntara-dispatcher).
3. Attaches the running EP worker container to the kind network so the
   in-cluster API IP is reachable from podman-compose.
4. Registers the cluster and its target against the local EP API.

Usage:
    make setup && uvx podman-compose up --build -d
    AO_ADMIN_PASSWORD=<password> uv run python -m tools.deploy_kind_execution_target \
      --create-ao-credential --ao-insecure

    # Then list targets:
    TOKEN=$(uv run python -m tools.generate_jwt_for_ep)
    curl -k -H "Authorization: Bearer $TOKEN" https://127.0.0.1:8001/v1/execution-targets
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from http import HTTPStatus
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from execution_plane_client.commands.clusters import ClusterRegister
from execution_plane_client.commands.targets import KubernetesPlacement, TargetRegister, TargetUpdate
from tools import create_ao_credential as ao_credential

from .work_item_client import ep_request, ep_service_token, list_execution_targets, wait_for_ep_api

if TYPE_CHECKING:
    from execution_plane_client.commands.base import CommandPayload

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CLUSTER_NAME = "ep-kind"
DEFAULT_NAMESPACE = "execution-plane"
DEFAULT_BINDING_NAME = "kind-local"
DEFAULT_API_URL = "https://127.0.0.1:8001"
DEFAULT_AO_API_URL = "https://127.0.0.1:8443"
DEFAULT_WAIT_SECONDS = 90
DEFAULT_SERVICE_ACCOUNT = "syntara-dispatcher"
KIND_NETWORK = "kind"
CONTROL_PLANE_PORT = 6443
EP_CA_PATH = PROJECT_ROOT / ".secrets" / "certs" / "ca.pem"
WORKLOAD_RBAC_PATH = PROJECT_ROOT / "deploy" / "kubernetes" / "execution-target" / "rbac.yaml"


def _run(
    args: list[str],
    *,
    input_text: str | None = None,
    check: bool = True,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run a host command and return stdout/stderr as text."""
    return subprocess.run(args, check=check, capture_output=True, text=True, input=input_text, env=env)


def _require_binaries() -> None:
    """Fail fast when kind or kubectl is missing."""
    missing = [name for name in ("kind", "kubectl") if shutil.which(name) is None]
    if missing:
        msg = f"Missing required command(s): {', '.join(missing)}"
        raise FileNotFoundError(msg)


def _configure_kind_provider() -> None:
    """Use podman when Docker is absent, matching this machine's local-dev stack."""
    if os.environ.get("KIND_EXPERIMENTAL_PROVIDER"):
        return
    if shutil.which("docker") is None and shutil.which("podman") is not None:
        os.environ["KIND_EXPERIMENTAL_PROVIDER"] = "podman"


def _container_engine() -> str:
    """Return the engine kind is using."""
    if os.environ.get("KIND_EXPERIMENTAL_PROVIDER") == "podman" or shutil.which("docker") is None:
        return "podman"
    return "docker"


def _kind_clusters() -> set[str]:
    result = _run(["kind", "get", "clusters"], check=False)
    if result.returncode != 0:
        return set()
    return {line.strip() for line in result.stdout.splitlines() if line.strip()}


def ensure_kind_cluster(name: str, *, recreate: bool) -> None:
    """Create the kind cluster, or replace it when --recreate is set."""
    exists = name in _kind_clusters()
    if exists and recreate:
        print(f"[INFO] Deleting kind cluster {name}")
        _run(["kind", "delete", "cluster", "--name", name])
        exists = False
    if exists:
        print(f"[INFO] Reusing kind cluster {name}")
        return
    print(f"[INFO] Creating kind cluster {name}")
    _run(["kind", "create", "cluster", "--name", name, "--wait", "120s"])


def export_kubeconfig(cluster_name: str, kubeconfig: Path) -> None:
    """Write a cluster-scoped kubeconfig without replacing the default file."""
    _run(["kind", "export", "kubeconfig", "--name", cluster_name, "--kubeconfig", str(kubeconfig)])


def kubectl(
    kubeconfig: Path,
    *args: str,
    input_text: str | None = None,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    """Run kubectl against the kind kubeconfig."""
    return _run(["kubectl", "--kubeconfig", str(kubeconfig), *args], input_text=input_text, check=check)


def render_workload_rbac_manifest(
    workload_namespace: str,
    dispatcher_namespace: str = DEFAULT_NAMESPACE,
) -> str:
    """Render target RBAC with workload permissions scoped separately from the dispatcher identity."""
    if not WORKLOAD_RBAC_PATH.is_file():
        msg = f"Workload RBAC manifest not found: {WORKLOAD_RBAC_PATH}"
        raise FileNotFoundError(msg)

    if not workload_namespace.strip() or not dispatcher_namespace.strip():
        msg = "Workload and dispatcher namespaces must be non-empty"
        raise ValueError(msg)

    documents = [doc for doc in yaml.safe_load_all(WORKLOAD_RBAC_PATH.read_text(encoding="utf-8")) if doc]
    for document in documents:
        kind = document.get("kind")
        metadata = document.get("metadata", {})
        if kind == "Namespace":
            metadata["name"] = dispatcher_namespace
        elif kind == "ServiceAccount":
            metadata["namespace"] = dispatcher_namespace
        elif kind in {"Role", "RoleBinding"}:
            metadata["namespace"] = workload_namespace
            if kind == "RoleBinding":
                for subject in document.get("subjects", []):
                    if subject.get("kind") == "ServiceAccount" and subject.get("name") == DEFAULT_SERVICE_ACCOUNT:
                        subject["namespace"] = dispatcher_namespace
        elif kind == "ClusterRoleBinding":
            for subject in document.get("subjects", []):
                if subject.get("kind") == "ServiceAccount" and subject.get("name") == DEFAULT_SERVICE_ACCOUNT:
                    subject["namespace"] = dispatcher_namespace

    if workload_namespace != dispatcher_namespace:
        documents.insert(
            1,
            {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": workload_namespace}},
        )

    return yaml.safe_dump_all(documents, sort_keys=False)


def apply_workload_rbac(
    kubeconfig: Path,
    workload_namespace: str,
    dispatcher_namespace: str = DEFAULT_NAMESPACE,
) -> None:
    """Install dispatcher identity and bind its workload permissions in the target namespace."""
    if not WORKLOAD_RBAC_PATH.is_file():
        msg = f"Workload RBAC manifest not found: {WORKLOAD_RBAC_PATH}"
        raise FileNotFoundError(msg)
    print(
        f"[INFO] Applying {WORKLOAD_RBAC_PATH} for workload namespace {workload_namespace} "
        f"and dispatcher namespace {dispatcher_namespace}"
    )
    manifest = render_workload_rbac_manifest(workload_namespace, dispatcher_namespace)
    kubectl(kubeconfig, "apply", "-f", "-", input_text=manifest)


def create_ao_credential(
    *,
    kubeconfig: Path,
    cluster_name: str,
    namespace: str,
    api_url: str,
    admin_password: str,
    insecure: bool,
) -> uuid.UUID:
    """Create or refresh the AO credential for the Kind dispatcher token."""
    token_result = kubectl(
        kubeconfig,
        "create",
        "token",
        DEFAULT_SERVICE_ACCOUNT,
        "--namespace",
        namespace,
        "--duration",
        "12h",
    )
    return ao_credential.create_or_refresh_credential(
        api_url=api_url,
        cluster_name=cluster_name,
        token=token_result.stdout.strip(),
        username="admin",
        password=admin_password,
        insecure=insecure,
    )


def cluster_ca_pem(kubeconfig: Path) -> str:
    """Return the Kubernetes API CA as PEM text for EP cluster TLS verification."""
    result = kubectl(
        kubeconfig,
        "config",
        "view",
        "--raw",
        "-o",
        "jsonpath={.clusters[0].cluster.certificate-authority-data}",
    )
    encoded = result.stdout.strip()
    if not encoded:
        msg = "kind kubeconfig has no certificate-authority-data"
        raise RuntimeError(msg)
    return base64.b64decode(encoded).decode("ascii")


def node_internal_ip(kubeconfig: Path) -> str:
    """Return the kind control-plane InternalIP (present on the API serving cert)."""
    result = kubectl(
        kubeconfig,
        "get",
        "nodes",
        "-o",
        "jsonpath={.items[0].status.addresses[?(@.type=='InternalIP')].address}",
    )
    ip = result.stdout.strip()
    if not ip:
        msg = "Could not read the kind node InternalIP"
        raise RuntimeError(msg)
    return ip


def connect_worker_to_kind_network() -> str | None:
    """Attach the compose worker to the kind network so it can reach the API IP."""
    engine = _container_engine()
    if shutil.which(engine) is None:
        print(f"[WARN] {engine} not found; skip connecting the EP worker to the kind network")
        return None
    listing = _run([engine, "ps", "--format", "{{.Names}}"], check=False)
    workers = [name for name in listing.stdout.splitlines() if "worker" in name and "execution-plane" in name]
    if not workers:
        print("[WARN] No running EP worker container found; start compose before submitting work")
        return None
    worker = workers[0]
    connected = _run([engine, "network", "connect", KIND_NETWORK, worker], check=False)
    if connected.returncode == 0:
        print(f"[INFO] Connected {worker} to the {KIND_NETWORK} network")
    elif (
        "already exists" in (connected.stderr + connected.stdout).lower()
        or "already connected" in (connected.stderr + connected.stdout).lower()
    ):
        print(f"[INFO] {worker} is already on the {KIND_NETWORK} network")
    else:
        print(f"[WARN] Could not connect {worker} to {KIND_NETWORK}: {connected.stderr.strip()}")
    return worker


def submit_resource_command(api_url: str, token: str, command: CommandPayload) -> dict[str, Any]:
    """Submit a typed resource command through the service-authenticated API."""
    client_id = os.environ.get("EP_AO_CLIENT_ID", "syntara-orchestration")
    envelope = command.to_message(
        source_id=client_id,
        destination_id=os.environ.get("EP_SERVICE_JWT_AUDIENCE", "execution-plane"),
        client_id=client_id,
    )
    status, payload = ep_request("POST", f"{api_url}/v1/commands", token, envelope.model_dump(mode="json"))
    if status >= HTTPStatus.BAD_REQUEST:
        msg = f"{command.command_type} failed ({status}): {payload}"
        raise RuntimeError(msg)
    if not isinstance(payload, dict):
        msg = f"Unexpected resource command response: {payload}"
        raise TypeError(msg)
    return payload


def register_cluster(
    api_url: str,
    token: str,
    source_integration_id: uuid.UUID,
    *,
    name: str,
    endpoint: str,
    credential_ref: uuid.UUID,
    ca_certificate: str | None,
) -> dict[str, Any]:
    """Register only the Cluster, idempotently using the caller-supplied id."""
    return submit_resource_command(
        api_url,
        token,
        ClusterRegister(
            resource_id=source_integration_id,
            name=name,
            endpoint=endpoint,
            credential_ref=credential_ref,
            ca_certificate=ca_certificate,
            is_default=True,
            labels={"execution-plane.syntara.io/local": "kind"},
        ),
    )


def register_target(
    api_url: str,
    token: str,
    cluster_id: uuid.UUID,
    *,
    name: str,
    endpoint: str,
    namespace: str,
) -> dict[str, Any]:
    """Explicitly register the local target, updating it on subsequent setup runs."""
    # Reuse a target created by earlier versions of this tool as well as new
    # targets. Filter by both cluster and name; never adopt another cluster's target.
    matches = [
        target
        for target in list_execution_targets(api_url, token, cluster_id=cluster_id, name=name)
        if target["cluster_id"] == str(cluster_id) and target["name"] == name
    ]
    if len(matches) > 1:
        msg = f"Multiple targets named {name!r} belong to cluster {cluster_id}"
        raise RuntimeError(msg)
    placement = KubernetesPlacement(namespace=namespace)
    if matches:
        command: CommandPayload = TargetUpdate(
            resource_id=uuid.UUID(matches[0]["id"]),
            endpoint=endpoint,
            placement=placement,
            is_default=True,
        )
    else:
        command = TargetRegister(
            resource_id=uuid.uuid5(cluster_id, "kind-execution-target"),
            cluster_id=cluster_id,
            name=name,
            backend_type="kubernetes",
            endpoint=endpoint,
            credential_ref=uuid.UUID(int=0),
            placement=placement,
            is_default=True,
            labels={"execution-plane.syntara.io/local": "kind"},
        )
    return submit_resource_command(api_url, token, command)


def wait_for_cluster(api_url: str, token: str, source_integration_id: uuid.UUID, timeout: int) -> dict[str, Any]:
    """Poll until the registered cluster reports active.

    The cluster's physical id is this caller-supplied UUID, so address it by id.
    """
    deadline = time.time() + timeout
    url = f"{api_url}/v1/clusters/{source_integration_id}"
    while time.time() < deadline:
        status, payload = ep_request("GET", url, token)
        if status == HTTPStatus.OK and isinstance(payload, dict):
            cluster_status = payload.get("status")
            print(f"[INFO] Cluster status: {cluster_status}")
            if cluster_status == "active":
                return payload
            if cluster_status == "error":
                msg = payload.get("status_message") or "Cluster registration failed"
                raise RuntimeError(msg)
        time.sleep(3)
    msg = f"Timed out waiting for cluster {source_integration_id} to become active"
    raise TimeoutError(msg)


def source_integration_id(cluster_name: str) -> uuid.UUID:
    """Stable identity so re-runs address the same cluster instead of creating another."""
    return uuid.uuid5(uuid.NAMESPACE_URL, f"https://execution-plane.local/kind/{cluster_name}")


def register_kind_cluster(
    *,
    api_url: str,
    cluster_name: str,
    binding_name: str,
    endpoint: str,
    namespace: str,
    credential_ref: uuid.UUID,
    ca_certificate: str,
    wait_seconds: int,
    wait_for_api: int = 0,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Register the kind Cluster, then its independently managed target.

    When *wait_for_api* is non-zero the EP API is polled for readiness first.
    """
    if wait_for_api > 0:
        wait_for_ep_api(api_url, timeout=wait_for_api)
    token = ep_service_token()
    integration_id = source_integration_id(cluster_name)
    register_cluster(
        api_url,
        token,
        integration_id,
        name=binding_name,
        endpoint=endpoint,
        credential_ref=credential_ref,
        ca_certificate=ca_certificate,
    )
    cluster = wait_for_cluster(api_url, token, integration_id, wait_seconds)
    register_target(
        api_url,
        token,
        integration_id,
        name=binding_name,
        endpoint=endpoint,
        namespace=namespace,
    )
    return cluster, list_execution_targets(api_url, token)


def _parse_args() -> argparse.Namespace:
    """Parse command-line options for the local Kind target workflow."""
    parser = argparse.ArgumentParser(
        description="Deploy a kind cluster and register it as an Execution Plane target",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument("--cluster-name", default=DEFAULT_CLUSTER_NAME)
    parser.add_argument(
        "--namespace",
        default=DEFAULT_NAMESPACE,
        help="Namespace for workload Jobs, Secrets, Pods, and NetworkPolicies",
    )
    parser.add_argument(
        "--dispatcher-namespace",
        default=DEFAULT_NAMESPACE,
        help="Namespace containing the syntara-dispatcher ServiceAccount",
    )
    parser.add_argument("--binding-name", default=DEFAULT_BINDING_NAME)
    parser.add_argument("--api-url", default=os.environ.get("EP_API_URL", DEFAULT_API_URL))
    parser.add_argument(
        "--credential-ref",
        type=uuid.UUID,
        default=uuid.UUID(os.environ["EP_KIND_CREDENTIAL_REF"]) if os.environ.get("EP_KIND_CREDENTIAL_REF") else None,
        help="AO Credential UUID that grants access to this kind cluster",
    )
    parser.add_argument("--create-ao-credential", action="store_true")
    parser.add_argument("--ao-api-url", default=os.environ.get("AO_API_BASE", DEFAULT_AO_API_URL))
    parser.add_argument("--ao-admin-password-file", type=Path)
    parser.add_argument("--ao-insecure", action="store_true")
    parser.add_argument("--wait-seconds", type=int, default=DEFAULT_WAIT_SECONDS)
    parser.add_argument(
        "--wait-for-api",
        type=int,
        default=0,
        metavar="SECONDS",
        help="Poll the EP API for readiness before registering (useful when the API was just started)",
    )
    parser.add_argument("--recreate", action="store_true", help="Delete and recreate the kind cluster")
    parser.add_argument("--host-worker", action="store_true", help="Use the host endpoint for AO's make dev")
    return parser.parse_args()


def _ao_admin_password(args: argparse.Namespace) -> str:
    """Read the AO admin password without placing it on the command line."""
    if args.ao_admin_password_file is not None:
        password = args.ao_admin_password_file.read_text(encoding="utf-8").strip()
    else:
        password = os.environ.get("AO_ADMIN_PASSWORD", "")
    if not password:
        msg = "--ao-admin-password-file or AO_ADMIN_PASSWORD is required with --create-ao-credential"
        raise RuntimeError(msg)
    return password


def main() -> int:
    """Create kind and register its cluster and target."""
    args = _parse_args()
    if args.credential_ref is None and not args.create_ao_credential:
        msg = "--credential-ref, EP_KIND_CREDENTIAL_REF, or --create-ao-credential is required"
        raise RuntimeError(msg)
    admin_password = _ao_admin_password(args) if args.create_ao_credential and args.credential_ref is None else ""

    kubeconfig: Path | None = None
    try:
        _require_binaries()
        _configure_kind_provider()
        ensure_kind_cluster(args.cluster_name, recreate=args.recreate)
        with tempfile.NamedTemporaryFile(prefix=f"kubeconfig-{args.cluster_name}-", delete=False) as handle:
            kubeconfig = Path(handle.name)
        export_kubeconfig(args.cluster_name, kubeconfig)
        apply_workload_rbac(kubeconfig, args.namespace, args.dispatcher_namespace)
        if args.credential_ref is None:
            args.credential_ref = create_ao_credential(
                kubeconfig=kubeconfig,
                cluster_name=args.cluster_name,
                namespace=args.dispatcher_namespace,
                api_url=args.ao_api_url,
                admin_password=admin_password,
                insecure=args.ao_insecure,
            )
        ca_certificate = cluster_ca_pem(kubeconfig)
        endpoint = f"https://{node_internal_ip(kubeconfig)}:{CONTROL_PLANE_PORT}"
        if args.host_worker:
            endpoint = kubectl(
                kubeconfig, "config", "view", "-o", "jsonpath={.clusters[0].cluster.server}"
            ).stdout.strip()
        else:
            connect_worker_to_kind_network()
        print(f"[INFO] Kind API endpoint for the EP worker: {endpoint}")
        cluster, targets = register_kind_cluster(
            api_url=args.api_url,
            cluster_name=args.cluster_name,
            binding_name=args.binding_name,
            endpoint=endpoint,
            namespace=args.namespace,
            credential_ref=args.credential_ref,
            ca_certificate=ca_certificate,
            wait_seconds=args.wait_seconds,
            wait_for_api=args.wait_for_api,
        )
    except (FileNotFoundError, RuntimeError, TimeoutError, TypeError, subprocess.CalledProcessError) as exc:
        if isinstance(exc, subprocess.CalledProcessError):
            detail = (exc.stderr or exc.stdout or "").strip() or str(exc)
            print(f"Error: command failed: {' '.join(exc.cmd)}\n{detail}", file=sys.stderr)
        else:
            print(f"Error: {exc}", file=sys.stderr)
        return 1
    finally:
        if kubeconfig is not None:
            kubeconfig.unlink(missing_ok=True)

    print()
    print(f"[INFO] Cluster {cluster['id']} is {cluster['status']}")
    print("[INFO] Execution targets:")
    print(json.dumps(targets, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
