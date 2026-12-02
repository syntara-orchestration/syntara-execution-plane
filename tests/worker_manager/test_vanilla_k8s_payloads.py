"""Contract checks for the cold-start Job and its workload network policy."""

import base64
import ipaddress

import pytest
from cryptography import x509
from cryptography.x509.oid import ExtendedKeyUsageOID
from syntara_plugin.runtime import ContainerResult

from execution_plane.worker_manager.vanilla_k8s.manager import NodeExecutionError, _map_result
from execution_plane.worker_manager.vanilla_k8s.runtime_tls import RuntimeTlsMaterial
from execution_plane.worker_manager.vanilla_k8s.transport import job_body, network_policy_body
from execution_plane_client.commands.work import WorkloadInvocation

RUNTIME_TLS_SECRET_NAME = "syntara-node-attempt-tls"  # noqa: S105 - Kubernetes resource name, not a credential.


def _invocation() -> WorkloadInvocation:
    return WorkloadInvocation(
        step_revision_id="script.v1",
        inputs={},
        timeout_seconds=60,
    )


def test_job_body_is_a_single_attempt_worker_allocation() -> None:
    job = job_body(
        "syntara-node-attempt",
        "work-item-id",
        "work-item-id-2",
        "registry.example/node@sha256:abc",
        _invocation(),
        startup=90,
        grace=15,
        resolved_execution_config_map="syntara-node-attempt-resolved",
        runtime_tls_secret=RUNTIME_TLS_SECRET_NAME,
    )

    assert job["kind"] == "Job"
    assert job["spec"]["completions"] == 1
    assert job["spec"]["parallelism"] == 1
    assert job["spec"]["backoffLimit"] == 0
    pod_spec = job["spec"]["template"]["spec"]
    assert pod_spec["restartPolicy"] == "Never"
    assert pod_spec["automountServiceAccountToken"] is False
    assert pod_spec["activeDeadlineSeconds"] == 165
    assert pod_spec["containers"][0]["image"] == "registry.example/node@sha256:abc"
    container = pod_spec["containers"][0]
    environment = {entry["name"]: entry["value"] for entry in container["env"]}
    assert environment["SYNTARA_RESOLVED_EXECUTION"] == "/run/syntara/resolved.json"
    assert environment["SYNTARA_RUNTIME_GRPC_TLS_CERT"] == "/run/ep-runtime-tls/server.crt"
    assert environment["SYNTARA_RUNTIME_GRPC_TLS_KEY"] == "/run/ep-runtime-tls/server.key"
    assert environment["SYNTARA_RUNTIME_GRPC_TLS_CLIENT_CA"] == "/run/ep-runtime-tls/client-ca.crt"
    assert {volume["name"] for volume in pod_spec["volumes"]} == {"tmp", "resolved-execution", "runtime-tls"}
    tls_volume = next(volume for volume in pod_spec["volumes"] if volume["name"] == "runtime-tls")
    assert tls_volume["secret"]["secretName"] == RUNTIME_TLS_SECRET_NAME
    assert tls_volume["secret"]["defaultMode"] == 0o444
    tls_mount = next(mount for mount in container["volumeMounts"] if mount["name"] == "runtime-tls")
    assert tls_mount["mountPath"] == "/run/ep-runtime-tls"
    assert tls_mount["readOnly"] is True


def test_runtime_tls_material_uses_one_ca_for_mutual_authentication() -> None:
    material = RuntimeTlsMaterial.create()
    secret = material.secret_body("worker-tls", "work-item", "attempt-1")
    data = secret["data"]
    ca = x509.load_pem_x509_certificate(base64.b64decode(data["client-ca.crt"]))
    server = x509.load_pem_x509_certificate(base64.b64decode(data["server.crt"]))
    client = x509.load_pem_x509_certificate(material.client_certificate)

    assert secret["immutable"] is True
    assert secret["metadata"]["labels"]["execution-plane.syntara.io/attempt"] == "attempt-1"
    assert server.issuer == ca.subject
    assert client.issuer == ca.subject
    server_sans = server.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    assert server_sans.get_values_for_type(x509.IPAddress) == [ipaddress.ip_address("127.0.0.1")]
    assert ExtendedKeyUsageOID.SERVER_AUTH in server.extensions.get_extension_for_class(x509.ExtendedKeyUsage).value
    assert ExtendedKeyUsageOID.CLIENT_AUTH in client.extensions.get_extension_for_class(x509.ExtendedKeyUsage).value
    assert "client.key" not in data


def test_network_policy_allows_dns_and_excludes_forbidden_workload_ranges() -> None:
    policy = network_policy_body(
        "work-item-id",
        "work-item-id-2",
        "syntara-node-attempt",
        ["10.0.0.0/8"],
        ["10.20.0.0/16"],
    )

    assert policy["spec"]["ingress"] == []
    assert policy["spec"]["policyTypes"] == ["Ingress", "Egress"]
    egress = policy["spec"]["egress"]
    assert egress[0]["ports"] == [{"protocol": "UDP", "port": 53}, {"protocol": "TCP", "port": 53}]
    assert egress[1]["to"][0]["ipBlock"]["except"] == ["10.20.0.0/16"]


@pytest.mark.parametrize(
    ("allowed", "forbidden", "expected_allowed"),
    [
        (["10.0.0.0/8"], ["10.0.0.0/8"], []),
        (["10.0.0.0/16"], ["10.0.0.0/8"], []),
        (["10.0.0.0/8"], ["10.20.0.0/16", "10.20.1.0/24"], ["10.0.0.0/8"]),
        (["2001:db8::/32"], ["2001:db8::/24"], []),
        (["2001:db8::/32"], ["2001:db8:1::/48"], ["2001:db8::/32"]),
    ],
)
def test_network_policy_forbidden_network_overlaps_never_reopen_denied_addresses(
    allowed: list[str], forbidden: list[str], expected_allowed: list[str]
) -> None:
    policy = network_policy_body("work-item", "attempt", "worker", allowed, forbidden)
    destinations = policy["spec"]["egress"][1:]

    assert [rule["to"][0]["ipBlock"]["cidr"] for rule in destinations] == expected_allowed


def test_network_policy_removes_nested_redundant_exclusions() -> None:
    policy = network_policy_body(
        "work-item",
        "attempt",
        "worker",
        ["10.0.0.0/8"],
        ["10.20.0.0/16", "10.20.1.0/24"],
    )

    assert policy["spec"]["egress"][1]["to"][0]["ipBlock"]["except"] == ["10.20.0.0/16"]


def test_node_result_preserves_partial_output_on_failure() -> None:
    frame = {
        "result": ContainerResult(
            "sha256:" + "a" * 64,
            status_code=2,
            status_message="failed",
            error_result={
                "code": "BUSINESS_RULE_FAILED",
                "message": "node exited with failure",
                "retryable": True,
                "category": "business",
            },
            error_schema_digest="sha256:" + "b" * 64,
            output={"stdout": "partial", "stderr": "problem", "exit_code": 2},
        ),
    }

    with pytest.raises(NodeExecutionError) as exc_info:
        _map_result(frame, {"stdout": "${result.stdout}", "exit_code": "${result.exit_code}"})
    assert exc_info.value.error_type == "BUSINESS_RULE_FAILED"
    assert exc_info.value.output == {"stdout": "partial", "exit_code": 2}
    assert exc_info.value.details["status_code"] == 2
    assert exc_info.value.details["retryable"] is True


@pytest.mark.parametrize("status_code", [0, 17])
async def test_sdk_result_is_persisted_before_transport_cleanup(monkeypatch, status_code) -> None:
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from uuid import uuid4

    from execution_plane.config.settings import Settings
    from execution_plane.models.work_item import WorkItem, WorkItemStatus
    from execution_plane.worker_manager.vanilla_k8s import manager as module
    from execution_plane_client.models.execution_target import KubernetesPlacement

    trace = []
    if status_code == 0:
        terminal = ContainerResult(
            "sha256:" + "a" * 64,
            output={"stdout": "partial"},
            status_code=status_code,
        )
    else:
        terminal = ContainerResult(
            "sha256:" + "a" * 64,
            output={"stdout": "partial"},
            status_code=status_code,
            error_result={
                "code": "BUSINESS_RULE_FAILED",
                "message": "Script failed",
                "retryable": False,
                "category": "business",
            },
            error_schema_digest="sha256:" + "b" * 64,
        )
    frame = {"kind": "result", "result": terminal}

    async def persist(_id, result, status, **_kwargs: object) -> None:
        trace.append(("persist", result, status))

    async def mark_dispatched(*_args: object, **_kwargs: object) -> bool:
        return True

    def run_job(**kwargs: object) -> dict:
        assert isinstance(kwargs["invocation"], WorkloadInvocation)
        assert kwargs["runtime_context"] == {"project_id": "p", "execution_id": "e"}
        kwargs["on_result"](frame)
        assert trace[0][0] == "persist"
        trace.append(("cleanup",))
        return frame

    monkeypatch.setattr(module, "run_job", run_job)
    target = SimpleNamespace(enabled=True, cluster_id=uuid4(), placement=KubernetesPlacement(namespace="ep"))
    cluster = SimpleNamespace(
        id=uuid4(),
        enabled=True,
        endpoint="https://cluster.test",
        credential_ref=uuid4(),
        source_client_id="ao",
        ca_certificate=None,
    )
    manager = module.VanillaK8sWorkerManager(
        SimpleNamespace(get_with_credentials=AsyncMock(return_value=target)),
        SimpleNamespace(get_with_credentials=AsyncMock(return_value=cluster)),
        SimpleNamespace(set_result=persist, mark_dispatched=mark_dispatched),
        Settings(),
        cluster_credential_resolver=SimpleNamespace(resolve=AsyncMock(return_value="token")),
        workload_credential_resolver=SimpleNamespace(resolve_workload=AsyncMock(return_value={})),
    )
    work_item_id = uuid4()
    item = WorkItem(
        id=work_item_id,
        client_id="ao",
        execution_target_id=uuid4(),
        claim_owner_id=uuid4(),
        claim_generation=2,
        runtime_context={"project_id": "p", "execution_id": "e"},
        payload={
            "work_item_id": str(work_item_id),
            "image": "node:test",
            "invocation": {
                "step_revision_id": "script.v1",
                "inputs": {},
                "timeout_seconds": 60,
            },
        },
    )
    if status_code:
        with pytest.raises(NodeExecutionError) as error:
            await manager.dispatch(item)
        assert error.value.persisted
    else:
        await manager.dispatch(item)
    assert [entry[0] for entry in trace] == ["persist", "cleanup"]
    assert trace[0][1]["status_code"] == status_code
    assert trace[0][1]["output"] == {"stdout": "partial"}
    assert trace[0][2] == (WorkItemStatus.FAILED if status_code else WorkItemStatus.COMPLETED)
