"""Shared contracts remain strict and independent of EP infrastructure."""

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from pydantic import ValidationError


def test_client_has_no_infrastructure_imports():
    import ast
    from pathlib import Path

    root = Path(__file__).resolve().parents[2] / "src/execution_plane_client"
    assert root.is_dir(), "The standalone client package must exist"
    forbidden = {"execution_plane", "fastapi", "sqlalchemy", "sqlmodel", "httpx", "jwt", "cryptography"}
    for path in root.rglob("*.py"):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                assert not {alias.name.split(".")[0] for alias in node.names} & forbidden
            elif isinstance(node, ast.ImportFrom):
                assert (node.module or "").split(".")[0] not in forbidden


def test_registry_validates_and_advertises_only_installed_handlers():
    from execution_plane_client.catalog import CommandCatalog
    from execution_plane_client.errors import ProtocolConflict, UnsupportedCommand
    from execution_plane_client.registry import CommandRegistry

    class Handler:
        async def handle(self, message, payload, context) -> None:
            return None

    registry = CommandRegistry()
    definition = CommandCatalog().definition("work.execute", 1)
    handler = Handler()
    registry.register(definition, handler)
    assert registry.get("work.execute", 1) is handler
    assert registry.capabilities().commands == {"work.execute": [1]}
    with pytest.raises(ProtocolConflict):
        registry.register(definition, handler)
    with pytest.raises(UnsupportedCommand):
        registry.get("work.execute", 2)
    with pytest.raises(UnsupportedCommand):
        registry.get("work.execute.completed", 1)


def test_completion_requires_work_item_identity_in_payload():
    from execution_plane_client.catalog import CommandCatalog
    from execution_plane_client.protocol import Command, CommandScope, MessageEnvelope

    message = MessageEnvelope(
        message_id=uuid4(),
        source_id="ep",
        destination_id="ao",
        scope=CommandScope(client_id="ao"),
        command=Command(
            command_type="work.execute.completed",
            command_revision=1,
            payload={"status": "completed", "result": {}},
            occurred_at=datetime.now(UTC),
        ),
    )
    with pytest.raises(ValidationError, match="work_item_id"):
        CommandCatalog().validate(message)
    complete = message.model_copy(
        update={
            "command": message.command.model_copy(
                update={"payload": message.command.payload | {"work_item_id": str(uuid4())}}
            )
        }
    )
    CommandCatalog().validate(complete)


@pytest.mark.parametrize("bad", [True, 0, -1])
def test_invocation_rejects_invalid_timeout(bad):
    from execution_plane_client.commands.work import WorkloadInvocation

    with pytest.raises(ValidationError):
        WorkloadInvocation(step_revision_id="script.v1", inputs={}, timeout_seconds=bad)


def _resolved_binding(revision: str) -> dict[str, object]:
    digest = "sha256:" + "b" * 64
    return {
        "step_revision_id": revision,
        "step_identity": "agent.v1",
        "runtime_kind": "custom-runner",
        "entry_point": "python -m agent",
        "abi": "syntara.container/v1alpha2",
        "schema_digests": {"input": digest, "output": digest},
    }


def test_invocation_accepts_resolved_binding_and_host_operations():
    from execution_plane_client.commands.work import WorkloadInvocation

    revision = "sha256:" + "a" * 64
    invocation = WorkloadInvocation(
        step_revision_id=revision,
        inputs={},
        timeout_seconds=60,
        host_operations=["agent.model.turn", "agent.mcp.call"],
        resolved_execution={"bindings": [_resolved_binding(revision)]},
    )

    assert invocation.resolved_execution is not None
    assert invocation.resolved_execution.bindings[0].step_revision_id == revision


def test_invocation_requires_input_and_output_resolved_schema_digests():
    from execution_plane_client.commands.work import WorkloadInvocation

    revision = "sha256:" + "a" * 64
    binding = _resolved_binding(revision)
    binding["schema_digests"] = {"input": "sha256:" + "b" * 64, "error": "sha256:" + "c" * 64}

    with pytest.raises(ValidationError, match="input and output schema digests"):
        WorkloadInvocation(
            step_revision_id=revision,
            inputs={},
            timeout_seconds=60,
            resolved_execution={"bindings": [binding]},
        )


def test_invocation_rejects_duplicate_host_operations():
    from execution_plane_client.commands.work import WorkloadInvocation

    with pytest.raises(ValidationError, match="host_operations must be unique"):
        WorkloadInvocation(
            step_revision_id="script.v1",
            inputs={},
            timeout_seconds=60,
            host_operations=["agent.mcp.call", "agent.mcp.call"],
        )


def test_invocation_requires_resolved_binding_revision_to_match():
    from execution_plane_client.commands.work import WorkloadInvocation

    with pytest.raises(ValidationError, match="resolved execution revision must match"):
        WorkloadInvocation(
            step_revision_id="script.v1",
            inputs={},
            timeout_seconds=60,
            resolved_execution={"bindings": [_resolved_binding("sha256:" + "a" * 64)]},
        )


def test_cluster_commands_use_uuid_credential_refs():
    from execution_plane_client.commands.clusters import ClusterRegister

    credential_ref = uuid4()
    command = ClusterRegister(
        resource_id=uuid4(),
        name="workers",
        endpoint="https://cluster.example",
        credential_ref=credential_ref,
    )

    payload = command.model_dump(mode="json")

    assert payload["credential_ref"] == str(credential_ref)
    assert "credential" not in payload


def test_credential_resolution_contract_hides_value_and_receipt_correlates_result():
    from execution_plane_client.catalog import CommandCatalog
    from execution_plane_client.commands.credentials import CredentialResolveCluster
    from execution_plane_client.commands.results import CredentialResolveClusterCommandResult, TransportReceipt

    credential_ref = uuid4()
    resource_id = uuid4()
    message = CredentialResolveCluster(resource_id=resource_id, credential_ref=credential_ref).to_message(
        source_id="execution-plane",
        destination_id="syntara-orchestration",
        client_id="syntara-orchestration",
    )

    payload = CommandCatalog().validate(message)
    credential = {"bearer_token": "secret-token"}
    result = CredentialResolveClusterCommandResult(credential=credential)
    receipt = TransportReceipt(message_id=message.message_id, result=result)

    assert isinstance(payload, CredentialResolveCluster)
    assert payload.credential_ref == credential_ref
    assert message.command.payload == {
        "resource_id": str(resource_id),
        "credential_ref": str(credential_ref),
    }
    assert receipt.message_id == message.message_id
    assert receipt.result is result
    assert "secret-token" not in repr(result)
    with pytest.raises(ValidationError, match="credential"):
        CredentialResolveClusterCommandResult(credential={})
    with pytest.raises(ValidationError, match="credential"):
        CredentialResolveClusterCommandResult(credential={"bearer_token": "x" * 65537})


def test_agent_operation_contract_hides_payload_and_result():
    from execution_plane_client.commands.agent import AgentOperation, AgentOperationCommandResult

    operation = AgentOperation(
        work_item_id=uuid4(),
        agent_invocation_id=uuid4(),
        attempt_id="attempt-1",
        step_revision_id="agent.v1",
        operation="agent.model.turn",
        request_id="request-1",
        payload={"prompt": "secret-prompt"},
    )
    result = AgentOperationCommandResult(request_id="request-1", result={"content": "secret-response"})

    assert "secret-prompt" not in repr(operation)
    assert "secret-response" not in repr(result)
