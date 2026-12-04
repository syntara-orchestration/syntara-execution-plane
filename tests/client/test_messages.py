"""Typed commands construct valid wire messages without envelope boilerplate."""

from datetime import UTC, datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from execution_plane_client.catalog import CommandCatalog
from execution_plane_client.commands import bulk_work, clusters, control, targets, work
from execution_plane_client.protocol import MessageEnvelope

RESOURCE_ID = "00000000-0000-0000-0000-000000000001"
CLUSTER = {
    "resource_id": RESOURCE_ID,
    "name": "workers",
    "endpoint": "https://cluster.test",
    "credential_ref": str(uuid4()),
}


@pytest.mark.parametrize(
    ("module", "name", "kind", "payload"),
    [
        (
            work,
            "WorkExecute",
            "work.execute",
            {
                "work_item_id": RESOURCE_ID,
                "image": "node:test",
                "invocation": {
                    "step_revision_id": "script.v1",
                    "inputs": {},
                    "timeout_seconds": 60,
                },
            },
        ),
        (
            control,
            "Completion",
            "work.execute.completed",
            {"work_item_id": RESOURCE_ID, "status": control.CompletionStatus.COMPLETED, "result": {"stdout": "done"}},
        ),
        (bulk_work, "WorkCancelBulk", "work.cancel_bulk", {"selector": {"work_item_ids": [RESOURCE_ID]}}),
        (bulk_work, "WorkDeleteBulk", "work.delete_bulk", {"selector": {"work_item_ids": [RESOURCE_ID]}}),
        (clusters, "ClusterRegister", "cluster.register", CLUSTER),
        (
            clusters,
            "ClusterUpdate",
            "cluster.update",
            {"resource_id": RESOURCE_ID, "name": "new"},
        ),
        (clusters, "ClusterDelete", "cluster.delete", {"resource_id": RESOURCE_ID}),
        (
            targets,
            "TargetRegister",
            "execution_target.register",
            {
                "resource_id": RESOURCE_ID,
                "cluster_id": RESOURCE_ID,
                "name": "target",
                "endpoint": "https://cluster.test",
                "backend_type": "kubernetes",
                "credential_ref": RESOURCE_ID,
                "placement": {"type": "kubernetes", "namespace": "ep"},
            },
        ),
        (targets, "TargetUpdate", "execution_target.update", {"resource_id": RESOURCE_ID, "name": "new"}),
        (targets, "TargetDelete", "execution_target.delete", {"resource_id": RESOURCE_ID}),
    ],
)
def test_typed_commands_supply_type_revision_and_consistent_envelope(module, name, kind, payload):
    command = getattr(module, name).model_validate(payload)
    before = datetime.now(UTC)
    message = command.to_message(
        source_id="ao",
        destination_id="ep",
        client_id="ao",
    )
    assert message.command.command_type == kind
    assert message.command.command_revision == command.command_revision
    assert isinstance(message.message_id, UUID)
    assert before <= message.command.occurred_at <= datetime.now(UTC)
    assert message.source_id == "ao"
    assert message.destination_id == "ep"
    assert message.scope.client_id == "ao"
    assert message.message_type == "command.submit"
    assert message.sequence == 0
    assert "command_type" not in message.command.payload
    round_trip = MessageEnvelope.model_validate_json(message.model_dump_json())
    parsed = CommandCatalog().validate(round_trip)
    assert type(parsed) is type(command)
    assert parsed == command


def test_completion_preserves_explicit_identity_and_time_across_reconstruction():
    message_id, work_item_id = uuid4(), uuid4()
    occurred_at = datetime(2026, 10, 14, 10, tzinfo=timezone(timedelta(hours=1)))
    messages = [
        control.Completion(
            work_item_id=work_item_id,
            status=control.CompletionStatus.COMPLETED,
            result={"stdout": "x" * (600 * 1024)},
        ).to_message(
            source_id="ep",
            destination_id="ao",
            client_id="ao",
            message_id=message_id,
            occurred_at=occurred_at,
        )
        for _ in range(2)
    ]
    assert messages[0] == messages[1]
    assert messages[0].message_id == message_id
    assert messages[0].command.payload["work_item_id"] == str(work_item_id)
    assert messages[0].command.occurred_at == datetime(2026, 10, 14, 9, tzinfo=UTC)
    assert len(messages[0].command.payload["result"]["stdout"]) == 600 * 1024


def test_completion_requires_work_item_identity():
    with pytest.raises(ValidationError, match="work_item_id"):
        control.Completion(status="failed").to_message(source_id="ep", destination_id="ao", client_id="ao")


def test_partial_result_preserves_runtime_context_on_the_callback_wire():
    work_item_id = uuid4()
    runtime_context = {
        "execution_id": str(uuid4()),
        "temporal_activity_id": "script_iter_2",
        "project_id": str(uuid4()),
    }
    command = control.PartialResult(
        work_item_id=work_item_id,
        runtime_context=runtime_context,
        attempt_generation=3,
        invocation_id=f"{work_item_id}-3",
        sequence=4,
        is_last=True,
        data={"job_id": 42, "job_url": "https://aap.example/jobs/42"},
    )

    message = command.to_message(source_id="ep", destination_id="ao", client_id="ao")
    round_trip = MessageEnvelope.model_validate_json(message.model_dump_json())
    parsed = CommandCatalog().validate(round_trip)

    assert message.command.payload["runtime_context"] == runtime_context
    assert isinstance(parsed, control.PartialResult)
    assert parsed.runtime_context == runtime_context
    assert parsed.attempt_generation == 3
    assert parsed.sequence == 4
    assert parsed.is_last is True
    assert parsed.data == command.data


@pytest.mark.parametrize(
    ("data", "message"),
    [
        ([], "Partial result data must be an object"),
        ({f"field_{index}": index for index in range(33)}, "cannot contain more than 32 top-level fields"),
    ],
)
def test_partial_result_rejects_invalid_data_shapes(data, message):
    with pytest.raises(ValidationError, match=message):
        control.PartialResult(
            work_item_id=uuid4(),
            attempt_generation=1,
            invocation_id="invocation-1",
            sequence=1,
            is_last=False,
            data=data,
        )


def test_cluster_patch_keeps_explicit_null_and_omits_unchanged_fields():
    message = clusters.ClusterUpdate(resource_id=UUID(RESOURCE_ID), ca_certificate=None).to_message(
        source_id="ao",
        destination_id="ep",
        client_id="ao",
    )
    assert message.command.payload == {"resource_id": RESOURCE_ID, "ca_certificate": None}
    parsed = CommandCatalog().validate(message)
    assert isinstance(parsed, clusters.ClusterUpdate)
    assert parsed.resource_id == UUID(RESOURCE_ID)
    assert parsed.model_fields_set == {"resource_id", "ca_certificate"}


@pytest.mark.parametrize("payload_class", [clusters.ClusterRegister])
def test_cluster_creation_commands_can_set_the_global_default(payload_class):
    message = payload_class(
        resource_id=UUID(RESOURCE_ID),
        name="workers",
        endpoint="https://cluster.test",
        credential_ref=uuid4(),
        is_default=True,
    ).to_message(source_id="ao", destination_id="ep", client_id="ao")

    assert message.command.payload["is_default"] is True
    parsed = CommandCatalog().validate(message)
    assert parsed.is_default is True


def test_cluster_patch_can_reassign_the_global_default() -> None:
    message = clusters.ClusterUpdate(
        resource_id=UUID(RESOURCE_ID),
        is_default=True,
    ).to_message(source_id="ao", destination_id="ep", client_id="ao")

    assert message.command.payload == {"resource_id": RESOURCE_ID, "is_default": True}
    parsed = CommandCatalog().validate(message)
    assert parsed.is_default is True


def test_target_patch_retains_discriminator_without_resetting_placement_defaults():
    message = targets.TargetUpdate(
        resource_id=UUID(RESOURCE_ID),
        placement=targets.KubernetesPlacement(namespace="new"),
    ).to_message(source_id="ao", destination_id="ep", client_id="ao")
    assert message.command.payload == {
        "resource_id": RESOURCE_ID,
        "placement": {"type": "kubernetes", "namespace": "new"},
    }
    parsed = CommandCatalog().validate(message)
    assert isinstance(parsed, targets.TargetUpdate)
    assert isinstance(parsed.placement, targets.KubernetesPlacement)
    assert parsed.placement.model_fields_set == {"type", "namespace"}


def test_target_patch_can_reassign_the_cluster_default() -> None:
    message = targets.TargetUpdate(resource_id=UUID(RESOURCE_ID), is_default=True).to_message(
        source_id="ao",
        destination_id="ep",
        client_id="ao",
    )

    assert message.command.payload == {"resource_id": RESOURCE_ID, "is_default": True}
    parsed = CommandCatalog().validate(message)
    assert isinstance(parsed, targets.TargetUpdate)
    assert parsed.is_default is True


def test_target_patch_can_change_enabled_state() -> None:
    message = targets.TargetUpdate(resource_id=UUID(RESOURCE_ID), enabled=False).to_message(
        source_id="ao",
        destination_id="ep",
        client_id="ao",
    )

    assert message.command.payload == {"resource_id": RESOURCE_ID, "enabled": False}
    parsed = CommandCatalog().validate(message)
    assert isinstance(parsed, targets.TargetUpdate)
    assert parsed.enabled is False


def test_message_can_have_an_explicit_transport_identity():
    message_id = uuid4()
    message = bulk_work.WorkCancelBulk(selector=bulk_work.WorkItemSelector(work_item_ids=[uuid4()])).to_message(
        source_id="ao",
        destination_id="ep",
        client_id="ao",
        message_id=message_id,
        sequence=2,
    )
    assert message.message_id == message_id
    assert message.sequence == 2


@pytest.mark.parametrize(
    "metadata",
    [
        {"source_id": ""},
        {"occurred_at": datetime(2026, 10, 14)},  # noqa: DTZ001 - Exercise rejection of naive timestamps.
        {"sequence": -1},
    ],
)
def test_message_helper_retains_envelope_validation(metadata):
    with pytest.raises(ValidationError):
        bulk_work.WorkCancelBulk(selector=bulk_work.WorkItemSelector(work_item_ids=[uuid4()])).to_message(
            **{"source_id": "ao", "destination_id": "ep", "client_id": "ao", **metadata},
        )
