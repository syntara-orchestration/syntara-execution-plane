"""Vanilla Kubernetes WorkerManager execution-start lifecycle."""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Any
from unittest.mock import Mock

if TYPE_CHECKING:
    from collections.abc import Callable
    from uuid import UUID

import pytest
from syntara_plugin.runtime import ContainerResult

from execution_plane.config.settings import Settings
from execution_plane.worker_manager.vanilla_k8s import manager as manager_module
from execution_plane.worker_manager.vanilla_k8s.manager import WorkloadCancelledError
from execution_plane.worker_manager.vanilla_k8s.transport import TransportError
from tests.worker_manager.factories import (
    WorkStoreStub,
    vanilla_k8s_credential_resolvers,
    vanilla_k8s_manager,
    vanilla_k8s_resources,
)


@pytest.mark.asyncio
@pytest.mark.parametrize("event", ["cleanup_failed", "cleanup_deferred"])
@pytest.mark.parametrize("transport_failed", [False, True])
async def test_cleanup_progress_preserves_transport_outcome(
    monkeypatch: pytest.MonkeyPatch, event: str, *, transport_failed: bool
) -> None:
    monkeypatch.setenv("EP_RUNTIME_TLS_FS_GROUPS", '{"execution":12345}')
    settings = Settings()
    async with vanilla_k8s_credential_resolvers(settings) as (cluster_resolver, workload_resolver):
        resources = vanilla_k8s_resources()
        manager = vanilla_k8s_manager(settings, cluster_resolver, workload_resolver, resources, WorkStoreStub())

        async def resolve(_credential_ref: UUID, **_kwargs: object) -> str:
            return "resolved-token"

        monkeypatch.setattr(cluster_resolver, "resolve", resolve)
        context = await manager._dispatch_context(resources[2])
        original_error = TransportError("Kubernetes API request failed (HTTP 401)")
        result = {"kind": "result"}
        cleanup = Mock()

        def run_job(
            *,
            progress: Callable[[dict[str, Any]], None],
            runtime_tls_fs_group: int,
            **_kwargs: object,
        ) -> dict[str, Any]:
            assert runtime_tls_fs_group == 12345
            try:
                if transport_failed:
                    raise original_error
                return result
            finally:
                progress({"version": 1, "kind": "progress", "event": event, "data": {"job": "test-job"}})
                cleanup()

        monkeypatch.setattr(manager_module, "run_job", run_job)
        transport = manager._start_transport(context, threading.Event(), Mock(), Mock())
        if transport_failed:
            with pytest.raises(TransportError) as error:
                await transport
            assert error.value is original_error
        else:
            assert await transport is result

        cleanup.assert_called_once_with()


@pytest.mark.asyncio
async def test_dispatch_marks_running_at_the_execute_submission_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = Settings()
    async with vanilla_k8s_credential_resolvers(settings) as (cluster_resolver, workload_resolver):
        resources = vanilla_k8s_resources()
        work_store = WorkStoreStub()
        work_item = resources[2]

        async def resolve(_credential_ref: UUID, **_kwargs: object) -> str:
            return "resolved-token"

        monkeypatch.setattr(cluster_resolver, "resolve", resolve)

        def run_job(*, on_execute_submitted: Callable[[], None], **_kwargs: object) -> dict[str, Any]:
            on_execute_submitted()
            return {
                "kind": "result",
                "result": ContainerResult(
                    "sha256:" + "a" * 64,
                    output={},
                ),
            }

        monkeypatch.setattr(manager_module, "run_job", run_job)
        manager = vanilla_k8s_manager(settings, cluster_resolver, workload_resolver, resources, work_store)

        result = await manager.dispatch(work_item)

    assert result["output"] == {}
    assert result["status_code"] == 0
    assert work_store.running_calls == [(work_item.id, work_item.claim_owner_id, work_item.claim_generation)]


@pytest.mark.asyncio
async def test_dispatch_context_binds_credential_resolution_to_the_work_item_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    settings = Settings()
    async with vanilla_k8s_credential_resolvers(settings) as (cluster_resolver, workload_resolver):
        resources = vanilla_k8s_resources()
        work_store = WorkStoreStub()
        work_item = resources[2]
        bindings: list[object] = []
        constructor_calls: list[dict[str, object]] = []

        async def resolve(_credential_ref: UUID, **_kwargs: object) -> str:
            return "resolved-token"

        async def resolve_workload(*_args: object, **_kwargs: object) -> dict[str, str]:
            return {}

        monkeypatch.setattr(cluster_resolver, "resolve", resolve)
        monkeypatch.setattr(workload_resolver, "resolve_workload", resolve_workload)

        class RecordingSDKResolver:
            def __init__(
                self,
                credential_bindings: list[object],
                credential_resolver: object,
                **kwargs: object,
            ) -> None:
                bindings.extend(credential_bindings)
                constructor_calls.append(kwargs)
                self.credential_resolver = credential_resolver

            def __call__(self, _context: object) -> dict[str, str]:
                return {}

        monkeypatch.setattr(manager_module, "SDKCredentialResolver", RecordingSDKResolver)
        manager = vanilla_k8s_manager(settings, cluster_resolver, workload_resolver, resources, work_store)

        context = await manager._dispatch_context(work_item)

        assert isinstance(context.credential_handler, RecordingSDKResolver)
        assert context.credential_handler.credential_resolver is workload_resolver
        assert bindings == []
        assert constructor_calls == [
            {
                "loop": asyncio.get_running_loop(),
                "work_item_id": work_item.id,
                "attempt_id": f"{work_item.id}-{work_item.claim_generation}",
                "invocation_id": f"{work_item.id}-{work_item.claim_generation}",
                "step_revision_id": "script.v1",
                "runtime_context": work_item.runtime_context,
            }
        ]


@pytest.mark.asyncio
@pytest.mark.parametrize("agent_invocation_id", [None, "not-a-uuid"])
async def test_dispatch_rejects_host_operations_without_a_valid_agent_invocation_id(
    monkeypatch: pytest.MonkeyPatch, agent_invocation_id: str | None
) -> None:
    from execution_plane.worker_manager.vanilla_k8s.manager import WorkItemPayloadError

    settings = Settings()
    async with vanilla_k8s_credential_resolvers(settings) as (cluster_resolver, workload_resolver):
        resources = vanilla_k8s_resources()
        work_item = resources[2]
        invocation = work_item.payload["invocation"]
        assert isinstance(invocation, dict)
        invocation["host_operations"] = ["agent.mcp.call"]
        work_item.runtime_context = {"agent_invocation_id": agent_invocation_id} if agent_invocation_id else {}

        async def resolve(_credential_ref: UUID, **_kwargs: object) -> str:
            return "resolved-token"

        monkeypatch.setattr(cluster_resolver, "resolve", resolve)
        manager = vanilla_k8s_manager(settings, cluster_resolver, workload_resolver, resources)

        with pytest.raises(WorkItemPayloadError, match="server-assigned invocation identity"):
            await manager._dispatch_context(work_item)


@pytest.mark.asyncio
async def test_dispatch_binds_agent_host_operations_to_the_server_invocation_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from uuid import uuid4

    from execution_plane.agent_operations import AgentOperationResolver

    settings = Settings()
    async with vanilla_k8s_credential_resolvers(settings) as (cluster_resolver, workload_resolver):
        resources = vanilla_k8s_resources()
        work_item = resources[2]
        invocation = work_item.payload["invocation"]
        assert isinstance(invocation, dict)
        invocation["host_operations"] = ["agent.model.turn", "agent.mcp.call"]
        agent_invocation_id = uuid4()
        work_item.runtime_context = {"agent_invocation_id": str(agent_invocation_id)}

        async def resolve(_credential_ref: UUID, **_kwargs: object) -> str:
            return "resolved-token"

        monkeypatch.setattr(cluster_resolver, "resolve", resolve)
        manager = vanilla_k8s_manager(settings, cluster_resolver, workload_resolver, resources)

        context = await manager._dispatch_context(work_item)

    assert isinstance(context.host_handler, AgentOperationResolver)
    assert context.host_handler._invocation_id == agent_invocation_id
    assert context.host_handler._allowed_operations == frozenset({"agent.model.turn", "agent.mcp.call"})


@pytest.mark.asyncio
async def test_execute_submission_aborts_when_cancellation_wins(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = Settings()
    async with vanilla_k8s_credential_resolvers(settings) as (cluster_resolver, workload_resolver):
        resources = vanilla_k8s_resources()
        work_store = WorkStoreStub(running_result=False)
        work_item = resources[2]

        async def resolve(_credential_ref: UUID, **_kwargs: object) -> str:
            return "resolved-token"

        monkeypatch.setattr(cluster_resolver, "resolve", resolve)

        def run_job(*, on_execute_submitted: Callable[[], None], **_kwargs: object) -> dict[str, Any]:
            try:
                on_execute_submitted()
            except TransportError as exc:
                exc.cancelled_confirmed = True
                raise
            pytest.fail("Execute must not be submitted after cancellation wins", pytrace=False)

        monkeypatch.setattr(manager_module, "run_job", run_job)
        manager = vanilla_k8s_manager(settings, cluster_resolver, workload_resolver, resources, work_store)

        with pytest.raises(WorkloadCancelledError) as error:
            await manager.dispatch(work_item)

    assert error.value.execution_started is False


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["shutdown", "callback_in_progress", "claim_refresh"])
async def test_dispatch_joins_transport_and_database_callbacks_before_exiting(  # noqa: C901, PLR0915 - Shutdown races cross the thread and event loop.
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    import asyncio
    import threading

    settings = Settings()
    async with vanilla_k8s_credential_resolvers(settings) as (cluster_resolver, workload_resolver):
        resources = vanilla_k8s_resources()
        transport_started = asyncio.Event()
        callback_started = asyncio.Event()
        release_callback = asyncio.Event()
        transport_finished = threading.Event()
        events: list[str] = []
        loop = asyncio.get_running_loop()
        message = "claim refresh failed"

        class WorkStore(WorkStoreStub):
            async def refresh_claim(self, *_args: object, **_kwargs: object) -> bool:
                raise RuntimeError(message)

            async def update_backend_resource(self, *_args: object, **_kwargs: object) -> None:
                callback_started.set()
                await release_callback.wait()
                events.append("database callback finished")

        async def resolve(_credential_ref: UUID, **_kwargs: object) -> str:
            return "resolved-token"

        def run_job(
            *,
            cancelled: threading.Event,
            on_resource: Callable[[str, str | None, str, str | None], None],
            **_kwargs: object,
        ) -> dict[str, Any]:
            try:
                loop.call_soon_threadsafe(transport_started.set)
                if failure != "callback_in_progress":
                    assert cancelled.wait(timeout=2), "dispatch must signal transport cancellation"
                on_resource("attempt", "uid", "deleted", None)
                assert cancelled.wait(timeout=2)
                events.append("transport finished")
                transport_error = "transport stopped"
                raise TransportError(transport_error, submitted=True)
            finally:
                transport_finished.set()

        monkeypatch.setattr(cluster_resolver, "resolve", resolve)
        monkeypatch.setattr(manager_module, "run_job", run_job)
        if failure == "claim_refresh":
            monkeypatch.setattr(manager_module, "CLAIM_REFRESH_SECONDS", 0.01)
        manager = vanilla_k8s_manager(settings, cluster_resolver, workload_resolver, resources, WorkStore())
        dispatch = asyncio.create_task(manager.dispatch(resources[2]))
        try:
            await asyncio.wait_for(transport_started.wait(), timeout=1)
            if failure == "callback_in_progress":
                await asyncio.wait_for(callback_started.wait(), timeout=1)
            if failure != "claim_refresh":
                dispatch.cancel()
            await asyncio.wait_for(callback_started.wait(), timeout=1)
            assert not dispatch.done()
            assert not transport_finished.is_set()
            if failure != "claim_refresh":
                # Repeated shutdown must not interrupt the join or cancel the DB callback.
                dispatch.cancel()
                await asyncio.sleep(0)
                assert not dispatch.done()
        finally:
            release_callback.set()
            if failure == "claim_refresh":
                with pytest.raises(RuntimeError, match=message):
                    await asyncio.wait_for(dispatch, timeout=2)
            else:
                dispatch.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(dispatch, timeout=2)

    assert transport_finished.is_set()
    assert events == ["database callback finished", "transport finished"]


async def test_dispatch_passes_stored_runtime_context_to_plugin(monkeypatch):
    """Pass the work item context alongside its invocation."""
    from uuid import uuid4

    settings = Settings()
    async with vanilla_k8s_credential_resolvers(settings) as (cluster_resolver, workload_resolver):
        resources = vanilla_k8s_resources()
        work_item = resources[2]
        work_item.runtime_context = {"work_item_id": str(uuid4()), "project_id": "project"}

        async def resolve(_credential_ref: UUID, **_kwargs: object) -> str:
            return "resolved-token"

        monkeypatch.setattr(cluster_resolver, "resolve", resolve)
        manager = vanilla_k8s_manager(settings, cluster_resolver, workload_resolver, resources, WorkStoreStub())
        context = await manager._dispatch_context(work_item)
        assert context.identity == str(work_item.id)
        assert context.attempt_id == f"{work_item.id}-{work_item.claim_generation}"
        assert context.runtime_context == work_item.runtime_context


def test_partial_result_progress_forwards_runtime_context_to_notifier():
    """Forward the activity correlation context with the SDK partial snapshot."""
    from types import SimpleNamespace
    from unittest.mock import Mock
    from uuid import uuid4

    from execution_plane.worker_manager.vanilla_k8s.manager import VanillaK8sWorkerManager

    notifier = Mock()
    manager = object.__new__(VanillaK8sWorkerManager)
    manager._partial_result_notifier = notifier
    work_item_id = uuid4()
    runtime_context = {
        "execution_id": str(uuid4()),
        "temporal_activity_id": "script_iter_2",
    }
    context = SimpleNamespace(
        identity="worker-attempt",
        work_item_id=work_item_id,
        runtime_context=runtime_context,
        client_id="ao",
        attempt_generation=3,
        attempt_id=f"{work_item_id}-3",
        output_config=None,
    )
    callback_loop = object()

    manager._handle_progress(
        {
            "kind": "partial_result",
            "event": "running",
            "data": {"sequence": 6, "is_last": True, "data": {"job_id": 42}},
        },
        context=context,
        loop=callback_loop,
    )

    notifier.submit_partial_result.assert_called_once_with(
        loop=callback_loop,
        work_item_id=work_item_id,
        runtime_context=runtime_context,
        client_id="ao",
        attempt_generation=3,
        invocation_id=f"{work_item_id}-3",
        sequence=6,
        is_last=True,
        data={"job_id": 42},
    )


def test_partial_result_progress_thaws_sdk_immutable_snapshot():
    """Convert the SDK's immutable mapping and tuple containers for transport."""
    from types import MappingProxyType, SimpleNamespace
    from unittest.mock import Mock
    from uuid import uuid4

    from execution_plane.worker_manager.vanilla_k8s.manager import VanillaK8sWorkerManager

    notifier = Mock()
    manager = object.__new__(VanillaK8sWorkerManager)
    manager._partial_result_notifier = notifier
    work_item_id = uuid4()
    data = MappingProxyType(
        {
            "job_id": 42,
            "details": MappingProxyType({"stages": ("queued", "running")}),
        }
    )

    manager._handle_progress(
        {
            "kind": "partial_result",
            "data": {"sequence": 1, "is_last": False, "data": data},
        },
        context=SimpleNamespace(
            identity="worker-attempt",
            work_item_id=work_item_id,
            runtime_context={},
            client_id="ao",
            attempt_generation=1,
            attempt_id=f"{work_item_id}-1",
            output_config=None,
        ),
        loop=object(),
    )

    assert notifier.submit_partial_result.call_args.kwargs["data"] == {
        "job_id": 42,
        "details": {"stages": ["queued", "running"]},
    }


def test_partial_result_progress_applies_output_config_and_skips_missing_fields():
    """Use terminal output selection without requiring every configured key yet."""
    from types import SimpleNamespace
    from unittest.mock import Mock
    from uuid import uuid4

    from execution_plane.worker_manager.vanilla_k8s.manager import VanillaK8sWorkerManager

    notifier = Mock()
    manager = object.__new__(VanillaK8sWorkerManager)
    manager._partial_result_notifier = notifier
    work_item_id = uuid4()

    manager._handle_progress(
        {
            "kind": "partial_result",
            "data": {
                "sequence": 1,
                "is_last": False,
                "data": {"job_id": 42, "diagnostic": "omit", "stage": "running"},
            },
        },
        context=SimpleNamespace(
            identity="worker-attempt",
            work_item_id=work_item_id,
            runtime_context={},
            client_id="ao",
            attempt_generation=1,
            attempt_id=f"{work_item_id}-1",
            output_config={"job_id": "job_id", "final_result": "final_result", "stage": "stage"},
        ),
        loop=object(),
    )

    assert notifier.submit_partial_result.call_args.kwargs["data"] == {
        "job_id": 42,
        "stage": "running",
    }


@pytest.mark.parametrize(
    "metadata",
    [
        {"sequence": 0, "is_last": False},
        {"sequence": True, "is_last": False},
        {"sequence": 1, "is_last": 1},
    ],
)
def test_partial_result_progress_drops_invalid_metadata(metadata):
    from types import SimpleNamespace
    from unittest.mock import Mock

    from execution_plane.worker_manager.vanilla_k8s.manager import VanillaK8sWorkerManager

    notifier = Mock()
    manager = object.__new__(VanillaK8sWorkerManager)
    manager._partial_result_notifier = notifier
    manager._handle_progress(
        {"kind": "partial_result", "data": metadata | {"data": {"job_id": 42}}},
        context=SimpleNamespace(identity="worker-attempt"),
        loop=object(),
    )

    notifier.submit_partial_result.assert_not_called()


def test_non_partial_progress_keeps_the_operational_log_path():
    from types import SimpleNamespace
    from unittest.mock import Mock

    from execution_plane.worker_manager.vanilla_k8s.manager import VanillaK8sWorkerManager

    manager = object.__new__(VanillaK8sWorkerManager)
    manager._log_progress = Mock()
    context = SimpleNamespace(identity="worker-attempt")
    frame = {"kind": "progress", "message": "still running"}

    manager._handle_progress(frame, context=context, loop=object())

    manager._log_progress.assert_called_once_with(context.identity, frame)


@pytest.mark.parametrize(
    ("snapshot", "has_notifier"),
    [
        (None, True),
        ({}, False),
        ({"data": []}, True),
    ],
)
def test_partial_result_progress_drops_malformed_snapshots(snapshot, has_notifier):
    from types import SimpleNamespace
    from unittest.mock import Mock

    from execution_plane.worker_manager.vanilla_k8s.manager import VanillaK8sWorkerManager

    manager = object.__new__(VanillaK8sWorkerManager)
    notifier = Mock() if has_notifier else None
    manager._partial_result_notifier = notifier
    manager._handle_progress(
        {"kind": "partial_result", "data": snapshot},
        context=SimpleNamespace(identity="worker-attempt"),
        loop=object(),
    )

    if notifier is not None:
        notifier.submit_partial_result.assert_not_called()
