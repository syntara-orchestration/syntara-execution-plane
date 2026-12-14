"""Exercise EP against the installed SDK's actual protobuf service."""

from collections.abc import Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Event, Thread
from typing import Any
from unittest.mock import Mock, patch

import grpc
import pytest
from syntara_plugin.runtime import (
    CONTAINER_ABI,
    ContainerInvocationError,
    ContainerResult,
    CredentialAccessError,
    CredentialRequestContext,
    FailureCode,
    StepRegistry,
    add_container_runtime_service,
)
from syntara_plugin.runtime.container import CredentialResolver
from syntara_plugin.runtime.protocol import container_pb2 as pb
from syntara_plugin.runtime.protocol import container_pb2_grpc as rpc

from execution_plane.worker_manager.vanilla_k8s.manager import (
    NodeExecutionError,
    VanillaK8sWorkerManager,
    _map_result,
)
from execution_plane.worker_manager.vanilla_k8s.sdk_adaptor import WorkloadRpcError, invoke
from execution_plane_client.commands.work import WorkloadInvocation
from execution_plane_client.models.work_item import WorkItemStatus

_DIGEST = "sha256:" + "a" * 64


@contextmanager
def _server(*, handler=None, service=None, step="script.v1") -> Iterator[grpc.Channel]:
    with ThreadPoolExecutor(max_workers=4) as pool:
        server = grpc.server(pool)
        if service is not None:
            rpc.add_ContainerServiceServicer_to_server(service, server)
        else:
            registry = StepRegistry({step: handler})
            add_container_runtime_service(server, registry)
        port = server.add_insecure_port("127.0.0.1:0")
        assert port
        server.start()
        try:
            with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
                yield channel
        finally:
            server.stop(grace=0).wait()


def _invoke(
    channel,
    *,
    credential_bindings: list[dict[str, object]] | None = None,
    **overrides: object,
) -> dict[str, Any]:
    approved_recipes = {binding["credential_recipe_id"] for binding in credential_bindings or []}

    def reject_credential(context: CredentialRequestContext) -> dict[str, str]:
        reason = "missing" if context.name not in approved_recipes else "unavailable"
        raise CredentialAccessError(reason)

    kwargs = {
        "identity": "work-1-attempt-2",
        "progress": lambda _event: None,
        "cancelled": Event(),
        "startup": 0.2,
        "grace": 1,
        "credential_handler": reject_credential,
    }
    kwargs["runtime_context"] = {"driver": "test"}
    kwargs.update(overrides)
    invocation = {
        "step_revision_id": "script.v1",
        "inputs": {"environment": {"GREETING": "hello"}, "large_integer": 2**53 - 1, "null": None},
        "timeout_seconds": 2,
    }
    if credential_bindings is not None:
        invocation["credential_bindings"] = credential_bindings
    return invoke(
        channel,
        WorkloadInvocation.model_validate(invocation),
        **kwargs,
    )


def test_invoke_passes_the_host_credential_handler_to_the_sdk_stream():
    channel = Mock()
    captured_handler: CredentialResolver | None = None

    def mock_stream(
        _request: object,
        *,
        timeout_seconds: float | None = None,
        credential_handler: CredentialResolver | None = None,
        host_handler: object | None = None,
    ) -> Iterator[ContainerResult]:
        nonlocal captured_handler
        captured_handler = credential_handler
        assert host_handler is None
        yield ContainerResult("sha256:" + "a" * 64, output={"result": "done"})

    mock_client = Mock()
    mock_client.stream = mock_stream
    mock_client.health = Mock(return_value=["script.v1"])

    def host_handler(_context: CredentialRequestContext) -> Mapping[str, Any]:
        return {"token": "resolved-token"}

    with patch("execution_plane.worker_manager.vanilla_k8s.sdk_adaptor.ContainerClient", return_value=mock_client):
        _invoke(channel, credential_handler=host_handler)

    assert captured_handler is host_handler


@pytest.mark.parametrize(
    ("credential_bindings", "expected_error"),
    [
        ([], "missing"),
        (
            [{"credential_recipe_id": "acme.echo.database", "credential_ref": "00000000-0000-0000-0000-000000000001"}],
            "unavailable",
        ),
    ],
)
def test_sdk_service_receives_identity_inputs_and_rejects_credential_requests(
    credential_bindings: list[dict[str, object]], expected_error: str
):
    calls = []

    def handler(invocation) -> ContainerResult:
        assert invocation.invocation_id == "work-1-attempt-2"

        assert invocation.step_revision_id == "script.v1"
        assert invocation.inputs["environment"] == {"GREETING": "hello"}
        assert invocation.inputs["large_integer"] == 2**53 - 1
        assert invocation.inputs["null"] is None
        assert invocation.runtime_context == {"driver": "test"}
        calls.append("execute")
        credentials = invocation.credential_provider.restrict(
            frozenset({"acme.echo.database"}),
            lambda _document: None,
        )
        with pytest.raises(CredentialAccessError) as error:
            credentials.read("acme.echo.database")
        return ContainerResult(_DIGEST, output={"credential_error": error.value.reason})

    with _server(handler=handler) as channel:
        result = _invoke(
            channel,
            credential_bindings=credential_bindings,
            on_execute_submitted=lambda: calls.append("submitted"),
        )
    assert calls == ["submitted", "execute"]
    assert _map_result(result, None)["output"] == {"credential_error": expected_error}


def test_selected_step_must_be_advertised_before_submission():
    submitted = Event()
    with _server(handler=lambda _: pytest.fail("Execute must not be called"), step="different.v1") as channel:
        with pytest.raises(WorkloadRpcError, match="advertise") as error:
            _invoke(channel, on_execute_submitted=submitted.set)
    assert not submitted.is_set()
    assert not error.value.retryable


def test_invoke_forwards_sdk_partial_result_progress(monkeypatch: pytest.MonkeyPatch):
    """Preserve the SDK sequence, final marker, and snapshot in EP's progress frame."""
    from types import SimpleNamespace

    from execution_plane.worker_manager.vanilla_k8s import sdk_adaptor

    class FakeProgress:
        def __init__(self, *, state: str, sequence: int, partial_result: object) -> None:
            self.state = state
            self.sequence = sequence
            self.partial_result = partial_result

    partial = SimpleNamespace(is_last=True, data={"job_id": 42, "job_url": "https://aap.example/jobs/42"})
    event = FakeProgress(state="running", sequence=7, partial_result=partial)
    terminal = ContainerResult(_DIGEST, output={"job_id": 42})
    client = Mock()
    client.health.return_value = ["script.v1"]
    client.stream.return_value = iter([event, terminal])
    monkeypatch.setattr(sdk_adaptor, "ContainerProgress", FakeProgress)
    monkeypatch.setattr(sdk_adaptor, "ContainerClient", lambda _channel: client)
    frames = []

    result = invoke(
        Mock(),
        WorkloadInvocation(step_revision_id="script.v1", inputs={}, timeout_seconds=2),
        identity="work-1-attempt-3",
        progress=frames.append,
        cancelled=Event(),
        startup=0.2,
        grace=1,
        credential_handler=Mock(),
    )

    assert result == {"kind": "result", "result": terminal}
    assert frames == [
        {
            "kind": "partial_result",
            "event": "running",
            "data": {
                "sequence": 7,
                "is_last": True,
                "data": {"job_id": 42, "job_url": "https://aap.example/jobs/42"},
            },
        }
    ]


def test_invoke_rejects_a_stream_without_a_terminal_result(monkeypatch: pytest.MonkeyPatch) -> None:
    from execution_plane.worker_manager.vanilla_k8s import sdk_adaptor

    client = Mock()
    client.health.return_value = ["script.v1"]
    client.stream.return_value = iter([])
    monkeypatch.setattr(sdk_adaptor, "ContainerClient", lambda _channel: client)

    with pytest.raises(WorkloadRpcError, match="without a terminal result"):
        _invoke(Mock())


def test_invoke_rejects_events_after_a_terminal_result(monkeypatch: pytest.MonkeyPatch) -> None:
    from execution_plane.worker_manager.vanilla_k8s import sdk_adaptor

    client = Mock()
    client.health.return_value = ["script.v1"]
    client.stream.return_value = iter([ContainerResult(_DIGEST, output={}), object()])
    monkeypatch.setattr(sdk_adaptor, "ContainerClient", lambda _channel: client)

    with pytest.raises(WorkloadRpcError, match="events after its terminal result"):
        _invoke(Mock())


def test_cancellation_before_health_does_not_submit():
    cancelled, submitted = Event(), Event()
    cancelled.set()
    with _server(handler=lambda _: pytest.fail("Execute must not be called")) as channel:
        with pytest.raises(WorkloadRpcError) as error:
            _invoke(channel, cancelled=cancelled, on_execute_submitted=submitted.set)
    assert error.value.cancelled
    assert not submitted.is_set()


def test_cancel_is_relayed_to_the_sdk_service():
    cancelled, started = Event(), Event()

    def handler(invocation) -> ContainerResult:
        started.set()
        assert invocation.cancellation.wait(3)
        return ContainerResult(_DIGEST, output={"stdout": "partial"})

    def request_cancel() -> None:
        assert started.wait(3)
        cancelled.set()

    watcher = Thread(target=request_cancel)
    with _server(handler=handler) as channel:
        watcher.start()
        frame = _invoke(channel, cancelled=cancelled)
        watcher.join(timeout=3)
    assert frame["kind"] == "failure"
    assert frame["code"] == "CANCELLED"
    with pytest.raises(NodeExecutionError) as error:
        _map_result(frame, None)
    assert error.value.error_type == "CancelledError"


def test_deliberate_failure_retains_partial_output_and_status_metadata():
    terminal = ContainerResult(
        _DIGEST,
        output={"stdout": "partial", "exit_code": 17},
        status_code=17,
        status_message="script exited",
        error_result={
            "code": "BUSINESS_RULE_FAILED",
            "message": "Script returned nonzero status",
            "retryable": True,
            "category": "business",
        },
        error_schema_digest="sha256:" + "b" * 64,
    )
    with _server(handler=lambda _: terminal) as channel:
        frame = _invoke(channel)
    with pytest.raises(NodeExecutionError) as error:
        _map_result(frame, {"stdout": "stdout"})
    assert error.value.output == {"stdout": "partial"}
    assert error.value.details == {
        "output_schema_digest": _DIGEST,
        "status_code": 17,
        "status_message": "script exited",
        "error_code": "BUSINESS_RULE_FAILED",
        "error_message": "Script returned nonzero status",
        "retryable": True,
    }


def test_deliberate_failure_without_output_is_still_a_terminal_failure():
    terminal = ContainerResult(
        _DIGEST,
        status_code=300,
        error_result={
            "code": "BUSINESS_RULE_FAILED",
            "message": "Failed",
            "retryable": False,
            "category": "business",
        },
        error_schema_digest="sha256:" + "b" * 64,
    )
    with _server(handler=lambda _: terminal) as channel:
        frame = _invoke(channel)
    with pytest.raises(NodeExecutionError) as error:
        _map_result(frame, None)
    assert error.value.output is None
    assert error.value.details["status_code"] == 300


def test_object_reference_survives_result_mapping():
    with _server(handler=lambda _: ContainerResult(_DIGEST, object_reference="output-1")) as channel:
        frame = _invoke(channel)
    mapped = _map_result(frame, None)
    assert mapped["object_reference"] == "output-1"
    assert mapped["output_schema_digest"] == _DIGEST
    assert "output" not in mapped


def test_runtime_failure_is_distinct_from_a_deliberate_failed_result():
    def handler(_) -> ContainerResult:
        raise ContainerInvocationError(FailureCode.UPSTREAM_TRANSIENT, "Safe failure", retryable=True)

    with _server(handler=handler) as channel:
        frame = _invoke(channel)
    with pytest.raises(NodeExecutionError) as error:
        _map_result(frame, None)
    assert error.value.details == {
        "failure_code": "UPSTREAM_TRANSIENT",
        "retryable": True,
        "outcome": "not_completed",
    }


def test_runtime_reported_unknown_outcome_requires_reconciliation():
    def handler(_) -> ContainerResult:
        raise ContainerInvocationError(FailureCode.OUTCOME_UNKNOWN, "Unknown", outcome="unknown")

    with _server(handler=handler) as channel:
        with pytest.raises(WorkloadRpcError, match="unknown execution outcome") as error:
            _invoke(channel)
    assert not error.value.retryable
    assert not error.value.cancelled


class _Service(rpc.ContainerServiceServicer):
    def __init__(self, events, *, abi=CONTAINER_ABI) -> None:
        self.events = events
        self.abi = abi

    def Health(self, request, context) -> pb.HealthResponse:  # noqa: N802
        return pb.HealthResponse(ready=True, runtime_abi=self.abi, step_revision_ids=["script.v1"])

    def Execute(self, request, context) -> Iterator[pb.ExecuteServerMessage]:  # noqa: N802
        first = next(request)
        for event in self.events(first.start, context):
            yield pb.ExecuteServerMessage(event=event)


def _terminal(identity="work-1-attempt-2") -> pb.ExecutionEvent:
    return pb.ExecutionEvent(
        invocation_id=identity,
        result=pb.Result(output_schema_digest=_DIGEST, output_json=b'{"stdout":"done"}'),
    )


def test_log_batch_does_not_replace_terminal_result():
    class LoggingService(_Service):
        def Execute(self, request, context) -> Iterator[pb.ExecuteServerMessage]:  # noqa: N802
            invocation_id = next(request).start.invocation_id
            yield pb.ExecuteServerMessage(
                log_batch=pb.LogBatch(
                    invocation_id=invocation_id,
                    version=1,
                    events=[
                        pb.LogEvent(
                            timestamp="2026-11-16T17:00:00.000Z",
                            severity="INFO",
                            message="Step completed",
                            attributes_json=b"{}",
                        )
                    ],
                )
            )
            yield pb.ExecuteServerMessage(event=_terminal(invocation_id))

    progress = []
    with _server(service=LoggingService(None)) as channel:
        frame = _invoke(channel, progress=progress.append)
    assert _map_result(frame, None)["output"] == {"stdout": "done"}
    assert progress == []


def test_progress_is_forwarded_before_the_result():
    progress = []

    def events(request, _context) -> Iterator[pb.ExecutionEvent]:
        yield pb.ExecutionEvent(invocation_id=request.invocation_id, progress=pb.Progress(sequence=1, state="started"))
        yield _terminal(request.invocation_id)

    with _server(service=_Service(events)) as channel:
        frame = _invoke(channel, progress=progress.append)
    assert progress == [
        {"kind": "progress", "event": "started", "data": {"sequence": 1, "message": "", "percent": None}}
    ]
    assert _map_result(frame, None)["output"] == {"stdout": "done"}


@pytest.mark.parametrize("mode", ["wrong_identity", "missing_result", "duplicate_result", "progress_after_result"])
def test_invalid_stream_is_never_retried_after_submission(mode):
    submitted = Event()

    def events(request, _context) -> Iterator[pb.ExecutionEvent]:
        if mode == "missing_result":
            return
        yield _terminal("wrong-attempt" if mode == "wrong_identity" else request.invocation_id)
        if mode == "duplicate_result":
            yield _terminal(request.invocation_id)
        if mode == "progress_after_result":
            yield pb.ExecutionEvent(
                invocation_id=request.invocation_id, progress=pb.Progress(sequence=1, state="progress")
            )

    with _server(service=_Service(events)) as channel:
        with pytest.raises(WorkloadRpcError) as error:
            _invoke(channel, on_execute_submitted=submitted.set)
    assert submitted.is_set()
    assert not error.value.retryable


def test_transport_failure_after_submission_does_not_retry_or_expose_remote_text():
    calls = []

    def events(_request, context) -> Iterator[pb.ExecutionEvent]:
        calls.append("execute")
        context.abort(grpc.StatusCode.UNAVAILABLE, "untrusted diagnostic")
        yield  # make this a streaming handler

    with _server(service=_Service(events)) as channel:
        with pytest.raises(WorkloadRpcError) as error:
            _invoke(channel)
    assert calls == ["execute"]
    assert not error.value.retryable
    assert "untrusted diagnostic" not in str(error.value)


def test_abi_mismatch_fails_before_submission():
    submitted = Event()
    with _server(service=_Service(lambda *_: (), abi="wrong")) as channel:
        with pytest.raises(WorkloadRpcError) as error:
            _invoke(channel, on_execute_submitted=submitted.set)
    assert not submitted.is_set()
    assert not error.value.retryable


def test_health_transport_failure_is_retryable_before_submission():
    class Unavailable(_Service):
        def Health(self, request, context) -> pb.HealthResponse:  # noqa: N802
            context.abort(grpc.StatusCode.UNAVAILABLE, "not listening yet")

    submitted = Event()
    with _server(service=Unavailable(lambda *_: ())) as channel:
        with pytest.raises(WorkloadRpcError) as error:
            _invoke(channel, startup=0.01, on_execute_submitted=submitted.set)
    assert not submitted.is_set()
    assert error.value.retryable


def test_cancellation_closes_the_channel_when_the_workload_ignores_cancel():
    started, stopped, cancelled = Event(), Event(), Event()

    def events(request, context) -> Iterator[pb.ExecutionEvent]:
        context.add_callback(stopped.set)
        started.set()
        assert stopped.wait(3)
        yield _terminal(request.invocation_id)

    class IgnoresCancel(_Service):
        def Cancel(self, request, context) -> pb.CancelResponse:  # noqa: N802
            return pb.CancelResponse(accepted=True)

    def request_cancel() -> None:
        assert started.wait(3)
        cancelled.set()

    watcher = Thread(target=request_cancel)
    with _server(service=IgnoresCancel(events)) as channel:
        watcher.start()
        with pytest.raises(WorkloadRpcError) as error:
            _invoke(channel, cancelled=cancelled, grace=0)
        watcher.join(timeout=3)
    assert error.value.cancelled
    assert not error.value.retryable


def test_workload_timeout_reaches_failed_without_cancellation():
    """Receive the SDK timeout over real gRPC and map it to EP's FAILED state."""
    stopped, cancelled = Event(), Event()

    def handler(invocation) -> ContainerResult:
        assert invocation.cancellation.wait(5)
        stopped.set()
        return ContainerResult(_DIGEST, output={"late": True})

    with _server(handler=handler) as channel:
        frame = _invoke(channel, cancelled=cancelled)
    assert stopped.wait(1)
    assert not cancelled.is_set()
    assert frame["kind"] == "failure"
    assert frame["code"] == "TIMEOUT"
    result, status = VanillaK8sWorkerManager._result_and_status(frame, None, cancelled)
    assert status is WorkItemStatus.FAILED
    assert result["failure_code"] == "TIMEOUT"
    assert result["outcome"] == "not_completed"


def test_channel_should_not_be_closed_in_invoke_finally_block():
    """Verify that invoke's finally block doesn't close the channel.

    Channel ownership:
        - run_job's `with` block owns the channel and always closes it on exit
        - Only the cancellation watcher force-closes early (to interrupt stuck streams)
        - invoke itself should NOT close the channel in its finally block

    The old code did `with suppress(Exception): channel.close()` which:
        1. Causes potential double-close (watcher + finally + run_job)
        2. Hides errors that should be visible
        3. Makes ownership unclear

    This test FAILS on devel (which closes the channel in finally).
    This test PASSES on refactor/sdk-workload-protocol (which doesn't).
    """
    channel = Mock()

    mock_client = Mock()
    mock_client.stream = Mock(return_value=iter([ContainerResult("sha256:" + "a" * 64, output={"done": True})]))
    mock_client.health = Mock(return_value=["script.v1"])

    with patch("execution_plane.worker_manager.vanilla_k8s.sdk_adaptor.ContainerClient", return_value=mock_client):
        _invoke(
            channel,
            identity="work-1",
            progress=lambda _: None,
            cancelled=Event(),
            startup=0.1,
            grace=1,
        )

    # invoke should NOT close the channel - that's run_job's responsibility
    assert not channel.close.called, (
        "invoke's finally block should NOT close the channel. "
        "The channel is owned by run_job's `with` block, which always closes it. "
        "Only the cancellation watcher force-closes early (to interrupt stuck streams)."
    )


def test_log_batches_reach_the_sink_over_the_real_stream():
    """AAP-102015: toolbox records travel the real gRPC path to the sink."""
    from syntara_plugin.runtime import ContainerLogBatch

    batches: list[ContainerLogBatch] = []

    def handler(invocation) -> ContainerResult:
        toolbox = invocation.credential_provider._public_toolbox
        toolbox.log(
            "INFO",
            "operational record one",
            {"attempt": 2},
            event_name="test.toolbox_log",
        )
        toolbox.log("WARN", "operational record two")
        return ContainerResult(_DIGEST, output={"done": True})

    with _server(handler=handler) as channel:
        frame = _invoke(channel, log_sink=batches.append)

    assert frame["kind"] == "result"
    assert len(batches) == 1
    batch = batches[0]
    assert batch.invocation_id == "work-1-attempt-2"
    assert batch.version == 1
    assert batch.dropped_count == 0
    assert [record.message for record in batch.records] == [
        "operational record one",
        "operational record two",
    ]
    first = batch.records[0]
    assert first.severity == "INFO"
    assert first.attributes == {"attempt": 2}
    assert first.event_name == "test.toolbox_log"
    assert first.timestamp  # RFC 3339, produced by the SDK


def test_log_batches_without_a_sink_are_consumed_silently():
    def handler(invocation) -> ContainerResult:
        invocation.credential_provider._public_toolbox.log("INFO", "nobody is listening")
        return ContainerResult(_DIGEST, output={})

    with _server(handler=handler) as channel:
        frame = _invoke(channel)  # no log_sink

    assert frame["kind"] == "result"


def test_raising_log_sink_never_fails_the_invocation():
    def handler(invocation) -> ContainerResult:
        invocation.credential_provider._public_toolbox.log("INFO", "will explode downstream")
        return ContainerResult(_DIGEST, output={})

    def boom(_batch: object) -> None:
        msg = "collector exploded"
        raise RuntimeError(msg)

    with _server(handler=handler) as channel:
        frame = _invoke(channel, log_sink=boom)

    assert frame["kind"] == "result"
