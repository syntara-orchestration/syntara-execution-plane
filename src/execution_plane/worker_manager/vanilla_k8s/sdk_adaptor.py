"""Connect the SDK container client to EP's attempt and cancellation lifecycle.

The SDK owns the protobuf messages, gRPC stubs, JSON codec, and stream
validation. EP owns its dedicated channel, submission fencing, and cleanup.
"""

from __future__ import annotations

import threading
import time
from typing import TYPE_CHECKING, Any

import structlog
from syntara_plugin.runtime import (
    ContainerClient,
    ContainerInvocation,
    ContainerLogBatch,
    ContainerProgress,
    ContainerRemoteError,
    ContainerResult,
)
from syntara_plugin.runtime.container import (
    ANY_STEP_REVISION,
    CredentialResolver,
    HostOperationHandler,
)

logger = structlog.stdlib.get_logger(__name__)

if TYPE_CHECKING:
    from collections.abc import Callable

    import grpc
    from syntara_plugin.runtime.container import CredentialResolver

    from execution_plane_client.commands.work import WorkloadInvocation

PORT = 50051
MAX_MESSAGE_BYTES = 2_097_152
CHANNEL_OPTIONS = (
    ("grpc.max_receive_message_length", MAX_MESSAGE_BYTES),
    ("grpc.max_send_message_length", MAX_MESSAGE_BYTES),
    ("grpc.enable_retries", 0),
    ("grpc.enable_http_proxy", 0),
)


class WorkloadRpcError(Exception):
    """A safe protocol error with explicit pre-submission retry classification."""

    def __init__(self, message: str, *, retryable: bool = False, cancelled: bool = False) -> None:
        """Keep retries and cancellation separate from a remote step failure."""
        super().__init__(message)
        self.retryable = retryable
        self.cancelled = cancelled


def _wait_for_health(
    client: ContainerClient,
    step_revision_id: str,
    cancelled: threading.Event,
    startup: float,
) -> None:
    deadline = time.monotonic() + startup
    while True:
        if cancelled.is_set():
            message = "Workload execution cancelled before submission"
            raise WorkloadRpcError(message, cancelled=True)
        try:
            supported = client.health(timeout_seconds=min(1, max(0.1, deadline - time.monotonic())))
        except ContainerRemoteError as error:
            if error.source != "transport" or time.monotonic() >= deadline:
                message = "Workload gRPC server is unavailable or incompatible"
                raise WorkloadRpcError(message, retryable=error.source == "transport") from None
            cancelled.wait(0.1)
            continue
        if step_revision_id not in supported and ANY_STEP_REVISION not in supported:
            message = "Workload does not advertise the selected step revision"
            raise WorkloadRpcError(message)
        return


def _monitor_cancellation(
    client: ContainerClient,
    channel: grpc.Channel,
    identity: str,
    cancelled: threading.Event,
    stopped: threading.Event,
    grace: int,
) -> None:
    """Cancel an in-flight invocation, force-closing the channel if it won't stop.

    Polls ``cancelled`` until ``invoke`` signals ``stopped``. On a cancellation
    request it sends a Cancel RPC, then waits up to ``grace`` for a graceful
    terminal. If the step ignores it, closing the channel interrupts the stream
    so ``invoke`` unwinds and ``run_job`` can delete the Job. Worst-case cancel
    latency is therefore ~``grace`` plus the Pod's terminationGracePeriodSeconds,
    backstopped by the Job's activeDeadlineSeconds.
    """
    while not stopped.wait(0.05):
        if not cancelled.is_set():
            continue
        try:
            accepted = client.cancel(identity, timeout_seconds=min(5, max(0.1, grace)))
        except (ContainerRemoteError, ValueError):
            accepted = False
        if not accepted or not stopped.wait(grace):
            # Closing the channel only interrupts EP's own stream iterator; it
            # does not reach into the Pod. Unblocking the iterator lets invoke
            # unwind so run_job's cleanup can delete the Job, which kills the Pod.
            channel.close()
        return


def _failure_frame(error: ContainerRemoteError, *, cancelled: bool = False) -> dict[str, Any]:
    if error.outcome == "unknown":
        # If the workload was cancelled, report it as a cancellation even if outcome is unknown
        is_cancelled = error.code.value == "CANCELLED" or cancelled
        message = "Workload reported an unknown execution outcome"
        raise WorkloadRpcError(message, cancelled=is_cancelled) from None
    return {"kind": "failure", "code": error.code.value, "retryable": error.retryable, "outcome": error.outcome}


def _deliver_log_batch(event: ContainerLogBatch, sink: Callable[[ContainerLogBatch], None] | None) -> None:
    """Hand one batch to the sink; telemetry never fails the invocation."""
    if sink is None:
        return
    try:
        sink(event)
    except Exception:  # noqa: BLE001 - Forwarding failures must not fail a work item.
        logger.warning("Operational log batch forwarding failed", exc_info=True)


def _progress_frame(event: ContainerProgress) -> dict[str, Any]:
    """Translate SDK progress into either a partial snapshot or ordinary progress."""
    partial_result = getattr(event, "partial_result", None)
    if partial_result is not None:
        return {
            "kind": "partial_result",
            "event": event.state,
            "data": {
                "sequence": event.sequence,
                "is_last": partial_result.is_last,
                "data": partial_result.data,
            },
        }
    return {
        "kind": "progress",
        "event": event.state,
        "data": {"sequence": event.sequence, "message": event.message, "percent": event.percent},
    }


def _consume_stream(
    client: ContainerClient,
    request: ContainerInvocation,
    *,
    progress: Callable[[dict[str, Any]], None],
    cancelled: threading.Event,
    credential_handler: CredentialResolver,
    host_handler: HostOperationHandler | None,
    log_sink: Callable[[ContainerLogBatch], None] | None,
) -> dict[str, Any]:
    """Consume workload events and require exactly one terminal result."""
    result: ContainerResult | None = None
    try:
        for event in client.stream(
            request,
            credential_handler=credential_handler,
            host_handler=host_handler,
        ):
            if result is not None:
                message = "Workload returned events after its terminal result"
                raise WorkloadRpcError(message)
            if isinstance(event, ContainerProgress):
                progress(_progress_frame(event))
            elif isinstance(event, ContainerLogBatch):
                # Log delivery is best-effort; any batch after the terminal result
                # is rejected at the top of this loop.
                _deliver_log_batch(event, log_sink)
                continue
            else:
                result = event
    except ContainerRemoteError as error:
        if error.source == "workload" and result is None:
            return _failure_frame(error, cancelled=cancelled.is_set())
        raise
    if result is None:
        message = "Workload stream ended without a terminal result"
        raise WorkloadRpcError(message)
    return {"kind": "result", "result": result}


def invoke(
    channel: grpc.Channel,
    invocation: WorkloadInvocation,
    *,
    identity: str,
    progress: Callable[[dict[str, Any]], None],
    cancelled: threading.Event,
    runtime_context: dict[str, object] | None = None,
    startup: float = 120,
    grace: int = 30,
    on_execute_submitted: Callable[[], None] | None = None,
    credential_handler: CredentialResolver,
    host_handler: HostOperationHandler | None = None,
    log_sink: Callable[[ContainerLogBatch], None] | None = None,
) -> dict[str, Any]:
    """Negotiate the SDK service, execute once, and consume its entire stream."""
    request = ContainerInvocation(
        invocation_id=identity,
        step_revision_id=invocation.step_revision_id,
        inputs=invocation.inputs,
        runtime_context=runtime_context or {},
        timeout_seconds=invocation.timeout_seconds,
    )
    client = ContainerClient(channel)
    _wait_for_health(client, invocation.step_revision_id, cancelled, startup)
    if cancelled.is_set():
        message = "Workload execution cancelled before submission"
        raise WorkloadRpcError(message, cancelled=True)
    if on_execute_submitted is not None:
        on_execute_submitted()
    stopped = threading.Event()
    watcher = threading.Thread(
        target=_monitor_cancellation,
        args=(client, channel, identity, cancelled, stopped, grace),
        daemon=True,
        name="workload-grpc-cancel",
    )
    watcher.start()
    try:
        # Let the SDK retain its bounded terminal-result delivery window after
        # the execution budget. An explicit RPC deadline equal to that budget
        # cuts off the workload's timeout failure before EP can receive it.
        return _consume_stream(
            client,
            request,
            progress=progress,
            cancelled=cancelled,
            credential_handler=credential_handler,
            host_handler=host_handler,
            log_sink=log_sink,
        )
    except ContainerRemoteError:
        message = "Workload did not return a valid terminal outcome"
        raise WorkloadRpcError(message, cancelled=cancelled.is_set()) from None
    except ValueError:
        # A cancellation watcher can close the channel before Execute starts.
        message = "Workload gRPC channel stopped"
        raise WorkloadRpcError(message, cancelled=cancelled.is_set()) from None
    finally:
        stopped.set()
        watcher.join(timeout=6)
        # The caller (run_job) owns the channel via its `with` block and always
        # closes it on exit. We deliberately do not close it here; only the
        # cancellation watcher force-closes early, and only to interrupt a stuck
        # stream.
