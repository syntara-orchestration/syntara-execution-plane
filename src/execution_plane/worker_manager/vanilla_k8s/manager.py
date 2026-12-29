"""Cold-start Kubernetes WorkerManager: one isolated attempt resource over gRPC.

The manager is agnostic to the node type. The AO activity selects the container
image and builds the full invocation envelope; this backend allocates an
exclusive cold-start Job/Pod, streams the result over gRPC, and maps it to the
EP result contract. The WorkItem lifecycle does not depend on a Pod lifecycle.
No dependency on the main syntara package.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import threading
from collections.abc import Mapping
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any, NoReturn
from uuid import UUID

import structlog
from pydantic import ValidationError
from syntara_plugin.runtime import ContainerResult

from execution_plane.agent_operations import AgentOperationResolver
from execution_plane.credential_resolution.errors import CredentialResolutionError
from execution_plane.credential_resolution.sdk_resolver import SDKCredentialResolver
from execution_plane.operational_logs import OperationalLogCorrelation, OperationalLogForwarder
from execution_plane.worker_manager.base import (
    ExecutionStartPersistenceError,
    ExecutionStartRejectedError,
    WorkerManagerBase,
)
from execution_plane.worker_manager.vanilla_k8s.transport import TransportError, run_job
from execution_plane_client.commands.work import WorkExecute
from execution_plane_client.models.execution_target import KubernetesPlacement
from execution_plane_client.models.work_item import WorkItemStatus

if TYPE_CHECKING:
    from collections.abc import Callable

    from syntara_plugin.runtime import ContainerLogBatch
    from syntara_plugin.runtime.container import CredentialResolver, HostOperationHandler

    from execution_plane.cluster.cluster_store import ClusterStore
    from execution_plane.completion_notifier.notifier import CompletionNotifier
    from execution_plane.config.settings import Settings
    from execution_plane.credential_resolution.cluster import ClusterCredentialResolver
    from execution_plane.credential_resolution.workload import WorkloadCredentialResolver
    from execution_plane.execution_target.execution_target_store import ExecutionTargetStore
    from execution_plane.models.cluster import Cluster
    from execution_plane.models.execution_target import ExecutionTarget
    from execution_plane.models.work_item import WorkItem
    from execution_plane.work_item.work_item_store import WorkStore
    from execution_plane_client.commands.work import WorkloadInvocation

logger = structlog.stdlib.get_logger(__name__)

CLUSTER_CREDENTIAL_RESOLUTION_FAILED = "Cluster credential could not be resolved"
CLAIM_REFRESH_SECONDS = 5


@dataclass(frozen=True)
class _DispatchContext:
    """Validated inputs needed to start one cold-start transport attempt."""

    image: str
    invocation: WorkloadInvocation
    runtime_context: dict[str, object]
    output_config: dict[str, str] | None
    identity: str
    attempt_id: str
    work_item_id: UUID
    client_id: str
    attempt_generation: int
    target_config: dict[str, Any]
    cancelled: threading.Event
    execution_start: Callable[[], None]
    credential_handler: CredentialResolver
    host_handler: HostOperationHandler | None
    log_sink: Callable[[ContainerLogBatch], None]


class RetryableDispatchError(Exception):
    """Transient transport/capacity failure — requeue the work item, do not fail it."""


class NodeExecutionError(Exception):
    """The node ran and returned a non-zero result — terminal for the activity."""

    def __init__(
        self,
        message: str,
        *,
        error_type: str,
        output: dict[str, Any] | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Carry the safe error classification and any partial output."""
        super().__init__(message)
        self.error_type = error_type
        self.output = output
        self.details = details or {}
        self.persisted = False


class WorkItemPayloadError(Exception):
    """The work item payload is missing required dispatch fields — terminal."""


class WorkloadOutcomeUnknownError(Exception):
    """The node may have run, but EP did not receive a durable terminal result."""


class WorkloadCancelledError(Exception):
    """Cancellation was confirmed and its relationship to Execute is retained."""

    def __init__(self, *, execution_started: bool) -> None:
        """Describe a confirmed cancellation and whether Execute was submitted."""
        self.execution_started = execution_started
        message = (
            "Node workload termination was confirmed after execution started"
            if execution_started
            else "Node workload termination was confirmed before Execute"
        )
        super().__init__(message)


class VanillaK8sWorkerManager(WorkerManagerBase):
    """Dispatch a work item to a fresh Kubernetes pod and return its terminal result."""

    def __init__(
        self,
        target_credentials: ExecutionTargetStore,
        cluster_credentials: ClusterStore,
        work_progress: WorkStore,
        settings: Settings,
        *,
        cluster_credential_resolver: ClusterCredentialResolver,
        workload_credential_resolver: WorkloadCredentialResolver,
        partial_result_notifier: CompletionNotifier | None = None,
    ) -> None:
        """Bind this backend to EP-owned stores and cold-start settings."""
        super().__init__(work_progress)
        self._target_credentials = target_credentials
        self._cluster_credentials = cluster_credentials
        self._settings = settings
        self._cluster_credential_resolver = cluster_credential_resolver
        self._workload_credential_resolver = workload_credential_resolver
        self._partial_result_notifier = partial_result_notifier

    async def _dispatch(self, work_item: WorkItem) -> dict[str, Any]:
        """Allocate the worker, stream its result, and persist the WorkItem outcome.

        Returns ``{"output": ...}`` on success. Raises:
        - ``RetryableDispatchError`` when the worker could not run (requeue with backoff),
        - ``NodeExecutionError`` when the node ran but failed (fail the activity),
        - ``WorkItemPayloadError`` when the work item payload is malformed (fail the activity).
        """
        context = await self._dispatch_context(work_item)
        cancelled = threading.Event()
        logger.info(
            "Work execute command submitted to Kubernetes worker",
            command_name="work.execute",
            work_item_id=str(work_item.id),
            image=context.image,
            attempt_id=context.attempt_id,
        )
        frame = await self._run_transport(work_item, context, cancelled)

        try:
            logger.info(
                "Kubernetes worker returned a result", command_name="work.execute", work_item_id=str(work_item.id)
            )
            return _map_result(frame, context.output_config)
        except NodeExecutionError as exc:
            exc.persisted = True
            raise

    async def _dispatch_context(self, work_item: WorkItem) -> _DispatchContext:
        """Resolve and validate everything needed before starting the transport."""
        if work_item.execution_target_id is None:
            message = "Work item has no execution target assigned"
            raise RetryableDispatchError(message)
        target = await self._target_credentials.get_with_credentials(work_item.execution_target_id)
        if target is None or not target.enabled:
            message = "Assigned execution target is unavailable"
            raise RetryableDispatchError(message)

        try:
            command = WorkExecute.model_validate(work_item.payload)
        except ValidationError as exc:
            message = "Work item payload is not a valid work.execute command"
            raise WorkItemPayloadError(message) from exc
        cluster = await self._cluster_credentials.get_with_credentials(target.cluster_id)
        if cluster is None or not cluster.enabled:
            message = "Assigned cluster is unavailable"
            raise RetryableDispatchError(message)
        credential = await self._resolve_cluster_credential(cluster)

        identity = str(work_item.id)
        attempt_id = f"{identity}-{work_item.claim_generation}"
        credential_handler = SDKCredentialResolver(
            command.invocation.credential_bindings,
            self._workload_credential_resolver,
            loop=asyncio.get_running_loop(),
            work_item_id=work_item.id,
            attempt_id=attempt_id,
            invocation_id=attempt_id,
            step_revision_id=command.invocation.step_revision_id,
            runtime_context=work_item.runtime_context,
        )
        host_handler: HostOperationHandler | None = None
        if command.invocation.host_operations:
            raw_invocation_id = work_item.runtime_context.get("agent_invocation_id")
            try:
                agent_invocation_id = UUID(str(raw_invocation_id))
            except (TypeError, ValueError):
                message = "Agent workload is missing its server-assigned invocation identity"
                raise WorkItemPayloadError(message) from None
            host_handler = AgentOperationResolver(
                self._settings,
                loop=asyncio.get_running_loop(),
                work_item_id=work_item.id,
                attempt_id=attempt_id,
                step_revision_id=command.invocation.step_revision_id,
                invocation_id=agent_invocation_id,
                allowed_operations=frozenset(command.invocation.host_operations),
            )
        # Correlation for the operational log conduit (AAP-102015): the
        # attempt identity and work item come from EP; the caller-supplied
        # workflow context (workflow_id/execution_id/project_id) rides the
        # non-secret runtime_context when Syntara provides it.
        correlation = OperationalLogCorrelation.from_runtime_context(
            invocation_id=attempt_id,
            work_item_id=identity,
            execution_target_id=work_item.execution_target_id,
            runtime_context=work_item.runtime_context,
        )
        return _DispatchContext(
            image=command.image,
            invocation=command.invocation,
            runtime_context=work_item.runtime_context,
            output_config=command.output_config,
            identity=identity,
            attempt_id=attempt_id,
            work_item_id=work_item.id,
            client_id=work_item.client_id,
            attempt_generation=work_item.claim_generation,
            target_config=self._k8s_target(target, cluster, credential),
            cancelled=threading.Event(),
            execution_start=self.execution_start_callback(work_item),
            credential_handler=credential_handler,
            host_handler=host_handler,
            log_sink=OperationalLogForwarder(correlation),
        )

    async def _run_transport(
        self,
        work_item: WorkItem,
        context: _DispatchContext,
        cancelled: threading.Event,
    ) -> dict[str, Any]:
        """Run the transport while keeping cancellation polling on the event loop."""
        loop = asyncio.get_running_loop()
        on_result = partial(
            self._persist_result_before_cleanup,
            work_item,
            output_config=context.output_config,
            cancelled=cancelled,
            loop=loop,
        )
        on_resource = partial(self._record_resource_state, work_item, loop=loop)
        transport = self._start_transport(context, cancelled, on_result, on_resource)
        try:
            return await self._monitor_transport(work_item, transport, cancelled)
        finally:
            # A thread cannot be cancelled by cancelling its asyncio Future. Keep
            # the Future alive and join the thread while its database callbacks
            # can still use the worker's stores, even on repeated cancellation.
            cancelled.set()
            while not transport.done():
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.wait({transport})
            transport.exception()  # Retrieve any cleanup failure without replacing the original error.

    def _start_transport(
        self,
        context: _DispatchContext,
        cancelled: threading.Event,
        on_result: Callable[[dict[str, Any]], None],
        on_resource: Callable[[str, str | None, str, str | None], None],
    ) -> asyncio.Future[dict[str, Any]]:
        """Submit blocking transport work without creating a detached asyncio task."""
        loop = asyncio.get_running_loop()
        return asyncio.get_running_loop().run_in_executor(
            None,
            contextvars.copy_context().run,
            partial(
                run_job,
                target=context.target_config,
                image=context.image,
                invocation=context.invocation,
                runtime_context=context.runtime_context,
                identity=context.identity,
                attempt_id=context.attempt_id,
                startup=self._settings.node_startup_seconds,
                grace=self._settings.node_grace_seconds,
                runtime_tls_fs_group=self._settings.runtime_tls_fs_group_for_namespace(
                    context.target_config["namespace"]
                ),
                cancelled=cancelled,
                progress=partial(self._handle_progress, context=context, loop=loop),
                on_result=on_result,
                on_resource=on_resource,
                on_execute_submitted=partial(self._mark_execute_submitted, context),
                credential_handler=context.credential_handler,
                host_handler=context.host_handler,
                log_sink=context.log_sink,
                node_selectors=context.target_config["node_selectors"],
                tolerations=context.target_config["tolerations"],
                allowed_egress_cidrs=self._settings.workload_allowed_egress_cidrs,
                forbidden_egress_cidrs=self._settings.workload_forbidden_egress_cidrs,
            ),
        )

    async def _monitor_transport(
        self,
        work_item: WorkItem,
        transport: asyncio.Future[dict[str, Any]],
        cancelled: threading.Event,
    ) -> dict[str, Any]:
        """Poll claim cancellation while the transport thread runs."""
        while not transport.done():
            done, _pending = await asyncio.wait({transport}, timeout=CLAIM_REFRESH_SECONDS)
            if not done:
                cancellation_requested = await self._work_progress.refresh_claim(
                    work_item.id,
                    claim_owner_id=work_item.claim_owner_id,
                    claim_generation=work_item.claim_generation,
                )
                if cancellation_requested is not False:
                    cancelled.set()
        try:
            return await transport
        except TransportError as exc:
            self._translate_transport_error(exc)

    @staticmethod
    def _translate_transport_error(exc: TransportError) -> NoReturn:
        """Translate transport failure classes into manager dispatch outcomes."""
        if exc.retryable:
            raise RetryableDispatchError(str(exc)) from None
        if exc.cancelled_confirmed:
            raise WorkloadCancelledError(execution_started=exc.submitted) from None
        if exc.submitted:
            raise WorkloadOutcomeUnknownError(str(exc)) from None
        raise NodeExecutionError(str(exc), error_type="NodeTransportError") from None

    def _persist_result_before_cleanup(
        self,
        work_item: WorkItem,
        frame: dict[str, Any],
        *,
        output_config: dict[str, str] | None,
        cancelled: threading.Event,
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        """Durably persist a terminal frame before transport cleanup continues."""
        future = asyncio.run_coroutine_threadsafe(
            self._persist_result(work_item, frame, output_config, cancelled), loop
        )
        try:
            future.result(timeout=30)
        except Exception:  # noqa: BLE001 - never lose a terminal result to a logging or callback error
            future.cancel()
            message = "Could not durably store node result"
            raise TransportError(message, submitted=True) from None

    async def _persist_result(
        self,
        work_item: WorkItem,
        frame: dict[str, Any],
        output_config: dict[str, str] | None,
        cancelled: threading.Event,
    ) -> None:
        """Persist the mapped SDK result with the WorkItem claim fenced."""
        result, status = self._result_and_status(frame, output_config, cancelled)
        await self._work_progress.set_result(
            work_item.id,
            result,
            status,
            claim_owner_id=work_item.claim_owner_id,
            claim_generation=work_item.claim_generation,
        )

    @staticmethod
    def _result_and_status(
        frame: dict[str, Any],
        output_config: dict[str, str] | None,
        cancelled: threading.Event,
    ) -> tuple[dict[str, Any], WorkItemStatus]:
        """Map a terminal frame to its persisted result and status."""
        try:
            return _map_result(frame, output_config), WorkItemStatus.COMPLETED
        except NodeExecutionError as exc:
            # CANCELLED status is reserved for an EP-requested cancellation
            # (cancelled is set). A workload that self-cancels — e.g. its own
            # deadline tripping the server-side cancellation callback — is an
            # abnormal termination and is recorded as FAILED, not CANCELLED.
            if cancelled.is_set() and exc.error_type == "CancelledError":
                result = {"cancelled": True, "execution_started": True, "reason": str(exc)}
                status = WorkItemStatus.CANCELLED
            else:
                result = {"error": str(exc), "error_type": exc.error_type}
                status = WorkItemStatus.FAILED
            if exc.output is not None:
                result["output"] = exc.output
            result.update(exc.details)
            return result, status

    def _record_resource_state(
        self,
        work_item: WorkItem,
        name: str,
        uid: str | None,
        status: str,
        error: str | None,
        *,
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        """Persist allocation and cleanup state from the transport thread."""
        future = asyncio.run_coroutine_threadsafe(
            self._work_progress.update_backend_resource(
                work_item.id,
                resource_name=name,
                resource_uid=uid,
                cleanup_status=status,
                cleanup_error=error,
                claim_owner_id=work_item.claim_owner_id,
                claim_generation=work_item.claim_generation,
            ),
            loop,
        )
        try:
            future.result(timeout=30)
        except Exception:
            future.cancel()
            if status == "pending":
                message = "Could not persist cold-start worker allocation state"
                raise TransportError(message, submitted=False) from None
            logger.exception(
                "Could not persist cold-start resource cleanup state",
                work_item_id=str(work_item.id),
                cleanup_status=status,
            )

    @staticmethod
    def _log_progress(identity: str, frame: dict[str, Any]) -> None:
        """Log safe transport progress frames."""
        node_event = frame.get("event")
        if node_event == "cleanup_failed":
            logger.warning("Kubernetes worker cleanup failed", work_item_id=identity)
        elif node_event == "cleanup_deferred":
            logger.info("Kubernetes worker cleanup deferred", work_item_id=identity)

    def _handle_progress(
        self,
        frame: dict[str, Any],
        *,
        context: _DispatchContext,
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        """Forward structured snapshots asynchronously and retain safe operational progress logging."""
        if frame.get("kind") != "partial_result":
            self._log_progress(context.identity, frame)
            return
        snapshot = frame.get("data")
        if not isinstance(snapshot, dict) or self._partial_result_notifier is None:
            logger.debug("Partial-result snapshot was not queued", work_item_id=context.identity)
            return
        data = snapshot.get("data")
        if not isinstance(data, Mapping):
            logger.warning("Partial-result snapshot had an invalid object payload", work_item_id=context.identity)
            return
        sequence = snapshot.get("sequence")
        is_last = snapshot.get("is_last")
        if type(sequence) is not int or sequence <= 0 or type(is_last) is not bool:
            logger.warning("Partial-result snapshot had invalid progress metadata", work_item_id=context.identity)
            return
        selected_data = _select_output(_thaw_json_object(data), context.output_config)
        self._partial_result_notifier.submit_partial_result(
            loop=loop,
            work_item_id=context.work_item_id,
            runtime_context=context.runtime_context,
            client_id=context.client_id,
            attempt_generation=context.attempt_generation,
            invocation_id=context.attempt_id,
            sequence=sequence,
            is_last=is_last,
            data=selected_data,
        )

    def _mark_execute_submitted(self, context: _DispatchContext) -> None:
        """Persist execution start at the exact Execute submission boundary."""
        try:
            context.execution_start()
        except ExecutionStartRejectedError:
            context.cancelled.set()
            message = "Node execution cancelled before submission"
            raise TransportError(message, cancellation_requested=True) from None
        except ExecutionStartPersistenceError as exc:
            message = "Could not persist node execution start"
            raise TransportError(message, submitted=True) from exc

    async def _resolve_cluster_credential(self, cluster: Cluster) -> str:
        """Resolve the Cluster's credential reference for a dispatch attempt."""
        if cluster.source_client_id is None:
            message = "Assigned cluster has no credential-resolution client"
            raise RetryableDispatchError(message)
        try:
            return await self._cluster_credential_resolver.resolve(
                cluster.credential_ref,
                resource_id=cluster.id,
                client_id=cluster.source_client_id,
            )
        except CredentialResolutionError as exc:
            raise RetryableDispatchError(CLUSTER_CREDENTIAL_RESOLUTION_FAILED) from exc

    def _k8s_target(
        self,
        target: ExecutionTarget,
        cluster: Cluster,
        credential: str,
    ) -> dict[str, Any]:
        """Map an ExecutionTarget onto the connection dict run_job expects.

        This is the single place that reads target topology fields. Namespace (and
        node selectors/tolerations) live in the backend-specific ``placement`` block
        under a K8s/RHEL discriminator (AAP-95135); this manager only handles the
        Kubernetes variant.
        """
        placement = target.placement
        if not isinstance(placement, KubernetesPlacement):
            message = f"vanilla-k8s manager requires a Kubernetes placement, got {placement.type!r}"
            raise WorkItemPayloadError(message)
        return {
            "base_url": cluster.endpoint,
            "namespace": placement.namespace,
            "token": credential,
            "ca_certificate": cluster.ca_certificate,
            "verify_ssl": True,
            "node_selectors": placement.node_selectors,
            "tolerations": placement.tolerations,
        }


def _map_result(frame: dict[str, Any], output_config: dict[str, str] | None) -> dict[str, Any]:
    """Preserve the SDK outcome and apply optional simple output field selection."""
    if frame.get("kind") == "failure":
        code = frame["code"]
        message = "The workload did not complete"
        raise NodeExecutionError(
            message,
            error_type="CancelledError" if code == "CANCELLED" else code,
            details={"failure_code": code, "retryable": frame["retryable"], "outcome": frame["outcome"]},
        )
    result = frame.get("result")
    if not isinstance(result, ContainerResult):
        message = "Workload returned an invalid result"
        raise NodeExecutionError(message, error_type="WorkloadProtocolError")
    details: dict[str, Any] = {
        "output_schema_digest": result.output_schema_digest,
        "status_code": result.status_code,
        "status_message": result.status_message,
    }
    if result.object_reference is not None:
        details["object_reference"] = result.object_reference
    output = _select_output(dict(result.output), output_config) if result.output is not None else None
    if result.status_code != 0:
        # Extract error information from error_result
        error_result = result.error_result or {}
        if output is None and isinstance(error_output := error_result.get("output"), Mapping):
            output = _select_output(_thaw_json_object(error_output), output_config)
        error_code = error_result.get("code", "UNKNOWN_ERROR")
        error_message = error_result.get("message", "Step failed")
        retryable = error_result.get("retryable", False)

        details["error_code"] = error_code
        details["error_message"] = error_message
        details["retryable"] = retryable
        raise NodeExecutionError(
            error_message,
            error_type="CancelledError" if error_code == "CANCELLED" else error_code,
            output=output,
            details=details,
        )
    details["retryable"] = False
    if output is not None:
        details["output"] = output
    return details


def _select_output(raw: dict[str, Any], output_config: dict[str, str] | None) -> dict[str, Any]:
    """Select output fields by name, mirroring the current script-node behaviour."""
    if output_config is None:
        return raw
    return {key: raw[key] for key in output_config if key in raw}


def _thaw_json_object(value: Mapping[str, Any]) -> dict[str, Any]:
    """Copy an SDK's immutable JSON snapshot into mutable transport containers."""
    return {key: _thaw_json_value(item) for key, item in value.items()}


def _thaw_json_value(value: object) -> object:
    """Convert nested immutable SDK mappings and tuples to JSON containers."""
    if isinstance(value, Mapping):
        return _thaw_json_object(value)
    if isinstance(value, (list, tuple)):
        return [_thaw_json_value(item) for item in value]
    return value
