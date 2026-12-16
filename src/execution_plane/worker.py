"""Execution Plane worker — executes accepted work and records completion events."""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import TYPE_CHECKING, Any

import asyncpg  # type: ignore[import-untyped]
import structlog

from execution_plane.cluster.cluster_store import ClusterStore
from execution_plane.completion_notifier.notifier import CompletionNotifier
from execution_plane.config.database import to_asyncpg_url
from execution_plane.config.settings import get_settings
from execution_plane.credential_resolution.client import CredentialResolutionClient
from execution_plane.credential_resolution.cluster import ClusterCredentialResolver
from execution_plane.credential_resolution.workload import WorkloadCredentialResolver
from execution_plane.database.engine import create_pooled_engine
from execution_plane.database.ssl import ssl_connect_args_from_env
from execution_plane.drain_monitor import DrainMonitor
from execution_plane.execution_target.execution_target_store import ExecutionTargetStore
from execution_plane.execution_target_reconciler.adapters import (
    build_placement_resolver,
)
from execution_plane.execution_target_reconciler.exceptions import UnknownBackendTypeError
from execution_plane.execution_target_reconciler.placement import WorkerManagerRegistry
from execution_plane.logging.lifecycle import start_loggers, stop_loggers
from execution_plane.resource_monitor.monitor import ResourceMonitor
from execution_plane.runtime import run_until_shutdown
from execution_plane.store_errors import StaleClaimError
from execution_plane.work_item.errors import WorkItemNotFoundError
from execution_plane.work_item.work_item_store import CLAIM_LEASE_SECONDS, WorkStore
from execution_plane.work_item.work_scheduler import WorkScheduler
from execution_plane.worker_manager.vanilla_k8s.manager import (
    NodeExecutionError,
    RetryableDispatchError,
    VanillaK8sWorkerManager,
    WorkItemPayloadError,
    WorkloadCancelledError,
    WorkloadOutcomeUnknownError,
)
from execution_plane.worker_manager.vanilla_k8s.reconciler import run_orphan_policy_reconciler
from execution_plane_client.models.work_item import WorkItemStatus
from execution_plane_client.types import BackendType

if TYPE_CHECKING:
    from execution_plane.config.settings import Settings
    from execution_plane.models.work_item import WorkItem

logger = structlog.stdlib.get_logger(__name__)

POLL_INTERVAL_SECONDS = 5
NOTIFY_CHANNEL = "execution_plane_work_items"
RECONCILIATION_PERSISTENCE_RETRY_INTERVAL_SECONDS = 5


async def _mark_reconciliation_required(
    work_progress: WorkStore,
    item: WorkItem,
    reason: str,
    retry_interval_seconds: float,
    retry_timeout_seconds: float,
) -> None:
    """Retry an unknown-outcome transition until the claim lease expires."""
    retry_deadline = time.monotonic() + retry_timeout_seconds
    logged_failure_traceback = False
    while True:
        try:
            await work_progress.mark_reconciliation_required(
                item.id,
                reason,
                claim_owner_id=item.claim_owner_id,
                claim_generation=item.claim_generation,
            )
            return
        except (WorkItemNotFoundError, StaleClaimError):
            raise
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if not logged_failure_traceback:
                logger.exception(
                    "Work item reconciliation state could not be persisted; retrying",
                    work_item_id=str(item.id),
                )
                logged_failure_traceback = True
            else:
                logger.warning(
                    "Work item reconciliation state still could not be persisted; retrying",
                    work_item_id=str(item.id),
                    error_type=type(exc).__name__,
                )
            if time.monotonic() >= retry_deadline:
                error = "Work item reconciliation state could not be persisted before the claim lease expired"
                raise TimeoutError(error) from exc
            await asyncio.sleep(retry_interval_seconds)


async def _process_item(  # noqa: C901, PLR0912 - dispatch outcomes have distinct persistence transitions
    item: WorkItem,
    work_progress: WorkStore,
    target_queries: ExecutionTargetStore,
    worker_managers: WorkerManagerRegistry,
    settings: Settings,
) -> None:
    """Dispatch through the selected WorkerManager and persist safe terminal states."""
    wi_id = str(item.id)
    claim_owner_id = item.claim_owner_id
    if claim_owner_id is None:
        logger.error("Claimed work item has no claim owner", work_item_id=wi_id)
        return
    claim_generation = item.claim_generation
    if item.execution_target_id is None:
        await work_progress.set_result(
            item.id,
            {"error": "No execution target was assigned", "error_type": "TargetUnavailable"},
            WorkItemStatus.FAILED,
            claim_owner_id=claim_owner_id,
            claim_generation=claim_generation,
        )
        return
    target = await target_queries.get(item.execution_target_id)
    if target is None:
        await work_progress.set_result(
            item.id,
            {"error": "Assigned execution target no longer exists", "error_type": "TargetUnavailable"},
            WorkItemStatus.FAILED,
            claim_owner_id=claim_owner_id,
            claim_generation=claim_generation,
        )
        return
    try:
        workload_manager = worker_managers.get(target.backend_type)
    except UnknownBackendTypeError:
        await work_progress.set_result(
            item.id,
            {
                "error": f"No WorkerManager is registered for backend '{target.backend_type.value}'",
                "error_type": "TargetUnavailable",
            },
            WorkItemStatus.FAILED,
            claim_owner_id=claim_owner_id,
            claim_generation=claim_generation,
        )
        return
    try:
        dispatch_result = await workload_manager.dispatch(item)
        if dispatch_result is None:
            return
        logger.info("Node execution result persisted", work_item_id=wi_id)
    except RetryableDispatchError as exc:
        await asyncio.sleep(settings.dispatch_retry_backoff_seconds)
        await work_progress.requeue_pre_execute_failure(
            item.id,
            claim_owner_id=claim_owner_id,
            claim_generation=claim_generation,
        )
        logger.warning("Worker dispatch encountered a pre-execution failure", work_item_id=wi_id, error=str(exc))
    except WorkItemPayloadError as exc:
        await work_progress.set_result(
            item.id,
            {"error": str(exc), "error_type": "WorkItemPayloadError"},
            WorkItemStatus.FAILED,
            claim_owner_id=claim_owner_id,
            claim_generation=claim_generation,
        )
        logger.warning("Work item payload was rejected", work_item_id=wi_id, error=str(exc))
    except NodeExecutionError as exc:
        if exc.persisted:
            logger.warning("Node returned a terminal failure", work_item_id=wi_id, error=str(exc))
            return
        result: dict[str, Any] = {"error": str(exc), "error_type": exc.error_type}
        result.update(exc.details)
        if exc.output is not None:
            result["output"] = exc.output
        await work_progress.set_result(
            item.id,
            result,
            WorkItemStatus.FAILED,
            claim_owner_id=claim_owner_id,
            claim_generation=claim_generation,
        )
        logger.warning("Worker dispatch failed", work_item_id=wi_id, error=str(exc))
    except WorkloadCancelledError as exc:
        execution_started = exc.execution_started
        await work_progress.set_result(
            item.id,
            {"cancelled": True, "execution_started": execution_started, "reason": str(exc)},
            WorkItemStatus.CANCELLED,
            claim_owner_id=claim_owner_id,
            claim_generation=claim_generation,
        )
        logger.info("Node cancellation was confirmed", work_item_id=wi_id, execution_started=execution_started)
    except WorkloadOutcomeUnknownError as exc:
        await _mark_reconciliation_required(
            work_progress,
            item,
            str(exc),
            RECONCILIATION_PERSISTENCE_RETRY_INTERVAL_SECONDS,
            CLAIM_LEASE_SECONDS,
        )
        logger.exception("Work item requires outcome reconciliation", work_item_id=wi_id, error=str(exc))
    except Exception as e:
        await _mark_reconciliation_required(
            work_progress,
            item,
            "Worker failed after dispatch began; the execution outcome is unknown",
            RECONCILIATION_PERSISTENCE_RETRY_INTERVAL_SECONDS,
            CLAIM_LEASE_SECONDS,
        )
        logger.exception("Worker outcome needs reconciliation", work_item_id=wi_id, error_type=type(e).__name__)


async def _dispatch_item(
    item: WorkItem,
    work_progress: WorkStore,
    target_queries: ExecutionTargetStore,
    worker_managers: WorkerManagerRegistry,
    settings: Settings,
    slots: asyncio.BoundedSemaphore,
    dispatch_event: asyncio.Event,
) -> None:
    """Release the reserved dispatch slot on completion, failure, or cancellation."""
    try:
        await _process_item(item, work_progress, target_queries, worker_managers, settings)
    except (WorkItemNotFoundError, StaleClaimError):
        # Cancellation/deletion may retire a claim while its dispatch task is
        # still unwinding. That task must not stop the worker's other loops.
        logger.info("Work item dispatch claim was retired", work_item_id=str(item.id))
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.exception("Work item dispatch failed", work_item_id=str(item.id))
    finally:
        slots.release()
        dispatch_event.set()


async def _listen_loop(database_url: str, dispatch_event: asyncio.Event) -> None:
    """Hold a LISTEN connection and set dispatch_event on every NOTIFY.

    Known gap: a zombie TCP connection (NAT expiry, silent load-balancer drop,
    VM migration) will not trigger the termination listener, so the worker
    silently falls back to POLL_INTERVAL_SECONDS cadence until the OS-level
    TCP keepalive eventually kills the connection. Fix: periodic self-NOTIFY or
    a LISTEN/UNLISTEN probe to detect stale connections. See AAP-92715.
    """
    while True:
        try:
            disconnected = asyncio.Event()
            conn: asyncpg.Connection = await asyncpg.connect(database_url, **ssl_connect_args_from_env())
            try:
                conn.add_termination_listener(lambda _, ev=disconnected: ev.set())
                await conn.add_listener(NOTIFY_CHANNEL, lambda *_: dispatch_event.set())
                # Recheck work queued before LISTEN became active (also on reconnect).
                dispatch_event.set()
                logger.info("Listening for notifications", channel=NOTIFY_CHANNEL)
                await disconnected.wait()
            finally:
                with contextlib.suppress(Exception):
                    await conn.close()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Notification listener failed, reconnecting in 5s")
            await asyncio.sleep(POLL_INTERVAL_SECONDS)


async def _poll_loop(
    work_scheduler: WorkScheduler,
    work_progress: WorkStore,
    target_queries: ExecutionTargetStore,
    worker_managers: WorkerManagerRegistry,
    settings: Settings,
    dispatch_event: asyncio.Event,
    task_group: asyncio.TaskGroup,
) -> None:
    """Claim work and dispatch items concurrently, bounded by settings.

    Each claimed item runs its full cold-start lifecycle in its own task;
    at most ``settings.max_concurrent_dispatches`` items are in flight, so a
    burst of parallel-branch work items executes in parallel instead of
    queueing behind a single dispatch. Claims are only taken while a dispatch
    slot is free, so no item sits claimed-but-unprocessed.
    """
    logger.info(
        "Execution Plane worker started, polling for work items",
        max_concurrent_dispatches=settings.max_concurrent_dispatches,
    )
    slots = asyncio.BoundedSemaphore(settings.max_concurrent_dispatches)
    while True:
        dispatch_event.clear()
        try:
            await work_progress.purge_deleted_work()
        except Exception:
            logger.exception("Work-item deletion purge failed, will retry")

        # Claim while a dispatch slot is free and work is queued.
        while not slots.locked():
            item = None
            try:
                item = await work_scheduler.claim_and_place_work()
            except Exception:
                logger.exception("Error claiming work item, will retry")
            if item is None:
                break
            if item.status is WorkItemStatus.CANCELLED:
                continue
            logger.info("Claimed work item", work_item_id=str(item.id))
            await slots.acquire()
            task_group.create_task(
                _dispatch_item(
                    item,
                    work_progress,
                    target_queries,
                    worker_managers,
                    settings,
                    slots,
                    dispatch_event,
                ),
                name=f"ep-dispatch-{item.id}",
            )

        # Wait for a dispatch slot to free up, for new work to be notified,
        # or for the poll interval to elapse (re-claim safety net).
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(dispatch_event.wait(), timeout=POLL_INTERVAL_SECONDS)


async def run_worker(database_url: str) -> None:
    """Run processing and callback delivery against the EP-owned database.

    One TaskGroup owns service loops, dispatches, and drains. It finishes all
    task cleanup before the stores and callback clients close.
    """
    settings = get_settings()
    async with contextlib.AsyncExitStack() as resources:
        engine = create_pooled_engine(database_url)
        resources.push_async_callback(engine.dispose)
        work_item_store = await resources.enter_async_context(WorkStore.from_engine(engine))
        cluster_store = await resources.enter_async_context(ClusterStore.from_engine(engine))
        target_store = await resources.enter_async_context(ExecutionTargetStore.from_engine(engine))
        credential_client = await resources.enter_async_context(CredentialResolutionClient(settings))
        cluster_credential_resolver = ClusterCredentialResolver(settings, credential_client)
        workload_credential_resolver = WorkloadCredentialResolver(settings, credential_client)
        event_delivery = CompletionNotifier(settings)
        resources.push_async_callback(event_delivery.close)
        worker_managers = WorkerManagerRegistry()
        placement_resolver = build_placement_resolver(cluster_store, target_store, worker_managers)
        work_scheduler = WorkScheduler(work_item_store, placement_resolver)
        workload_manager = VanillaK8sWorkerManager(
            target_store,
            cluster_store,
            work_item_store,
            settings,
            cluster_credential_resolver=cluster_credential_resolver,
            workload_credential_resolver=workload_credential_resolver,
        )
        worker_managers.register(BackendType.KUBERNETES, workload_manager)
        drain_monitor = DrainMonitor(target_store, cluster_store, work_item_store)
        resource_monitor = ResourceMonitor(
            target_store,
            cluster_store,
            settings,
            cluster_credential_resolver=cluster_credential_resolver,
        )
        logger.debug(
            "ExecutionTarget reconciler constructed",
            resolver=type(placement_resolver).__name__,
        )
        dispatch_event = asyncio.Event()
        async with asyncio.TaskGroup() as tg:
            tg.create_task(drain_monitor.run(tg), name="ep-drain-monitor")
            tg.create_task(resource_monitor.run(), name="ep-resource-monitor")
            tg.create_task(
                _listen_loop(to_asyncpg_url(database_url), dispatch_event),
                name="ep-listener",
            )
            tg.create_task(
                _poll_loop(
                    work_scheduler,
                    work_item_store,
                    target_store,
                    worker_managers,
                    settings,
                    dispatch_event,
                    tg,
                ),
                name="ep-poll",
            )
            tg.create_task(event_delivery.run(work_item_store), name="ep-completion-delivery")
            tg.create_task(
                run_orphan_policy_reconciler(
                    target_store,
                    cluster_store,
                    work_item_store,
                    cluster_credential_resolver,
                ),
                name="ep-k8s-policy-reconciler",
            )


async def _run() -> None:
    settings = get_settings()
    await run_worker(settings.database_url)


def main() -> None:
    """Entry point for the execution-plane-worker CLI command."""
    start_loggers()
    try:
        asyncio.run(run_until_shutdown(_run()))
    finally:
        stop_loggers()


if __name__ == "__main__":
    main()
