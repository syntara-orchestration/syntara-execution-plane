"""Outbound delivery loops for durable completions and best-effort partial results."""

from __future__ import annotations

import asyncio
import secrets
import threading
from typing import TYPE_CHECKING

import httpx
import structlog

from execution_plane.callback_client import CallbackHTTPClient
from execution_plane.logging.command_payload import redacted_command_payload
from execution_plane_client.commands.control import Completion, CompletionStatus, PartialResult
from execution_plane_client.commands.results import TransportReceipt
from execution_plane_client.models.work_item import WorkItemStatus

if TYPE_CHECKING:
    from uuid import UUID

    from execution_plane.config.settings import Settings
    from execution_plane.models.work_item import WorkItem
    from execution_plane.work_item.work_item_store import WorkStore
    from execution_plane_client.protocol import MessageEnvelope

logger = structlog.stdlib.get_logger(__name__)

DELIVERY_POLL_SECONDS = 2
MAX_RETRY_SECONDS = 300
PARTIAL_RESULT_QUEUE_SIZE = 256


class CompletionNotifier:
    """Deliver terminal completions and best-effort partial results to the configured AO URL."""

    def __init__(self, settings: Settings) -> None:
        """Prepare the completion notification client from EP-owned identity and endpoint settings."""
        self._local_id = settings.service_jwt_audience
        self._client = CallbackHTTPClient(
            url=settings.completion_callback_url,
            ca_cert_path=settings.completion_callback_ca_cert_path,
            cert_path=settings.completion_callback_cert_path,
            key_path=settings.completion_callback_key_path,
            timeout_seconds=settings.completion_callback_timeout_seconds,
        )
        self._partial_results: asyncio.Queue[MessageEnvelope] = asyncio.Queue(maxsize=PARTIAL_RESULT_QUEUE_SIZE)
        self._partial_result_slots = threading.BoundedSemaphore(PARTIAL_RESULT_QUEUE_SIZE)

    async def close(self) -> None:
        """Close the reusable HTTP connection pool."""
        await self._client.close()

    async def run(self, work_store: WorkStore) -> None:
        """Continuously retry due terminal notifications; delivery failure never loses results."""
        while True:
            items = await work_store.claim_work_items_that_need_completion_notification()
            if not items:
                await asyncio.sleep(DELIVERY_POLL_SECONDS)
                continue
            for item in items:
                await self._deliver_one(work_store, item)

    async def run_partial_results(self) -> None:
        """Send queued partial snapshots once; these best-effort events are not persisted or retried."""
        while True:
            body = await self._partial_results.get()
            try:
                await self._deliver_partial_result(body)
            finally:
                self._partial_results.task_done()
                self._partial_result_slots.release()

    def submit_partial_result(
        self,
        *,
        loop: asyncio.AbstractEventLoop,
        work_item_id: UUID,
        runtime_context: dict[str, object],
        client_id: str,
        attempt_generation: int,
        invocation_id: str,
        sequence: int,
        is_last: bool,
        data: dict[str, object],
    ) -> None:
        """Queue one validated snapshot from a transport thread without waiting on the callback."""
        if not self._client.configured:
            logger.debug("Partial-result callback endpoint is not configured", work_item_id=str(work_item_id))
            return
        if not self._partial_result_slots.acquire(blocking=False):
            logger.warning("Partial-result queue is full; dropping snapshot", work_item_id=str(work_item_id))
            return
        try:
            body = PartialResult(
                work_item_id=work_item_id,
                runtime_context=runtime_context,
                attempt_generation=attempt_generation,
                invocation_id=invocation_id,
                sequence=sequence,
                is_last=is_last,
                data=data,
            ).to_message(
                source_id=self._local_id,
                destination_id=client_id,
                client_id=client_id,
            )
            loop.call_soon_threadsafe(self._enqueue_partial_result, body)
        except (RuntimeError, ValueError):
            self._partial_result_slots.release()
            logger.warning("Partial-result event could not be queued", work_item_id=str(work_item_id), exc_info=True)

    def _enqueue_partial_result(self, body: MessageEnvelope) -> None:
        """Add an event from the event loop, dropping it if the bounded queue is full."""
        try:
            self._partial_results.put_nowait(body)
        except asyncio.QueueFull:
            self._partial_result_slots.release()
            logger.warning(
                "Partial-result queue is full; dropping snapshot",
                work_item_id=str(body.command.payload.get("work_item_id")),
                invocation_id=body.command.payload.get("invocation_id"),
                sequence=body.command.payload.get("sequence"),
            )

    async def _deliver_one(self, work_store: WorkStore, item: WorkItem) -> None:
        if not self._client.configured:
            logger.warning(
                "Completion notification endpoint is not configured; retaining completion notification",
                work_item_id=str(item.id),
            )
            await work_store.record_completion_notification_attempt(
                item.id,
                error="completion notification endpoint is not configured",
                retry_after_seconds=MAX_RETRY_SECONDS,
            )
            return

        statuses = {
            WorkItemStatus.COMPLETED: CompletionStatus.COMPLETED,
            WorkItemStatus.FAILED: CompletionStatus.FAILED,
            WorkItemStatus.CANCELLED: CompletionStatus.CANCELLED,
            WorkItemStatus.RECONCILIATION_REQUIRED: CompletionStatus.RECONCILIATION_REQUIRED,
        }
        completion = Completion.model_validate(
            {
                "status": statuses[WorkItemStatus(item.status)],
                "result": item.result,
                "work_item_id": item.id,
                "runtime_context": item.runtime_context,
            }
        )
        body = completion.to_message(
            source_id=self._local_id,
            destination_id=item.client_id,
            client_id=item.client_id,
            occurred_at=item.completed_at or item.created_at,
        )
        logger.info(
            "Completion command sent",
            command_name=body.command.command_type,
            command_revision=body.command.command_revision,
            message_id=str(body.message_id),
            destination_id=body.destination_id,
            work_item_id=str(item.id),
            payload=redacted_command_payload(body.command.payload),
        )
        try:
            response = await self._client.post_json(body.model_dump(mode="json"))
            response.raise_for_status()
            receipt = TransportReceipt.model_validate(response.json())
            if receipt.message_id != body.message_id:
                error = "Completion receipt does not match its message"
                raise ValueError(error)  # noqa: TRY301 - A mismatched receipt follows the same retry path.
        except (httpx.HTTPError, RuntimeError, ValueError) as exc:
            retry_after = min(MAX_RETRY_SECONDS, 2 ** min(item.completion_notification_attempts + 1, 8))
            retry_after = int(retry_after * secrets.SystemRandom().uniform(0.8, 1.2))
            await work_store.record_completion_notification_attempt(
                item.id,
                error=type(exc).__name__,
                retry_after_seconds=retry_after,
            )
            logger.warning(
                "Completion notification delivery failed; scheduled retry",
                work_item_id=str(item.id),
                attempt=item.completion_notification_attempts + 1,
                retry_after_seconds=retry_after,
                error=type(exc).__name__,
            )
        else:
            await work_store.record_completion_notification_delivery(item.id)
            logger.info("Completion notification acknowledged by client", work_item_id=str(item.id))

    async def _deliver_partial_result(self, body: MessageEnvelope) -> None:
        """Post one non-terminal snapshot and discard it on any delivery failure."""
        payload = body.command.payload
        work_item_id = str(payload["work_item_id"])
        try:
            response = await self._client.post_json(body.model_dump(mode="json"))
            response.raise_for_status()
            receipt = TransportReceipt.model_validate(response.json())
            if receipt.message_id != body.message_id:
                error = "Partial-result receipt does not match its message"
                raise ValueError(error)  # noqa: TRY301 - Invalid receipts follow the best-effort drop path.
        except (httpx.HTTPError, RuntimeError, ValueError) as exc:
            logger.warning(
                "Partial-result callback delivery failed; dropping snapshot",
                work_item_id=work_item_id,
                invocation_id=payload.get("invocation_id"),
                sequence=payload.get("sequence"),
                error=type(exc).__name__,
            )
        else:
            logger.debug(
                "Partial-result callback acknowledged by client",
                work_item_id=work_item_id,
                invocation_id=payload.get("invocation_id"),
                sequence=payload.get("sequence"),
                is_last=payload.get("is_last"),
            )
