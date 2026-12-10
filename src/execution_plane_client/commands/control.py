"""Cancellation requests and work completion commands."""

from enum import StrEnum
from typing import ClassVar
from uuid import UUID

from pydantic import Field, StrictBool, StrictStr, field_validator

from execution_plane_client.commands.base import CommandPayload
from execution_plane_client.models.runtime_context import RuntimeContext
from execution_plane_client.models.work_item import WorkItemStatus
from execution_plane_client.protocol import PositiveInt, validate_json


class CompletionStatus(StrEnum):
    """Work-item states that can be reported by a completion command."""

    COMPLETED = WorkItemStatus.COMPLETED.value
    FAILED = WorkItemStatus.FAILED.value
    CANCELLED = WorkItemStatus.CANCELLED.value
    RECONCILIATION_REQUIRED = WorkItemStatus.RECONCILIATION_REQUIRED.value


_MAX_PARTIAL_RESULT_FIELDS = 32


class Completion(CommandPayload):
    """Terminal or uncertain work outcome delivered to the initiating client."""

    command_type: ClassVar[str] = "work.execute.completed"
    command_revision: ClassVar[int] = 1

    work_item_id: UUID = Field(
        description=(
            "Primary key (WorkItem.id) supplied when this work was created; identifies the item whose outcome "
            "is reported. Syntara uses it directly for ordinary activities and runtime_context to correlate "
            "loop iterations."
        )
    )
    runtime_context: RuntimeContext = Field(default_factory=dict, repr=False)

    status: CompletionStatus = Field(
        description=(
            "Reported work outcome. reconciliation_required means the outcome is uncertain and "
            "must not be treated as a confirmed terminal result."
        )
    )
    result: dict[str, object] = Field(
        default_factory=dict,
        repr=False,
        description=(
            "Persisted workload output or failure details sent back to the initiating client; its "
            "contents depend on the invoked step and output mapping."
        ),
    )
    error_code: str | None = Field(
        default=None,
        description=(
            "Optional machine-readable failure classification. The current EP completion notifier "
            "leaves this null; failure details are carried in result."
        ),
    )

    @field_validator("result", mode="before")
    @classmethod
    def check_result(cls, value: object) -> object:
        """Require finite JSON; work output limits are set by the invocation."""
        return validate_json(value, max_bytes=None)


class PartialResult(CommandPayload):
    """Non-terminal snapshot reported while a workload invocation is running."""

    command_type: ClassVar[str] = "work.execute.partial_result"
    command_revision: ClassVar[int] = 1

    work_item_id: UUID = Field(
        description=(
            "WorkItem.id supplied in the originating work.execute command. Syntara uses it directly for ordinary "
            "activities and runtime_context to correlate loop iterations."
        )
    )
    runtime_context: RuntimeContext = Field(default_factory=dict, repr=False)
    attempt_generation: PositiveInt = Field(
        description="Monotonically increasing EP claim generation used to reject stale invocation updates."
    )
    invocation_id: StrictStr = Field(
        min_length=1,
        max_length=255,
        description="SDK invocation identity for this execution attempt.",
    )
    sequence: PositiveInt = Field(description="Increasing progress sequence within this invocation.")
    is_last: StrictBool = Field(
        description="Whether this is the final partial-result snapshot; this does not complete the activity."
    )
    data: dict[str, object] = Field(
        max_length=_MAX_PARTIAL_RESULT_FIELDS,
        repr=False,
        description="Validated partial output snapshot; replaces the previous snapshot for this attempt.",
    )

    @field_validator("data", mode="before")
    @classmethod
    def check_data(cls, value: object) -> object:
        """Keep snapshots within the SDK contract's bounded object shape."""
        if not isinstance(value, dict):
            message = "Partial result data must be an object"
            raise ValueError(message)  # noqa: TRY004 - Pydantic wraps ValueError as ValidationError.
        if len(value) > _MAX_PARTIAL_RESULT_FIELDS:
            message = "Partial result data cannot contain more than 32 top-level fields"
            raise ValueError(message)
        return validate_json(value, max_bytes=16_384)
