"""Supported command revisions and their wire payload contracts."""

from dataclasses import dataclass

from execution_plane_client.commands.agent import AgentOperation
from execution_plane_client.commands.base import CommandPayload
from execution_plane_client.commands.bulk_work import WorkCancelBulk, WorkDeleteBulk
from execution_plane_client.commands.clusters import ClusterDelete, ClusterRegister, ClusterUpdate
from execution_plane_client.commands.control import Completion, PartialResult
from execution_plane_client.commands.credentials import CredentialResolveCluster, CredentialResolveWorkload
from execution_plane_client.commands.targets import TargetDelete, TargetHealth, TargetRegister, TargetUpdate
from execution_plane_client.commands.work import WorkExecute
from execution_plane_client.errors import UnsupportedCommand
from execution_plane_client.protocol import MessageEnvelope

_OUTBOUND_COMMAND_TYPES = frozenset(
    {
        "agent.operation",
        "credential.resolve.cluster",
        "credential.resolve.workload",
        "work.execute.completed",
        "work.execute.partial_result",
    }
)


@dataclass(frozen=True)
class CommandDefinition:
    """One command type, revision, payload schema and delivery direction."""

    command_type: str
    revision: int
    payload_schema: type[CommandPayload]
    outbound: bool = False


class CommandCatalog:
    """Validate known commands independently of installed handlers."""

    def __init__(self) -> None:
        """Install supported work, resource and completion contracts."""
        payloads = (
            AgentOperation,
            WorkExecute,
            WorkCancelBulk,
            WorkDeleteBulk,
            Completion,
            PartialResult,
            CredentialResolveCluster,
            CredentialResolveWorkload,
            ClusterRegister,
            ClusterUpdate,
            ClusterDelete,
            TargetRegister,
            TargetUpdate,
            TargetDelete,
            TargetHealth,
        )
        self._definitions = {
            (schema.command_type, schema.command_revision): CommandDefinition(
                schema.command_type,
                schema.command_revision,
                schema,
                outbound=schema.command_type in _OUTBOUND_COMMAND_TYPES,
            )
            for schema in payloads
        }

    def outbound_definitions(self) -> list[CommandDefinition]:
        """Return every command EP sends to a protocol consumer."""
        return [definition for definition in self._definitions.values() if definition.outbound]

    def definition(self, command_type: str, revision: int) -> CommandDefinition:
        """Return a supported revision or an explicit rejection."""
        try:
            return self._definitions[command_type, revision]
        except KeyError:
            raise UnsupportedCommand from None

    def validate(self, message: MessageEnvelope) -> CommandPayload:
        """Validate the typed command payload, returning the typed payload."""
        definition = self.definition(message.command.command_type, message.command.command_revision)
        return definition.payload_schema.model_validate(message.command.payload)
