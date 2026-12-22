"""EP-owned command ingress and authenticated domain resource queries."""

from __future__ import annotations

import json
import ssl
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Annotated
from uuid import UUID  # noqa: TC003

import structlog
import uvicorn
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from execution_plane.api.auth import ServiceIdentity, get_service_identity, require_scope
from execution_plane.api.openapi import configure_command_openapi
from execution_plane.api.pagination import (
    generate_response,
)
from execution_plane.cluster.cluster_store import ClusterNotReactivatableError, DefaultClusterError
from execution_plane.commands.clusters import ResourceNotFoundError
from execution_plane.commands.context import EPCommandContext
from execution_plane.commands.queries import EPResourceQueries
from execution_plane.commands.registry import build_ep_registry
from execution_plane.config.settings import get_settings
from execution_plane.database.engine import create_pooled_engine
from execution_plane.execution_target.execution_target_store import (
    ClusterNotAvailableError,
    DefaultExecutionTargetError,
    TargetNotEligibleForDefaultError,
    TargetNotReactivatableError,
)
from execution_plane.logging.command_payload import redacted_command_payload
from execution_plane.logging.lifecycle import start_loggers, stop_loggers
from execution_plane.logging.logging import build_uvicorn_logging_config
from execution_plane.work_item.errors import DuplicateWorkItemError, WorkItemNotFoundError
from execution_plane_client.catalog import CommandCatalog
from execution_plane_client.commands.results import TransportReceipt
from execution_plane_client.errors import ProtocolConflict, UnsupportedCommand
from execution_plane_client.models.cluster import ClusterListParams, ClusterListResponse, ClusterRead
from execution_plane_client.models.execution_target import (
    ExecutionTargetListParams,
    ExecutionTargetListResponse,
    ExecutionTargetRead,
)
from execution_plane_client.models.work_item import (
    WorkItemListParams,
    WorkItemListResponse,
    WorkItemRead,
)
from execution_plane_client.protocol import CapabilitiesRead, MessageEnvelope

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

logger = structlog.stdlib.get_logger(__name__)
_BODY_LIMIT = 1024 * 1024


def _extract_filters(request: Request) -> dict[str, str]:
    """Extract filter parameters from query string, excluding pagination/sort controls.

    In syntara, this filtering happens in BaseService.list_resources where it builds
    query_params from query_params_items. We use a static method here since EP doesn't
    yet use syntara's BaseService class structure.

    See: syntara.core.services.base.BaseService.list_resources
    """
    excluded_params = {"limit", "cursor", "sort", "include_total"}
    filters = {key: value for key, value in request.query_params.items() if key not in excluded_params}
    for key, value in filters.items():
        if "\0" in key or "\0" in value:
            raise HTTPException(status_code=422, detail="Filter key or value contains a NUL byte")
    return filters


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Open an EP-owned database pool for the HTTP service lifetime."""
    start_loggers()
    settings = get_settings()
    engine = create_pooled_engine(settings.database_url)
    app.state.ep_settings = settings
    app.state.ep_engine = engine
    app.state.ep_session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    logger.info("Execution Plane API started", service_jwt_audience=settings.service_jwt_audience)
    try:
        yield
    finally:
        await engine.dispose()
        logger.info("Execution Plane API stopped")
        stop_loggers()


def strict_json(data: bytes) -> object:
    """Reject duplicate keys and non-finite constants without echoing input."""

    def pairs(items: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in items:
            if key in result:
                error = "Duplicate JSON object key"
                raise ValueError(error)
            result[key] = value
        return result

    def constant(_value: str) -> object:
        error = "Non-finite JSON value"
        raise ValueError(error)

    try:
        return json.loads(data, object_pairs_hook=pairs, parse_constant=constant)
    except RecursionError:
        error = "JSON nesting is too deep"
        raise ValueError(error) from None


def create_app() -> FastAPI:  # noqa: C901, PLR0915
    """Replace legacy mutations with commands; expose only resource state."""
    app = FastAPI(
        title="Execution Plane API",
        version="1.0.0",
        lifespan=lifespan,
        description="Command submission and client-scoped execution resources. No command history is retained.",
    )
    registry = build_ep_registry()
    catalog = CommandCatalog()

    @app.exception_handler(ResourceNotFoundError)
    async def missing(_request: Request, _error: ResourceNotFoundError) -> JSONResponse:
        return JSONResponse(status_code=404, content={"detail": "Resource not found"})

    @app.get("/healthz/live", include_in_schema=False)
    async def live() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/healthz/ready", include_in_schema=False)
    async def ready(request: Request) -> dict[str, str]:
        engine: AsyncEngine = request.app.state.ep_engine
        try:
            async with engine.connect() as connection:
                await connection.execute(text("SELECT 1"))
        except Exception:  # noqa: BLE001 - Readiness must not expose database exception details.
            raise HTTPException(status_code=503, detail="Database unavailable") from None
        return {"status": "ready"}

    @app.get("/v1/capabilities")
    async def capabilities(
        _identity: Annotated[ServiceIdentity, Depends(require_scope("capabilities:read"))],
    ) -> CapabilitiesRead:
        return registry.capabilities()

    @app.post(
        "/v1/commands",
        status_code=202,
        responses={422: {"description": "Invalid or unsupported command"}},
    )
    async def receive_command(
        request: Request, identity: Annotated[ServiceIdentity, Depends(get_service_identity)]
    ) -> TransportReceipt:
        data = bytearray()
        message: MessageEnvelope | None = None
        async for chunk in request.stream():
            if len(data) + len(chunk) > _BODY_LIMIT:
                raise HTTPException(status_code=413, detail="Command too large")
            data.extend(chunk)
        try:
            message = MessageEnvelope.model_validate(strict_json(bytes(data)))
            payload = catalog.validate(message)
            handler = registry.get(message.command.command_type, message.command.command_revision)
            logger.info(
                "Command received",
                command_name=message.command.command_type,
                command_revision=message.command.command_revision,
                message_id=str(message.message_id),
                source_id=message.source_id,
                destination_id=message.destination_id,
                client_id=message.scope.client_id,
                payload=redacted_command_payload(message.command.payload),
            )
            if (
                message.scope.client_id != identity.client_id
                or message.source_id != identity.client_id
                or message.destination_id != get_settings().service_jwt_audience
                or message.command.command_type not in identity.scopes
            ):
                logger.warning(
                    "Command rejected because it was not authorized",
                    command_name=message.command.command_type,
                    message_id=str(message.message_id),
                )
                raise HTTPException(status_code=403, detail="Command is not authorized")  # noqa: TRY301
            result = await handler.handle(
                message, payload, EPCommandContext(identity.client_id, request.app.state.ep_engine)
            )
            logger.info(
                "Command accepted",
                command_name=message.command.command_type,
                command_revision=message.command.command_revision,
                message_id=str(message.message_id),
                resource_kind=result.resource.kind if result.resource is not None else None,
                resource_id=str(result.resource.resource_id) if result.resource is not None else None,
            )
        except DefaultClusterError:
            logger.warning(
                "Command rejected because the default cluster is protected",
                command_name=message.command.command_type if message is not None else None,
                message_id=str(message.message_id) if message is not None else None,
            )
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "DEFAULT_CLUSTER_PROTECTED",
                    "message": (
                        "The default Execution Plane cluster cannot be disabled or deleted. "
                        "Select another default cluster first."
                    ),
                },
            ) from None
        except (
            DuplicateWorkItemError,
            DefaultExecutionTargetError,
            ClusterNotAvailableError,
            ClusterNotReactivatableError,
            TargetNotEligibleForDefaultError,
            TargetNotReactivatableError,
        ):
            logger.warning(
                "Command rejected because resource state conflicts with the request",
                command_name=message.command.command_type if message is not None else None,
                message_id=str(message.message_id) if message is not None else None,
            )
            raise HTTPException(status_code=409, detail="Resource state conflicts with the request") from None
        except (ValidationError, ValueError, UnsupportedCommand):
            logger.warning(
                "Command rejected because it was invalid or unsupported",
                command_name=message.command.command_type if message is not None else None,
                message_id=str(message.message_id) if message is not None else None,
            )
            raise HTTPException(status_code=422, detail="Invalid or unsupported command") from None
        except (ProtocolConflict, IntegrityError):
            logger.warning(
                "Command rejected because of a protocol conflict",
                command_name=message.command.command_type if message is not None else None,
                message_id=str(message.message_id) if message is not None else None,
            )
            raise HTTPException(status_code=409, detail="Resource state conflicts with the request") from None
        except WorkItemNotFoundError:
            logger.warning(
                "Command rejected because the target resource was not found",
                command_name=message.command.command_type if message is not None else None,
                message_id=str(message.message_id) if message is not None else None,
            )
            raise HTTPException(status_code=404, detail="Resource not found") from None
        except Exception:
            command_name = message.command.command_type if message is not None else None
            message_id = str(message.message_id) if message is not None else None
            logger.exception(
                "Command processing failed",
                command_name=command_name,
                message_id=message_id,
            )
            raise
        return TransportReceipt(message_id=message.message_id, resource=result.resource, result=result.result)

    @app.get(
        "/v1/work-items",
        description=(
            "List client-owned work. runtime_context[key]=value matches an exact JSON string; "
            "an empty value checks key existence. Keys are literal top-level keys and multiple "
            "keys are ANDed. Filters apply before pagination and total counts."
        ),
        responses={422: {"description": "Invalid query parameters or cursor"}},
    )
    async def work_items(
        request: Request,
        identity: Annotated[ServiceIdentity, Depends(require_scope("work-items:read"))],
        params: Annotated[WorkItemListParams, Query()],
    ) -> WorkItemListResponse:
        sort_field, sort_direction = params.sort_order
        filters = _extract_filters(request)
        queries = EPResourceQueries(request.app.state.ep_engine, identity.client_id)
        try:
            raw = await queries.work_items(
                params.limit,
                cursor=params.cursor,
                sort_field=sort_field,
                sort_direction=sort_direction,
                filters=filters,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        trimmed, next_cur, prev_cur = generate_response(
            raw, params.limit, params.cursor, sort_field=sort_field, sort_direction=sort_direction
        )
        total = await queries.count_work_items(filters) if params.include_total else None
        return WorkItemListResponse(resources=trimmed, next=next_cur, prev=prev_cur, total=total)

    @app.get("/v1/work-items/{resource_id}")
    async def work_item(
        request: Request,
        resource_id: UUID,
        identity: Annotated[ServiceIdentity, Depends(require_scope("work-items:read"))],
    ) -> WorkItemRead:
        return await EPResourceQueries(request.app.state.ep_engine, identity.client_id).work_item(resource_id)

    @app.get(
        "/v1/clusters",
        responses={422: {"description": "Invalid query parameters or cursor"}},
    )
    async def clusters(
        request: Request,
        identity: Annotated[ServiceIdentity, Depends(require_scope("clusters:read"))],
        params: Annotated[ClusterListParams, Query()],
    ) -> ClusterListResponse:
        sort_field, sort_direction = params.sort_order
        filters = _extract_filters(request)
        queries = EPResourceQueries(request.app.state.ep_engine, identity.client_id)
        try:
            raw = await queries.clusters(
                params.limit,
                cursor=params.cursor,
                sort_direction=sort_direction,
                sort_field=sort_field,
                filters=filters,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        trimmed, next_cur, prev_cur = generate_response(
            raw, params.limit, params.cursor, sort_field=sort_field, sort_direction=sort_direction
        )
        total = await queries.count_clusters(filters) if params.include_total else None
        return ClusterListResponse(resources=trimmed, next=next_cur, prev=prev_cur, total=total)

    @app.get("/v1/clusters/{resource_id}")
    async def cluster(
        request: Request,
        resource_id: UUID,
        identity: Annotated[ServiceIdentity, Depends(require_scope("clusters:read"))],
    ) -> ClusterRead:
        return await EPResourceQueries(request.app.state.ep_engine, identity.client_id).cluster(resource_id)

    @app.get(
        "/v1/execution-targets",
        responses={422: {"description": "Invalid query parameters or cursor"}},
    )
    async def targets(
        request: Request,
        identity: Annotated[ServiceIdentity, Depends(require_scope("execution-targets:read"))],
        params: Annotated[ExecutionTargetListParams, Query()],
    ) -> ExecutionTargetListResponse:
        sort_field, sort_direction = params.sort_order
        filters = _extract_filters(request)
        queries = EPResourceQueries(request.app.state.ep_engine, identity.client_id)
        try:
            raw = await queries.targets(
                params.limit,
                cursor=params.cursor,
                sort_direction=sort_direction,
                sort_field=sort_field,
                filters=filters,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        trimmed, next_cur, prev_cur = generate_response(
            raw, params.limit, params.cursor, sort_field=sort_field, sort_direction=sort_direction
        )
        total = await queries.count_targets(filters) if params.include_total else None
        return ExecutionTargetListResponse(resources=trimmed, next=next_cur, prev=prev_cur, total=total)

    @app.get("/v1/execution-targets/{resource_id}")
    async def target(
        request: Request,
        resource_id: UUID,
        identity: Annotated[ServiceIdentity, Depends(require_scope("execution-targets:read"))],
    ) -> ExecutionTargetRead:
        return await EPResourceQueries(request.app.state.ep_engine, identity.client_id).target(resource_id)

    configure_command_openapi(
        app,
        catalog,
        registry.capabilities(),
        [
            catalog.definition("credential.resolve.cluster", 1),
            catalog.definition("credential.resolve.workload", 1),
        ],
    )
    return app


app = create_app()


def main() -> None:
    """Run the standalone HTTP server with optional service-owned TLS."""
    settings = get_settings()
    start_loggers()
    try:
        uvicorn.run(
            "execution_plane.api.main:app",
            host=settings.api_host,
            port=settings.api_port,
            ssl_certfile=settings.api_tls_cert_path,
            ssl_keyfile=settings.api_tls_key_path,
            ssl_ca_certs=settings.api_tls_client_ca_path,
            ssl_cert_reqs=ssl.CERT_OPTIONAL if settings.api_tls_client_ca_path else ssl.CERT_NONE,
            timeout_graceful_shutdown=settings.api_graceful_shutdown_seconds,
            log_config=build_uvicorn_logging_config(settings.log_level),
        )
    finally:
        stop_loggers()
