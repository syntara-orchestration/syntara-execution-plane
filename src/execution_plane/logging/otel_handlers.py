"""OTLP HTTP logging handler construction and flushing."""

from __future__ import annotations

import logging

import structlog
from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
from opentelemetry.sdk._logs import LoggerProvider
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.resources import Resource

from execution_plane.config.settings import get_settings

try:
    from opentelemetry.sdk._logs import LoggingHandler as _OtelLoggingHandler  # type: ignore[attr-defined, unused-ignore]
except ImportError:  # OTEL 1.46+ removed LoggingHandler; fall back to local implementation
    _OtelLoggingHandler = None

# Minimal fallback that mirrors the removed OTEL LoggingHandler so OTEL logging
# still works when the SDK no longer ships it (1.46+). It forwards stdlib
# LogRecords to the OTEL Logger obtained from the provider.
if _OtelLoggingHandler is None:

    class _FallbackLoggingHandler(logging.Handler):
        """Stdlib handler that emits to an OTEL LoggerProvider (OTEL <1.46 compat)."""

        def __init__(
            self,
            level: int = logging.NOTSET,
            logger_provider: LoggerProvider | None = None,
        ) -> None:
            super().__init__(level=level)
            self.logger_provider = logger_provider
            # OTEL API logger — provider.get() returns an APILogger
            self._otel_logger = logger_provider.get_logger("execution_plane") if logger_provider else None

        def emit(self, record: logging.LogRecord) -> None:
            if self._otel_logger is None:
                return
            try:
                body = self.format(record) if self.formatter else record.getMessage()
                self._otel_logger.emit(body=body)
            except Exception:  # noqa: BLE001 - fallback handler must not lose log records
                self.handleError(record)

    LoggingHandler: type[logging.Handler] = _FallbackLoggingHandler
else:
    LoggingHandler = _OtelLoggingHandler

logger = structlog.stdlib.get_logger(__name__)


def create_otel_handler() -> logging.Handler | None:
    """Create a root OTLP logging handler when OTEL is enabled."""
    if not get_settings().otel_enabled:
        return None

    exporter = create_otlp_exporter()
    return LoggingHandler(  # type: ignore[call-arg]
        level=logging.NOTSET,
        logger_provider=_create_logger_provider(exporter),
    )


def create_otlp_exporter() -> OTLPLogExporter:
    """Create an authenticated OTLP HTTP log exporter."""
    settings = get_settings()
    headers = None
    if settings.otel_api_key is not None:
        headers = {
            settings.otel_auth_header_name: f"Bearer {settings.otel_api_key.get_secret_value()}",
        }

    has_mtls = settings.otel_client_cert_file is not None and settings.otel_client_key_file is not None
    if settings.otel_api_key is None and not has_mtls:
        logger.warning("OTLP endpoint configured without authentication", endpoint=settings.otel_endpoint)

    return OTLPLogExporter(
        endpoint=settings.otel_endpoint,
        headers=headers,
        certificate_file=settings.otel_ca_cert_file,
        client_certificate_file=settings.otel_client_cert_file,
        client_key_file=settings.otel_client_key_file,
    )


def create_otel_resource() -> Resource:
    """Create OTEL resource attributes identifying this Execution Plane instance."""
    settings = get_settings()
    return Resource.create(
        {
            "service.name": settings.otel_service_name,
            "service.instance.id": settings.otel_service_instance_id,
        }
    )


def _create_logger_provider(exporter: OTLPLogExporter) -> LoggerProvider:
    provider = LoggerProvider(resource=create_otel_resource())
    provider.add_log_record_processor(BatchLogRecordProcessor(exporter))
    return provider


def flush_otel_handler(target_logger: logging.Logger) -> None:
    """Best-effort flush of OTLP handlers on a logger."""
    for handler in target_logger.handlers:
        provider = getattr(handler, "logger_provider", None)
        if provider is None:
            continue
        try:
            handler.flush()
            provider.force_flush()
        except Exception:  # noqa: BLE001 - Shutdown must attempt every handler.
            logger.warning(
                "OTLP handler flush failed",
                logger_name=target_logger.name,
                exc_info=True,
            )
