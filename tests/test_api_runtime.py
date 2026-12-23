"""Tests for the Execution Plane API entrypoint runtime."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
import uvicorn
from fastapi import HTTPException
from starlette.requests import Request

from execution_plane.api import main as api_main


@pytest.mark.parametrize("query_string", [b"name=%00", b"labels[%00]=value", b"runtime_context[x]=value%00"])
def test_filter_extraction_rejects_nul_bytes(query_string: bytes) -> None:
    request = Request(scope={"type": "http", "method": "GET", "path": "/", "query_string": query_string, "headers": []})

    with pytest.raises(HTTPException) as error:
        api_main._extract_filters(request)

    assert error.value.status_code == 422
    assert error.value.detail == "Filter key or value contains a NUL byte"


async def test_api_lifespan_owns_one_engine() -> None:
    from unittest.mock import AsyncMock, patch

    from sqlalchemy.ext.asyncio import AsyncEngine

    engine = AsyncMock(spec=AsyncEngine)
    app = api_main.create_app()
    with patch.object(api_main, "create_pooled_engine", return_value=engine) as create_engine:
        async with api_main.lifespan(app):
            assert app.state.ep_engine is engine
            assert app.state.ep_session_factory.kw["bind"] is engine
            engine.dispose.assert_not_awaited()
        create_engine.assert_called_once_with(app.state.ep_settings.database_url)
    engine.dispose.assert_awaited_once()


def test_api_main_configures_a_bounded_graceful_shutdown(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = SimpleNamespace(
        api_host="127.0.0.1",
        api_port=8001,
        api_tls_cert_path=None,
        api_tls_key_path=None,
        api_tls_client_ca_path=None,
        api_graceful_shutdown_seconds=7,
        log_level="INFO",
    )
    captured_options: dict[str, Any] = {}

    monkeypatch.setattr(api_main, "get_settings", lambda: settings)
    monkeypatch.setattr(uvicorn, "run", lambda _app, **options: captured_options.update(options))

    api_main.main()

    assert captured_options["timeout_graceful_shutdown"] == 7


def test_api_main_starts_and_stops_logging(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[str] = []
    settings = SimpleNamespace(
        api_host="127.0.0.1",
        api_port=8001,
        api_tls_cert_path=None,
        api_tls_key_path=None,
        api_tls_client_ca_path=None,
        api_graceful_shutdown_seconds=7,
        log_level="INFO",
    )

    monkeypatch.setattr(api_main, "get_settings", lambda: settings)
    monkeypatch.setattr(api_main, "start_loggers", lambda: events.append("start"))
    monkeypatch.setattr(api_main, "stop_loggers", lambda: events.append("stop"))
    monkeypatch.setattr(uvicorn, "run", lambda *_args, **_options: events.append("serve"))

    api_main.main()

    assert events == ["start", "serve", "stop"]
