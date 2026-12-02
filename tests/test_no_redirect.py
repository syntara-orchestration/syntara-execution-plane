"""EP Kubernetes clients must not follow redirects from a cluster endpoint.

A public integration base_url that answers 30x with an internal Location must
not be able to steer EP traffic. Kubernetes API servers do not redirect, so a
redirect response is always hostile or a misconfiguration; the request has to
fail instead of being followed.
"""

from __future__ import annotations

import http.server
import socketserver
import threading
from typing import TYPE_CHECKING

import pytest
import urllib3
from kubernetes import client

from execution_plane.no_redirect import no_redirect_configuration

if TYPE_CHECKING:
    from collections.abc import Iterator


class _RedirectHandler(http.server.BaseHTTPRequestHandler):
    """Answer every method with a 307 to an internal-looking target."""

    def _redirect(self) -> None:
        self.send_response(307)
        self.send_header("Location", f"http://127.0.0.1:1{self.path}")
        self.end_headers()

    def do_GET(self) -> None:
        self._redirect()

    def do_POST(self) -> None:
        self._redirect()

    def log_message(self, *_args: object) -> None:
        """Keep the test output quiet."""


@pytest.fixture
def redirector() -> Iterator[int]:
    """Serve a 307-to-refused-port endpoint; yield its port."""
    server = socketserver.TCPServer(("127.0.0.1", 0), _RedirectHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield port
    finally:
        server.shutdown()
        server.server_close()


def test_configuration_disables_redirect_following() -> None:
    """The helper installs a Retry budget with redirects removed."""
    configuration = no_redirect_configuration()
    retries = configuration.retries
    assert isinstance(retries, urllib3.Retry)
    assert retries.redirect == 0


def test_kubernetes_client_does_not_follow_redirect(redirector: int) -> None:
    """A 307 from the cluster endpoint fails the request instead of being followed.

    With urllib3's default redirect=True the client would chase the Location
    header; with the helper's Retry(redirect=0) the redirect surfaces as a
    MaxRetryError and the redirected-to host is never contacted.
    """
    configuration = no_redirect_configuration()
    configuration.host = f"http://127.0.0.1:{redirector}"
    with client.ApiClient(configuration) as api_client:
        with pytest.raises(urllib3.exceptions.MaxRetryError):
            client.CoreV1Api(api_client).read_namespace("x", _request_timeout=3)


def test_resource_monitor_client_does_not_follow_redirect(redirector: int) -> None:
    """The shared factory used by the probes refuses redirect responses.

    A redirect-induced MaxRetryError is not an ApiException, so it surfaces to
    the probe's unreachable branch — never as a response from the redirected-to
    host.
    """
    from execution_plane.resource_monitor.client import api_client_from_credentials

    with api_client_from_credentials(
        endpoint=f"http://127.0.0.1:{redirector}",
        api_key="token",
        ca_certificate=None,
    ) as api_client:
        with pytest.raises(urllib3.exceptions.MaxRetryError):
            client.CoreV1Api(api_client).read_namespace("ns", _request_timeout=3)
