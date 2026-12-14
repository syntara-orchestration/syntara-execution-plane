"""Tests for per-attempt runtime gRPC TLS identities."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import TYPE_CHECKING

import grpc
import pytest
from cryptography import x509
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID

from execution_plane.worker_manager.vanilla_k8s.runtime_tls import (
    RuntimeTlsMaterial,
    issue_runtime_tls_material,
)

if TYPE_CHECKING:
    from collections.abc import Iterator


@contextmanager
def _mtls_server(material: RuntimeTlsMaterial) -> Iterator[int]:
    server = grpc.server(ThreadPoolExecutor(max_workers=1))
    rpc_handler = grpc.unary_unary_rpc_method_handler(lambda _request, _context: b"ok")
    server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler("test", {"Tls": rpc_handler}),))
    credentials = grpc.ssl_server_credentials(
        [(material.server_private_key, material.server_certificate)],
        root_certificates=material.ca_certificate,
        require_client_auth=True,
    )
    port = server.add_secure_port("127.0.0.1:0", credentials)
    server.start()
    try:
        yield port
    finally:
        server.stop(None).wait()


def _call(
    port: int,
    *,
    root_certificates: bytes,
    private_key: bytes | None,
    certificate_chain: bytes | None,
) -> bytes:
    credentials = grpc.ssl_channel_credentials(
        root_certificates=root_certificates,
        private_key=private_key,
        certificate_chain=certificate_chain,
    )
    with grpc.secure_channel(f"127.0.0.1:{port}", credentials) as channel:
        call = channel.unary_unary(
            "/test/Tls",
            request_serializer=lambda request: request,
            response_deserializer=lambda response: response,
        )
        return call(b"ping", timeout=3)


def test_issue_runtime_tls_material_creates_mutually_authenticated_leaf_certificates() -> None:
    material = issue_runtime_tls_material("attempt-123", lifetime_seconds=300)

    ca_certificate = x509.load_pem_x509_certificate(material.ca_certificate)
    server_certificate = x509.load_pem_x509_certificate(material.server_certificate)
    client_certificate = x509.load_pem_x509_certificate(material.client_certificate)
    server_key = serialization.load_pem_private_key(material.server_private_key, password=None)
    client_key = serialization.load_pem_private_key(material.client_private_key, password=None)

    assert ca_certificate.issuer == ca_certificate.subject
    ca_constraints = ca_certificate.extensions.get_extension_for_class(x509.BasicConstraints).value
    assert ca_constraints.ca
    assert ca_constraints.path_length == 0

    for certificate in (server_certificate, client_certificate):
        certificate.verify_directly_issued_by(ca_certificate)
        constraints = certificate.extensions.get_extension_for_class(x509.BasicConstraints).value
        assert not constraints.ca
        assert certificate.not_valid_before_utc <= ca_certificate.not_valid_before_utc
        assert certificate.not_valid_after_utc == ca_certificate.not_valid_after_utc

    server_usage = server_certificate.extensions.get_extension_for_class(x509.ExtendedKeyUsage).value
    client_usage = client_certificate.extensions.get_extension_for_class(x509.ExtendedKeyUsage).value
    assert list(server_usage) == [ExtendedKeyUsageOID.SERVER_AUTH]
    assert list(client_usage) == [ExtendedKeyUsageOID.CLIENT_AUTH]

    san = server_certificate.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    assert san.get_values_for_type(x509.DNSName) == ["localhost"]
    assert str(san.get_values_for_type(x509.IPAddress)[0]) == "127.0.0.1"
    with pytest.raises(x509.ExtensionNotFound):
        client_certificate.extensions.get_extension_for_class(x509.SubjectAlternativeName)

    assert isinstance(server_key, rsa.RSAPrivateKey)
    assert isinstance(client_key, rsa.RSAPrivateKey)
    for private_key, certificate in (
        (server_key, server_certificate),
        (client_key, client_certificate),
    ):
        key_public_bytes = private_key.public_key().public_bytes(
            serialization.Encoding.DER,
            serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        certificate_public_bytes = certificate.public_key().public_bytes(
            serialization.Encoding.DER,
            serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        assert key_public_bytes == certificate_public_bytes

    assert "PRIVATE KEY" not in repr(material)


def test_runtime_tls_material_isolates_execution_attempts() -> None:
    first = issue_runtime_tls_material("attempt-1", lifetime_seconds=300)
    second = issue_runtime_tls_material("attempt-2", lifetime_seconds=300)

    first_ca = x509.load_pem_x509_certificate(first.ca_certificate)
    second_ca = x509.load_pem_x509_certificate(second.ca_certificate)
    first_client = x509.load_pem_x509_certificate(first.client_certificate)
    second_client = x509.load_pem_x509_certificate(second.client_certificate)

    assert first_ca.subject != second_ca.subject
    assert first.ca_certificate != second.ca_certificate
    for client_certificate, ca_certificate in ((second_client, first_ca), (first_client, second_ca)):
        with pytest.raises((InvalidSignature, ValueError)):
            client_certificate.verify_directly_issued_by(ca_certificate)


def test_grpc_listener_rejects_missing_or_foreign_client_certificates() -> None:
    own = issue_runtime_tls_material("attempt-1", lifetime_seconds=300)
    other = issue_runtime_tls_material("attempt-2", lifetime_seconds=300)

    with _mtls_server(own) as port:
        assert (
            _call(
                port,
                root_certificates=own.ca_certificate,
                private_key=own.client_private_key,
                certificate_chain=own.client_certificate,
            )
            == b"ok"
        )

        for private_key, certificate_chain in (
            (None, None),
            (other.client_private_key, other.client_certificate),
        ):
            with pytest.raises(grpc.RpcError) as error:
                _call(
                    port,
                    root_certificates=own.ca_certificate,
                    private_key=private_key,
                    certificate_chain=certificate_chain,
                )
            assert error.value.code() is not grpc.StatusCode.OK


@pytest.mark.parametrize("lifetime_seconds", [0, -1])
def test_issue_runtime_tls_material_rejects_nonpositive_lifetime(lifetime_seconds: int) -> None:
    with pytest.raises(ValueError, match="TLS material lifetime must be positive"):
        issue_runtime_tls_material("attempt-123", lifetime_seconds=lifetime_seconds)
