"""Tests for per-attempt runtime gRPC TLS identities."""

from __future__ import annotations

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID

from execution_plane.worker_manager.vanilla_k8s.runtime_tls import issue_runtime_tls_material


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


@pytest.mark.parametrize("lifetime_seconds", [0, -1])
def test_issue_runtime_tls_material_rejects_nonpositive_lifetime(lifetime_seconds: int) -> None:
    with pytest.raises(ValueError, match="TLS material lifetime must be positive"):
        issue_runtime_tls_material("attempt-123", lifetime_seconds=lifetime_seconds)
