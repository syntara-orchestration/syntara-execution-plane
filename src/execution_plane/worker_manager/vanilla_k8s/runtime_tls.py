"""Issue per-attempt mutual-TLS material for a Kubernetes workload."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from ipaddress import ip_address

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID, ObjectIdentifier


@dataclass(frozen=True, slots=True)
class RuntimeTlsMaterial:
    """TLS identities for one EP-to-workload gRPC connection."""

    ca_certificate: bytes = field(repr=False)
    server_certificate: bytes = field(repr=False)
    server_private_key: bytes = field(repr=False)
    client_certificate: bytes = field(repr=False)
    client_private_key: bytes = field(repr=False)


def issue_runtime_tls_material(attempt_id: str, *, lifetime_seconds: int) -> RuntimeTlsMaterial:
    """Create a one-attempt CA and mutually authenticated server/client leaves.

    The CA private key is used only to sign the two leaves and is not returned
    or persisted. The workload receives its own certificate/key and the public
    CA certificate; EP retains the client identity and CA certificate.
    """
    if lifetime_seconds < 1:
        message = "TLS material lifetime must be positive"
        raise ValueError(message)

    attempt_hash = hashlib.sha256(attempt_id.encode("utf-8")).hexdigest()[:16]
    # CertificateBuilder accepts naive UTC datetimes. Keep construction in UTC,
    # then drop tzinfo only after converting to the expected representation.
    now = datetime.now(UTC).replace(tzinfo=None)
    not_before = now - timedelta(minutes=5)
    not_after = now + timedelta(seconds=lifetime_seconds)

    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = _name(f"syntara-ep-{attempt_hash}-ca")
    ca_certificate = (
        x509.CertificateBuilder()
        .subject_name(ca_name)
        .issuer_name(ca_name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(not_before)
        .not_valid_after(not_after)
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                # These fields are unset unless key_agreement is true; the installed
                # cryptography type annotations currently omit that allowed None.
                encipher_only=None,  # type: ignore[arg-type]
                decipher_only=None,  # type: ignore[arg-type]
            ),
            critical=True,
        )
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(ca_key.public_key()), critical=False)
        .sign(ca_key, hashes.SHA256())
    )

    server_key, server_certificate = _issue_leaf(
        ca_key,
        ca_certificate,
        common_name=f"syntara-workload-{attempt_hash}",
        not_before=not_before,
        not_after=not_after,
        extended_usage=ExtendedKeyUsageOID.SERVER_AUTH,
        server=True,
    )
    client_key, client_certificate = _issue_leaf(
        ca_key,
        ca_certificate,
        common_name=f"syntara-ep-client-{attempt_hash}",
        not_before=not_before,
        not_after=not_after,
        extended_usage=ExtendedKeyUsageOID.CLIENT_AUTH,
        server=False,
    )

    return RuntimeTlsMaterial(
        ca_certificate=ca_certificate.public_bytes(serialization.Encoding.PEM),
        server_certificate=server_certificate.public_bytes(serialization.Encoding.PEM),
        server_private_key=_private_key_pem(server_key),
        client_certificate=client_certificate.public_bytes(serialization.Encoding.PEM),
        client_private_key=_private_key_pem(client_key),
    )


def _issue_leaf(
    ca_key: rsa.RSAPrivateKey,
    ca_certificate: x509.Certificate,
    *,
    common_name: str,
    not_before: datetime,
    not_after: datetime,
    extended_usage: ObjectIdentifier,
    server: bool,
) -> tuple[rsa.RSAPrivateKey, x509.Certificate]:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    builder = (
        x509.CertificateBuilder()
        .subject_name(_name(common_name))
        .issuer_name(ca_certificate.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(not_before)
        .not_valid_after(not_after)
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=True,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=False,
                crl_sign=False,
                # These fields are unset unless key_agreement is true; the installed
                # cryptography type annotations currently omit that allowed None.
                encipher_only=None,  # type: ignore[arg-type]
                decipher_only=None,  # type: ignore[arg-type]
            ),
            critical=True,
        )
        .add_extension(x509.ExtendedKeyUsage([extended_usage]), critical=False)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()),
            critical=False,
        )
    )
    if server:
        builder = builder.add_extension(
            x509.SubjectAlternativeName([x509.IPAddress(ip_address("127.0.0.1")), x509.DNSName("localhost")]),
            critical=False,
        )
    return key, builder.sign(ca_key, hashes.SHA256())


def _name(common_name: str) -> x509.Name:
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])


def _private_key_pem(key: rsa.RSAPrivateKey) -> bytes:
    return key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
