"""Tests for provisioning runtime TLS through the Kubernetes worker transport."""

from __future__ import annotations

import base64
import threading
from contextlib import AbstractContextManager, nullcontext
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

from kubernetes.client.exceptions import ApiException

from execution_plane.worker_manager.vanilla_k8s import transport
from execution_plane.worker_manager.vanilla_k8s.runtime_tls import RuntimeTlsMaterial
from execution_plane_client.commands.work import WorkloadInvocation


def test_run_job_provisions_tls_secret_and_uses_mutual_tls(monkeypatch) -> None:  # noqa: C901, PLR0915 - fake Kubernetes client setup exercises full transport lifecycle
    material = RuntimeTlsMaterial(
        ca_certificate=b"ca-certificate",
        server_certificate=b"server-certificate",
        server_private_key=b"server-private-key",
        client_certificate=b"client-certificate",
        client_private_key=b"client-private-key",
    )
    monkeypatch.setattr(transport, "issue_runtime_tls_material", lambda *_args, **_kwargs: material)

    api_client = object()

    class FakeApiClient:
        def __init__(self, _config) -> None:
            pass

        def __enter__(self) -> object:
            return api_client

        def __exit__(self, *_args: object) -> None:
            return None

    secret_creations: list[dict] = []
    secret_deletions: list[tuple[str, str]] = []
    pod = SimpleNamespace(
        metadata=SimpleNamespace(
            name="worker-pod",
            owner_references=[SimpleNamespace(uid="job-uid", kind="Job", controller=True)],
        ),
        status=SimpleNamespace(phase="Running", conditions=[], container_statuses=[]),
    )

    class FakeCoreApi:
        pod_list_count = 0

        def create_namespaced_secret(self, namespace: str, body: dict[str, Any], **_kwargs: object) -> None:
            secret_creations.append({"namespace": namespace, "body": body})

        def delete_namespaced_secret(self, name: str, namespace: str, **_kwargs: object) -> None:
            secret_deletions.append((name, namespace))

        def list_namespaced_pod(self, *_args: object, **_kwargs: object) -> SimpleNamespace:
            self.pod_list_count += 1
            return SimpleNamespace(items=[pod] if self.pod_list_count == 1 else [])

        def connect_get_namespaced_pod_portforward(self, *_args: object, **_kwargs: object) -> None:
            return None

    class FakeBatchApi:
        job_body: dict | None = None

        def create_namespaced_job(self, _namespace: str, body: dict[str, Any], **_kwargs: object) -> SimpleNamespace:
            self.job_body = body
            return SimpleNamespace(metadata=SimpleNamespace(uid="job-uid"))

        def delete_namespaced_job(self, *_args: object, **_kwargs: object) -> None:
            return None

        def read_namespaced_job(self, *_args: object, **_kwargs: object) -> None:
            raise ApiException(status=404)

    class FakeNetworkApi:
        def create_namespaced_network_policy(self, *_args: object, **_kwargs: object) -> None:
            return None

        def patch_namespaced_network_policy(self, *_args: object, **_kwargs: object) -> None:
            return None

        def delete_namespaced_network_policy(self, *_args: object, **_kwargs: object) -> None:
            return None

    core_api = FakeCoreApi()
    batch_api = FakeBatchApi()
    monkeypatch.setattr(
        transport, "no_redirect_configuration", lambda: SimpleNamespace(api_key={}, api_key_prefix={}, verify_ssl=True)
    )
    monkeypatch.setattr(transport.client, "ApiClient", FakeApiClient)
    monkeypatch.setattr(transport.client, "CoreV1Api", lambda _client: core_api)
    monkeypatch.setattr(transport.client, "BatchV1Api", lambda _client: batch_api)
    monkeypatch.setattr(transport.client, "NetworkingV1Api", lambda _client: FakeNetworkApi())

    credentials = object()
    tls_credentials = Mock(return_value=credentials)
    monkeypatch.setattr(transport.grpc, "ssl_channel_credentials", tls_credentials)
    channel_calls: list[tuple[str, object]] = []

    def secure_channel(address: str, channel_credentials: object, **_kwargs: object) -> AbstractContextManager[str]:
        channel_calls.append((address, channel_credentials))
        return nullcontext("grpc-channel")

    monkeypatch.setattr(transport.grpc, "secure_channel", secure_channel)

    class FakePortForward:
        closed = False

        def socket(self, _port: int) -> object:
            return object()

        def close(self) -> None:
            self.closed = True

    connection = FakePortForward()
    monkeypatch.setattr(transport, "portforward", lambda *_args, **_kwargs: connection)
    monkeypatch.setattr(transport, "forward_socket", lambda _socket: nullcontext("127.0.0.1:50051"))
    result_frame = {"kind": "result"}
    invoke = Mock(return_value=result_frame)
    monkeypatch.setattr(transport, "invoke", invoke)
    results: list[dict] = []

    result = transport.run_job(
        target={"namespace": "execution", "base_url": "https://cluster.test", "token": "token"},
        image="registry.example/node@sha256:abc",
        invocation=WorkloadInvocation(step_revision_id="script.v1", inputs={}, timeout_seconds=60),
        identity="work-item-id",
        attempt_id="attempt-id",
        startup=30,
        grace=5,
        cancelled=threading.Event(),
        progress=lambda _event: None,
        on_result=results.append,
        on_resource=lambda *_resource: None,
        credential_handler=object(),
        runtime_tls_fs_group=12345,
    )

    assert result is result_frame
    assert results == [result_frame]
    assert tls_credentials.call_args.kwargs == {
        "root_certificates": material.ca_certificate,
        "private_key": material.client_private_key,
        "certificate_chain": material.client_certificate,
    }
    assert channel_calls == [("127.0.0.1:50051", credentials)]
    assert connection.closed

    assert batch_api.job_body is not None
    pod_spec = batch_api.job_body["spec"]["template"]["spec"]
    assert pod_spec["securityContext"]["fsGroup"] == 12345
    secret_volume = next(volume for volume in pod_spec["volumes"] if volume["name"] == "runtime-tls")
    secret_name = secret_volume["secret"]["secretName"]
    assert secret_name.startswith("syntara-runtime-tls-")

    assert len(secret_creations) == 1
    created_secret = secret_creations[0]
    assert created_secret["namespace"] == "execution"
    secret = created_secret["body"]
    assert secret["metadata"]["name"] == secret_name
    assert secret["metadata"]["ownerReferences"][0]["uid"] == "job-uid"
    assert set(secret["data"]) == {"server.crt", "server.key", "client-ca.crt"}
    assert secret["data"]["server.crt"] == base64.b64encode(material.server_certificate).decode()
    assert secret["data"]["server.key"] == base64.b64encode(material.server_private_key).decode()
    assert secret["data"]["client-ca.crt"] == base64.b64encode(material.ca_certificate).decode()
    assert secret_deletions == [(secret_name, "execution")]
