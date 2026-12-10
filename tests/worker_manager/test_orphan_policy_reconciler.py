"""Tests for orphaned NetworkPolicy reconciliation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from kubernetes import client
from kubernetes.client.exceptions import ApiException
from structlog.testing import capture_logs

from execution_plane.worker_manager.vanilla_k8s import reconciler

_WORK_ITEM_ID = UUID("00000000-0000-0000-0000-000000000001")


def _policy() -> client.V1NetworkPolicy:
    work_item_id = str(_WORK_ITEM_ID)
    return client.V1NetworkPolicy(
        metadata=client.V1ObjectMeta(
            name=f"syntara-node-{work_item_id}-network",
            labels={
                "app.kubernetes.io/managed-by": "execution-plane",
                "execution-plane.syntara.io/work-item": work_item_id,
                "execution-plane.syntara.io/attempt": f"{work_item_id}-1",
            },
            creation_timestamp=datetime.now(UTC) - timedelta(minutes=11),
        )
    )


def _install_apis(monkeypatch: pytest.MonkeyPatch, *, job_status: int, config_status: int) -> None:
    class NetworkingAPI:
        def __init__(self, _api_client: object) -> None:
            pass

        def list_namespaced_network_policy(self, *_args: object, **_kwargs: object) -> client.V1NetworkPolicyList:
            return client.V1NetworkPolicyList(items=[_policy()])

        def delete_namespaced_network_policy(self, *_args: object, **_kwargs: object) -> None:
            message = "NetworkPolicy must not be deleted"
            raise AssertionError(message)

    class BatchAPI:
        def __init__(self, _api_client: object) -> None:
            pass

        def read_namespaced_job(self, *_args: object, **_kwargs: object) -> client.V1Job:
            raise ApiException(status=job_status)

    class CoreAPI:
        def __init__(self, _api_client: object) -> None:
            pass

        def list_namespaced_pod(self, *_args: object, **_kwargs: object) -> client.V1PodList:
            return client.V1PodList(items=[])

        def read_namespaced_config_map(self, *_args: object, **_kwargs: object) -> client.V1ConfigMap:
            raise ApiException(status=config_status)

        def delete_namespaced_config_map(self, *_args: object, **_kwargs: object) -> None:
            message = "ConfigMap must not be deleted"
            raise AssertionError(message)

    monkeypatch.setattr(reconciler.client, "NetworkingV1Api", NetworkingAPI)
    monkeypatch.setattr(reconciler.client, "BatchV1Api", BatchAPI)
    monkeypatch.setattr(reconciler.client, "CoreV1Api", CoreAPI)


@pytest.mark.parametrize("read", ["job", "config_map"])
def test_non_404_read_errors_are_logged_and_cleanup_is_deferred(
    monkeypatch: pytest.MonkeyPatch,
    *,
    read: str,
) -> None:
    _install_apis(
        monkeypatch,
        job_status=403 if read == "job" else 404,
        config_status=403 if read == "config_map" else 404,
    )
    config = {"base_url": "https://kubernetes.test", "token": "token", "ca_certificate": ""}

    with capture_logs() as logs:
        removed = reconciler._reconcile_target(config, "workloads")

    assert removed == []
    (entry,) = logs
    assert entry["event"] == (
        "Kubernetes Job read failed while reconciling orphaned NetworkPolicy"
        if read == "job"
        else "Resolved execution ConfigMap read failed while reconciling orphaned NetworkPolicy"
    )
    assert entry["log_level"] == "warning"
    assert entry["namespace"] == "workloads"
    assert entry["policy"] == "syntara-node-00000000-0000-0000-0000-000000000001-network"
    assert entry["http_status"] == 403
    assert entry["error_type"] == "ApiException"
