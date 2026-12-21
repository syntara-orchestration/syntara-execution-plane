"""Credential handling for Kubernetes policy reconciliation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from http import HTTPStatus
from typing import TYPE_CHECKING
from uuid import uuid4

from kubernetes import client
from kubernetes.client.exceptions import ApiException

from execution_plane.models.cluster import Cluster, ClusterStatus
from execution_plane.models.execution_target import BackendType, ExecutionTarget, TargetStatus
from execution_plane.worker_manager.vanilla_k8s.reconciler import _reconcile_target, _target_config
from execution_plane_client.models.execution_target import KubernetesPlacement

if TYPE_CHECKING:
    import pytest


def test_policy_reconciler_uses_the_resolved_cluster_credential() -> None:
    now = datetime.now(UTC)
    cluster = Cluster(
        id=uuid4(),
        name="workers",
        endpoint="https://cluster.example",
        credential_ref=uuid4(),
        status=ClusterStatus.ACTIVE,
        created_by=uuid4(),
        created_at=now,
        updated_by=uuid4(),
        updated_at=now,
    )
    target = ExecutionTarget(
        cluster_id=cluster.id,
        name="default",
        backend_type=BackendType.KUBERNETES,
        endpoint=cluster.endpoint,
        placement=KubernetesPlacement(namespace="execution"),
        credential_ref=uuid4(),
        status=TargetStatus.ACTIVE,
        created_by=uuid4(),
        created_at=now,
        updated_by=uuid4(),
        updated_at=now,
    )

    connection = _target_config(target, cluster, "resolved-token")

    assert connection is not None
    assert connection[0]["token"] == "resolved-token"  # noqa: S105


# ---------------------------------------------------------------------------
# _reconcile_target: aged-workload NetworkPolicy collection.
#
# These behaviours were previously only exercised by the kind integration
# suite, which does not contribute to the CI unit-coverage report. The
# Kubernetes API clients are faked at module level because _reconcile_target
# constructs them internally from a Configuration with no reachable host.


class _Policy:
    def __init__(
        self,
        *,
        name: str,
        age: timedelta,
        work_item_id: str,
        attempt_id: str,
        job_uid_annotation: str | None = None,
    ) -> None:
        self.metadata = client.V1ObjectMeta(
            name=name,
            creation_timestamp=datetime.now(UTC) - age,
            labels={
                "app.kubernetes.io/managed-by": "execution-plane",
                "execution-plane.syntara.io/work-item": work_item_id,
                "execution-plane.syntara.io/attempt": attempt_id,
            },
            annotations={"execution-plane.syntara.io/job-uid": job_uid_annotation} if job_uid_annotation else {},
        )


class _Job:
    """A Job as the reconciler reads it: metadata.uid only."""

    def __init__(self, uid: str) -> None:
        self.metadata = client.V1ObjectMeta(uid=uid)


class _FakeNetworkingApi:
    """NetworkPolicy list/delete as recorded by the fakes."""

    def __init__(self, policies: list[_Policy]) -> None:
        self._policies = policies
        self.deleted: list[str] = []

    def list_namespaced_network_policy(
        self, namespace: str, *, label_selector: str | None = None, _request_timeout: int | None = None
    ) -> client.V1NetworkPolicyList:  # type: ignore[return]
        # kubernetes 37 validates items as V1NetworkPolicy with Pydantic — the tests
        # use lightweight _Policy fakes that only provide metadata. Return a simple
        # namespace object with an .items attribute instead of constructing the real
        # V1NetworkPolicyList, which the reconciler only uses as a container.
        class _List:
            def __init__(self, items: list[_Policy]) -> None:
                self.items = items

        return _List(self._policies)  # type: ignore[return-value]

    def delete_namespaced_network_policy(self, name: str, namespace: str, _request_timeout: int | None = None) -> None:
        self.deleted.append(name)


class _FakeBatchApi:
    """Job reads, resolved from a fixed map or a canned exception."""

    def __init__(self, jobs: dict[str, _Job | ApiException]) -> None:
        self._jobs = jobs

    def read_namespaced_job(self, name: str, namespace: str, _request_timeout: int | None = None) -> _Job:
        entry = self._jobs.get(name, ApiException(status=HTTPStatus.NOT_FOUND, reason="Not Found"))
        if isinstance(entry, ApiException):
            raise entry
        return entry


class _FakePodApi:
    """Pod listings keyed by the job-name label selector."""

    def __init__(self, pods_by_job: dict[str, list[object]]) -> None:
        self._pods_by_job = pods_by_job

    def list_namespaced_pod(
        self, namespace: str, *, label_selector: str | None = None, _request_timeout: int | None = None
    ) -> client.V1PodList:  # type: ignore[return]
        job_name = label_selector.split("=", 1)[1] if label_selector else ""

        class _PodList:
            def __init__(self, items: list[object]) -> None:
                self.items = items

        return _PodList(self._pods_by_job.get(job_name, []))  # type: ignore[return-value]


def _install_apis(
    monkeypatch: pytest.MonkeyPatch,
    *,
    policies: list[_Policy],
    jobs: dict[str, _Job | ApiException],
    pods_by_job: dict[str, list[object]],
) -> _FakeNetworkingApi:
    """Fake the three client classes on the kubernetes.client module."""
    network_api = _FakeNetworkingApi(policies)
    batch_api = _FakeBatchApi(jobs)
    pod_api = _FakePodApi(pods_by_job)
    monkeypatch.setattr(client, "NetworkingV1Api", lambda _api_client: network_api)
    monkeypatch.setattr(client, "BatchV1Api", lambda _api_client: batch_api)
    monkeypatch.setattr(client, "CoreV1Api", lambda _api_client: pod_api)
    return network_api


def _config_values() -> dict[str, str]:
    return {"base_url": "https://cluster.example", "token": "token", "ca_certificate": ""}


def _aged_policy(name: str, work_item_id: str) -> _Policy:
    return _Policy(
        name=name,
        age=timedelta(minutes=_ORPHAN_GRACE_MINUTES + 5),
        work_item_id=work_item_id,
        attempt_id=f"{work_item_id}-{CLAIM_GENERATION}",
    )


_ORPHAN_GRACE_MINUTES = 15
CLAIM_GENERATION = 2


class TestReconcileTargetCollectsAgedPolicies:
    """Aged, fully-gone workloads are collected — under both name prefixes."""

    def test_deletes_old_prefix_policy_after_job_and_pods_are_gone(self, monkeypatch) -> None:
        """Pre-rename `syntara-node-` policies must stay collectable after the ep- rename."""
        item_id = str(uuid4())
        network_api = _install_apis(
            monkeypatch,
            policies=[_aged_policy(f"syntara-node-{item_id[:8]}-network", item_id)],
            jobs={},
            pods_by_job={},
        )
        policy_name = f"syntara-node-{item_id[:8]}-network"

        removed = _reconcile_target(_config_values(), "execution")

        assert network_api.deleted == [policy_name]
        assert [(r[1], r[2]) for r in removed] == [(f"syntara-node-{item_id[:8]}", CLAIM_GENERATION)]

    def test_deletes_new_prefix_policy(self, monkeypatch) -> None:
        item_id = str(uuid4())
        network_api = _install_apis(
            monkeypatch,
            policies=[_aged_policy(f"ep-node-{item_id[:8]}-network", item_id)],
            jobs={},
            pods_by_job={},
        )

        removed = _reconcile_target(_config_values(), "execution")

        assert network_api.deleted == [f"ep-node-{item_id[:8]}-network"]
        assert removed == [(item_id, f"ep-node-{item_id[:8]}", CLAIM_GENERATION)]


class TestReconcileTargetLeavesActiveResources:
    """Everything that is still in use, too young, or not ours is left alone."""

    def test_leaves_foreign_prefix_policy(self, monkeypatch) -> None:
        network_api = _install_apis(
            monkeypatch,
            policies=[
                _aged_policy("customer-ingress-network", str(uuid4())),
            ],
            jobs={},
            pods_by_job={},
        )

        removed = _reconcile_target(_config_values(), "execution")

        assert network_api.deleted == []
        assert removed == []

    def test_leaves_young_policy(self, monkeypatch) -> None:
        item_id = str(uuid4())
        network_api = _install_apis(
            monkeypatch,
            policies=[
                _Policy(
                    name=f"ep-node-{item_id[:8]}-network",
                    age=timedelta(minutes=2),
                    work_item_id=item_id,
                    attempt_id=f"{item_id}-{CLAIM_GENERATION}",
                ),
            ],
            jobs={},
            pods_by_job={},
        )

        removed = _reconcile_target(_config_values(), "execution")

        assert network_api.deleted == []
        assert removed == []

    def test_leaves_policy_with_unparseable_work_item_id(self, monkeypatch) -> None:
        network_api = _install_apis(
            monkeypatch,
            policies=[_aged_policy("ep-node-abc123-network", "not-a-uuid")],
            jobs={},
            pods_by_job={},
        )

        removed = _reconcile_target(_config_values(), "execution")

        assert network_api.deleted == []
        assert removed == []

    def test_leaves_policy_whose_attempt_generation_mismatches(self, monkeypatch) -> None:
        item_id = str(uuid4())
        other_id = str(uuid4())
        network_api = _install_apis(
            monkeypatch,
            policies=[
                # Attempt id carries a different work item's prefix: the
                # generation guard must reject it before any deletion.
                _Policy(
                    name=f"ep-node-{item_id[:8]}-network",
                    age=timedelta(minutes=_ORPHAN_GRACE_MINUTES + 5),
                    work_item_id=item_id,
                    attempt_id=f"{other_id}-{CLAIM_GENERATION}",
                ),
            ],
            jobs={},
            pods_by_job={},
        )

        removed = _reconcile_target(_config_values(), "execution")

        assert network_api.deleted == []
        assert removed == []

    def test_leaves_policy_with_zero_generation(self, monkeypatch) -> None:
        item_id = str(uuid4())
        network_api = _install_apis(
            monkeypatch,
            policies=[
                _Policy(
                    name=f"ep-node-{item_id[:8]}-network",
                    age=timedelta(minutes=_ORPHAN_GRACE_MINUTES + 5),
                    work_item_id=item_id,
                    attempt_id=f"{item_id}-0",
                ),
            ],
            jobs={},
            pods_by_job={},
        )

        removed = _reconcile_target(_config_values(), "execution")

        assert network_api.deleted == []
        assert removed == []

    def test_leaves_policy_while_job_still_exists(self, monkeypatch) -> None:
        item_id = str(uuid4())
        job_name = f"ep-node-{item_id[:8]}"
        network_api = _install_apis(
            monkeypatch,
            policies=[_aged_policy(f"{job_name}-network", item_id)],
            jobs={job_name: _Job(uid="job-uid-1")},
            pods_by_job={},
        )

        removed = _reconcile_target(_config_values(), "execution")

        assert network_api.deleted == []
        assert removed == []

    def test_leaves_policy_when_job_was_recreated_with_new_uid(self, monkeypatch) -> None:
        """The policy annotation (old uid) differs from the live Job → recreated Job protection."""
        item_id = str(uuid4())
        job_name = f"ep-node-{item_id[:8]}"
        network_api = _install_apis(
            monkeypatch,
            policies=[
                _Policy(
                    name=f"{job_name}-network",
                    age=timedelta(minutes=_ORPHAN_GRACE_MINUTES + 5),
                    work_item_id=item_id,
                    attempt_id=f"{item_id}-{CLAIM_GENERATION}",
                    job_uid_annotation="old-uid",
                ),
            ],
            jobs={job_name: _Job(uid="new-uid")},
            pods_by_job={},
        )

        removed = _reconcile_target(_config_values(), "execution")

        assert network_api.deleted == []
        assert removed == []

    def test_leaves_policy_while_matching_pod_remains(self, monkeypatch) -> None:
        item_id = str(uuid4())
        job_name = f"syntara-node-{item_id[:8]}"
        network_api = _install_apis(
            monkeypatch,
            policies=[_aged_policy(f"{job_name}-network", item_id)],
            jobs={},
            pods_by_job={job_name: [object()]},
        )

        removed = _reconcile_target(_config_values(), "execution")

        assert network_api.deleted == []
        assert removed == []

    def test_leaves_policy_when_job_read_fails_beyond_not_found(self, monkeypatch) -> None:
        item_id = str(uuid4())
        job_name = f"ep-node-{item_id[:8]}"
        network_api = _install_apis(
            monkeypatch,
            policies=[_aged_policy(f"{job_name}-network", item_id)],
            jobs={job_name: ApiException(status=HTTPStatus.FORBIDDEN, reason="Forbidden")},
            pods_by_job={},
        )

        removed = _reconcile_target(_config_values(), "execution")

        assert network_api.deleted == []
        assert removed == []

    def test_leaves_policy_without_metadata(self, monkeypatch) -> None:
        blank = client.V1NetworkPolicy()
        network_api = _install_apis(
            monkeypatch,
            policies=[blank],  # type: ignore[list-item]
            jobs={},
            pods_by_job={},
        )

        removed = _reconcile_target(_config_values(), "execution")

        assert network_api.deleted == []
        assert removed == []
