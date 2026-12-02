"""Workload lifecycle and network policy settings."""

from __future__ import annotations

import ipaddress
import re
from typing import Annotated

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings

_KUBERNETES_NAMESPACE = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
_MAX_KUBERNETES_NAMESPACE_LENGTH = 63
_RuntimeTlsFsGroup = Annotated[int, Field(ge=1, le=2_147_483_647)]


class NodeLifecycleSettings(BaseSettings):
    """Default Kubernetes Job lifecycle settings."""

    node_startup_seconds: int = Field(default=120, validation_alias="EP_NODE_STARTUP_SECONDS", ge=1)
    node_grace_seconds: int = Field(default=30, validation_alias="EP_NODE_GRACE_SECONDS", ge=1)
    runtime_tls_fs_group: int = Field(
        default=65532,
        validation_alias="EP_RUNTIME_TLS_FS_GROUP",
        ge=1,
        le=2_147_483_647,
    )
    runtime_tls_fs_groups: dict[str, _RuntimeTlsFsGroup] = Field(
        default_factory=dict,
        validation_alias="EP_RUNTIME_TLS_FS_GROUPS",
    )

    @field_validator("runtime_tls_fs_groups")
    @classmethod
    def validate_runtime_tls_fs_group_namespaces(cls, values: dict[str, int]) -> dict[str, int]:
        """Require namespace keys to use Kubernetes namespace syntax."""
        for namespace in values:
            if len(namespace) > _MAX_KUBERNETES_NAMESPACE_LENGTH or not _KUBERNETES_NAMESPACE.fullmatch(namespace):
                message = "EP_RUNTIME_TLS_FS_GROUPS keys must be Kubernetes namespaces"
                raise ValueError(message)
        return values

    def runtime_tls_fs_group_for_namespace(self, namespace: str) -> int:
        """Select a namespace override, falling back to the worker-wide value."""
        return self.runtime_tls_fs_groups.get(namespace, self.runtime_tls_fs_group)


class WorkloadEgressSettings(BaseSettings):
    """Workload egress allow and deny ranges."""

    workload_allowed_egress_cidrs: list[str] = Field(
        default_factory=list,
        validation_alias="EP_WORKLOAD_ALLOWED_EGRESS_CIDRS",
    )
    workload_forbidden_egress_cidrs: list[str] = Field(
        default_factory=list,
        validation_alias="EP_WORKLOAD_FORBIDDEN_EGRESS_CIDRS",
    )

    @model_validator(mode="after")
    def validate_workload_network_ranges(self) -> WorkloadEgressSettings:
        """Require explicit denies when a broad workload egress range is allowed."""
        allowed_networks = [ipaddress.ip_network(value, strict=False) for value in self.workload_allowed_egress_cidrs]
        forbidden_networks = [
            ipaddress.ip_network(value, strict=False) for value in self.workload_forbidden_egress_cidrs
        ]
        if allowed_networks and not forbidden_networks:
            msg = "EP_WORKLOAD_FORBIDDEN_EGRESS_CIDRS is required when workload egress is allowed"
            raise ValueError(msg)
        for network in allowed_networks:
            for denied in forbidden_networks:
                if isinstance(network, ipaddress.IPv4Network):
                    if not isinstance(denied, ipaddress.IPv4Network):
                        continue
                    partial_overlap = network.overlaps(denied) and not denied.subnet_of(network)
                else:
                    if not isinstance(denied, ipaddress.IPv6Network):
                        continue
                    partial_overlap = network.overlaps(denied) and not denied.subnet_of(network)
                if partial_overlap:
                    msg = f"Forbidden egress range {denied} must be contained by allowed range {network}"
                    raise ValueError(msg)
        return self
