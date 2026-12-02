"""Exercise the SDK's environment-driven runtime server entry point."""

from __future__ import annotations

import importlib.util
import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import grpc
import pytest
from syntara_plugin.runtime import CONTAINER_ABI, ContainerClient, ContainerInvocation, ContainerRemoteError

from execution_plane.worker_manager.vanilla_k8s.runtime_tls import RuntimeTlsMaterial, issue_runtime_tls_material


def _load_worker() -> Any:  # noqa: ANN401
    fixture_path = Path(__file__).parent / "fixtures" / "sdk_script" / "worker.py"
    spec = importlib.util.spec_from_file_location("worker", fixture_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def _write_runtime_files(tmp_path: Path, worker: Any, revision: str) -> tuple[Path, Path, Path]:  # noqa: ANN401
    binding = worker.script_binding()
    runtime_config = tmp_path / "runtime.json"
    runtime_config.write_text(
        json.dumps(
            {
                "abi": CONTAINER_ABI,
                "adapter": {"bindingsFactory": "worker:script_bindings"},
            }
        ),
        encoding="utf-8",
    )
    registration_manifest = tmp_path / "registration-manifest.json"
    resolved_binding = {
        "stepIdentity": binding.descriptor.step_identity,
        "entryPoint": binding.descriptor.installed_entry_point,
        "abi": CONTAINER_ABI,
        "schemaDigests": {
            "input": binding.descriptor.schema_digest("input"),
            "output": binding.descriptor.schema_digest("output"),
        },
    }
    registration_manifest.write_text(
        json.dumps(
            {
                "apiVersion": "syntara.registration/v1alpha1",
                "kind": "RegistrationManifest",
                "plugin_revision_id": "sha256:" + "b" * 64,
                "sdkVersion": "0.1.0",
                "workload": "sdk-runtime-entrypoint-test",
                "steps": {revision: resolved_binding},
            }
        ),
        encoding="utf-8",
    )
    resolved_execution = tmp_path / "resolved-execution.json"
    resolved_execution.write_text(
        json.dumps(
            {
                "bindings": [
                    {
                        "stepRevisionId": revision,
                        "runtimeKind": "custom-runner",
                        **resolved_binding,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    return runtime_config, resolved_execution, registration_manifest


def _write_tls_files(tmp_path: Path) -> tuple[RuntimeTlsMaterial, Path, Path, Path]:
    material = issue_runtime_tls_material("sdk-runtime-entrypoint-test", lifetime_seconds=300)
    server_certificate = tmp_path / "server.crt"
    server_key = tmp_path / "server.key"
    client_ca = tmp_path / "client-ca.crt"
    for path, content in (
        (server_certificate, material.server_certificate),
        (server_key, material.server_private_key),
        (client_ca, material.ca_certificate),
    ):
        path.write_bytes(content)
    return material, server_certificate, server_key, client_ca


def test_sdk_serve_runtime_uses_tls_environment_and_stops_cleanly(tmp_path: Path) -> None:
    worker = _load_worker()
    revision = "sha256:" + "a" * 64
    runtime_config, resolved_execution, registration_manifest = _write_runtime_files(tmp_path, worker, revision)
    material, server_certificate, server_key, client_ca = _write_tls_files(tmp_path)
    repository_root = Path(__file__).parents[1]
    fixture_directory = Path(__file__).parent / "fixtures" / "sdk_script"
    server_env = os.environ.copy()
    server_env.update(
        {
            "PYTHONPATH": os.pathsep.join(
                filter(None, (str(fixture_directory), server_env.get("PYTHONPATH")))
            ),
            "SYNTARA_RUNTIME_CONFIG": str(runtime_config),
            "SYNTARA_RESOLVED_EXECUTION": str(resolved_execution),
            "SYNTARA_REGISTRATION_MANIFEST": str(registration_manifest),
            "SYNTARA_RUNTIME_GRPC_ADDRESS": f"127.0.0.1:{_free_port()}",
            "SYNTARA_RUNTIME_GRPC_TLS_CERT": str(server_certificate),
            "SYNTARA_RUNTIME_GRPC_TLS_KEY": str(server_key),
            "SYNTARA_RUNTIME_GRPC_TLS_CLIENT_CA": str(client_ca),
        }
    )
    address = server_env["SYNTARA_RUNTIME_GRPC_ADDRESS"]
    server = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "from syntara_plugin.runtime.server import main; main()",
        ],
        cwd=repository_root,
        env=server_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    credentials = grpc.ssl_channel_credentials(
        root_certificates=material.ca_certificate,
        private_key=material.client_private_key,
        certificate_chain=material.client_certificate,
    )
    channel = grpc.secure_channel(address, credentials)
    client = ContainerClient(channel)
    try:
        deadline = time.monotonic() + 10
        health: tuple[str, ...] | None = None
        last_error: ContainerRemoteError | None = None
        while time.monotonic() < deadline and server.poll() is None:
            try:
                health = client.health(timeout_seconds=1)
                break
            except ContainerRemoteError as error:
                last_error = error
                time.sleep(0.1)
        assert health == (revision,), f"SDK runtime Health failed: {last_error}"

        result = client.execute(
            ContainerInvocation(
                invocation_id="sdk-runtime-entrypoint-test",
                step_revision_id=revision,
                inputs={"language": "python", "code": "print('served by SDK')"},
                timeout_seconds=10,
            ),
            timeout_seconds=5,
        )
        assert result.output is not None
        assert result.output["stdout"] == "served by SDK\n"
    finally:
        channel.close()
        if server.poll() is None:
            server.send_signal(signal.SIGTERM)
        try:
            server_output, _ = server.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
            server_output, _ = server.communicate(timeout=5)
            pytest.fail(f"SDK serve_runtime did not stop after SIGTERM: {server_output}")
        assert server.returncode == 0, f"SDK serve_runtime exited unexpectedly: {server_output}"
