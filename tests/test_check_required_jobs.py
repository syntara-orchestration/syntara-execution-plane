"""Tests for the composite required-check result validator."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from tools.ci.check_required_jobs import parse_jobs, validate_jobs

REPO_ROOT = Path(__file__).resolve().parents[1]
CI_WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "ci.yml"


def test_parse_jobs_accepts_job_name_and_result_pairs() -> None:
    assert parse_jobs(["lint:success", "konflux:skipped"]) == {
        "lint": "success",
        "konflux": "skipped",
    }


def test_parse_jobs_rejects_malformed_pairs() -> None:
    with pytest.raises(ValueError, match="must use job-name:result"):
        parse_jobs(["lint-success"])


def test_parse_jobs_rejects_duplicate_job_names() -> None:
    with pytest.raises(ValueError, match="duplicate job name"):
        parse_jobs(["lint:success", "lint:success"])


def test_validate_jobs_accepts_success_and_skipped_jobs() -> None:
    assert validate_jobs({"lint": "success", "kind": "skipped"}) == []


def test_validate_jobs_rejects_failures_and_invalid_results() -> None:
    assert validate_jobs({"lint": "failure", "snyk": "cancelled", "changes": ""}) == [
        "lint failed with result 'failure'",
        "snyk failed with result 'cancelled'",
        "changes did not complete successfully (result '')",
    ]


def test_ci_defines_the_execution_plane_required_check() -> None:
    workflow = yaml.safe_load(CI_WORKFLOW_PATH.read_text())
    required_check = workflow["jobs"]["required-checks"]

    assert required_check["name"] == "(Execution Plane) Required Checks)"
    assert required_check["if"] == "always()"
    assert required_check["needs"] == [
        "changes",
        "lint-types-unit",
        "openapi-drift",
        "openapi-breaking-changes",
        "requirements-drift",
        "test-integration-postgres",
        "test-integration-postgres-kind",
        "konflux-backend-gate",
        "konflux-api-tests-gate",
        "shared-checks-gate",
        "snyk-sast",
        "snyk-sca",
    ]


def test_ci_required_check_validates_every_declared_dependency() -> None:
    workflow = yaml.safe_load(CI_WORKFLOW_PATH.read_text())
    required_check = workflow["jobs"]["required-checks"]
    script = required_check["steps"][0]["run"]

    for job_name in required_check["needs"]:
        assert f'"{job_name}:${{{{ needs.{job_name}.result }}}}"' in script
