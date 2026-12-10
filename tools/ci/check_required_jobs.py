"""Validate the full result set consumed by the composite required check."""

from __future__ import annotations

import argparse
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence


def parse_jobs(job_results: Sequence[str]) -> dict[str, str]:
    """Parse ``job-name:result`` arguments into a result mapping."""
    parsed: dict[str, str] = {}
    for job_result in job_results:
        job_name, separator, result = job_result.rpartition(":")
        if not separator or not job_name or not result:
            message = f"job result {job_result!r} must use job-name:result"
            raise ValueError(message)
        if job_name in parsed:
            message = f"duplicate job name {job_name!r}"
            raise ValueError(message)
        parsed[job_name] = result
    return parsed


def validate_jobs(job_results: Mapping[str, str]) -> list[str]:
    """Return actionable errors for any job result outside the allowed set."""
    allowed = {"success", "skipped"}
    completion_results = {"success", "skipped", "failure", "cancelled"}
    errors: list[str] = []
    for job_name, result in job_results.items():
        if result not in completion_results:
            errors.append(f"{job_name} did not complete successfully (result {result!r})")
        elif result not in allowed:
            errors.append(f"{job_name} failed with result {result!r}")
    return errors


def main() -> int:
    """Parse and validate command-line job results."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job_results", nargs="+", help="job results in job-name:result form")
    arguments = parser.parse_args()
    try:
        parsed_results = parse_jobs(arguments.job_results)
    except ValueError as error:
        print(f"::error::{error}")
        return 1
    errors = validate_jobs(parsed_results)
    for job_name, result in parsed_results.items():
        print(f"{job_name}: {result}")
    for error in errors:
        print(f"::error::{error}")
    if errors:
        return 1
    print("All required checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
