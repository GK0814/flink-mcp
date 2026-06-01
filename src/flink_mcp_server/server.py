from __future__ import annotations

import asyncio
import time
from typing import Any, Literal

from mcp.server.fastmcp import FastMCP

from .client import (
    FAILED_JOB_STATES,
    TERMINAL_JOB_STATES,
    FlinkRestClient,
    FlinkRestError,
    classify_job_state,
    extract_exception_entries,
    failed_vertices,
    latest_checkpoint_failure,
    summarize_job,
)


mcp = FastMCP(
    "flink-mcp-server",
    instructions=(
        "Read-only tools for monitoring Apache Flink jobs through the Flink REST API. "
        "Use these tools after DolphinScheduler submits a Flink workflow to check job state, "
        "wait for running or terminal states, and inspect exceptions before editing Flink SQL."
    ),
    log_level="ERROR",
)


def _client() -> FlinkRestClient:
    return FlinkRestClient()


def _error_payload(error: Exception) -> dict[str, Any]:
    return {"ok": False, "error": type(error).__name__, "message": str(error)}


@mcp.tool()
async def check_flink_connection(base_url: str | None = None) -> dict[str, Any]:
    """Check whether the Flink JobManager REST API is reachable."""
    try:
        overview = await _client().get("/overview", base_url=base_url)
        config = await _client().get("/config", base_url=base_url)
        return {
            "ok": True,
            "base_url": base_url,
            "overview": overview,
            "flink_version": _extract_flink_version(config),
        }
    except Exception as exc:
        return _error_payload(exc)


@mcp.tool()
async def list_flink_jobs(
    state: str | None = None,
    name_contains: str | None = None,
    max_jobs: int = 50,
    include_raw: bool = False,
    base_url: str | None = None,
) -> dict[str, Any]:
    """List Flink jobs from /jobs/overview with optional state/name filters."""
    try:
        response = await _client().get("/jobs/overview", base_url=base_url)
        jobs = response.get("jobs", []) if isinstance(response, dict) else []
        filtered = _filter_jobs(jobs, state=state, name_contains=name_contains)
        filtered = sorted(filtered, key=lambda item: item.get("start-time", 0), reverse=True)[:max_jobs]
        summarized = [summarize_job(job) for job in filtered]
        return {
            "ok": True,
            "count": len(summarized),
            "jobs": summarized,
            "raw_jobs": filtered if include_raw else None,
        }
    except Exception as exc:
        return _error_payload(exc)


@mcp.tool()
async def find_flink_job(
    job_id: str | None = None,
    name_contains: str | None = None,
    state: str | None = None,
    latest: bool = True,
    base_url: str | None = None,
) -> dict[str, Any]:
    """Find a Flink job by job id or fuzzy name match, returning the newest match by default."""
    try:
        if job_id:
            details = await _client().get(f"/jobs/{job_id}", base_url=base_url)
            if not isinstance(details, dict):
                return {"ok": False, "error": "UnexpectedResponse", "message": "Job details response is not an object"}
            return {"ok": True, "match": summarize_job(details), "raw": details}

        response = await _client().get("/jobs/overview", base_url=base_url)
        jobs = response.get("jobs", []) if isinstance(response, dict) else []
        matches = _filter_jobs(jobs, state=state, name_contains=name_contains)
        matches = sorted(matches, key=lambda item: item.get("start-time", 0), reverse=latest)
        return {
            "ok": True,
            "count": len(matches),
            "match": summarize_job(matches[0]) if matches else None,
            "matches": [summarize_job(job) for job in matches[:10]],
        }
    except Exception as exc:
        return _error_payload(exc)


@mcp.tool()
async def get_flink_job_status(job_id: str, include_exceptions_on_failure: bool = True, base_url: str | None = None) -> dict[str, Any]:
    """Get current job status and normalized success/running/failed/terminal flags."""
    try:
        status_response = await _client().get(f"/jobs/{job_id}/status", base_url=base_url)
        status = status_response.get("status") if isinstance(status_response, dict) else None
        details = await _client().get(f"/jobs/{job_id}", base_url=base_url)
        summary = summarize_job(details) if isinstance(details, dict) else {"job_id": job_id}
        summary["classification"] = classify_job_state(status or summary.get("state"))

        result: dict[str, Any] = {"ok": True, "job": summary, "status_response": status_response}
        if include_exceptions_on_failure and summary["classification"]["failed"]:
            exceptions = await _client().get(f"/jobs/{job_id}/exceptions", {"maxExceptions": 5}, base_url=base_url)
            if isinstance(exceptions, dict):
                result["exceptions"] = extract_exception_entries(exceptions)
        return result
    except Exception as exc:
        return _error_payload(exc)


@mcp.tool()
async def get_flink_job_exceptions(
    job_id: str,
    max_exceptions: int = 10,
    failure_label_filter: list[str] | None = None,
    max_stacktrace_chars: int = 12000,
    include_raw: bool = False,
    base_url: str | None = None,
) -> dict[str, Any]:
    """Get recent exceptions for a Flink job, including root and concurrent exceptions."""
    try:
        response = await _client().get(
            f"/jobs/{job_id}/exceptions",
            {"maxExceptions": max_exceptions, "failureLabelFilter": failure_label_filter},
            base_url=base_url,
        )
        if not isinstance(response, dict):
            return {"ok": False, "error": "UnexpectedResponse", "message": "Exceptions response is not an object"}
        return {
            "ok": True,
            "job_id": job_id,
            "exceptions": extract_exception_entries(response, max_stacktrace_chars=max_stacktrace_chars),
            "truncated": (response.get("exceptionHistory") or {}).get("truncated", response.get("truncated")),
            "raw": response if include_raw else None,
        }
    except Exception as exc:
        return _error_payload(exc)


@mcp.tool()
async def diagnose_flink_job(
    job_id: str,
    max_exceptions: int = 10,
    failure_label_filter: list[str] | None = None,
    max_stacktrace_chars: int = 12000,
    base_url: str | None = None,
) -> dict[str, Any]:
    """Collect job details, failed vertices, exceptions, and checkpoint failure hints for diagnosis."""
    try:
        client = _client()
        details, exceptions, checkpoints, execution_result, log_url = await asyncio.gather(
            client.get(f"/jobs/{job_id}", base_url=base_url),
            client.get(
                f"/jobs/{job_id}/exceptions",
                {"maxExceptions": max_exceptions, "failureLabelFilter": failure_label_filter},
                base_url=base_url,
            ),
            client.get(f"/jobs/{job_id}/checkpoints", base_url=base_url),
            client.get(f"/jobs/{job_id}/execution-result", base_url=base_url),
            client.get(f"/jobs/{job_id}/jobmanager/log-url", base_url=base_url),
            return_exceptions=True,
        )

        result: dict[str, Any] = {"ok": True, "job_id": job_id}
        if isinstance(details, Exception):
            result["details_error"] = _error_payload(details)
        elif isinstance(details, dict):
            result["job"] = summarize_job(details)
            result["failed_vertices"] = failed_vertices(details)

        if isinstance(exceptions, Exception):
            result["exceptions_error"] = _error_payload(exceptions)
        elif isinstance(exceptions, dict):
            result["exceptions"] = extract_exception_entries(
                exceptions,
                max_stacktrace_chars=max_stacktrace_chars,
            )

        if isinstance(checkpoints, Exception):
            result["checkpoints_error"] = _error_payload(checkpoints)
        elif isinstance(checkpoints, dict):
            result["checkpoint_counts"] = checkpoints.get("counts")
            result["latest_checkpoint_failure"] = latest_checkpoint_failure(checkpoints)

        if isinstance(execution_result, Exception):
            result["execution_result_error"] = _error_payload(execution_result)
        else:
            result["execution_result"] = execution_result

        if isinstance(log_url, Exception):
            result["jobmanager_log_url_error"] = _error_payload(log_url)
        else:
            result["jobmanager_log_url"] = log_url

        result["likely_failed"] = _likely_failed(result)
        return result
    except Exception as exc:
        return _error_payload(exc)


@mcp.tool()
async def get_flink_job_execution_result(job_id: str, base_url: str | None = None) -> dict[str, Any]:
    """Get Flink 1.19 job execution result from /jobs/:jobid/execution-result."""
    try:
        response = await _client().get(f"/jobs/{job_id}/execution-result", base_url=base_url)
        return {"ok": True, "job_id": job_id, "execution_result": response}
    except Exception as exc:
        return _error_payload(exc)


@mcp.tool()
async def get_flink_jobmanager_log_url(job_id: str, base_url: str | None = None) -> dict[str, Any]:
    """Get the JobManager log URL for a Flink job when the cluster exposes it."""
    try:
        response = await _client().get(f"/jobs/{job_id}/jobmanager/log-url", base_url=base_url)
        return {"ok": True, "job_id": job_id, "jobmanager_log_url": response}
    except Exception as exc:
        return _error_payload(exc)


@mcp.tool()
async def wait_for_flink_job(
    job_id: str,
    desired_state: Literal["RUNNING", "FINISHED", "TERMINAL"] = "TERMINAL",
    timeout_seconds: int = 300,
    poll_interval_seconds: int = 5,
    include_diagnosis_on_failure: bool = True,
    base_url: str | None = None,
) -> dict[str, Any]:
    """Poll a Flink job until it reaches RUNNING, FINISHED, any terminal state, or timeout."""
    deadline = time.monotonic() + timeout_seconds
    observations: list[dict[str, Any]] = []

    try:
        while True:
            status_response = await _client().get(f"/jobs/{job_id}/status", base_url=base_url)
            status = status_response.get("status") if isinstance(status_response, dict) else None
            classification = classify_job_state(status)
            observation = {"state": status, "classification": classification, "checked_at_epoch_seconds": int(time.time())}
            observations.append(observation)

            if _desired_state_reached(status, desired_state) or classification["terminal"] or time.monotonic() >= deadline:
                details = await _client().get(f"/jobs/{job_id}", base_url=base_url)
                result: dict[str, Any] = {
                    "ok": True,
                    "desired_state": desired_state,
                    "reached_desired_state": _desired_state_reached(status, desired_state),
                    "timed_out": time.monotonic() >= deadline and not _desired_state_reached(status, desired_state),
                    "job": summarize_job(details) if isinstance(details, dict) else {"job_id": job_id, "state": status},
                    "observations": observations,
                }
                if include_diagnosis_on_failure and status in FAILED_JOB_STATES:
                    result["diagnosis"] = await diagnose_flink_job(job_id, base_url=base_url)
                return result

            await asyncio.sleep(max(1, poll_interval_seconds))
    except Exception as exc:
        return _error_payload(exc)


@mcp.tool()
async def flink_rest_get(endpoint: str, params: dict[str, Any] | None = None, base_url: str | None = None) -> dict[str, Any]:
    """Run a read-only GET request against a relative Flink REST endpoint."""
    try:
        response = await _client().get(endpoint, params=params, base_url=base_url)
        return {"ok": True, "endpoint": endpoint, "response": response}
    except Exception as exc:
        return _error_payload(exc)


def _filter_jobs(jobs: list[Any], state: str | None = None, name_contains: str | None = None) -> list[dict[str, Any]]:
    state_upper = state.upper() if state else None
    name_part = name_contains.lower() if name_contains else None
    filtered: list[dict[str, Any]] = []
    for job in jobs:
        if not isinstance(job, dict):
            continue
        job_state = job.get("state") or job.get("status")
        if state_upper and job_state != state_upper:
            continue
        job_name = str(job.get("name") or "")
        if name_part and name_part not in job_name.lower():
            continue
        filtered.append(job)
    return filtered


def _desired_state_reached(state: str | None, desired_state: str) -> bool:
    if desired_state == "TERMINAL":
        return state in TERMINAL_JOB_STATES
    return state == desired_state


def _extract_flink_version(config: Any) -> str | None:
    if not isinstance(config, dict):
        return None
    flink_version = config.get("flink-version")
    if flink_version:
        return str(flink_version)
    for item in config.get("flink-conf", []):
        if isinstance(item, dict) and item.get("key") == "flink-version":
            return str(item.get("value"))
    return None


def _likely_failed(result: dict[str, Any]) -> bool:
    job = result.get("job") or {}
    classification = job.get("classification") or {}
    return bool(
        classification.get("failed")
        or result.get("failed_vertices")
        or result.get("exceptions")
        or result.get("latest_checkpoint_failure")
    )


def main() -> None:
    try:
        mcp.run(transport="stdio")
    except FlinkRestError:
        raise


if __name__ == "__main__":
    main()
