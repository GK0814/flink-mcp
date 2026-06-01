from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import httpx


TERMINAL_JOB_STATES = {"FINISHED", "FAILED", "CANCELED", "SUSPENDED"}
FAILED_JOB_STATES = {"FAILED", "FAILING", "CANCELED", "CANCELLING", "SUSPENDED"}
RUNNING_JOB_STATES = {"RUNNING", "RESTARTING", "RECONCILING"}
PENDING_JOB_STATES = {"INITIALIZING", "CREATED"}


class FlinkRestError(RuntimeError):
    """Raised when Flink REST API requests fail."""


@dataclass(frozen=True)
class FlinkRestConfig:
    urls: tuple[str, ...]
    timeout_seconds: float = 10.0
    bearer_token: str | None = None
    username: str | None = None
    password: str | None = None
    headers: dict[str, str] | None = None

    @classmethod
    def from_env(cls) -> "FlinkRestConfig":
        urls_value = os.getenv("FLINK_REST_URLS") or os.getenv("FLINK_REST_URL") or "http://localhost:8081"
        urls = tuple(_normalize_base_url(item) for item in urls_value.split(",") if item.strip())
        timeout = float(os.getenv("FLINK_REST_TIMEOUT_SECONDS", "10"))
        headers = _load_headers(os.getenv("FLINK_REST_HEADERS_JSON"))
        return cls(
            urls=urls,
            timeout_seconds=timeout,
            bearer_token=os.getenv("FLINK_REST_BEARER_TOKEN") or None,
            username=os.getenv("FLINK_REST_USERNAME") or None,
            password=os.getenv("FLINK_REST_PASSWORD") or None,
            headers=headers,
        )


def _normalize_base_url(url: str) -> str:
    url = url.strip().rstrip("/")
    if not url:
        raise ValueError("Flink REST URL cannot be empty")
    if "://" not in url:
        url = f"http://{url}"
    return url


def _load_headers(value: str | None) -> dict[str, str] | None:
    if not value:
        return None
    parsed = json.loads(value)
    if not isinstance(parsed, dict):
        raise ValueError("FLINK_REST_HEADERS_JSON must be a JSON object")
    return {str(key): str(item) for key, item in parsed.items()}


def _safe_path(path: str) -> str:
    parsed = urlsplit(path)
    if parsed.scheme or parsed.netloc:
        raise ValueError("endpoint must be a relative Flink REST path, not an absolute URL")
    cleaned = parsed.path.strip()
    if not cleaned:
        raise ValueError("endpoint cannot be empty")
    if ".." in cleaned.split("/"):
        raise ValueError("endpoint cannot contain '..'")
    return "/" + cleaned.lstrip("/")


def classify_job_state(state: str | None) -> dict[str, bool | str | None]:
    normalized = state.upper() if state else None
    return {
        "state": normalized,
        "submitted": normalized is not None,
        "running": normalized in RUNNING_JOB_STATES,
        "success": normalized == "FINISHED",
        "failed": normalized in FAILED_JOB_STATES,
        "terminal": normalized in TERMINAL_JOB_STATES,
    }


def unix_ms_to_iso(value: Any) -> str | None:
    if not isinstance(value, int) or value <= 0:
        return None
    return time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(value / 1000))


class FlinkRestClient:
    def __init__(self, config: FlinkRestConfig | None = None) -> None:
        self.config = config or FlinkRestConfig.from_env()

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self.config.headers:
            headers.update(self.config.headers)
        if self.config.bearer_token:
            headers["Authorization"] = f"Bearer {self.config.bearer_token}"
        return headers

    def _auth(self) -> tuple[str, str] | None:
        if self.config.username is None:
            return None
        return (self.config.username, self.config.password or "")

    async def get(
        self,
        endpoint: str,
        params: dict[str, Any] | None = None,
        base_url: str | None = None,
    ) -> dict[str, Any] | list[Any] | str | int | float | bool | None:
        path = _safe_path(endpoint)
        urls = (_normalize_base_url(base_url),) if base_url else self.config.urls
        errors: list[str] = []

        for url in urls:
            try:
                async with httpx.AsyncClient(
                    base_url=url,
                    timeout=self.config.timeout_seconds,
                    headers=self._headers(),
                    auth=self._auth(),
                ) as client:
                    response = await client.get(path, params=_compact_params(params))
                    response.raise_for_status()
                    if not response.content:
                        return {}
                    return response.json()
            except (httpx.HTTPError, ValueError) as exc:
                errors.append(f"{url}{path}: {exc}")

        raise FlinkRestError("; ".join(errors))


def _compact_params(params: dict[str, Any] | None) -> dict[str, str] | None:
    if not params:
        return None
    compacted: dict[str, str] = {}
    for key, value in params.items():
        if value is None:
            continue
        if isinstance(value, bool):
            compacted[key] = str(value).lower()
        elif isinstance(value, (list, tuple, set)):
            compacted[key] = ",".join(str(item) for item in value)
        else:
            compacted[key] = str(value)
    return compacted or None


def summarize_job(job: dict[str, Any]) -> dict[str, Any]:
    state = job.get("state") or job.get("status")
    job_id = job.get("jid") or job.get("id")
    summary = {
        "job_id": str(job_id) if job_id is not None else None,
        "name": job.get("name"),
        "state": state,
        "classification": classify_job_state(state),
        "job_type": job.get("job-type"),
        "start_time_ms": job.get("start-time"),
        "start_time": unix_ms_to_iso(job.get("start-time")),
        "end_time_ms": job.get("end-time"),
        "end_time": unix_ms_to_iso(job.get("end-time")),
        "duration_ms": job.get("duration"),
        "last_modification_ms": job.get("last-modification"),
        "last_modification": unix_ms_to_iso(job.get("last-modification")),
        "tasks": job.get("tasks"),
        "status_counts": job.get("status-counts"),
    }
    return {key: value for key, value in summary.items() if value is not None}


def truncate_text(value: Any, max_chars: int | None) -> Any:
    if not isinstance(value, str) or max_chars is None or max_chars <= 0:
        return value
    if len(value) <= max_chars:
        return value
    return value[:max_chars] + f"\n... truncated {len(value) - max_chars} chars"


def truncate_exception_entries(entries: list[dict[str, Any]], max_chars: int | None) -> list[dict[str, Any]]:
    return [_truncate_exception_entry(entry, max_chars) for entry in entries]


def extract_exception_entries(exceptions: dict[str, Any], max_stacktrace_chars: int | None = 12000) -> list[dict[str, Any]]:
    history = exceptions.get("exceptionHistory") or {}
    entries = history.get("entries") or []
    normalized: list[dict[str, Any]] = []

    for entry in entries:
        if not isinstance(entry, dict):
            continue
        normalized.append(_summarize_exception(entry, max_stacktrace_chars))

    legacy_entries = exceptions.get("all-exceptions") or []
    for entry in legacy_entries:
        if not isinstance(entry, dict):
            continue
        normalized.append(
            {
                "exception": truncate_text(entry.get("exception"), max_stacktrace_chars),
                "task_name": entry.get("task"),
                "location": entry.get("location"),
                "timestamp_ms": entry.get("timestamp"),
                "timestamp": unix_ms_to_iso(entry.get("timestamp")),
            }
        )

    legacy_exception = exceptions.get("root-exception")
    if legacy_exception and not normalized:
        normalized.append(
            {
                "exception": truncate_text(legacy_exception, max_stacktrace_chars),
                "timestamp_ms": exceptions.get("timestamp"),
                "timestamp": unix_ms_to_iso(exceptions.get("timestamp")),
            }
        )

    return normalized


def _summarize_exception(entry: dict[str, Any], max_stacktrace_chars: int | None) -> dict[str, Any]:
    summary = {
        "exception": truncate_text(entry.get("exception") or entry.get("stacktrace"), max_stacktrace_chars),
        "exception_name": entry.get("exceptionName"),
        "task_name": entry.get("taskName"),
        "location": entry.get("location"),
        "endpoint": entry.get("endpoint"),
        "timestamp_ms": entry.get("timestamp"),
        "timestamp": unix_ms_to_iso(entry.get("timestamp")),
        "failure_labels": entry.get("failureLabels"),
        "concurrent_exceptions": [],
    }

    concurrent = entry.get("concurrentExceptions") or []
    if isinstance(concurrent, list):
        summary["concurrent_exceptions"] = [
            _compact_exception_summary(
                {
                    "exception": truncate_text(item.get("exception") or item.get("stacktrace"), max_stacktrace_chars),
                    "exception_name": item.get("exceptionName"),
                    "task_name": item.get("taskName"),
                    "location": item.get("location"),
                    "endpoint": item.get("endpoint"),
                    "timestamp_ms": item.get("timestamp"),
                    "timestamp": unix_ms_to_iso(item.get("timestamp")),
                    "failure_labels": item.get("failureLabels"),
                }
            )
            for item in concurrent
            if isinstance(item, dict)
        ]

    return _compact_exception_summary(summary)


def _compact_exception_summary(summary: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in summary.items() if value not in (None, [], {})}


def _truncate_exception_entry(entry: dict[str, Any], max_chars: int | None) -> dict[str, Any]:
    truncated = dict(entry)
    truncated["exception"] = truncate_text(truncated.get("exception"), max_chars)
    concurrent = truncated.get("concurrent_exceptions")
    if isinstance(concurrent, list):
        truncated["concurrent_exceptions"] = [
            _truncate_exception_entry(item, max_chars) if isinstance(item, dict) else item for item in concurrent
        ]
    return truncated


def failed_vertices(job_details: dict[str, Any]) -> list[dict[str, Any]]:
    vertices = job_details.get("vertices") or []
    failed: list[dict[str, Any]] = []
    for vertex in vertices:
        if not isinstance(vertex, dict):
            continue
        status = vertex.get("status")
        tasks = vertex.get("tasks") or {}
        if status == "FAILED" or tasks.get("FAILED", 0) or tasks.get("CANCELED", 0):
            failed.append(
                {
                    "vertex_id": vertex.get("id"),
                    "name": vertex.get("name"),
                    "status": status,
                    "tasks": tasks,
                    "metrics": vertex.get("metrics"),
                }
            )
    return failed


def latest_checkpoint_failure(checkpoints: dict[str, Any]) -> dict[str, Any] | None:
    latest = checkpoints.get("latest") or {}
    failed = latest.get("failed")
    if isinstance(failed, dict):
        return failed
    history = checkpoints.get("history") or []
    for item in history:
        if isinstance(item, dict) and item.get("status") == "FAILED":
            return item
    return None
