# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A read-only MCP (Model Context Protocol) server that wraps the Apache Flink JobManager REST API for monitoring Flink jobs. Designed for agent workflows where DolphinScheduler submits Flink jobs and the agent needs to check status, wait for completion, and diagnose failures. Targets Flink 1.19.2 REST API.

## Commands

```bash
# Run the MCP server (stdio transport)
python run_flink_mcp.py

# Install in editable mode (development)
pip install -e .

# Smoke test — launches server subprocess, calls list_tools, prints tool names
python scripts/smoke_list_tools.py
```

No test suite, linter config, or CI pipeline exists.

## Architecture

Source lives in `src/flink_mcp_server/` (src layout via setuptools):

- **`client.py`** — `FlinkRestClient` (async httpx wrapper) + `FlinkRestConfig` (env-based config). Supports multiple JobManager URLs with fallback. Key helpers: `classify_job_state()`, `summarize_job()`, `extract_exception_entries()`, `failed_vertices()`, `latest_checkpoint_failure()`. Job state constants: `TERMINAL_JOB_STATES`, `FAILED_JOB_STATES`, `RUNNING_JOB_STATES`, `PENDING_JOB_STATES`.

- **`server.py`** — `FastMCP` server exposing 10 read-only tools. Each tool returns a dict with `ok: bool` and either results or an error payload via `_error_payload()`. Tools include `find_flink_job`, `wait_for_flink_job` (polling loop), `diagnose_flink_job` (concurrent gather of details/exceptions/checkpoints/execution-result/log-url), and `flink_rest_get` (restricted GET passthrough).

- **`run_flink_mcp.py`** — Entry point that adds `src/` to `sys.path` and calls `server.main()`.

## Configuration

All config via environment variables (loaded in `FlinkRestConfig.from_env()`):

| Variable | Default | Purpose |
|---|---|---|
| `FLINK_REST_URL` | `http://localhost:8081` | Single JobManager URL |
| `FLINK_REST_URLS` | — | Comma-separated fallback URLs (overrides `FLINK_REST_URL`) |
| `FLINK_REST_TIMEOUT_SECONDS` | `10` | HTTP timeout |
| `FLINK_REST_BEARER_TOKEN` | — | Bearer auth |
| `FLINK_REST_USERNAME` / `FLINK_REST_PASSWORD` | — | Basic auth |
| `FLINK_REST_HEADERS_JSON` | — | Extra headers as JSON object |

## Conventions

- All tools are read-only — no POST/PUT/DELETE to Flink.
- Every tool returns `{"ok": true/false, ...}` with `_error_payload()` on exceptions.
- `_safe_path()` in client.py enforces relative paths only (no absolute URLs, no `..` traversal).
- Exception parsing tries `exceptionHistory.entries` (Flink 1.19+) first, falls back to legacy `root-exception` / `all-exceptions`.
- `diagnose_flink_job` uses `asyncio.gather(..., return_exceptions=True)` so partial failures still return useful data.
