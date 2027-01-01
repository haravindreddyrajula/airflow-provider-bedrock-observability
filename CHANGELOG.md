# Changelog

## 0.2.0 - 2026-01-01

First public release. The code is the v0.2 implementation evaluated in the paper
"Hidden Retries: How SDK and Orchestrator Retries Distort LLM Cost and Reliability
Telemetry in Apache Airflow".

### Added

- Request-level accounting: every HTTP request made by botocore, including retries
  performed inside the AWS SDK, is recorded through `before-send` and
  `response-received` events. `retry_count = http_attempts - 1`.
- Per-request throttling tracking: `throttled_attempts` and `was_throttled` are
  independent of the terminal status.
- Three terminal statuses: `success`, `throttled` and `error`. When every retry is
  exhausted the original `ThrottlingException` or `ModelTimeoutException` is raised
  instead of a wrapper error.
- Separate latency measures: `latency_ms` (wall clock, including back-off) and
  `in_flight_ms` (sum of request durations).
- Prompt-cache accounting: cache-read and cache-write tokens are stored and priced.
- Inference-profile identifiers such as `us.`, `eu.`, `global.` and ARN forms are
  normalised before the price lookup.
- Unknown response shapes or unpriced models are stored as `NULL` with a warning,
  never as zero.
- Task identity includes the dynamic task map index.
- Retry accounting for Airflow task retries: one record per task attempt in
  `bedrock_task_metrics_v2`, keyed by DAG, task, run, try number and map index.
- Optional `[dashboard]` extra with a Streamlit dashboard.
- Local mock Bedrock service and pytest suite; no live AWS account is required.

### Limitations

- Validated against a local mock of the Bedrock API, not against live AWS.
- The price table is static and must be updated by hand.
- Supports synchronous `InvokeModel` calls; streaming responses and other Bedrock
  operations are not counted by the hook.
- One hook instance belongs to one call sequence and must not be shared between
  threads.
