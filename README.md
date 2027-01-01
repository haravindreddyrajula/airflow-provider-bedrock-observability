# airflow-provider-bedrock-observability

[![Tests](https://github.com/haravindreddyrajula/airflow-provider-bedrock-observability/actions/workflows/tests.yml/badge.svg)](https://github.com/haravindreddyrajula/airflow-provider-bedrock-observability/actions/workflows/tests.yml)
[![PyPI version](https://img.shields.io/pypi/v/airflow-provider-bedrock-observability.svg)](https://pypi.org/project/airflow-provider-bedrock-observability/)
[![PyPI downloads](https://img.shields.io/pypi/dm/airflow-provider-bedrock-observability.svg)](https://pypi.org/project/airflow-provider-bedrock-observability/)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue.svg)](#compatibility)
[![Apache-2.0 license](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

An Apache Airflow provider that records what Amazon Bedrock calls actually cost and how they
really behave inside DAG tasks. It counts every HTTP request made by the AWS SDK, including
retries the SDK performs internally, and keeps one row per task attempt with tokens, cache
tokens, estimated cost, throttling, wall-clock latency and in-flight latency.

![How the provider records a Bedrock call: the hook attaches to botocore events, one row per hook call is stored in bedrock_obs_db and read by the dashboard.](https://raw.githubusercontent.com/haravindreddyrajula/airflow-provider-bedrock-observability/main/docs/how-it-works.svg)

## Why

A Bedrock call inside an Airflow task can be repeated at three layers: inside the botocore
client, inside the hook's retry loop, and by Airflow re-running the whole task after a failure.
Telemetry emitted at one layer only sees the retries that reach it, so retry counts, throttling
flags, latency and cost can be wrong while still looking plausible. This provider attaches to
botocore's `before-send` and `response-received` events for `bedrock-runtime.InvokeModel`, so
the SDK's internal retries are recorded, and distinguishes the time spent in requests from the
time spent waiting between attempts.

## Install

```bash
pip install airflow-provider-bedrock-observability
```

Optional extras:

```bash
pip install "airflow-provider-bedrock-observability[dashboard]"   # Streamlit dashboard
pip install "airflow-provider-bedrock-observability[postgres]"    # psycopg2 driver for PostgreSQL
```

After installing, `airflow providers list` should show **Bedrock Observability**.

## Compatibility

- Python 3.11 or newer.
- Apache Airflow 2.11 or newer, including Airflow 3.x. Tested with Airflow 2.11.2 and 3.4.1,
  `apache-airflow-providers-amazon` 9.42.0 and 9.43.0, and boto3 1.43.117 and 1.45.11.
- Recorded with botocore defaults for boto3 1.43.117 (up to 5 SDK attempts) and 1.45.11 (3 attempts).
- Python 3.13 requires Airflow 3, because Airflow 2.11 does not support Python 3.13.
- The code has been validated against a local mock of the Bedrock API, not against live AWS.
  Treat cost figures as estimates and reconcile them with Cost Explorer before relying on them.

## Try it in 60 seconds

Run this from any environment where Airflow is installed. It makes one Bedrock call, writes
one row to the metrics table and prints the recorded status, attempt count and cost. Without a
configured `bedrock_obs_db` connection, the row goes to the local SQLite file
`bedrock_observability.db`.

```python
from bedrock_observability.db import MetricsStore
from bedrock_observability.hooks import BedrockObservabilityHook

hook = BedrockObservabilityHook(region_name="us-east-1")
_, metric = hook.invoke_model_with_observability(
    model_id="anthropic.claude-3-5-haiku-20241022-v1:0",
    body={
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": 32,
        "messages": [{"role": "user", "content": "Reply with one word."}],
    },
    dag_id="smoke", task_id="try",
)
MetricsStore.from_airflow_connection("bedrock_obs_db").write(metric)
print(metric.status, metric.http_attempts, metric.cost_usd)
```

The operator and decorator call the same hook and store the row for you.

## Configuration

The provider stores metrics in the table `bedrock_task_metrics_v2`, created automatically on
first write. Add an Airflow Connection named `bedrock_obs_db` whose URI points at the database
you want to use (your Airflow metadata database is fine). If the connection cannot be resolved,
the provider logs a warning and falls back to a local SQLite file, `bedrock_observability.db`,
so DAG imports and local tests keep working.

The AWS credentials and region come from the Airflow connection named by `aws_conn_id`
(default `aws_default`), through Airflow's Amazon provider.

## Use it in a DAG

**Pattern A: the whole task is a Bedrock call.**

```python
from bedrock_observability.operators import BedrockInvokeObservedOperator

summarize = BedrockInvokeObservedOperator(
    task_id="summarize_pnl",
    model_id="anthropic.claude-3-5-haiku-20241022-v1:0",
    body={
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": 256,
        "messages": [{"role": "user", "content": "Summarize today's PnL variance."}],
    },
)
```

**Pattern B: Bedrock is one step inside a larger TaskFlow task.**

```python
from airflow.decorators import task
from bedrock_observability.decorators import observe_bedrock_call

@task
def enrich_records(records, **context):
    @observe_bedrock_call(model_id="amazon.nova-lite-v1:0")
    def call(body, **_):
        return body

    for record in records:
        response, metric = call(build_body(record), **context)
        # metric.cost_usd, metric.latency_ms, metric.was_throttled, metric.status ...
```

`example_dag.py` in the repository contains both patterns.

## What each record captures

One record is written per hook call, which is one task attempt for the decorator and one task
attempt for the operator, for synchronous `InvokeModel` requests.

| Field | Meaning |
|---|---|
| `dag_id`, `task_id`, `run_id`, `try_number`, `map_index` | Airflow identity, including the task retry and dynamic task map index |
| `model_id`, `region` | Model identifier as requested and the client region |
| `http_attempts` | HTTP requests observed on the wire, across all retry layers |
| `hook_attempts` | SDK calls issued by the hook's own retry loop |
| `retry_count` | `http_attempts - 1` |
| `throttled_attempts`, `was_throttled` | Number of throttled requests and whether any occurred, independent of the final status |
| `status` | `success`, `throttled` or `error` |
| `latency_ms` | Wall-clock duration of the hook call, including back-off sleeps |
| `in_flight_ms` | Sum of the durations of the individual HTTP requests |
| `input_tokens`, `output_tokens`, `cache_read_tokens`, `cache_write_tokens`, `total_tokens` | Normalised usage; `NULL` when unknown |
| `cost_usd` | Estimated from the static price table; `NULL` when usage or price is unknown |
| `attempts_json` | Per-request audit trail: hook attempt, HTTP status, error code and duration |
| `error_message` | Exception text for failed or exhausted calls |
| `request_preview` | First 500 characters of the request body, stored only when `store_request_preview=True` |

### Retry and status semantics

- Throttling exceptions (`ThrottlingException`, `TooManyRequestsException`) and
  `ModelTimeoutException` are retried by the hook up to `max_retries` times with exponential
  back-off between 1 and 20 seconds.
- When every retry is exhausted the original AWS exception is raised. A call whose requests
  were all throttled is recorded with status `throttled` and `was_throttled=True`, not as a
  generic error.
- A call that was throttled at least once and then succeeded has status `success` and
  `was_throttled=True`.

### Tokens, model identifiers and cost

- Anthropic input tokens exclude cache tokens in the Bedrock response. The provider stores
  cache-read and cache-write tokens separately and prices them at 0.10x and 1.25x the input
  price (Anthropic's five-minute cache).
- Cross-region inference-profile prefixes (`us.`, `eu.`, `apac.`, `global.`, and the equivalent
  inference-profile ARNs) are stripped before the price lookup.
- Unknown response shapes and unpriced models are stored as `NULL` with a warning, never as zero.
- The price table in `pricing.py` is static. Update it when AWS changes prices. Regional price
  differences and discounts are not modelled.

## Dashboard

```bash
streamlit run bedrock_observability/dashboard.py -- --conn-id bedrock_obs_db
```

It shows total spend, throttle rate, average latency, daily cost by DAG, cost share by model,
p50/p95 latency by model, a throttling and error timeline, and the most expensive individual
runs. Use `--sqlite-path bedrock_observability.db` to bypass Airflow connections.

## Tests

```bash
pip install pytest
pytest tests
```

The tests start a local mock Bedrock endpoint and never contact AWS. They cover the hook, operator,
decorator and storage fallback on Airflow 2.11 and 3.x. Contributions are welcome; see
[CONTRIBUTING.md](CONTRIBUTING.md).

## Limitations

- Not validated against live AWS; all fault injection is simulated locally.
- Supports synchronous `InvokeModel` calls. Streaming responses and other Bedrock operations are
  not counted by the hook.
- One hook instance belongs to one call sequence and must not be shared between threads.
- Concurrent tasks writing to the metrics table each write their own row; aggregation across
  attempts and task retries is left to queries over the table.
- The provider is not affiliated with or endorsed by the Apache Software Foundation. Apache
  Airflow is a trademark of the Apache Software Foundation.

## License

Apache License 2.0. See [LICENSE](LICENSE).
