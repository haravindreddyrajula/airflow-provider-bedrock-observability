"""Tests for the operator, decorator and storage path against the local mock."""
import os
import sys
from types import SimpleNamespace

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(HERE, "..")]

from sqlalchemy import text  # noqa: E402

from mock_bedrock import MockBedrock  # noqa: E402
from bedrock_observability.db import MetricsStore  # noqa: E402
from bedrock_observability.decorators import observe_bedrock_call  # noqa: E402
from bedrock_observability.operators import BedrockInvokeObservedOperator  # noqa: E402

CLAUDE = "anthropic.claude-3-5-haiku-20241022-v1:0"


def configure(monkeypatch, server):
    monkeypatch.setenv("AWS_ENDPOINT_URL_BEDROCK_RUNTIME", server.url)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")


def use_tmp_store(monkeypatch, tmp_path):
    uri = f"sqlite:///{tmp_path / 'metrics.db'}"
    monkeypatch.setattr(
        MetricsStore,
        "from_airflow_connection",
        classmethod(lambda cls, conn_id="bedrock_obs_db": cls(uri)),
    )
    return MetricsStore(uri)


def rows(store):
    with store.engine.connect() as conn:
        return list(conn.execute(text("SELECT * FROM bedrock_task_metrics_v2")).mappings())


def body(call):
    return {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 32,
            "messages": [{"role": "user", "content": f"call={call}; summarise"}]}


def test_operator_records_metric_and_pushes_xcom(monkeypatch, tmp_path):
    configure(monkeypatch, MockBedrock())
    store = use_tmp_store(monkeypatch, tmp_path)
    ti = SimpleNamespace(try_number=1, map_index=-1, xcom_push=lambda **_: None)
    pushed = {}

    def remember(key, value):
        pushed[key] = value

    ti.xcom_push = remember
    context = {"ti": ti, "dag": SimpleNamespace(dag_id="test_dag"), "run_id": "run_1"}
    op = BedrockInvokeObservedOperator(task_id="call_bedrock", model_id=CLAUDE, body=body("op"))
    response = op.execute(context)

    assert "usage" in response
    recorded = rows(store)
    assert len(recorded) == 1
    row = recorded[0]
    assert (row["dag_id"], row["task_id"], row["run_id"]) == ("test_dag", "call_bedrock", "run_1")
    assert row["status"] == "success" and row["http_attempts"] == 1 and row["cost_usd"] > 0
    assert set(pushed) == {"bedrock_cost_usd", "bedrock_latency_ms"}


def test_decorator_records_metric(monkeypatch, tmp_path):
    configure(monkeypatch, MockBedrock())
    store = use_tmp_store(monkeypatch, tmp_path)

    @observe_bedrock_call(model_id=CLAUDE)
    def call(body, **context):
        return body

    context = {
        "dag": SimpleNamespace(dag_id="decorated_dag"),
        "ti": SimpleNamespace(task_id="enrich", try_number=2, map_index=3),
        "run_id": "run_2",
    }
    response, record = call(body("decorated"), **context)

    assert "usage" in response and record.status == "success"
    row = rows(store)[0]
    assert (row["dag_id"], row["task_id"], row["try_number"], row["map_index"]) == (
        "decorated_dag", "enrich", 2, 3)
    assert row["http_attempts"] == 1 and row["total_tokens"] > 0


def test_unresolvable_connection_falls_back_to_sqlite(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    store = MetricsStore.from_airflow_connection("definitely_not_a_real_conn")
    assert str(store.engine.url).startswith("sqlite:///bedrock_observability.db")
