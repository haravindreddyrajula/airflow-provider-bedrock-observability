"""
Example DAG showing both usage patterns: the operator (Bedrock call IS the
task) and the decorator (Bedrock call is one step inside a TaskFlow task).
Drop into your dags/ folder to smoke-test the provider end to end.
"""
from __future__ import annotations
import datetime as dt

from airflow.decorators import dag, task
from bedrock_observability.operators import BedrockInvokeObservedOperator
from bedrock_observability.decorators import observe_bedrock_call


@dag(
    dag_id="bedrock_observability_demo",
    schedule="@hourly",
    start_date=dt.datetime(2026, 1, 1),
    catchup=False,
    tags=["bedrock", "observability", "demo"],
)
def bedrock_observability_demo():

    summarize_with_operator = BedrockInvokeObservedOperator(
        task_id="summarize_with_operator",
        model_id="anthropic.claude-3-5-haiku-20241022-v1:0",
        body={
            "anthropic_version": "bedrock-2023-05-31",
            "max_tokens": 256,
            "messages": [{"role": "user", "content": "Summarize today's PnL variance in 2 sentences."}],
        },
        metrics_conn_id="bedrock_obs_db",
    )

    @task
    def summarize_with_decorator(**context):
        @observe_bedrock_call(model_id="amazon.nova-lite-v1:0")
        def call(body, **_ctx):
            return body

        body = {
            "messages": [{"role": "user", "content": [{"text": "Flag any anomalies in yesterday's trade volume."}]}],
            "inferenceConfig": {"maxTokens": 256},
        }
        response, metric = call(body, **context)
        return {"cost_usd": metric.cost_usd, "latency_ms": metric.latency_ms}

    summarize_with_operator >> summarize_with_decorator()


bedrock_observability_demo()
