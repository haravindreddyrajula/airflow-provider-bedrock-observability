"""
@observe_bedrock_call

For the common case where Bedrock is one step inside a larger @task
function (e.g. a TaskFlow-API pipeline that reads from S3, calls Bedrock,
then writes to Postgres), wrap just the model-calling function instead of
using the full operator. Works with plain PythonOperator callables too.

Usage:

    from airflow.decorators import task
    from bedrock_observability.decorators import observe_bedrock_call

    @task
    def summarize_batch(records: list[dict], **context):
        @observe_bedrock_call(model_id="anthropic.claude-3-5-haiku-20241022-v1:0")
        def call(body, **_):
            return body  # the decorator injects the actual Bedrock call

        results = []
        for r in records:
            body = {"anthropic_version": "bedrock-2023-05-31",
                     "max_tokens": 512,
                     "messages": [{"role": "user", "content": r["text"]}]}
            response, _ = call(body, **context)
            results.append(response)
        return results
"""
from __future__ import annotations
import functools
from typing import Callable, Optional

from bedrock_observability.hooks import BedrockObservabilityHook
from bedrock_observability.db import MetricsStore


def observe_bedrock_call(
    model_id: str,
    aws_conn_id: str = "aws_default",
    region_name: Optional[str] = None,
    metrics_conn_id: str = "bedrock_obs_db",
    max_retries: int = 3,
):
    """Decorator factory. The decorated function should accept `body` as its
    first positional arg and `**context` (Airflow's task context, which
    supplies dag_id/task_id/run_id/try_number for the metric row) and return
    that same body -- the decorator performs the actual Bedrock call and
    ignores the wrapped function's return value except as a passthrough hook
    for pre/post-processing you want to keep local to the DAG file."""

    def decorator(fn: Callable):
        @functools.wraps(fn)
        def wrapper(body: dict, **context):
            hook = BedrockObservabilityHook(
                aws_conn_id=aws_conn_id, region_name=region_name, max_retries=max_retries
            )
            store = MetricsStore.from_airflow_connection(metrics_conn_id)

            dag = context.get("dag")
            ti = context.get("ti")
            dag_id = getattr(dag, "dag_id", context.get("dag_id", "unknown_dag"))
            task_id = getattr(ti, "task_id", context.get("task_id", fn.__name__))
            run_id = context.get("run_id")
            try_number = getattr(ti, "try_number", None)

            fn(body, **context)  # allow caller-side pre-processing/validation

            try:
                response_body, record = hook.invoke_model_with_observability(
                    model_id=model_id, body=body, dag_id=dag_id, task_id=task_id,
                    run_id=run_id, try_number=try_number,
                    map_index=getattr(ti, "map_index", -1) if ti is not None else -1,
                )
            finally:
                if hook._last_record is not None:
                    store.write(hook._last_record)

            return response_body, record

        return wrapper

    return decorator
