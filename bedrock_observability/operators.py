"""
BedrockInvokeObservedOperator

Drop-in replacement for a plain `invoke_model` call inside a DAG task.
Use this when the whole task IS the Bedrock call. For tasks where Bedrock
is just one step inside a bigger @task function, use the
`@observe_bedrock_call` decorator in decorators.py instead.
"""
from __future__ import annotations
from typing import TYPE_CHECKING, Any, Optional

from airflow.models import BaseOperator

from bedrock_observability.hooks import BedrockObservabilityHook
from bedrock_observability.db import MetricsStore

if TYPE_CHECKING:
    from airflow.sdk.execution_time.context import Context


class BedrockInvokeObservedOperator(BaseOperator):
    template_fields = ("model_id", "body")

    def __init__(
        self,
        model_id: str,
        body: dict,
        aws_conn_id: str = "aws_default",
        region_name: Optional[str] = None,
        metrics_conn_id: str = "bedrock_obs_db",
        max_retries: int = 3,
        fail_on_error: bool = True,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.model_id = model_id
        self.body = body
        self.aws_conn_id = aws_conn_id
        self.region_name = region_name
        self.metrics_conn_id = metrics_conn_id
        self.max_retries = max_retries
        self.fail_on_error = fail_on_error

    def execute(self, context: Context) -> Any:
        hook = BedrockObservabilityHook(
            aws_conn_id=self.aws_conn_id,
            region_name=self.region_name,
            max_retries=self.max_retries,
        )
        store = MetricsStore.from_airflow_connection(self.metrics_conn_id)

        ti = context["ti"]
        try:
            response_body, record = hook.invoke_model_with_observability(
                model_id=self.model_id,
                body=self.body,
                dag_id=context["dag"].dag_id,
                task_id=self.task_id,
                run_id=context["run_id"],
                try_number=ti.try_number,
                map_index=getattr(ti, "map_index", -1),
            )
        except Exception as exc:
            # Metric was still built inside the hook's `finally`; recover it
            # from the hook so a failed call is visible on the dashboard too.
            store.write(hook._last_record) if hasattr(hook, "_last_record") else None
            if self.fail_on_error:
                raise
            self.log.warning("Bedrock call failed but fail_on_error=False: %s", exc)
            return None

        store.write(record)
        self.log.info(
            "Bedrock call %s.%s -> model=%s tokens=%s latency_ms=%.1f cost_usd=%s",
            self.dag_id, self.task_id, self.model_id, record.total_tokens,
            record.latency_ms, record.cost_usd,
        )
        # Push cost/latency to XCom too, so downstream tasks (e.g. a
        # "kill switch if daily spend > $X" task) can branch on it.
        ti.xcom_push(key="bedrock_cost_usd", value=record.cost_usd)
        ti.xcom_push(key="bedrock_latency_ms", value=record.latency_ms)
        return response_body
