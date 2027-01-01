"""BedrockObservabilityHook (v0.2): attempt-level telemetry for Bedrock InvokeModel.

Differences from v0.1:
  * Every HTTP request is observed through botocore's event system, so retries made
    inside the AWS SDK are counted, not only retries made by this hook.
  * "Was throttled" (any attempt) is separate from the terminal status of the call.
  * tenacity re-raises the original exception, so exhausted throttling is classified
    as "throttled" instead of being hidden behind RetryError.
  * Time in flight and time spent waiting between attempts are reported separately.
  * Prompt-cache token counts are captured and priced.
  * Credentials come from the Airflow connection through the Amazon provider.
  * Prompt text is not stored unless explicitly requested.
"""
from __future__ import annotations

import json
import logging
import time
from typing import Any, Optional

from botocore.exceptions import ClientError
from tenacity import (
    before_sleep_log, retry, retry_if_exception, stop_after_attempt, wait_exponential,
)

from airflow.providers.amazon.aws.hooks.base_aws import AwsGenericHook

from bedrock_observability.db import MetricRecord
from bedrock_observability.pricing import estimate_cost_usd

logger = logging.getLogger(__name__)

THROTTLE_ERROR_CODES = {"ThrottlingException", "TooManyRequestsException"}
RETRYABLE_ERROR_CODES = THROTTLE_ERROR_CODES | {"ModelTimeoutException"}
_EVENT = "bedrock-runtime.InvokeModel"


def _code(exc: BaseException) -> Optional[str]:
    return exc.response.get("Error", {}).get("Code") if isinstance(exc, ClientError) else None


class AttemptLog:
    """Collects one entry per HTTP request sent by a botocore client.

    One instance belongs to one hook; a hook must not be shared between threads.
    """

    def __init__(self) -> None:
        self.entries: list[dict[str, Any]] = []
        self.hook_attempt = 0
        self._t0 = 0.0

    def attach(self, client) -> None:
        client.meta.events.register(f"before-send.{_EVENT}", self._before, unique_id="bedrock-obs-b")
        client.meta.events.register(f"response-received.{_EVENT}", self._after, unique_id="bedrock-obs-a")

    def reset(self) -> None:
        self.entries, self.hook_attempt = [], 0

    def _before(self, **_) -> None:
        self._t0 = time.perf_counter()

    def _after(self, parsed_response=None, exception=None, **_) -> None:
        error = type(exception).__name__ if exception is not None else None
        http_status = None
        if parsed_response:
            http_status = parsed_response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            error = parsed_response.get("Error", {}).get("Code") or error
        self.entries.append({
            "hook_attempt": self.hook_attempt, "http_status": http_status, "error": error,
            "ms": round((time.perf_counter() - self._t0) * 1000, 3),
        })


class BedrockObservabilityHook(AwsGenericHook):
    conn_type = "aws"
    hook_name = "Bedrock Observability"

    def __init__(self, aws_conn_id: str = "aws_default", region_name: Optional[str] = None,
                 max_retries: int = 3, store_request_preview: bool = False):
        super().__init__(aws_conn_id=aws_conn_id, region_name=region_name, client_type="bedrock-runtime")
        self.max_retries = max_retries
        self.store_request_preview = store_request_preview
        self.attempts = AttemptLog()
        self._observed_client = None
        self._last_record: Optional[MetricRecord] = None

    @property
    def client(self):
        if self._observed_client is None:
            self._observed_client = self.get_conn()
            self.attempts.attach(self._observed_client)
        return self._observed_client

    @staticmethod
    def extract_usage(model_id: str, body: dict) -> dict[str, Optional[int]]:
        """Normalise usage. Unknown shapes give None (unknown), never 0 (known to be free)."""
        u = body.get("usage") or {}
        if "anthropic" in model_id:
            return {"input": u.get("input_tokens"), "output": u.get("output_tokens"),
                    "cache_read": u.get("cache_read_input_tokens") or 0,
                    "cache_write": u.get("cache_creation_input_tokens") or 0}
        if "amazon.nova" in model_id:
            return {"input": u.get("inputTokens"), "output": u.get("outputTokens"),
                    "cache_read": u.get("cacheReadInputTokenCount") or u.get("cacheReadInputTokens") or 0,
                    "cache_write": u.get("cacheWriteInputTokenCount") or u.get("cacheWriteInputTokens") or 0}
        if "amazon.titan" in model_id:
            return {"input": body.get("inputTextTokenCount"),
                    "output": sum(r.get("tokenCount", 0) for r in body.get("results", [])),
                    "cache_read": 0, "cache_write": 0}
        if "meta.llama" in model_id:
            return {"input": body.get("prompt_token_count"), "output": body.get("generation_token_count"),
                    "cache_read": 0, "cache_write": 0}
        if "mistral" in model_id and u:
            return {"input": u.get("prompt_tokens"), "output": u.get("completion_tokens"),
                    "cache_read": 0, "cache_write": 0}
        logger.warning("Unrecognised response shape for %s; usage recorded as NULL.", model_id)
        return {"input": None, "output": None, "cache_read": None, "cache_write": None}

    def invoke_model_with_observability(
        self, model_id: str, body: dict, dag_id: str, task_id: str,
        run_id: Optional[str] = None, try_number: Optional[int] = None, map_index: int = -1,
    ) -> tuple[dict, MetricRecord]:
        client = self.client
        log = self.attempts
        log.reset()
        payload = json.dumps(body)

        @retry(
            retry=retry_if_exception(lambda e: _code(e) in RETRYABLE_ERROR_CODES),
            stop=stop_after_attempt(self.max_retries),
            wait=wait_exponential(multiplier=1, min=1, max=20),
            before_sleep=before_sleep_log(logger, logging.WARNING),
            reraise=True,
        )
        def _call():
            log.hook_attempt += 1
            return client.invoke_model(modelId=model_id, body=payload,
                                       contentType="application/json", accept="application/json")

        usage: dict[str, Optional[int]] = {"input": None, "output": None, "cache_read": None, "cache_write": None}
        status, error_message, response_body = "success", None, {}
        start = time.perf_counter()
        try:
            response = _call()
            response_body = json.loads(response["body"].read())
            usage = self.extract_usage(model_id, response_body)
        except Exception as exc:
            status = "throttled" if _code(exc) in THROTTLE_ERROR_CODES else "error"
            error_message = str(exc)
            raise
        finally:
            elapsed = (time.perf_counter() - start) * 1000
            in_flight = sum(e["ms"] for e in log.entries)
            throttled = sum(e["error"] in THROTTLE_ERROR_CODES for e in log.entries)
            known = [v for v in usage.values() if v is not None]
            self._last_record = MetricRecord(
                dag_id=dag_id, task_id=task_id, run_id=run_id, try_number=try_number, map_index=map_index,
                model_id=model_id, region=client.meta.region_name,
                input_tokens=usage["input"], output_tokens=usage["output"],
                cache_read_tokens=usage["cache_read"], cache_write_tokens=usage["cache_write"],
                total_tokens=sum(known) if known else None,
                latency_ms=round(elapsed, 2), in_flight_ms=round(in_flight, 2),
                cost_usd=estimate_cost_usd(model_id, usage["input"], usage["output"],
                                           usage["cache_read"], usage["cache_write"]),
                was_throttled=throttled > 0, throttled_attempts=throttled,
                http_attempts=len(log.entries), hook_attempts=log.hook_attempt,
                retry_count=max(len(log.entries) - 1, 0),
                status=status, error_message=error_message, attempts_json=json.dumps(log.entries),
                request_preview=payload[:500] if self.store_request_preview else None,
            )
        return response_body, self._last_record
