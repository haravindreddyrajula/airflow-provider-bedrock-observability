"""Tests for the request-level hook. They run against tests/mock_bedrock.py and
never contact AWS."""
import os
import sys
import time

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(HERE, "..")]

from mock_bedrock import MockBedrock  # noqa: E402
from bedrock_observability.hooks import BedrockObservabilityHook  # noqa: E402
from bedrock_observability.pricing import estimate_cost_usd, normalise_model_id  # noqa: E402

CLAUDE = "anthropic.claude-3-5-haiku-20241022-v1:0"


def scale_sleep(f):
    """Scale back-off sleeps in botocore and tenacity. Affects waiting only, not attempt counts."""
    import botocore.endpoint
    import tenacity.nap

    real = time.sleep

    class T:
        def __getattr__(self, n):
            return getattr(time, n)

        def sleep(self, x):
            real(x * f)

    botocore.endpoint.time = T()
    tenacity.nap.time = T()


scale_sleep(0.0005)


def claude_body(call):
    return {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 256,
            "messages": [{"role": "user", "content": f"call={call}; summarise"}]}


def invoke(monkeypatch, server, mode="standard", model=CLAUDE, call="x"):
    # Dummy credentials and a region keep the test independent of any local AWS
    # configuration or instance metadata; requests go only to the local mock.
    monkeypatch.setenv("AWS_ENDPOINT_URL_BEDROCK_RUNTIME", server.url)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("AWS_RETRY_MODE", mode)
    hook = BedrockObservabilityHook()
    try:
        hook.invoke_model_with_observability(model, claude_body(call), "d", "t")
    except Exception as exc:
        return hook._last_record, exc
    return hook._last_record, None


@pytest.mark.parametrize("mode,wire", [("legacy", 15), ("standard", 9)])
def test_exhausted_throttling_counts_every_request(monkeypatch, mode, wire):
    s = MockBedrock(p_throttle=1.0)
    r, exc = invoke(monkeypatch, s, mode)
    assert len(s.ledger) == r.http_attempts == r.throttled_attempts == wire
    assert (r.status, r.was_throttled, r.hook_attempts) == ("throttled", True, 3)
    assert type(exc).__name__ == "ThrottlingException" and r.cost_usd is None


def test_recovered_call_is_success_but_marked_throttled(monkeypatch):
    s = MockBedrock(p_throttle=0.5, seed=1)
    recs = [invoke(monkeypatch, s, call=f"c{i}")[0] for i in range(40)]
    assert sum(r.http_attempts for r in recs) == len(s.ledger)
    assert any(r.status == "success" and r.was_throttled for r in recs)


def test_clean_call(monkeypatch):
    s = MockBedrock()
    r, _ = invoke(monkeypatch, s)
    assert (r.http_attempts, r.retry_count, r.was_throttled, r.status) == (1, 0, False, "success")
    assert r.request_preview is None


def test_cache_tokens_are_priced(monkeypatch):
    s = MockBedrock(cache=(8000, 4000))
    r, _ = invoke(monkeypatch, s)
    assert (r.cache_read_tokens, r.cache_write_tokens) == (8000, 4000)
    assert r.cost_usd > estimate_cost_usd(CLAUDE, r.input_tokens, r.output_tokens)


@pytest.mark.parametrize("mid", ["us." + CLAUDE, "eu." + CLAUDE, "global." + CLAUDE, CLAUDE,
                                 "arn:aws:bedrock:us-east-1:123456789012:inference-profile/us." + CLAUDE])
def test_profile_ids_resolve(mid):
    assert normalise_model_id(mid) == CLAUDE


def test_unknown_usage_is_null_not_zero():
    u = BedrockObservabilityHook.extract_usage("vendor.unknown-v1:0", {})
    assert u["input"] is None and estimate_cost_usd(CLAUDE, None, None) is None


def test_package_version_and_provider_info():
    import bedrock_observability
    from bedrock_observability.get_provider_info import get_provider_info

    info = get_provider_info()
    assert info["package-name"] == "airflow-provider-bedrock-observability"
    assert info["name"] == "Bedrock Observability"
    assert bedrock_observability.__version__
