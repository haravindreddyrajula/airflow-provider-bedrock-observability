"""
Static per-1K-token pricing table for common Bedrock models.

AWS publishes Bedrock prices through its Price List API; this static table is a
simplification that must be refreshed by hand. Keep this file as the single
place you update when AWS changes prices, and log a warning (not a crash)
for models you haven't priced yet so the pipeline never breaks on cost calc.
"""
from __future__ import annotations
import logging
import re

logger = logging.getLogger(__name__)

# USD per 1,000 tokens, (input_price, output_price). Update from
# https://aws.amazon.com/bedrock/pricing/ as needed.
BEDROCK_PRICING_PER_1K_TOKENS: dict[str, tuple[float, float]] = {
    "anthropic.claude-3-5-sonnet-20241022-v2:0": (0.003, 0.015),
    "anthropic.claude-3-5-haiku-20241022-v1:0": (0.0008, 0.004),
    "anthropic.claude-3-opus-20240229-v1:0": (0.015, 0.075),
    "anthropic.claude-3-sonnet-20240229-v1:0": (0.003, 0.015),
    "anthropic.claude-3-haiku-20240307-v1:0": (0.00025, 0.00125),
    "amazon.titan-text-express-v1": (0.0002, 0.0006),
    "amazon.titan-text-lite-v1": (0.00015, 0.0002),
    "amazon.nova-pro-v1:0": (0.0008, 0.0032),
    "amazon.nova-lite-v1:0": (0.00006, 0.00024),
    "amazon.nova-micro-v1:0": (0.000035, 0.00014),
    "meta.llama3-1-70b-instruct-v1:0": (0.00072, 0.00072),
    "meta.llama3-1-8b-instruct-v1:0": (0.00022, 0.00022),
    "mistral.mistral-large-2407-v1:0": (0.002, 0.006),
}


# Cross-region inference profiles prefix the model ID with a geography.
_PROFILE_PREFIX = re.compile(r"^(?:arn:aws[\w-]*:bedrock:[^/]+/)?(?:(?:us|us-gov|eu|apac|global|jp|au|ca)\.)?")

# Multipliers on the input price (Anthropic 5-minute cache: read 0.1x, write 1.25x).
CACHE_READ_MULTIPLIER = 0.10
CACHE_WRITE_MULTIPLIER = 1.25


def normalise_model_id(model_id: str) -> str:
    return _PROFILE_PREFIX.sub("", model_id, count=1)


def estimate_cost_usd(model_id, input_tokens, output_tokens, cache_read=0, cache_write=0):
    """Estimated USD for one completed invocation; None when price or usage is unknown.

    Regional price differences are ignored. Application inference profile ARNs are
    opaque and therefore stay unpriced."""
    pricing = BEDROCK_PRICING_PER_1K_TOKENS.get(normalise_model_id(model_id))
    if pricing is None:
        logger.warning("No pricing entry for model_id=%s; cost recorded as NULL.", model_id)
        return None
    if input_tokens is None or output_tokens is None:
        return None
    pin, pout = pricing
    billed_input = (input_tokens + CACHE_READ_MULTIPLIER * (cache_read or 0)
                    + CACHE_WRITE_MULTIPLIER * (cache_write or 0))
    return billed_input / 1000.0 * pin + output_tokens / 1000.0 * pout
