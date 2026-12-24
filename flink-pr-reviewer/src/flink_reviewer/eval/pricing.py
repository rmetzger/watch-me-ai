"""Optional config-driven token pricing helper for cost estimation.

Claude Code CLI reports ``total_cost_usd`` directly in ``--output-format json``.
When a user supplies ``eval/pricing.toml`` with per-1M-token rates, this module
also computes an estimated cost from ``modelUsage`` / ``usage`` (useful when
running on a subscription plan or comparing hypothetical API pricing).
"""

from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Any

from flink_reviewer.eval.backends import TokenUsage

DEFAULT_PRICING_PATH = Path("eval/pricing.toml")


def load_pricing(path: Path | None = None, *, root: Path) -> dict[str, dict[str, float]]:
    target = path if path is not None else (root / DEFAULT_PRICING_PATH)
    if not target.is_file():
        return {}
    with target.open("rb") as f:
        data = tomllib.load(f)
    models = data.get("models") or {}
    return {
        model_id: {k: float(v) for k, v in rates.items()}
        for model_id, rates in models.items()
        if isinstance(rates, dict)
    }


def _cost_from_counts(
    rates: dict[str, float],
    *,
    input_tokens: int,
    output_tokens: int,
    cache_read_tokens: int,
    cache_write_tokens: int,
) -> float:
    return (
        input_tokens * rates.get("input_per_1m", 0.0)
        + output_tokens * rates.get("output_per_1m", 0.0)
        + cache_read_tokens * rates.get("cache_read_per_1m", 0.0)
        + cache_write_tokens * rates.get("cache_write_per_1m", 0.0)
    ) / 1_000_000.0


def estimate_cost_usd(
    *,
    model: str,
    usage: TokenUsage,
    model_usage: dict[str, dict[str, Any]],
    pricing: dict[str, dict[str, float]],
) -> float | None:
    """Estimate USD cost using ``pricing``. Returns ``None`` if rates are missing."""
    if not pricing:
        return None
    if model_usage:
        total = 0.0
        matched_any = False
        for model_id, entry in model_usage.items():
            rates = pricing.get(model_id)
            if not rates:
                return None
            matched_any = True
            total += _cost_from_counts(
                rates,
                input_tokens=int(entry.get("inputTokens", entry.get("input_tokens", 0))),
                output_tokens=int(entry.get("outputTokens", entry.get("output_tokens", 0))),
                cache_read_tokens=int(
                    entry.get("cacheReadInputTokens", entry.get("cache_read_input_tokens", 0))
                ),
                cache_write_tokens=int(
                    entry.get(
                        "cacheCreationInputTokens",
                        entry.get("cache_creation_input_tokens", 0),
                    )
                ),
            )
        return round(total, 6) if matched_any else None

    rates = pricing.get(model)
    if not rates:
        return None
    return round(
        _cost_from_counts(
            rates,
            input_tokens=usage.input_tokens,
            output_tokens=usage.output_tokens,
            cache_read_tokens=usage.cache_read_input_tokens,
            cache_write_tokens=usage.cache_creation_input_tokens,
        ),
        6,
    )
