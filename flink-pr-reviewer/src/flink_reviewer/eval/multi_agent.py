"""Multi-agent review: parallel specialists collect concerns, one judge verifies them.

The structure follows Sashiko (https://sashiko.dev): each specialist has a single focus
and reports both concerns and the candidates it dismissed, and the judge accepts neither
without proof from the code. A skill directory contains ``shared.md``, ``judge.md`` and
one file per specialist in ``specialists/``.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from flink_reviewer.eval.backends import EvalBackend, EvalRequest, EvalResult, TokenUsage
from flink_reviewer.eval.models import StageRecord, UsageRecord, VariantConfig

_CONCERN: dict[str, Any] = {
    "type": "object",
    "properties": {
        "title": {"type": "string"},
        "file": {"type": "string"},
        "line": {"type": "integer"},
        "trigger": {"type": "string", "description": "Concrete input, state or interleaving."},
        "wrong_behavior": {"type": "string"},
        "evidence": {"type": "string", "description": "Code read that proves it, file:line."},
        "confidence": {"type": "number", "minimum": 0.0, "maximum": 1.0},
    },
    "required": [
        "title",
        "file",
        "line",
        "trigger",
        "wrong_behavior",
        "evidence",
        "confidence",
    ],
    "additionalProperties": False,
}

SPECIALIST_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        # First, so that the walk through the diff is written before the conclusions.
        "coverage": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "location": {"type": "string"},
                    "checked": {"type": "string"},
                },
                "required": ["location", "checked"],
                "additionalProperties": False,
            },
        },
        "concerns": {"type": "array", "items": _CONCERN},
        "dismissed": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "title": {"type": "string"},
                    "file": {"type": "string"},
                    "line": {"type": "integer"},
                    "reason": {"type": "string", "description": "Code that rules it out."},
                },
                "required": ["title", "file", "line", "reason"],
                "additionalProperties": False,
            },
        },
    },
    "required": ["coverage", "concerns", "dismissed"],
    "additionalProperties": False,
}

JUDGE_REVIEW_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "decisions": {
            "type": "array",
            "description": "One entry per input concern, plus promoted dismissals.",
            "items": {
                "type": "object",
                "properties": {
                    "ids": {"type": "array", "items": {"type": "string"}},
                    "decision": {"type": "string", "enum": ["report", "drop"]},
                    "reason": {"type": "string"},
                },
                "required": ["ids", "decision", "reason"],
                "additionalProperties": False,
            },
        },
        "findings": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "severity": {"type": "string", "enum": ["BLOCKING", "MAJOR", "MINOR"]},
                    "title": {"type": "string"},
                    "file": {"type": "string"},
                    "line": {"type": "integer"},
                    "failure": {"type": "string"},
                    "fix": {"type": "string"},
                },
                "required": ["severity", "title", "file", "line", "failure", "fix"],
                "additionalProperties": False,
            },
        },
    },
    "required": ["decisions", "findings"],
    "additionalProperties": False,
}


def _to_usage(res: EvalResult) -> UsageRecord:
    return UsageRecord(
        input_tokens=res.usage.input_tokens,
        output_tokens=res.usage.output_tokens,
        cache_read_input_tokens=res.usage.cache_read_input_tokens,
        cache_creation_input_tokens=res.usage.cache_creation_input_tokens,
        model_usage=res.model_usage,
        reported_cost_usd=res.reported_cost_usd,
        duration_s=res.duration_s,
    )


def _payload(res: EvalResult, required_key: str) -> dict[str, Any]:
    payload = res.structured_output
    if payload is None or required_key not in payload:
        raise RuntimeError(f"Stage returned no structured output: {res.text[:300]}")
    return payload


def format_candidates(outputs: dict[str, dict[str, Any]]) -> str:
    """Number every concern and dismissal so the judge can refer to them."""
    parts = []
    for name, out in outputs.items():
        parts.append(f"### Specialist `{name}`")
        for i, c in enumerate(out["concerns"], 1):
            parts.append(f"- **{name}-C{i}** {json.dumps(c, ensure_ascii=False)}")
        for i, d in enumerate(out["dismissed"], 1):
            parts.append(f"- {name}-D{i} (dismissed) {json.dumps(d, ensure_ascii=False)}")
        if not out["concerns"] and not out["dismissed"]:
            parts.append("- nothing reported")
    return "\n".join(parts)


def render_findings(findings: list[dict[str, Any]]) -> str:
    if not findings:
        return "No issues found."
    order = {"BLOCKING": 0, "MAJOR": 1, "MINOR": 2}
    blocks = []
    for i, f in enumerate(sorted(findings, key=lambda f: order[f["severity"]]), 1):
        blocks.append(
            f"## {i}. [{f['severity']}] {f['title']}\n"
            f"`{f['file']}:{f['line']}`\n\n"
            f"- **Failure:** {f['failure']}\n"
            f"- **Fix:** {f['fix']}"
        )
    return "\n\n".join(blocks)


class MultiAgentReviewer:
    """Runs the specialists and the judge for one commit, caching each stage."""

    def __init__(self, backend: EvalBackend, cache_dir: Path) -> None:
        self.backend = backend
        self.cache_dir = cache_dir

    def _stage(
        self,
        name: str,
        *,
        prompt: str,
        model: str,
        effort: str | None,
        schema: dict[str, Any],
        required_key: str,
        workdir: Path,
        variant: VariantConfig,
        salt: str,
    ) -> StageRecord:
        key = hashlib.sha256(
            json.dumps([name, prompt, model, effort, schema, salt], sort_keys=True).encode()
        ).hexdigest()[:24]
        cache_file = self.cache_dir / f"{key}.json"
        if cache_file.is_file():
            return StageRecord.model_validate_json(cache_file.read_text(encoding="utf-8"))

        for attempt in (1, 2):
            res = self.backend.run(
                EvalRequest(
                    prompt=prompt,
                    workdir=workdir,
                    model=model,
                    effort=effort,
                    json_schema=schema,
                    max_budget_usd=variant.max_budget_usd,
                    read_only=True,
                    timeout_s=variant.timeout_s,
                )
            )
            if res.is_error:
                raise RuntimeError(f"Stage {name} failed: {res.text[:300]}")
            try:
                payload = _payload(res, required_key)
                break
            except RuntimeError:
                if attempt == 2:
                    raise
        record = StageRecord(name=name, model=model, output=payload, usage=_to_usage(res))
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        tmp = cache_file.with_suffix(f".{os.getpid()}.{time.monotonic_ns()}.tmp")
        tmp.write_text(record.model_dump_json(), encoding="utf-8")
        tmp.replace(cache_file)
        return record

    def review(
        self,
        *,
        commit_prompt: str,
        skill_dir: Path,
        variant: VariantConfig,
        workdir: Path,
        repeat: int,
    ) -> tuple[EvalResult, list[StageRecord]]:
        shared = (skill_dir / "shared.md").read_text(encoding="utf-8").strip()
        specialists = sorted((skill_dir / "specialists").glob("*.md"))
        if variant.specialists:
            specialists = [p for p in specialists if p.stem in variant.specialists]
        if not specialists:
            raise ValueError(f"No specialists found in {skill_dir}")

        # The commit and diff come first, so the stages share a prompt-cache prefix.
        def run_specialist(path: Path) -> StageRecord:
            focus = path.read_text(encoding="utf-8").strip()
            return self._stage(
                path.stem,
                prompt=f"{commit_prompt}\n\n{shared}\n\n{focus}\n",
                model=variant.model,
                effort=variant.effort,
                schema=SPECIALIST_SCHEMA,
                required_key="concerns",
                workdir=workdir,
                variant=variant,
                salt=str(repeat),
            )

        with ThreadPoolExecutor(max_workers=len(specialists)) as pool:
            stages = list(pool.map(run_specialist, specialists))

        candidates = format_candidates({s.name: s.output for s in stages})
        judge_text = (skill_dir / "judge.md").read_text(encoding="utf-8").strip()
        judge = self._stage(
            "judge",
            prompt=f"{commit_prompt}\n\n{judge_text}\n\n## Specialist reports\n\n{candidates}\n",
            model=variant.judge_model or variant.model,
            effort=variant.judge_effort or variant.effort,
            schema=JUDGE_REVIEW_SCHEMA,
            required_key="findings",
            workdir=workdir,
            variant=variant,
            salt=str(repeat),
        )
        stage_list = [*stages, judge]
        usages = [s.usage for s in stage_list]
        model_usage: dict[str, dict[str, Any]] = {}
        for s in stage_list:
            for model, entry in s.usage.model_usage.items():
                total = model_usage.setdefault(model, {})
                for k, v in entry.items():
                    if isinstance(v, int | float) and k not in ("contextWindow", "maxOutputTokens"):
                        total[k] = total.get(k, 0) + v
        result = EvalResult(
            text=render_findings(judge.output["findings"]),
            structured_output=judge.output,
            usage=TokenUsage(
                input_tokens=sum(u.input_tokens for u in usages),
                output_tokens=sum(u.output_tokens for u in usages),
                cache_read_input_tokens=sum(u.cache_read_input_tokens for u in usages),
                cache_creation_input_tokens=sum(u.cache_creation_input_tokens for u in usages),
            ),
            model_usage=model_usage,
            reported_cost_usd=sum(u.reported_cost_usd or 0.0 for u in usages),
            # Specialists run in parallel, so wall time is the slowest one plus the judge.
            duration_s=max(s.usage.duration_s for s in stages) + judge.usage.duration_s,
        )
        return result, stage_list
