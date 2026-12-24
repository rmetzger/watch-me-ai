"""Multi-agent review: parallel specialists collect concerns, one judge verifies them.

The structure follows Sashiko (https://sashiko.dev): each specialist has a single focus
and reports both concerns and the candidates it dismissed, and the judge accepts neither
without proof from the code. A skill directory contains ``shared.md``, ``judge.md`` and
one file per specialist in ``specialists/``.

With ``verify_path`` set, three stages replace the judge: triage sorts the claims into
cases, every open case gets its own verification agent, and a report stage merges the
confirmed ones.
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

_FINDING: dict[str, Any] = {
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
            "items": _FINDING,
        },
    },
    "required": ["decisions", "findings"],
    "additionalProperties": False,
}


TRIAGE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "cases": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "ids": {"type": "array", "items": {"type": "string"}},
                    "claim": {"type": "string"},
                    "reason": {"type": "string", "description": "Why this route."},
                    "route": {"type": "string", "enum": ["report", "drop", "verify"]},
                    "question": {"type": "string", "description": "Empty unless verify."},
                },
                "required": ["ids", "claim", "reason", "route", "question"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["cases"],
    "additionalProperties": False,
}

VERIFY_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        # First, so that the evidence is written before the verdict.
        "proof": {"type": "string"},
        "verdict": {"type": "string", "enum": ["confirmed", "refuted", "unproven"]},
        "worth_reporting": {"type": "boolean"},
        **_FINDING["properties"],
        "also_found": {"type": "array", "items": _FINDING},
    },
    "required": ["proof", "verdict", "worth_reporting", *_FINDING["required"], "also_found"],
    "additionalProperties": False,
}

REPORT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {"findings": {"type": "array", "items": _FINDING}},
    "required": ["findings"],
    "additionalProperties": False,
}

# Where the runner puts the files of VariantConfig.verify_path inside the skill copy.
VERIFY_DIR = "verify"
MAX_PARALLEL_VERIFIERS = 6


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


def _candidate_lines(name: str, out: dict[str, Any]) -> dict[str, str]:
    """One line per concern and dismissal, keyed by an id the later stages can refer to."""
    lines = {}
    for i, c in enumerate(out["concerns"], 1):
        lines[f"{name}-C{i}"] = f"- **{name}-C{i}** {json.dumps(c, ensure_ascii=False)}"
    for i, d in enumerate(out["dismissed"], 1):
        lines[f"{name}-D{i}"] = f"- {name}-D{i} (dismissed) {json.dumps(d, ensure_ascii=False)}"
    return lines


def format_candidates(outputs: dict[str, dict[str, Any]]) -> str:
    parts = []
    for name, out in outputs.items():
        parts.append(f"### Specialist `{name}`")
        parts.extend(_candidate_lines(name, out).values())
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
        commit_brief: str | None = None,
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

        def run_judge_stage(
            name: str,
            text: str,
            schema: dict[str, Any],
            key: str,
            context: str = commit_prompt,
        ) -> StageRecord:
            return self._stage(
                name,
                prompt=f"{context}\n\n{text}\n",
                model=variant.judge_model or variant.model,
                effort=variant.judge_effort or variant.effort,
                schema=schema,
                required_key=key,
                workdir=workdir,
                variant=variant,
                salt=str(repeat),
            )

        # Specialists run in parallel, so wall time is the slowest one plus the later stages.
        duration = max(s.usage.duration_s for s in stages)
        outputs = {s.name: s.output for s in stages}
        reports = f"## Specialist reports\n\n{format_candidates(outputs)}"
        if variant.verify_path is None:
            judge_text = (skill_dir / "judge.md").read_text(encoding="utf-8").strip()
            final = run_judge_stage(
                "judge", f"{judge_text}\n\n{reports}", JUDGE_REVIEW_SCHEMA, "findings"
            )
            stage_list = [*stages, final]
        else:
            texts = {
                name: (skill_dir / VERIFY_DIR / f"{name}.md").read_text(encoding="utf-8").strip()
                for name in ("triage", "verify", "report")
            }
            triage = run_judge_stage(
                "triage", f"{texts['triage']}\n\n{reports}", TRIAGE_SCHEMA, "cases"
            )
            lines = {
                k: v for n, out in outputs.items() for k, v in _candidate_lines(n, out).items()
            }
            cases = triage.output["cases"]
            seen = {i for c in cases for i in c["ids"]}
            # A concern triage forgot must not vanish silently.
            cases = cases + [
                {
                    "ids": [i],
                    "claim": "See the specialist report.",
                    "route": "verify",
                    "question": "Is this defect real, reachable and due to this commit?",
                }
                for i in lines
                if i not in seen and "-C" in i
            ]
            # A large diff would dominate the cost of every verifier.
            brief = commit_brief or commit_prompt
            open_cases = [c for c in cases if c["route"] == "verify"]

            def run_verifier(item: tuple[int, dict[str, Any]]) -> StageRecord:
                n, case = item
                sources = "\n".join(lines[i] for i in case["ids"] if i in lines)
                return run_judge_stage(
                    f"verify-{n}",
                    f"{texts['verify']}\n\n## The claim\n\n{case['claim']}\n\n"
                    f"Question that decides it: {case['question']}\n\n"
                    f"## What the specialists wrote\n\n{sources or '- nothing'}",
                    VERIFY_SCHEMA,
                    "verdict",
                    brief,
                )

            with ThreadPoolExecutor(max_workers=MAX_PARALLEL_VERIFIERS) as pool:
                verifiers = list(pool.map(run_verifier, enumerate(open_cases, 1)))
            settled = [
                {"case": c["claim"], "verdict": "confirmed at triage", "proof": c["reason"]}
                for c in cases
                if c["route"] == "report"
            ] + [
                {"case": c["claim"], **v.output}
                for c, v in zip(open_cases, verifiers, strict=True)
                if (v.output["verdict"] == "confirmed" and v.output["worth_reporting"])
                or v.output["also_found"]
            ]
            settled_text = "\n".join(f"- {json.dumps(c, ensure_ascii=False)}" for c in settled)
            duration += triage.usage.duration_s
            duration += max((v.usage.duration_s for v in verifiers), default=0.0)
            if settled:
                final = run_judge_stage(
                    "report",
                    f"{texts['report']}\n\n## Settled cases\n\n{settled_text}",
                    REPORT_SCHEMA,
                    "findings",
                    brief,
                )
            else:
                final = StageRecord(
                    name="report", model="none", output={"findings": []}, usage=UsageRecord()
                )
            stage_list = [*stages, triage, *verifiers, final]
        duration += final.usage.duration_s
        usages = [s.usage for s in stage_list]
        model_usage: dict[str, dict[str, Any]] = {}
        for s in stage_list:
            for model, entry in s.usage.model_usage.items():
                total = model_usage.setdefault(model, {})
                for k, v in entry.items():
                    if isinstance(v, int | float) and k not in ("contextWindow", "maxOutputTokens"):
                        total[k] = total.get(k, 0) + v
        result = EvalResult(
            text=render_findings(final.output["findings"]),
            structured_output=final.output,
            usage=TokenUsage(
                input_tokens=sum(u.input_tokens for u in usages),
                output_tokens=sum(u.output_tokens for u in usages),
                cache_read_input_tokens=sum(u.cache_read_input_tokens for u in usages),
                cache_creation_input_tokens=sum(u.cache_creation_input_tokens for u in usages),
            ),
            model_usage=model_usage,
            reported_cost_usd=sum(u.reported_cost_usd or 0.0 for u in usages),
            duration_s=duration,
        )
        return result, stage_list
