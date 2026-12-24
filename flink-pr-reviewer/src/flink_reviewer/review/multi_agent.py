"""Multi-agent review for the worker: parallel specialists, then one judge.

Uses the skill directories and stage schemas of the eval harness
(``eval/multi_agent.py``). It differs from the harness where the worker does: the
agents can only read files, the instructions are in the system prompt, apart from
the PR's untrusted text, and the judge returns the worker's review format.
"""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any

from flink_reviewer.backends import (
    AgentResult,
    AgentTask,
    Backend,
    BackendError,
    BackendTimeoutError,
    UsageLimitError,
)
from flink_reviewer.eval.multi_agent import (
    JUDGE_REVIEW_SCHEMA,
    SPECIALIST_SCHEMA,
    format_candidates,
)
from flink_reviewer.review.schema import output_json_schema


def judge_schema() -> dict[str, Any]:
    """The review format, plus a decision per concern, written before the review."""
    schema = output_json_schema()
    decisions = JUDGE_REVIEW_SCHEMA["properties"]["decisions"]
    schema["properties"] = {"decisions": decisions, **schema["properties"]}
    schema["required"] = ["decisions", *schema["required"]]
    return schema


def run_multi_agent(
    backend: Backend,
    *,
    skill_dir: Path,
    specialist_prompt: Callable[[str], str],  # skill text -> system prompt
    judge_prompt: Callable[[str], str],
    prompt: str,
    workdir: Path,
    model: str,
    judge_model: str,
    effort: str,
    timeout_s: int,
    cache_dir: Path,
    extra_specialists: dict[str, str] | None = None,  # name -> complete instructions
) -> AgentResult:
    started = time.monotonic()
    shared = (skill_dir / "shared.md").read_text(encoding="utf-8").strip()
    judge = (skill_dir / "judge.md").read_text(encoding="utf-8").strip()
    specialists = {
        path.stem: f"{shared}\n\n{path.read_text(encoding='utf-8').strip()}"
        for path in sorted((skill_dir / "specialists").glob("*.md"))
    }
    if not specialists:
        raise ValueError(f"no specialists in {skill_dir}")
    specialists |= extra_specialists or {}
    stages = _Stages(backend, cache_dir)

    def run_specialist(instructions: str) -> AgentResult:
        return stages.run(
            AgentTask(
                system_prompt=specialist_prompt(instructions),
                prompt=prompt,
                workdir=workdir,
                schema=SPECIALIST_SCHEMA,
                model=model,
                effort=effort,
                timeout_s=timeout_s,
            )
        )

    with ThreadPoolExecutor(max_workers=len(specialists)) as pool:
        reports = list(pool.map(run_specialist, specialists.values()))
    candidates = format_candidates(
        {name: r.output for name, r in zip(specialists, reports, strict=True)}
    )
    final = stages.run(
        AgentTask(
            system_prompt=judge_prompt(judge),
            prompt=f"{prompt}\n\n<specialist_reports>\n{candidates}\n</specialist_reports>",
            workdir=workdir,
            schema=judge_schema(),
            model=judge_model or model,
            effort=effort,
            timeout_s=timeout_s,
        )
    )
    stages.clear()
    output = {k: v for k, v in final.output.items() if k != "decisions"}
    return _combine([*reports, final], output, time.monotonic() - started)


class _Stages:
    """Runs agents and keeps their results until the review is complete.

    A usage limit in the last stage puts the job back in the queue. The next
    attempt then doesn't pay for the finished stages again.
    """

    def __init__(self, backend: Backend, cache_dir: Path) -> None:
        self._backend = backend
        self._cache_dir = cache_dir
        self._files: list[Path] = []

    def run(self, task: AgentTask) -> AgentResult:
        key = json.dumps(
            [task.system_prompt, task.prompt, task.schema, task.model, task.effort]
        ).encode()
        path = self._cache_dir / f"{hashlib.sha256(key).hexdigest()[:24]}.json"
        self._files.append(path)
        if path.is_file():
            return AgentResult(**json.loads(path.read_text(encoding="utf-8")))
        try:
            result = self._backend.run(task)
        except (UsageLimitError, BackendTimeoutError):
            raise
        except BackendError:
            # With four agents per review, one bad answer shouldn't lose the others' work.
            result = self._backend.run(task)
        self._cache_dir.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(asdict(result)), encoding="utf-8")
        tmp.replace(path)
        return result

    def clear(self) -> None:
        for path in self._files:
            path.unlink(missing_ok=True)


def _combine(results: list[AgentResult], output: dict[str, Any], duration_s: float) -> AgentResult:
    models = dict.fromkeys(m for r in results for m in r.model.split(","))
    costs = [r.cost_usd_estimate for r in results]
    by_model: dict[str, dict[str, Any]] = {}
    for r in results:
        for name, usage in r.usage.get("by_model", {}).items():
            _add(by_model.setdefault(name, {}), usage)
    total: dict[str, Any] = {}
    for r in results:
        _add(total, r.usage.get("total", {}))
    return replace(
        results[-1],
        output=output,
        model=",".join(models),
        duration_s=duration_s,
        num_turns=sum(r.num_turns or 0 for r in results),
        cost_usd_estimate=None if None in costs else sum(c for c in costs if c is not None),
        usage={"total": total, "by_model": by_model},
    )


def _add(total: dict[str, Any], usage: dict[str, Any]) -> None:
    """Sum the counters; limits such as contextWindow aren't counters."""
    for key, value in usage.items():
        if isinstance(value, int | float) and key not in ("contextWindow", "maxOutputTokens"):
            total[key] = total.get(key, 0) + value
