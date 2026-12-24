import json
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from flink_reviewer.backends import AgentResult, AgentTask
from flink_reviewer.config import project_root
from flink_reviewer.eval.audit import audit_review
from flink_reviewer.eval.backends import EvalRequest, EvalResult, TokenUsage, _minimal_env
from flink_reviewer.eval.mining import blame_ranges, is_prod_file, mine_pairs
from flink_reviewer.eval.models import SampleRunResult, UsageRecord, VariantConfig, load_eval_set
from flink_reviewer.eval.multi_agent import MultiAgentReviewer, render_findings
from flink_reviewer.eval.report import render_report
from flink_reviewer.eval.validate import validate_pairs, write_eval_set
from flink_reviewer.eval.worker_review import run_worker_review
from flink_reviewer.git_worktree import read_commit_info


def _concern(title: str) -> dict[str, Any]:
    return {
        "title": title,
        "file": "Foo.java",
        "line": 1,
        "trigger": "t",
        "wrong_behavior": "w",
        "evidence": "e",
        "confidence": 0.5,
    }


def _finding(title: str, severity: str) -> dict[str, Any]:
    return {
        "severity": severity,
        "title": title,
        "file": "Foo.java",
        "line": 1,
        "failure": "f",
        "fix": "x",
    }


class _StageBackend:
    """Answers specialist prompts with one concern named after the focus, the judge with one."""

    def __init__(self) -> None:
        self.calls: list[EvalRequest] = []

    def run(self, request: EvalRequest) -> EvalResult:
        self.calls.append(request)
        assert request.json_schema is not None
        if "findings" in request.json_schema["properties"]:
            out = {"decisions": [], "findings": [_finding("kept", "MAJOR")]}
        else:
            focus = "alpha" if "FOCUS-ALPHA" in request.prompt else "beta"
            out = {"concerns": [_concern(f"from {focus}")], "dismissed": []}
        return EvalResult(
            text="",
            structured_output=out,
            usage=TokenUsage(input_tokens=10, output_tokens=1),
            model_usage={request.model: {"inputTokens": 10, "costUSD": 0.1}},
            reported_cost_usd=0.1,
            duration_s=2.0,
        )


def _skill(tmp_path: Path) -> tuple[Path, VariantConfig]:
    skill = tmp_path / "skill"
    (skill / "specialists").mkdir(parents=True)
    (skill / "shared.md").write_text("SHARED", encoding="utf-8")
    (skill / "judge.md").write_text("JUDGE", encoding="utf-8")
    (skill / "specialists" / "alpha.md").write_text("FOCUS-ALPHA", encoding="utf-8")
    (skill / "specialists" / "beta.md").write_text("FOCUS-BETA", encoding="utf-8")
    variant = VariantConfig(
        name="v",
        skill="s",
        skill_path="skill",
        model="m-spec",
        judge_model="m-judge",
        pipeline="multi-agent",
    )
    return skill, variant


def test_multi_agent_passes_concerns_to_judge_and_caches_stages(tmp_path: Path) -> None:
    skill, variant = _skill(tmp_path)
    backend = _StageBackend()
    reviewer = MultiAgentReviewer(backend, tmp_path / "cache")

    def review() -> tuple[EvalResult, list[Any]]:
        return reviewer.review(
            commit_prompt="DIFF", skill_dir=skill, variant=variant, workdir=tmp_path, repeat=1
        )

    result, stages = review()
    assert [s.name for s in stages] == ["alpha", "beta", "judge"]
    judge_call = backend.calls[-1]
    assert judge_call.model == "m-judge"
    assert "alpha-C1" in judge_call.prompt and "from beta" in judge_call.prompt
    assert all(c.prompt.startswith("DIFF") for c in backend.calls)
    assert "[MAJOR] kept" in result.text
    assert result.reported_cost_usd == pytest.approx(0.3)
    assert result.duration_s == 4.0
    assert result.model_usage["m-spec"]["inputTokens"] == 20

    review()
    assert len(backend.calls) == 3  # all stages cached

    (skill / "judge.md").write_text("JUDGE v2", encoding="utf-8")
    review()
    assert len(backend.calls) == 4  # only the judge ran again


def test_variant_hash_covers_all_files_of_a_skill_directory(tmp_path: Path) -> None:
    skill, variant = _skill(tmp_path)
    before = variant.content_hash(tmp_path)
    (skill / "specialists" / "beta.md").write_text("changed", encoding="utf-8")
    assert variant.content_hash(tmp_path) != before


def test_render_findings_orders_by_severity() -> None:
    assert render_findings([]) == "No issues found."
    text = render_findings([_finding("small", "MINOR"), _finding("big", "BLOCKING")])
    assert text.index("big") < text.index("small")


def test_minimal_env_drops_session_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CLAUDE_EFFORT", "low")
    monkeypatch.setenv("CLAUDE_CODE_MESSAGING_TOKEN", "secret")
    monkeypatch.setenv("CLAUDE_CODE_USE_BEDROCK", "1")
    env = _minimal_env()
    assert "CLAUDE_EFFORT" not in env
    assert "CLAUDE_CODE_MESSAGING_TOKEN" not in env
    assert env["CLAUDE_CODE_USE_BEDROCK"] == "1"


class _FixedBackend:
    def __init__(self, output: dict[str, Any]) -> None:
        self.output = output
        self.calls: list[EvalRequest] = []

    def run(self, request: EvalRequest) -> EvalResult:
        self.calls.append(request)
        return EvalResult(text="", structured_output=self.output, reported_cost_usd=0.2)


def test_audit_acceptance_shows_up_in_report(tmp_path: Path) -> None:
    backend = _FixedBackend(
        {
            "findings": [
                {"title": "a", "status": "confirmed", "would_fix": True, "reason": "r"},
                {"title": "b", "status": "confirmed", "would_fix": False, "reason": "r"},
                {"title": "c", "status": "refuted", "would_fix": False, "reason": "r"},
                {"title": "d", "status": "unproven", "would_fix": True, "reason": "r"},
            ]
        }
    )
    audit = audit_review(
        backend=backend, model="m", commit_prompt="DIFF", review_text="REVIEW", workdir=tmp_path
    )
    assert [f.accepted for f in audit.findings] == [True, False, False, False]
    assert "REVIEW" in backend.calls[0].prompt
    result = SampleRunResult(
        eval_set="s",
        sample_id="FLINK-1",
        subsystem="core",
        split="dev",
        introducing_sha="abc",
        variant_name="v",
        variant_hash="h",
        skill="s",
        model="m",
        repeat=1,
        review_text="REVIEW",
        review_usage=UsageRecord(),
        audit=audit,
        timestamp="t",
    )
    assert "25% (1/4 findings, 1 reviews)" in render_report([result])


def test_blame_ranges_cover_deletions_and_neighbors_of_insertions() -> None:
    diff = "@@ -10,2 +10,3 @@ x\n@@ -20 +21 @@\n@@ -30,0 +32,2 @@\n@@ -0,0 +1 @@\n"
    assert blame_ranges(diff) == [(10, 11), (20, 20), (30, 31)]


def test_is_prod_file() -> None:
    assert is_prod_file("flink-core/src/main/java/A.java")
    assert is_prod_file("flink-python/pyflink/table/a.py")
    assert not is_prod_file("flink-core/src/test/java/A.java")
    assert not is_prod_file("flink-python/pyflink/table/tests/a.py")


def test_mine_validate_and_write_set(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    src = repo / "flink-core/src/main/java/Foo.java"
    src.parent.mkdir(parents=True)

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
        ).stdout.strip()

    def commit(body: str, message: str) -> str:
        src.write_text(body, encoding="utf-8")
        git("add", ".")
        git("commit", "-m", message)
        return git("rev-parse", "HEAD")

    git("init", "-b", "master")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "Test")
    commit("class Foo {\n}\n", "[FLINK-1] base")
    intro = commit(
        "class Foo {\n  int a() {\n    int x = 1;\n    int y = 2;\n    return x - y;\n  }\n}\n",
        "[FLINK-2][core] Add a (#12345)",
    )
    fix = commit(
        "class Foo {\n  int a() {\n    int x = 1;\n    int y = 2;\n    return x + y;\n  }\n}\n",
        "[FLINK-3][core] Fix wrong sum",
    )

    pairs = mine_pairs(repo, workers=1)
    assert [(p.bug_jira, p.intro_sha, p.fix_sha) for p in pairs] == [("FLINK-3", intro, fix)]
    assert pairs[0].intro_pr == 12345
    assert mine_pairs(repo, exclude_jiras={"FLINK-3"}, workers=1) == []

    backend = _FixedBackend(
        {
            "is_functional_bug": True,
            "introduced_by_commit": True,
            "detectable_in_review": True,
            "confidence": 0.95,
            "subsystem": "core",
            "problem_description": "Subtracts instead of adding.",
            "reasoning": "r",
        }
    )
    for _ in range(2):  # the second round is served from the cache
        validated = validate_pairs(backend, "m", repo, pairs, cache_dir=tmp_path / "c")
    assert len(backend.calls) == 1

    root = tmp_path / "root"
    (root / "eval" / "sets").mkdir(parents=True)
    (root / "eval" / "truth").mkdir()
    n = write_eval_set(
        validated, root=root, name="mined", description="d", holdout_from="2020-01-01"
    )
    assert n == 1
    text = (root / "eval" / "sets" / "mined.toml").read_text(encoding="utf-8")
    assert "Subtracts" not in text and fix not in text
    assert load_eval_set("mined", root=root).samples[0].split == "holdout"
    truth = json.loads((root / "eval" / "truth" / "FLINK-3.json").read_text(encoding="utf-8"))
    assert truth["fix_sha"] == fix


def test_worker_review_uses_the_worker_prompts_and_format(tmp_path: Path) -> None:
    class Worker:
        name = "fake"

        def __init__(self) -> None:
            self.tasks: list[AgentTask] = []

        def run(self, task: AgentTask) -> AgentResult:
            self.tasks.append(task)
            output: dict[str, Any] = {"coverage": [], "concerns": [], "dismissed": []}
            if "summary" in task.schema["properties"]:
                comment = {
                    "path": "A.java",
                    "line": 1,
                    "side": "RIGHT",
                    "severity": "blocking",
                    "category": "correctness",
                    "body": "Wrong sum.",
                    "confidence": 0.9,
                }
                output = {
                    "decisions": [],
                    "summary": "Adds a sum.",
                    "verdict": "REQUEST_CHANGES",
                    "risk": "low",
                    "risk_reason": "Small.",
                    "comments": [comment],
                }
            return AgentResult(output, task.model, 1.0, 1, 0.5, {"total": {"input_tokens": 7}})

    repo = tmp_path / "repo"
    repo.mkdir()
    shas = []
    for args in (
        ["init", "-q"],
        ["-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "a"],
        ["-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "b"],
    ):
        if "commit" in args:
            (repo / "A.java").write_text(f"sum {args[-1]}\n")
            subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), *args], check=True)
        if "commit" in args:
            head = subprocess.run(
                ["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True
            )
            shas.append(head.stdout.decode().strip())
    root = tmp_path / "root"
    shutil.copytree(project_root() / "config", root / "config")
    shutil.copytree(project_root() / "prompts", root / "prompts")
    skill, variant = _skill(root)
    backend = Worker()

    result = run_worker_review(
        root=root,
        skill_path=skill,
        variant=variant,
        commit=read_commit_info(repo, shas[1], shas[0]),
        workdir=repo,
        repeat=1,
        backend=backend,
    )

    assert result.text == "Adds a sum.\n\n## [blocking] `A.java:1`\n\nWrong sum."
    assert result.reported_cost_usd == 1.5 and result.usage.input_tokens == 21
    assert [t.model for t in backend.tasks] == ["m-spec", "m-spec", "m-judge"]
    assert "sum b" in backend.tasks[0].prompt
    assert "cannot run code, tests or git" in backend.tasks[0].system_prompt
