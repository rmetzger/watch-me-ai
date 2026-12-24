import json
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

import flink_reviewer.eval.runner as runner_mod
from flink_reviewer.eval.backends import (
    AgyEvalBackend,
    ClaudeCodeEvalBackend,
    EvalRequest,
    EvalResult,
    TokenUsage,
    parse_agy_json,
    parse_claude_json,
)
from flink_reviewer.eval.models import (
    EvalSample,
    EvalSet,
    JudgeVerdict,
    SampleRunResult,
    UsageRecord,
    VariantConfig,
)
from flink_reviewer.eval.pricing import estimate_cost_usd
from flink_reviewer.eval.report import load_run_results, render_report
from flink_reviewer.eval.runner import build_review_prompt, run_eval
from flink_reviewer.git_worktree import CommitInfo, isolated_checkout, read_commit_info


def _init_temp_repo(tmp_path: Path) -> tuple[Path, str, str, str]:
    repo = tmp_path / "repo"
    repo.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-C", str(repo), *args],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    git("init", "-b", "master")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "Test")
    (repo / "Foo.java").write_text("class Foo { int x() { return 1; } }\n", encoding="utf-8")
    git("add", "Foo.java")
    git("commit", "-m", "initial commit")
    parent = git("rev-parse", "HEAD")

    (repo / "Foo.java").write_text("class Foo { int x() { return 0; } }\n", encoding="utf-8")
    git("add", "Foo.java")
    git("commit", "-m", "[FLINK-99999] change return value")
    intro = git("rev-parse", "HEAD")

    # Add a future fix commit that must NEVER be visible to reviewers checking out `intro`.
    (repo / "Foo.java").write_text("class Foo { int x() { return 1; } }\n", encoding="utf-8")
    git("add", "Foo.java")
    git("commit", "-m", "[FLINK-99999] fix regression")
    future_fix = git("rev-parse", "HEAD")

    return repo, parent, intro, future_fix


class _FakeBackend:
    def __init__(self, *, fail_judge: bool = False) -> None:
        self.calls: list[EvalRequest] = []
        self.fail_judge = fail_judge

    def run(self, request: EvalRequest) -> EvalResult:
        self.calls.append(request)
        if request.json_schema is not None:
            if self.fail_judge:
                raise RuntimeError("judge timeout")
            verdict = {
                "verdict": "caught",
                "confidence": 0.9,
                "matched_excerpt": "returns 0 instead of 1",
                "reasoning": "Matches ground truth bug.",
                "total_findings": 1,
                "likely_noise_findings": 0,
            }
            return EvalResult(
                text=json.dumps(verdict),
                structured_output=verdict,
                usage=TokenUsage(input_tokens=500, output_tokens=80),
                reported_cost_usd=0.01,
                duration_s=1.2,
            )
        return EvalResult(
            text="Finding: Foo.x() now returns 0 instead of 1.",
            usage=TokenUsage(input_tokens=1200, output_tokens=200, cache_read_input_tokens=300),
            model_usage={"claude-sonnet-5-6": {"inputTokens": 1200, "outputTokens": 200}},
            reported_cost_usd=0.123,
            duration_s=4.5,
        )


def _make_project(tmp_path: Path, intro: str, sample_id: str = "FLINK-99999") -> Path:
    root = tmp_path / "proj"
    (root / "eval" / "truth").mkdir(parents=True, exist_ok=True)
    (root / "eval" / "skills").mkdir(parents=True, exist_ok=True)
    (root / "eval" / "skills" / "s.md").write_text("Check return values.", encoding="utf-8")
    (root / "eval" / "truth" / f"{sample_id}.json").write_text(
        json.dumps(
            {
                "id": sample_id,
                "bug_jira": sample_id,
                "introducing_sha": intro,
                "subsystem": "runtime",
                "problem_description": "x() returns 0 instead of 1.",
            }
        ),
        encoding="utf-8",
    )
    return root


def test_parse_agy_json_and_command() -> None:
    raw = json.dumps(
        {
            "conversation_id": "abc",
            "status": "SUCCESS",
            "response": "Found a bug.",
            "duration_seconds": 2.4,
            "num_turns": 1,
            "usage": {
                "input_tokens": 12000,
                "output_tokens": 300,
                "thinking_tokens": 150,
                "cache_read_tokens": 4000,
                "total_tokens": 12300,
            },
        }
    )
    res = parse_agy_json(raw, duration_s=9.9)
    assert res.text == "Found a bug."
    assert res.duration_s == 2.4
    assert res.usage.input_tokens == 12000
    assert res.usage.output_tokens == 300
    assert res.usage.cache_read_input_tokens == 4000
    assert res.reported_cost_usd is None
    assert not res.is_error

    cmd = AgyEvalBackend().build_command(
        EvalRequest(prompt="p", workdir=Path("."), model="gemini-helium-high"), "p"
    )
    assert "--model" in cmd and "gemini-helium-high" in cmd
    assert "--sandbox" in cmd and "--mode" in cmd and "plan" in cmd


def test_parse_claude_json() -> None:
    raw = json.dumps(
        {
            "result": "One bug found.",
            "total_cost_usd": 0.42,
            "duration_ms": 3500,
            "is_error": False,
            "usage": {
                "input_tokens": 1000,
                "output_tokens": 250,
                "cache_read_input_tokens": 400,
                "cache_creation_input_tokens": 50,
            },
            "modelUsage": {"claude-opus-5-6": {"inputTokens": 1000, "outputTokens": 250}},
        }
    )
    res = parse_claude_json(raw, duration_s=9.9)
    assert res.text == "One bug found."
    assert res.reported_cost_usd == 0.42
    assert res.duration_s == 3.5
    assert res.usage.total_tokens == 1700
    assert not res.is_error


def test_claude_backend_command_is_read_only_and_isolated() -> None:
    backend = ClaudeCodeEvalBackend("claude")
    cmd = backend.build_command(
        EvalRequest(prompt="hi", workdir=Path("."), model="claude-opus-5-6", max_budget_usd=2.0)
    )
    assert "--no-session-persistence" in cmd
    assert "--disable-slash-commands" in cmd
    assert "--strict-mcp-config" in cmd
    assert "--setting-sources" in cmd and "project" in cmd
    assert "--model" in cmd and "claude-opus-5-6" in cmd
    assert "--permission-mode" in cmd and "dontAsk" in cmd
    assert "--disallowedTools" in cmd

    judge_cmd = backend.build_command(
        EvalRequest(prompt="judge", workdir=Path("."), model="claude-sonnet-5-6", no_tools=True)
    )
    assert "--restricted" in judge_cmd
    assert "--tools" in judge_cmd and "" in judge_cmd


def test_pricing_estimate_from_model_usage() -> None:
    cost = estimate_cost_usd(
        model="claude-sonnet-5-6",
        usage=TokenUsage(input_tokens=1_000_000, output_tokens=100_000),
        model_usage={
            "claude-sonnet-5-6": {
                "inputTokens": 1_000_000,
                "outputTokens": 100_000,
                "cacheReadInputTokens": 0,
                "cacheCreationInputTokens": 0,
            }
        },
        pricing={"claude-sonnet-5-6": {"input_per_1m": 3.0, "output_per_1m": 15.0}},
    )
    assert cost == 4.5


def test_build_review_prompt_excludes_ground_truth() -> None:
    sample = EvalSample(id="FLINK-1", subsystem="runtime", introducing_sha="abc", parent_sha="def")
    commit = CommitInfo(
        sha="abc",
        parent_sha="def",
        subject="[FLINK-0] original change",
        body="original body",
        diff="-1\n+0\n",
        changed_files=["Foo.java"],
    )
    prompt = build_review_prompt(sample, commit, "Review carefully.")
    assert "FLINK-1" not in prompt
    assert "original change" in prompt
    assert "Review carefully." in prompt


def test_isolated_checkout_blocks_future_history_and_uses_unique_paths(tmp_path: Path) -> None:
    repo, parent, intro, future_fix = _init_temp_repo(tmp_path)

    with (
        isolated_checkout(repo, intro, parent) as wt1,
        isolated_checkout(repo, intro, parent) as wt2,
    ):
        assert wt1 != wt2
        assert (wt1 / "Foo.java").is_file()
        assert (wt2 / "Foo.java").is_file()
        # Neither checkout sits inside the source repo tree.
        assert not wt1.is_relative_to(repo)
        # Future fix commit must not exist in the isolated checkout's object DB.
        lookup = subprocess.run(
            ["git", "-C", str(wt1), "cat-file", "-t", future_fix],
            capture_output=True,
            text=True,
        )
        assert lookup.returncode != 0
        all_log = subprocess.run(
            ["git", "-C", str(wt1), "log", "--all", "--format=%H"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.splitlines()
        assert intro in all_log
        assert parent in all_log
        assert future_fix not in all_log
        assert not (wt1 / ".git" / "FETCH_HEAD").exists()

    assert not wt1.exists()
    assert not wt2.exists()


def test_eval_runner_caching_rejudge_corrupt_recovery_and_full_report(tmp_path: Path) -> None:
    repo, parent, intro, _ = _init_temp_repo(tmp_path)
    root = _make_project(tmp_path, intro, "FLINK-99999")
    # Second sample reusing the same commit under a different ID to test filtered retries.
    _make_project(tmp_path, intro, "FLINK-99998")

    info = read_commit_info(repo, intro, parent)
    assert info.changed_files == ["Foo.java"]

    eval_set = EvalSet(
        name="mini",
        samples=[
            EvalSample(
                id="FLINK-99999",
                subsystem="runtime",
                introducing_sha=intro,
                parent_sha=parent,
            ),
            EvalSample(
                id="FLINK-99998",
                subsystem="runtime",
                introducing_sha=intro,
                parent_sha=parent,
            ),
        ],
    )
    variant = VariantConfig(
        name="v-test",
        skill="s",
        skill_path="eval/skills/s.md",
        model="claude-sonnet-5-6",
    )
    run_dir = tmp_path / "run"

    # 1. Run with skip_judge=True, verify reviewer ran outside harness root.
    backend = _FakeBackend()
    res_unjudged = run_eval(
        root=root,
        repo=repo,
        eval_set=eval_set,
        variants=[variant],
        backend=backend,
        run_dir=run_dir,
        skip_judge=True,
        sample_ids={"FLINK-99999"},
        ledger_path=tmp_path / "ledger.jsonl",
    )
    assert len(res_unjudged) == 1
    assert res_unjudged[0].judge is None
    assert len(backend.calls) == 1
    assert not backend.calls[0].workdir.is_relative_to(root)

    # 2. Run again with judging enabled: must reuse cached review and ONLY call judge.
    res_judged = run_eval(
        root=root,
        repo=repo,
        eval_set=eval_set,
        variants=[variant],
        backend=backend,
        run_dir=run_dir,
        skip_judge=False,
        sample_ids={"FLINK-99999"},
        ledger_path=tmp_path / "ledger.jsonl",
    )
    assert res_judged[0].judge is not None
    assert res_judged[0].judge.verdict == "caught"
    assert len(backend.calls) == 2  # 1 original review + 1 judge (no duplicate review)
    assert backend.calls[1].no_tools is True

    # 3. Third run with unchanged inputs is a full cache hit (0 new backend calls).
    run_eval(
        root=root,
        repo=repo,
        eval_set=eval_set,
        variants=[variant],
        backend=backend,
        run_dir=run_dir,
        sample_ids={"FLINK-99999"},
        ledger_path=tmp_path / "ledger.jsonl",
    )
    assert len(backend.calls) == 2

    # 4. Run FLINK-99998 with a failing judge: review cost recorded, judge fails.
    failing_backend = _FakeBackend(fail_judge=True)
    res_jfail = run_eval(
        root=root,
        repo=repo,
        eval_set=eval_set,
        variants=[variant],
        backend=failing_backend,
        run_dir=run_dir,
        sample_ids={"FLINK-99998"},
        ledger_path=tmp_path / "ledger.jsonl",
    )
    assert res_jfail[0].review_error is None
    assert res_jfail[0].judge_error is not None
    assert res_jfail[0].review_usage.reported_cost_usd == 0.123
    # Filtered retry must still render report.md with BOTH samples from run_dir,
    # and Total cost must include the judge-failed run's recorded review cost ($0.123 * 2 = $0.25).
    report_txt = (run_dir / "report.md").read_text(encoding="utf-8")
    assert "FLINK-99999" in report_txt
    assert "FLINK-99998" in report_txt
    assert "$0.25" in report_txt

    # 5. Resume FLINK-99998 with working backend: reuses paid review and runs ONLY judge.
    recovery_backend = _FakeBackend(fail_judge=False)
    res_recovered = run_eval(
        root=root,
        repo=repo,
        eval_set=eval_set,
        variants=[variant],
        backend=recovery_backend,
        run_dir=run_dir,
        sample_ids={"FLINK-99998"},
        ledger_path=tmp_path / "ledger.jsonl",
    )
    assert res_recovered[0].error is None
    assert res_recovered[0].judge is not None
    assert len(recovery_backend.calls) == 1  # judge only!
    assert recovery_backend.calls[0].json_schema is not None

    # 6. Truncated/corrupt cache artifact does not crash resume; it cleanly reruns and repairs it.
    cache_file = run_dir / "v-test" / "FLINK-99998.r1.json"
    cache_file.write_text("{truncated", encoding="utf-8")
    repair_backend = _FakeBackend()
    run_eval(
        root=root,
        repo=repo,
        eval_set=eval_set,
        variants=[variant],
        backend=repair_backend,
        run_dir=run_dir,
        sample_ids={"FLINK-99998"},
        ledger_path=tmp_path / "ledger.jsonl",
    )
    assert len(repair_backend.calls) == 2  # review + judge
    assert len(load_run_results(run_dir)) == 2


def test_report_rejects_mixed_variant_hashes_and_judge_models() -> None:
    def _row(
        *,
        sample_id: str,
        v_hash: str = "aaa111",
        judge_model: str = "claude-sonnet-5-6",
    ) -> SampleRunResult:
        return SampleRunResult(
            eval_set="mini",
            sample_id=sample_id,
            subsystem="runtime",
            split="dev",
            introducing_sha="abc",
            variant_name="v1",
            variant_hash=v_hash,
            skill="s",
            model="claude-sonnet-5-6",
            repeat=1,
            review_text="ok",
            review_usage=UsageRecord(reported_cost_usd=0.1, duration_s=1.0),
            judge=JudgeVerdict(
                verdict="caught",
                confidence=0.9,
                reasoning="ok",
                total_findings=1,
                likely_noise_findings=0,
                judge_model=judge_model,
            ),
            timestamp="2026-12-24T00:00:00+00:00",
        )

    with pytest.raises(ValueError, match="Mixed identities"):
        render_report([_row(sample_id="A", v_hash="aaa"), _row(sample_id="B", v_hash="bbb")])

    with pytest.raises(ValueError, match="Mixed judge models"):
        render_report(
            [
                _row(sample_id="A", judge_model="claude-sonnet-5-6"),
                _row(sample_id="B", judge_model="claude-opus-5-6"),
            ]
        )


def test_eval_runner_sample_level_concurrency(tmp_path: Path) -> None:
    repo, parent, intro, _ = _init_temp_repo(tmp_path)
    root = _make_project(tmp_path, intro, "FLINK-99999")
    _make_project(tmp_path, intro, "FLINK-99998")

    eval_set = EvalSet(
        name="mini-concurrent",
        samples=[
            EvalSample(
                id="FLINK-99999",
                subsystem="runtime",
                introducing_sha=intro,
                parent_sha=parent,
            ),
            EvalSample(
                id="FLINK-99998",
                subsystem="runtime",
                introducing_sha=intro,
                parent_sha=parent,
            ),
        ],
    )
    variant = VariantConfig(
        name="v-test",
        skill="s",
        skill_path="eval/skills/s.md",
        model="claude-sonnet-5-6",
    )

    barrier = threading.Barrier(2, timeout=5.0)
    review_workdirs: list[Path] = []
    lock = threading.Lock()

    class _BarrierBackend(_FakeBackend):
        def run(self, request: EvalRequest) -> EvalResult:
            if request.json_schema is None:
                with lock:
                    review_workdirs.append(request.workdir)
                # Proves both sample reviews execute concurrently.
                barrier.wait()
            return super().run(request)

    run_dir = tmp_path / "run-concurrent"
    ledger = tmp_path / "ledger.jsonl"
    results = run_eval(
        root=root,
        repo=repo,
        eval_set=eval_set,
        variants=[variant],
        backend=_BarrierBackend(),
        run_dir=run_dir,
        ledger_path=ledger,
        concurrency=2,
    )

    assert len(results) == 2
    assert len(review_workdirs) == 2
    assert review_workdirs[0] != review_workdirs[1]
    assert {r.sample_id for r in load_run_results(run_dir)} == {"FLINK-99999", "FLINK-99998"}
    ledger_entries = [json.loads(line) for line in ledger.read_text(encoding="utf-8").splitlines()]
    assert len(ledger_entries) == 2
    assert {e["sample_id"] for e in ledger_entries} == {"FLINK-99999", "FLINK-99998"}


def test_eval_runner_cancels_pending_samples_on_interrupt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, parent, intro, _ = _init_temp_repo(tmp_path)
    sample_ids = ["FLINK-99991", "FLINK-99992", "FLINK-99993", "FLINK-99994"]
    root = _make_project(tmp_path, intro, sample_ids[0])
    for sid in sample_ids[1:]:
        _make_project(tmp_path, intro, sid)

    eval_set = EvalSet(
        name="mini-interrupt",
        samples=[
            EvalSample(id=sid, subsystem="runtime", introducing_sha=intro, parent_sha=parent)
            for sid in sample_ids
        ],
    )
    variant = VariantConfig(
        name="v-test",
        skill="s",
        skill_path="eval/skills/s.md",
        model="claude-sonnet-5-6",
    )

    both_started = threading.Event()
    release_workers = threading.Event()
    started_reviews = 0
    lock = threading.Lock()
    shutdown_calls: list[tuple[bool, bool]] = []

    class _TrackingPool(ThreadPoolExecutor):
        def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
            shutdown_calls.append((wait, cancel_futures))
            # Cancel queued work immediately before releasing active workers so queued
            # samples are guaranteed to stay unstarted if cancel_futures=True.
            super().shutdown(wait=False, cancel_futures=cancel_futures)
            release_workers.set()
            super().shutdown(wait=wait, cancel_futures=cancel_futures)

    def _interrupting_as_completed(_futures: list[object]) -> object:
        assert both_started.wait(timeout=5.0)
        raise KeyboardInterrupt()

    class _BlockingBackend(_FakeBackend):
        def run(self, request: EvalRequest) -> EvalResult:
            nonlocal started_reviews
            if request.json_schema is None:
                with lock:
                    started_reviews += 1
                    if started_reviews == 2:
                        both_started.set()
                assert release_workers.wait(timeout=5.0)
            return super().run(request)

    monkeypatch.setattr(runner_mod, "ThreadPoolExecutor", _TrackingPool)
    monkeypatch.setattr(runner_mod, "as_completed", _interrupting_as_completed)

    with pytest.raises(KeyboardInterrupt):
        run_eval(
            root=root,
            repo=repo,
            eval_set=eval_set,
            variants=[variant],
            backend=_BlockingBackend(),
            run_dir=tmp_path / "run-interrupt",
            skip_judge=True,
            ledger_path=tmp_path / "ledger.jsonl",
            concurrency=2,
        )

    assert shutdown_calls == [(True, True)]
    assert started_reviews == 2
