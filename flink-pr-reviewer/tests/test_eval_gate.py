import json
import subprocess
from pathlib import Path

import pytest
from typer.testing import CliRunner

import flink_reviewer.cli as cli
from flink_reviewer.config import project_root
from flink_reviewer.eval.gate import GateError, load_policy, run_gate
from flink_reviewer.eval.judge import scoring_identity
from flink_reviewer.eval.models import load_eval_set, load_ground_truth, load_variant

DEV = [f"FLINK-{i}" for i in range(1, 9)]
HOLDOUT = [f"FLINK-{i}" for i in range(9, 13)]
ALL = DEV + HOLDOUT
JUDGE = "judge-1"
SKILL = "eval/skills/flink.md"


def _git(root: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
        check=True,
        capture_output=True,
    )


def _write_run(
    root: Path,
    name: str,
    caught: list[str],
    *,
    noise: int = 1,
    samples: list[str] = ALL,
    judge: str = JUDGE,
    parent: str = "p",
    repeat: int = 1,
) -> None:
    variant = load_variant("v", root=root)
    out = root / "eval" / "runs" / name / "v"
    out.mkdir(parents=True, exist_ok=True)
    for sid in samples:
        truth = load_ground_truth(sid, root=root)
        result = {
            "eval_set": "s",
            "sample_id": sid,
            "subsystem": "runtime",
            "split": "dev" if sid in DEV else "holdout",
            "introducing_sha": f"sha-{sid}",
            "parent_sha": parent,
            "variant_name": "v",
            "variant_hash": variant.content_hash(root),
            "skill": "flink",
            "model": variant.model,
            "repeat": repeat,
            "review_text": "review",
            "review_usage": {},
            "judge": {
                "verdict": "caught" if sid in caught else "missed",
                "confidence": 1.0,
                "reasoning": "r",
                "total_findings": 2,
                "likely_noise_findings": noise,
                "judge_model": judge,
            },
            "scoring_hash": scoring_identity(judge, truth),
            "timestamp": "2026-12-24T00:00:00+00:00",
        }
        (out / f"{sid}.r{repeat}.json").write_text(json.dumps(result))


@pytest.fixture
def root(tmp_path: Path) -> Path:
    """A project in a repo subdirectory; its committed baseline catches 4 dev and 2 holdout bugs."""
    root = tmp_path / "project"
    for sub in ("skills", "sets", "variants", "truth"):
        (root / "eval" / sub).mkdir(parents=True)
    (root / SKILL).write_text("v0")
    (root / "eval/variants/v.toml").write_text(
        f'name = "v"\nskill = "flink"\nskill_path = "{SKILL}"\nmodel = "m"\n'
    )
    (root / "eval/gate.toml").write_text(
        f'skill_path = "{SKILL}"\nvariant = "v"\neval_set = "s"\njudge_model = "{JUDGE}"\n'
        "min_caught_gain = 2\nmin_noise_drop = 0.5\nmax_caught_drop = 0\nmax_noise_rise = 0.5\n"
    )
    toml = 'name = "s"\n'
    for sid in ALL:
        split = "dev" if sid in DEV else "holdout"
        toml += (
            f'[[samples]]\nid = "{sid}"\nsubsystem = "runtime"\nintroducing_sha = "sha-{sid}"\n'
            f'parent_sha = "p"\nsplit = "{split}"\n'
        )
        truth = {
            "id": sid,
            "bug_jira": sid,
            "introducing_sha": f"sha-{sid}",
            "subsystem": "runtime",
            "problem_description": "bug",
        }
        (root / f"eval/truth/{sid}.json").write_text(json.dumps(truth))
    (root / "eval/sets/s.toml").write_text(toml)
    _write_run(root, "base", DEV[:4] + HOLDOUT[:2])
    _git(tmp_path, "init", "-b", "main")
    _git(tmp_path, "add", ".")
    _git(tmp_path, "commit", "-m", "base")
    return root


def test_unchanged_skill_passes_without_runs(root: Path) -> None:
    (root / "eval/variants/other.toml").write_text("")
    result = run_gate(root, "main")
    assert result.passed
    assert "unchanged" in result.report


def test_changed_skill_without_run_fails(root: Path) -> None:
    (root / SKILL).write_text("v1")
    with pytest.raises(GateError, match="No complete s run for the changed skill"):
        run_gate(root, "main")


def test_run_made_before_the_last_edit_does_not_count(root: Path) -> None:
    (root / SKILL).write_text("v1")
    _write_run(root, "new", ALL)
    (root / SKILL).write_text("v1 with one more word")
    with pytest.raises(GateError, match="changed skill"):
        run_gate(root, "main")


@pytest.mark.parametrize("kwargs", [{"samples": ALL[:-1]}, {"judge": "judge-2"}, {"parent": "p2"}])
def test_incomplete_or_differently_made_run_does_not_count(root: Path, kwargs: dict) -> None:
    (root / SKILL).write_text("v1")
    _write_run(root, "new", ALL, **kwargs)
    with pytest.raises(GateError, match=r"eval/runs/new r1 \(\d+/12 usable\)"):
        run_gate(root, "main")


@pytest.mark.parametrize(
    ("caught", "noise", "expected"),
    [
        (DEV[:6] + HOLDOUT[:2], 1, None),
        (DEV[:4] + HOLDOUT[:2], 0, None),
        # Swapping one dev bug for another is no net loss.
        (DEV[1:7] + HOLDOUT[:2], 1, None),
        (DEV[:4] + HOLDOUT[:2], 1, "No improvement"),
        (DEV[:5] + HOLDOUT[:2], 1, "No improvement"),
        (DEV + HOLDOUT[:1], 1, "Regression: holdout"),
        (DEV[:3] + HOLDOUT, 0, "Regression: dev"),
        (ALL, 2, "Regression: noise"),
    ],
)
def test_verdict(root: Path, caught: list[str], noise: int, expected: str | None) -> None:
    (root / SKILL).write_text("v1")
    _write_run(root, "new", caught, noise=noise)
    result = run_gate(root, "main")
    assert result.passed == (expected is None), result.report
    if expected:
        assert expected in result.report


def test_all_complete_runs_are_averaged(root: Path) -> None:
    (root / SKILL).write_text("v1")
    _write_run(root, "lucky", DEV[:6] + HOLDOUT[:2])
    assert run_gate(root, "main").passed
    _write_run(root, "unlucky", DEV[:4] + HOLDOUT[:2])
    result = run_gate(root, "main")
    assert not result.passed
    assert "| Caught, dev (8) | 4.0 | 5.0 |" in result.report


def test_policy_and_baseline_are_read_from_the_base(root: Path) -> None:
    (root / SKILL).write_text("v1")
    _write_run(root, "new", DEV[:4] + HOLDOUT[:2])
    policy = root / "eval/gate.toml"
    policy.write_text(policy.read_text().replace("min_caught_gain = 2", "min_caught_gain = 0.1"))
    for path in (root / "eval/runs/base/v").glob("*.json"):
        path.write_text(path.read_text().replace('"caught"', '"missed"'))
    result = run_gate(root, "main")
    assert not result.passed
    assert "needs 2 more bugs" in result.report


def test_edited_truth_does_not_count(root: Path) -> None:
    (root / SKILL).write_text("v1")
    truth = root / f"eval/truth/{ALL[0]}.json"
    truth.write_text(truth.read_text().replace('"bug"', '"an easier bug"'))
    _write_run(root, "new", ALL)
    with pytest.raises(GateError, match="11/12 usable"):
        run_gate(root, "main")


@pytest.mark.parametrize(
    "line", ['effort = "high"', "max_budget_usd = 9.0", "timeout_s = 9", 'judge_model = "x"']
)
def test_other_variant_change_in_the_same_pr_fails(root: Path, line: str) -> None:
    (root / SKILL).write_text("v1")
    variant = root / "eval/variants/v.toml"
    variant.write_text(variant.read_text() + line + "\n")
    _write_run(root, "new", ALL)
    with pytest.raises(GateError, match="Use two PRs"):
        run_gate(root, "main")


def test_cli_exit_code_and_summary(
    root: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "project_root", lambda: root)
    summary = tmp_path / "summary.md"
    args = ["eval", "gate", "--base", "main", "--summary", str(summary)]
    assert CliRunner().invoke(cli.app, args).exit_code == 0
    (root / SKILL).write_text("v1")
    result = CliRunner().invoke(cli.app, args)
    assert result.exit_code == 1
    assert "eval run --set s --variant v" in result.output
    assert "**FAIL**" in summary.read_text()


def test_repo_policy_matches_the_eval_files() -> None:
    root = project_root()
    policy = load_policy(root)
    variant = load_variant(policy.variant, root=root)
    assert variant.skill_path == policy.skill_path
    assert (root / policy.skill_path).is_file()
    assert load_eval_set(policy.eval_set, root=root).samples
