import json
import shutil
from pathlib import Path

import pytest
from test_web import EVIL, assert_safe, make_review

from flink_reviewer.config import Config, project_root
from flink_reviewer.eval.models import SampleRunResult, load_variant
from flink_reviewer.review.pipeline import skill_hash
from flink_reviewer.service.auth import OpenAuth
from flink_reviewer.service.quality import (
    CUSTOM_SKILL,
    CUSTOM_SKILL_NAME,
    EARLIER_SKILLS,
    load_quality,
)
from flink_reviewer.service.quality_pages import review_note
from flink_reviewer.service.queue import Queue
from flink_reviewer.service.web import Request, ReviewStore, WebApp

BUGS = ("FLINK-1", "FLINK-2", "FLINK-3")


def write_skill(root: Path, judge: str) -> None:
    skill = root / CUSTOM_SKILL
    (skill / "specialists").mkdir(parents=True, exist_ok=True)
    (skill / "shared.md").write_text("Shared rules")
    (skill / "specialists" / "runtime.md").write_text("Look at threads")
    (skill / "judge.md").write_text(judge)


def write_result(root: Path, run: str, variant: str, bug: str, verdict: str, **changes) -> None:
    config = load_variant(variant, root=root)
    result = SampleRunResult(
        eval_set="bugs",
        sample_id=bug,
        subsystem="runtime",
        split="holdout" if bug == "FLINK-3" else "dev",
        introducing_sha="a" * 40,
        variant_name=variant,
        variant_hash=changes.pop("variant_hash", config.content_hash(root)),
        skill=config.skill,
        model=config.model,
        repeat=1,
        review_text=f"Finding {EVIL}",
        review_usage={"reported_cost_usd": 0.5, "duration_s": 60},
        judge={
            "verdict": verdict,
            "confidence": 1,
            "reasoning": f"Because {EVIL}",
            "total_findings": 2,
            "likely_noise_findings": 1,
            "judge_model": "judge",
        },
        timestamp="2026-12-24T00:00:00+00:00",
    )
    path = root / "eval" / "runs" / run / variant / f"{bug}.r1.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(result.model_copy(update=changes).model_dump_json())


@pytest.fixture
def root(config: Config) -> Path:
    """The test home with a small eval set, two skills and one complete run."""
    root = project_root()
    for name in ("sets", "truth", "variants", "skills"):
        (root / "eval" / name).mkdir(parents=True)
    write_skill(root, f"Check checkpoints {EVIL}")
    (root / "eval/skills/other.md").write_text("Other skill")
    for name, skill, path in (
        ("custom", CUSTOM_SKILL_NAME, CUSTOM_SKILL),
        ("other", "other", "eval/skills/other.md"),
    ):
        (root / f"eval/variants/{name}.toml").write_text(
            f'name = "{name}"\nskill = "{skill}"\nskill_path = "{path}"\nmodel = "model-1"\n'
            + ('pipeline = "multi-agent"\njudge_model = "judge-1"\n' if name == "custom" else "")
        )
    samples = "".join(
        f'[[samples]]\nid = "{b}"\nsubsystem = "runtime"\nintroducing_sha = "a"\nparent_sha = "b"\n'
        for b in BUGS
    )
    (root / "eval/sets/bugs.toml").write_text(f'name = "bugs"\n{samples}')
    for bug in BUGS:
        truth = {
            "id": bug,
            "bug_jira": bug,
            "introducing_sha": "a",
            "introducing_pr": 4711,
            "subsystem": "runtime",
            "problem_description": f"Broken {EVIL}",
        }
        (root / f"eval/truth/{bug}.json").write_text(json.dumps(truth))
    for bug, verdict in zip(BUGS, ("caught", "missed", "caught"), strict=True):
        write_result(root, "run-1", "custom", bug, verdict)
    return root


@pytest.fixture
def app(config: Config, root: Path) -> WebApp:
    queue = Queue(config.paths.state_dir / "queue.sqlite3")
    return WebApp(config, queue, ReviewStore(config.paths.reviews_dir), OpenAuth())


def get(app: WebApp, target: str) -> tuple[int, str]:
    response = app.handle(Request("GET", target, {}))
    return response.status, response.body.decode()


def test_quality_page_shows_scores_skill_and_every_bug(app: WebApp) -> None:
    status, html = get(app, "/quality")

    assert status == 200
    assert "<strong>2 of 3</strong>bugs caught" in html
    assert "Which bugs count" not in html  # no label check and no holdout run
    assert "Check checkpoints &lt;script&gt;" in html
    assert "=== specialists/runtime.md ===\n\nLook at threads" in html
    assert all(f"/quality/{bug}" in html for bug in BUGS)
    assert "currently use a different setup" in html  # the config has no skill set
    assert_safe(html)


def test_bug_page(app: WebApp) -> None:
    status, html = get(app, "/quality/FLINK-2")

    assert status == 200
    assert "Missed" in html and "browse/FLINK-2" in html and "Broken &lt;script&gt;" in html
    assert "4711" not in html  # the PR that introduced the bug would name its author
    assert_safe(html)
    assert get(app, "/quality/FLINK-9")[0] == 404


def test_incomplete_and_failed_runs_are_ignored(root: Path) -> None:
    write_result(root, "run-2", "custom", "FLINK-1", "caught")
    write_result(root, "run-2", "custom", "FLINK-2", "caught")
    write_result(root, "run-2", "custom", "FLINK-3", "caught", error="judge failed")

    assert load_quality(root).headline.run == "run-1"


def test_scores_of_the_current_skill_win(root: Path) -> None:
    for bug in BUGS:
        write_result(
            root, "run-2", "custom", bug, "caught",
            variant_hash="old", timestamp="2027-01-01T00:00:00+00:00",
        )  # fmt: skip
    assert load_quality(root).headline.run == "run-1"

    write_skill(root, "Changed")
    headline = load_quality(root).headline
    assert headline.run == "run-2" and not headline.current


def test_comparison_needs_two_skills(root: Path) -> None:
    assert load_quality(root).comparison == ()

    for bug in BUGS:
        write_result(root, "run-1", "other", bug, "missed")
    assert [s.name for s in load_quality(root).comparison] == ["custom", "other"]


def test_pages_work_without_eval_results(app: WebApp, root: Path) -> None:
    shutil.rmtree(root / "eval")

    assert "no complete eval results" in get(app, "/quality")[1]
    assert get(app, "/")[0] == 200


def test_newest_run_wins_on_the_same_day(root: Path) -> None:
    for bug in BUGS:
        write_result(
            root, "run-2", "custom", bug, "caught", timestamp="2026-12-24T09:00:00+00:00"
        )  # fmt: skip
    assert load_quality(root).headline.run == "run-2"


def test_scores_keep_the_recorded_model(root: Path) -> None:
    variant = root / "eval/variants/custom.toml"
    variant.write_text(variant.read_text().replace("model-1", "model-2"))
    assert load_quality(root).headline.model == "model-1"

    variant.unlink()
    headline = load_quality(root).headline
    assert headline.model == "model-1" and not headline.current


def test_review_note_only_claims_the_tested_setup(root: Path) -> None:
    review = make_review("a", "2026-11-01T00:00:00+00:00")
    tested = {
        "skill": CUSTOM_SKILL,
        "skill_hash": skill_hash(root / CUSTOM_SKILL),
        "model": "model-1,judge-1",
        "effort": "default",
    }

    def note(**changes) -> str:
        meta = review.meta.model_copy(update={**tested, **changes})
        return review_note(review.model_copy(update={"meta": meta}), load_quality(root).headline)

    assert "caught 2 of 3 known bugs" in note()
    for changes in (
        {"model": "model-2,judge-1"},
        {"model": "model-1"},  # another judge
        {"effort": "high"},
        {"skill_hash": ""},
    ):
        assert "not with the exact version" in note(**changes)
    assert "don't cover" in note(skill="", skill_hash="")
    assert "earlier version" in note(skill=EARLIER_SKILLS[0], skill_hash="other")

    write_skill(root, "Changed")
    assert "not with the exact version" in note()


def test_setup_match_needs_current_skill_model_and_effort(config: Config, root: Path) -> None:
    def matches(
        skill: str = CUSTOM_SKILL, model: str = "model-1", judge: str = "judge-1", effort: str = ""
    ) -> bool:
        review = config.review.model_copy(update={"skill": skill, "effort": effort})
        models = config.models.model_copy(update={"review": model, "verify": judge})
        changed = config.model_copy(update={"review": review, "models": models})
        return load_quality(root).headline.matches(changed)

    assert matches()
    assert not matches(skill="") and not matches(model="") and not matches(effort="high")
    assert not matches(judge="")
    write_skill(root, "Changed")
    assert not matches()


def test_label_check_and_holdout_of_another_set(app: WebApp, root: Path) -> None:
    def check(ok: bool, introduced: bool) -> dict:
        return {
            "label_ok": ok,
            "functional_bug": True,
            "introduced_by_commit": introduced,
            "reasoning": f"Checked {EVIL}",
        }

    labels = {"FLINK-1": check(True, True), "FLINK-2": check(False, False)}
    (root / "eval/truth/label_check_bugs.json").write_text(json.dumps(labels))
    (root / "eval/sets/newer.toml").write_text(
        'name = "newer"\n'
        + "".join(
            f'[[samples]]\nid = "{bug}"\nsubsystem = "runtime"\nsplit = "{split}"\n'
            'introducing_sha = "a"\nparent_sha = "b"\n'
            for bug, split in (("FLINK-7", "dev"), ("FLINK-8", "holdout"))
        )
    )
    write_result(
        root, "run-2", "custom", "FLINK-8", "caught", eval_set="newer", split="holdout"
    )  # fmt: skip

    quality = load_quality(root)
    assert quality.headline.run == "run-1" and quality.holdout.run == "run-2"
    assert [r.sample_id for r in quality.confirmed().results] == ["FLINK-1"]

    html = get(app, "/quality")[1]
    assert "checked 2 of the 3 and rejected 1. In 1 of those" in " ".join(html.split())
    assert "<td>The 1 that passed a check</td><td>1 (100%)</td>" in html
    assert "<td>1 other bugs</td><td>1 (100%)</td>" in html
    assert "<td>not checked</td>" in html and "/quality/FLINK-8" in html
    assert "Checked &lt;script&gt;" in get(app, "/quality/FLINK-2")[1]
    assert "Doubts" not in get(app, "/quality/FLINK-1")[1]
    assert get(app, "/quality/FLINK-8")[0] == 200


def test_committed_eval_results_load() -> None:
    quality = load_quality(Path(__file__).resolve().parents[1])

    assert quality.headline is not None and quality.headline.size() == 100
    assert len({s.skill for s in quality.comparison}) == 3
    # The numbers in eval/MULTI_AGENT.md.
    confirmed = quality.confirmed()
    assert (confirmed.count("caught"), confirmed.size()) == (62, 69)
    assert (quality.holdout.count("caught"), quality.holdout.size()) == (46, 53)
