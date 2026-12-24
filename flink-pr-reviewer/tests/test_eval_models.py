from pathlib import Path

from flink_reviewer.config import project_root
from flink_reviewer.eval.models import (
    list_eval_sets,
    list_variants,
    load_eval_set,
    load_ground_truth,
    load_variant,
)


def test_eval_sets_and_truth_are_consistent() -> None:
    root = project_root()
    sets = list_eval_sets(root=root)
    assert "bugs_10" in sets
    assert "bugs_100" in sets

    expected_counts = {"bugs_10": 10, "bugs_100": 100}
    loaded_ids: dict[str, set[str]] = {}
    for set_name, count in expected_counts.items():
        eval_set = load_eval_set(set_name, root=root)
        assert len(eval_set.samples) == count
        seen_ids: set[str] = set()
        seen_shas: set[str] = set()
        for sample in eval_set.samples:
            assert sample.id not in seen_ids
            assert sample.introducing_sha not in seen_shas
            seen_ids.add(sample.id)
            seen_shas.add(sample.introducing_sha)
            truth = load_ground_truth(sample.id, root=root)
            assert truth.id == sample.id
            assert truth.introducing_sha == sample.introducing_sha
            assert truth.subsystem == sample.subsystem
            assert truth.problem_description.strip()
        loaded_ids[set_name] = seen_ids

    assert loaded_ids["bugs_10"].issubset(loaded_ids["bugs_100"])


def test_all_variants_and_skills_exist_and_hash() -> None:
    root = project_root()
    names = list_variants(root=root)
    assert len(names) >= 9
    hashes = set()
    for name in names:
        v = load_variant(name, root=root)
        assert v.name == name
        skill = v.resolved_skill_path(root)
        if v.pipeline == "multi-agent":
            assert (skill / "shared.md").is_file()
            assert (skill / "judge.md").is_file()
            available = {p.stem for p in (skill / "specialists").glob("*.md")}
            assert available
            assert set(v.specialists) <= available
        else:
            assert skill.is_file()
        assert v.model in {"claude-opus-5-6", "claude-sonnet-5-6", "gemini-helium-high"}
        hashes.add(v.content_hash(root))
    assert len(hashes) == len(names)
    # Recorded in eval/runs/20261224-bugs_100-sonnet. A change here orphans old results.
    baseline = load_variant("custom-flink-sonnet-5-6", root=root)
    assert baseline.content_hash(root) == "6337f4182c5f"


def test_variant_hash_changes_when_skill_changes(tmp_path: Path) -> None:
    skill = tmp_path / "skill.md"
    skill.write_text("v1", encoding="utf-8")
    variant_file = tmp_path / "v.toml"
    variant_file.write_text(
        'name = "v"\nskill = "s"\nskill_path = "skill.md"\nmodel = "claude-sonnet-5-6"\n',
        encoding="utf-8",
    )
    v = load_variant(variant_file, root=tmp_path)
    h1 = v.content_hash(tmp_path)
    skill.write_text("v2", encoding="utf-8")
    h2 = v.content_hash(tmp_path)
    assert h1 != h2
