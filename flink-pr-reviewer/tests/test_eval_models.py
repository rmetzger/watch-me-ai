from pathlib import Path

from flink_reviewer.config import project_root
from flink_reviewer.eval.models import (
    list_eval_sets,
    list_variants,
    load_eval_set,
    load_ground_truth,
    load_variant,
)


def test_bugs_10_eval_set_and_truth_are_consistent() -> None:
    root = project_root()
    assert "bugs_10" in list_eval_sets(root=root)

    eval_set = load_eval_set("bugs_10", root=root)
    assert len(eval_set.samples) == 10
    seen_ids: set[str] = set()
    for sample in eval_set.samples:
        assert sample.id not in seen_ids
        seen_ids.add(sample.id)
        truth = load_ground_truth(sample.id, root=root)
        assert truth.id == sample.id
        assert truth.introducing_sha == sample.introducing_sha
        assert truth.subsystem == sample.subsystem
        assert truth.problem_description.strip()


def test_all_variants_and_skills_exist_and_hash() -> None:
    root = project_root()
    names = list_variants(root=root)
    assert len(names) == 9
    hashes = set()
    for name in names:
        v = load_variant(name, root=root)
        assert v.name == name
        assert v.resolved_skill_path(root).is_file()
        assert v.model in {"claude-opus-5-6", "claude-sonnet-5-6", "gemini-helium-high"}
        hashes.add(v.content_hash(root))
    assert len(hashes) == 9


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
