import json
from datetime import UTC, datetime
from pathlib import Path

from flink_reviewer.budget import review_budget
from flink_reviewer.config import BudgetConfig

LIMITS = BudgetConfig(
    max_reviews_per_day=2, max_reviews_per_month=4, max_diff_lines=1, author_followups_per_pr=1
)
NOW = datetime(2026, 11, 24, 12, tzinfo=UTC)


def write_ledger(path: Path, entries: list[dict]) -> None:
    path.write_text("".join(json.dumps(e) + "\n" for e in entries) + "not json\n")


def test_counts_reviews_per_utc_day_and_month(tmp_path: Path) -> None:
    ledger = tmp_path / "ledger.jsonl"
    write_ledger(
        ledger,
        [
            {"kind": "review", "ts": "2026-11-24T01:00:00+00:00"},
            {"kind": "review", "ts": "2026-11-24T02:00:00+00:00"},
            {"kind": "review", "ts": "2026-11-03T02:00:00+00:00"},
            {"kind": "review", "ts": "2026-10-31T23:00:00+00:00"},
            {"kind": "eval", "ts": "2026-11-24T03:00:00+00:00"},
        ],
    )

    status = review_budget(ledger, LIMITS, NOW)

    assert (status.today, status.month) == (2, 3)
    assert status.exhausted == "daily limit of 2 reviews reached"


def test_monthly_limit_and_missing_ledger(tmp_path: Path) -> None:
    assert review_budget(tmp_path / "missing.jsonl", LIMITS, NOW).exhausted is None

    ledger = tmp_path / "ledger.jsonl"
    write_ledger(ledger, [{"kind": "review", "ts": f"2026-11-0{d}T00:00:00+00:00"} for d in "1234"])

    assert review_budget(ledger, LIMITS, NOW).exhausted == "monthly limit of 4 reviews reached"
