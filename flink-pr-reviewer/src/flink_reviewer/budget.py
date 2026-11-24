"""Review budget: daily and monthly caps, counted from the usage ledger."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from flink_reviewer.config import BudgetConfig


@dataclass(frozen=True)
class BudgetStatus:
    today: int
    month: int
    max_per_day: int
    max_per_month: int

    @property
    def exhausted(self) -> str | None:
        """Why no further review may start now, or None if one may."""
        if self.today >= self.max_per_day:
            return f"daily limit of {self.max_per_day} reviews reached"
        if self.month >= self.max_per_month:
            return f"monthly limit of {self.max_per_month} reviews reached"
        return None


def review_budget(ledger: Path, budget: BudgetConfig, now: datetime) -> BudgetStatus:
    """Count the reviews in ``runs/ledger.jsonl`` for the UTC day and month of ``now``."""
    day, month = now.strftime("%Y-%m-%d"), now.strftime("%Y-%m")
    today = this_month = 0
    if ledger.is_file():
        for line in ledger.read_text().splitlines():
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue
            if entry.get("kind") != "review":
                continue
            ts = str(entry.get("ts", ""))
            this_month += ts.startswith(month)
            today += ts.startswith(day)
    return BudgetStatus(today, this_month, budget.max_reviews_per_day, budget.max_reviews_per_month)
