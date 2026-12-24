# Eval pipeline handoff and skill optimization guide

Last updated: 2026-12-24

Read this before continuing eval work. The current best variant is
`multi-flink-opus-judge`; results and the reasoning behind it are in
[`MULTI_AGENT.md`](MULTI_AGENT.md). The sections below describe the state before it and are
kept for the operational notes.

**`bugs_100` has wrong labels.** The list of failure patterns further down was derived from
its misses, and several of those (FLINK-39355, FLINK-34913 and others) name a commit
that did not introduce the bug. Don't tune on them. Tune on `--set bugs_mined --split dev`
and treat `bugs_100` and the `bugs_mined` holdout as test data. Both have now been scored
once with skill v3, so a skill tuned further on what those runs missed needs fresh bugs.

## Where things stand

PR #16 merged the v1 eval pipeline into `main`. All code, datasets, variants, and runs live in `flink-pr-reviewer/`:

- Eval runner, backends, judge, pricing, report: `src/flink_reviewer/eval/{models,backends,judge,pricing,runner,report}.py`
- Isolated checkout helper: `src/flink_reviewer/git_worktree.py` (`isolated_checkout()` creates a unique `--depth=2` shallow clone in the OS temp dir with no shared refs/objects and no ancestor `CLAUDE.md`)
- CLI commands: `flink-reviewer eval {list-sets,list-variants,run,report}`
- Eval sets (inputs only, no ground truth):
  - `eval/sets/bugs_10.toml` (10 bugs: 4 holdout, 6 dev)
  - `eval/sets/bugs_100.toml` (100 bugs = `bugs_10` + 90 git-blamed 1:1 production bug/fix pairs; 22 holdout from 2024-07 to 2026-09, 78 dev)
- Ground truth (judge only): `eval/truth/<FLINK-ID>.json` (100 files)
- Skills:
  - `eval/skills/custom-flink-review.md` (target skill to optimize)
  - `eval/skills/claude-code-review.md` (official `claude-plugins-official` prompt; attribution in `claude-code-review.NOTICE.md`)
  - `eval/skills/mattpocock-code-review/SKILL.md` (MIT-licensed `mattpocock/skills@688f28b1`)
- Variants: `eval/variants/*.toml` (9 variants = 3 skills x `{claude-opus-5-6, claude-sonnet-5-6, gemini-helium-high}`)
- Local Apache Flink checkout used by `--repo`: `/Users/robert/Projects/flink`
- Local Python venv (no `uv` installed on this laptop): `flink-pr-reviewer/.venv/bin/flink-reviewer`, `.venv/bin/pytest`, `.venv/bin/ruff`

## Completed runs and what we learned

### 1. 9-variant comparison on `bugs_10` (`eval/runs/20261223-bugs_10/report.md`, 90/90 valid)

Recorded before the PR #16 isolation fixes (verified later that `custom-flink-sonnet-5-6` gets the exact same 8/10 caught, 2/10 partial, 0/10 missed under the isolated checkouts).

| Variant | Caught | Partial | Missed | Recall | Holdout (4) | Noise/rev | Avg cost | Avg time |
| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| `custom-flink-opus-5-6` | 8 | 2 | 0 | 80.0% | 4/4 | 0.4 | `$0.917` | 95.3s |
| `custom-flink-sonnet-5-6` | 8 | 2 | 0 | 80.0% | 4/4 | 0.6 | `$0.371` | 77.6s |
| `mattpocock-opus-5-6` | 7 | 2 | 1 | 70.0% | 3/4 | 4.4 | `$0.908` | 79.6s |
| `mattpocock-sonnet-5-6` | 7 | 3 | 0 | 70.0% | 3/4 | 4.9 | `$0.516` | 107.6s |
| `claude-review-opus-5-6` | 6 | 2 | 2 | 60.0% | 2/4 | 0.6 | `$0.658` | 52.4s |
| `claude-review-gemini-helium-high` | 6 | 3 | 1 | 60.0% | 2/4 | 0.9 | n/a (888k tok) | 292.9s |
| `custom-flink-gemini-helium-high` | 5 | 3 | 2 | 50.0% | 2/4 | 1.3 | n/a (1.23M tok) | 146.3s |
| `claude-review-sonnet-5-6` | 4 | 1 | 5 | 40.0% | 1/4 | 0.4 | `$0.296` | 54.5s |
| `mattpocock-gemini-helium-high` | 4 | 3 | 3 | 40.0% | 1/4 | 13.2 | n/a (516k tok) | 205.9s |

Takeaways from `bugs_10`:
- Skill choice moved recall more than model size (40% to 80% on Sonnet 5.6).
- `mattpocock-code-review` is too noisy for Flink PRs (4.4-13.2 noise findings/review from its Fowler smell baseline).
- `claude-code-review` suppresses cross-file/invariant bugs (`FLINK-40016`, `FLINK-41863`), especially on Sonnet.
- `gemini-helium-high` via `agy` is slower (146-293s), uses 2-3x more tokens, and hits `agy` individual quota after ~27 reviews.

### 2. Full 100-bug baseline with `custom-flink-sonnet-5-6` (`eval/runs/20261224-bugs_100-sonnet/report.md`, 100/100 valid)

Run with isolated shallow checkouts and pinned `claude-sonnet-5-6` judge:
- Overall: **66.0% recall** (66 caught, 13 partial, 21 missed), 4.10 findings/rev, 0.82 noise/rev
- Splits: **holdout 72.7%** (16/22 caught, 2 partial, 4 missed); **dev 64.1%** (50/78 caught, 11 partial, 17 missed); `bugs_10` subset 80.0% (8/10 caught, 2/10 partial)
- Cost: `$34.66` reviews (`$0.347` mean, `$0.328` median, `$0.526` p90, `$0.741` max) + `$1.67` judge = `$36.34` total
- Time: 64.7s mean (53.0s median, 92.4s p90; 39m36s wall time at `--concurrency 4`)
- Weakest subsystems: `state/forst` (1/3 = 33.3%), `table-planner` (7/15 = 46.7%), `checkpoint` (5/10 = 50.0%), `table-runtime` (3/6 = 50.0%), `table` (5/9 = 55.6%).
- Strongest subsystems: `state` (4/4), `runtime` (14/18 = 77.8%), `core` (3/4), `datastream` (3/4), `network` (3/4).

### 3. In-progress 100-bug comparison with `custom-flink-opus-5-6` (`eval/runs/20261224-bugs_100-opus/`)

18 of 100 samples are already cached (`$15.81` spent so far: 13 caught, 3 partial, 2 missed = 72.2% recall, 3.3 findings/rev, 0.4 noise/rev, `$0.878`/rev mean, 67.4s mean).

To finish the remaining 82 Opus samples without re-running the 18 cached ones:

```bash
flink-pr-reviewer/.venv/bin/flink-reviewer eval run \
  --set bugs_100 \
  --repo /Users/robert/Projects/flink \
  --variant custom-flink-opus-5-6 \
  --run-dir flink-pr-reviewer/eval/runs/20261224-bugs_100-opus \
  --judge-model claude-sonnet-5-6 \
  --concurrency 4
```

On the 18 samples finished so far, Opus caught the exact same set as Sonnet (`13C/3P/2M`, ~2.5x the cost, lower noise: 0.4 vs 0.6). Finish the remaining 82 samples to see whether Opus separates from Sonnet on the harder `table-planner`, `checkpoint`, and 2021 commits.

## Failure patterns on `dev` split (for optimizing `custom-flink-review.md`)

**Rule: do not inspect `holdout` truth files (`eval/truth/` for the 22 `split = "holdout"` samples in `bugs_100.toml`) while iterating on the skill prompt.** Tune strictly on `--split dev` (78 bugs), and only evaluate on `--split holdout` after committing a candidate revision.

From the 17 missed and 11 partial `dev` samples in `eval/runs/20261224-bugs_100-sonnet/custom-flink-sonnet-5-6/`:

1. **Table/SQL Java code generation (`table-planner`, `table-runtime`)**
   - Unescaped identifiers or strings emitted into generated Java code (`FLINK-39355`).
   - Invalid Java array allocation syntax when the element type is itself an array (`FLINK-40606`).
   - Non-nullable accumulator or default-value fields that can hold `null` at runtime (`FLINK-34066`).
2. **Omitted fields in rows, table serialization, and config propagation (`table`, `table-planner`, `table-runtime`, `runtime`)**
   - Reused output rows that forget to copy `RowKind` from the input row (`FLINK-34100`).
   - Adding a field to a table/metadata class while omitting it from property serialization/deserialization (`FLINK-32569`).
   - Constructing a child `StreamExecutionEnvironment` or operator factory without passing root config options (`FLINK-34517`, `FLINK-36856`).
3. **Nullability, empty inputs, and boundary conditions (`core`, `table-planner`, `table`)**
   - Reflection calls that return `null` on interfaces or primitives, such as `Class#getSuperclass()` (`FLINK-35887`).
   - Empty projections, empty result streams that can hang `await()`, or mismatched column-list lengths (`FLINK-29558`, `FLINK-40022`, `FLINK-34902`).
4. **Concurrency, ownership, and state-assignment invariants (`checkpoint`, `runtime`)**
   - Non-atomic check-then-act flags (plain `boolean` where concurrent discard/close can run twice, `FLINK-36125`) and concurrent mutation of unsynchronized `HashMap` (`FLINK-34913`).
   - Ownership/lifecycle guards: reusing unowned physical files (`FLINK-35803`), finishing an active epoch when its ongoing count drops to zero (`FLINK-36859`), or 1:1 channel-state assignment ignoring custom partitioners (`FLINK-35351`).
5. **Input validation and path traversal (`table`)**
   - Joining unvalidated user-supplied names (catalog/table/jar names) into filesystem paths (`FLINK-40332`).
6. **PyFlink and enum semantics (`python`, `hive`)**
   - Python identity checks (`is`) instead of equality (`==`) on non-singleton values (`FLINK-30637`), missing `set_current_key` on element-processing contexts vs timer contexts (`FLINK-31690`), wrong `ResultKind` enum (`FLINK-31137`).

## How to iterate on `custom-flink-review.md`

1. Keep `eval/skills/custom-flink-review.md` general to Apache Flink; never name specific JIRA tickets, classes, or test cases from the eval set.
2. Create a new variant TOML (for example `eval/variants/custom-flink-v1-sonnet-5-6.toml` pointing at `eval/skills/custom-flink-review-v1.md`) or edit `custom-flink-review.md` and write results to a **new** `--run-dir` (the report validator rejects mixed hashes in the same run dir).
3. Iterate cheaply on the 28 `dev` failures/partials first, or on all 78 `dev` samples:

```bash
flink-pr-reviewer/.venv/bin/flink-reviewer eval run \
  --set bugs_100 \
  --split dev \
  --repo /Users/robert/Projects/flink \
  --variant custom-flink-sonnet-5-6 \
  --run-dir flink-pr-reviewer/eval/runs/20261224-v1-dev \
  --judge-model claude-sonnet-5-6 \
  --concurrency 4
```

4. Only when `dev` recall improves without raising noise/review, evaluate on `--split holdout` (22 bugs, ~$8) and run `--repeat 3` on a subset to verify the gain exceeds run-to-run variance.
   The PR that changes `custom-flink-review.md` needs a complete `bugs_100` run of the
   final version; CI compares it with the version on `main` (see "Changing
   `custom-flink-review.md`" in `eval/README.md`).
5. Keep two missing eval pieces on the roadmap (`docs/PLAN.md` Phase 2):
   - Add a **clean PR set** (non-buggy merged Flink commits) to measure false-positive rate directly instead of relying only on judge-estimated noise/review.
   - Compare against `prompts/default/system.md` (the production PR-review prompt on `main`) and Flink's upstream `AGENTS.md` (Q10).

## Operational gotchas

- `GITHUB_TOKEN` in the shell environment may contain an expired token that overrides the valid `gh` keyring login. Prefix `gh` commands with `GITHUB_TOKEN= ` when talking to GitHub.
- `report.py` rejects mixed variant hashes or mixed judge models in the same `--run-dir`. Always use a new `--run-dir` after editing a skill or changing `--judge-model`.
- If a judge call times out (`ERR` with recorded review cost), re-running the same `--run-dir` with `--sample <ID>` reuses the cached review (`[rejudge]`) and does not pay for the review again.
- Tests block all sockets via `tests/conftest.py`. Run checks with:

```bash
cd flink-pr-reviewer
.venv/bin/pytest -q && .venv/bin/ruff check . && .venv/bin/ruff format --check .
```
