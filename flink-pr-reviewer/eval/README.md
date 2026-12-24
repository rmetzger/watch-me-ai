# Evaluation Pipeline

Compares review skills and Claude models on 10 real Apache Flink bug-introducing
commits, measuring **recall**, **noise**, **wall time**, and **cost per review**.

## Contents

- `sets/bugs_10.toml` — 10 verified bug-introducing commits and their parent SHAs
  (smoke set). Contains **no ground truth**.
- `sets/bugs_100.toml` — 100 verified bug-introducing commits (`bugs_10` plus 90
  additional 1:1 git-blamed production bug/fix pairs: 22 holdout from 2024-07 to
  2026-09, 78 dev). Contains **no ground truth**.
- `truth/<FLINK-ID>.json` — bug descriptions, fix commits, and bug JIRAs (100
  files). Loaded **only** by the judge, never by the reviewer.
- `skills/` — vendored review skill prompts:
  - `claude-code-review.md` (Apache-2.0, adapted from the `code-review` command in
    `anthropics/claude-plugins-official@c905cd8f`; see `claude-code-review.NOTICE.md`)
  - `mattpocock-code-review/SKILL.md` (MIT-licensed `mattpocock/skills@688f28b1`)
  - `custom-flink-review.md` (general Apache Flink v0 baseline — iterate here)
- `variants/*.toml` — 9 variants (`3 skills × {claude-opus-5-6, claude-sonnet-5-6, gemini-helium-high}`).
- `runs/` — output directories (`<variant>/<sample>.r<repeat>.json` + `report.md`).

## Usage

```bash
cd flink-pr-reviewer

# List sets and variants (with content hashes)
uv run flink-reviewer eval list-sets
uv run flink-reviewer eval list-variants

# Smoke test one bug with one variant (uses local Flink checkout via detached worktree)
uv run flink-reviewer eval run \
  --set bugs_10 \
  --repo /path/to/flink \
  --sample FLINK-41599 \
  --variant custom-flink-sonnet-5-6

# Compare all 9 variants across all 10 bugs (results cached per variant hash)
uv run flink-reviewer eval run \
  --set bugs_10 \
  --repo /path/to/flink \
  --judge-model claude-sonnet-5-6 \
  --repeat 1

# Re-render report from an existing run directory
uv run flink-reviewer eval report eval/runs/<run-dir>
```

## Changing `custom-flink-review.md`

A PR that changes `skills/custom-flink-review.md` in any way, typo fixes
included, needs a full eval run of the new version. The "Flink skill eval gate"
workflow compares it with the runs of the version on `main` and fails if the run
is missing, if something got worse, or if nothing got better. A failure shows red
on the PR but doesn't block merging.

1. Commit the skill change, then run the eval on that exact version. Results carry
   a hash of the skill and variant file, so a run from before the last edit
   doesn't count.

   ```bash
   uv run flink-reviewer eval run --set bugs_100 --variant custom-flink-sonnet-5-6 \
     --judge-model claude-sonnet-5-6 --concurrency 4 --repo /path/to/flink
   ```

2. Commit the run directory in the same PR. If you made several full runs, commit
   all of them: the gate averages them.
3. Check locally with `uv run flink-reviewer eval gate` (compares with
   `origin/main`).

The gate fails if fewer bugs are caught in total on either `dev` or `holdout`, or
if noise per review rises by more than 0.2. It passes only if at least 3 more bugs
are caught or noise per review drops by at least 0.2. The thresholds are in
`gate.toml`. The gate reads that file, the eval set and the ground truth from the
PR's base, so change those in a separate PR. After a change to the set, the truth
or the variant, the next skill PR also needs a new run of the old skill.

The gate calls no model and trusts the committed JSON files.

## Notes on cost & fairness

- Cost comes from Claude Code CLI's `total_cost_usd` in `--output-format json`.
  To also estimate cost from token counts (e.g., for custom API rates), create
  `eval/pricing.toml` with `[models."<model-id>"]` entries (`input_per_1m`,
  `output_per_1m`, `cache_read_per_1m`, `cache_write_per_1m`).
- The upstream `claude-code-review.md` prompt internally references
  `haiku`/`sonnet`/`opus` sub-agents. Inspect `model_usage` in each run JSON
  for the actual per-model breakdown.
- Each review runs in a unique standalone shallow git clone in the OS temp
  directory containing only `parent_sha..introducing_sha` (no shared refs or
  object database with the source repo, and outside this repo so no ancestor
  `CLAUDE.md` or truth files are inherited). Tools are restricted to read-only
  access (`Edit`/`Write`/`WebFetch`/`WebSearch` disallowed).
- `FLINK-41442`..`FLINK-41863` are `holdout` (2025–2026); the other 6 are `dev`.
  Use `--split dev` when iterating on `custom-flink-review.md` to avoid
  overfitting to the holdout bugs.
