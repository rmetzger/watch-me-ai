# Decision log

Short, append-only. Newest at the bottom. The details live in `PLAN.md`.

| # | Date | Decision |
| --- | --- | --- |
| D1 | 2026-11-22 | The repo has one top-level directory per project. This project is `flink-pr-reviewer/`. |
| D2 | 2026-11-22 | All state lives in the repo (plan, decisions, config, prompts, outputs, usage logs). Exceptions: secrets, the Flink checkout and other large caches. |
| D3 | 2026-11-22 | Python 3.12+ with `uv`, `ruff`, `pytest`, `pydantic` and `typer`. |
| D4 | 2026-11-22 | Model access goes through a `Backend` interface. The first backend is `claude-code` (headless Claude Code CLI; subscription, API key, Bedrock or Vertex auth). Others are added when needed. Model IDs live only in config. |
| D5 | 2026-11-22 | `watch-me-ai` will be made public. GitHub Pages may be used for publishing. |
| D6 | 2026-11-22 | Hosting is a single VM. Proposed: Hetzner Cloud behind a Cloudflare Tunnel, with all inbound traffic blocked. Provider choice to be confirmed when phase 4 starts. |
| D7 | 2026-11-22 | Work lands on `main` through PRs that Robert merges. |
| D8 | 2026-11-22 | Fair use of upstream services: git mirror first, cached and conditional API requests, per-host spacing and daily budgets, one shared HTTP client, no network in tests. |
| D9 | 2026-11-22 | The bot is clearly labelled as AI. Its verdict is worded as a recommendation. |
| D10 | 2026-11-22 | Review policy: 1 automatic review per PR. Up to 3 follow-ups requested by the author (only after new commits). Extra reviews approved by maintainers. Global daily and monthly caps. |
| D11 | 2026-11-22 | Evaluation is built in. Variants are config override files. Eval sets are frozen at the PR's first revision, with dev and holdout splits. Ground truth is kept apart from the reviewer's inputs. Metrics: recall, precision, verdict agreement, noise and cost. The eval harness comes first in phase 2. |
| D12 | 2026-11-22 | VM: Hetzner Cloud CAX21 (Arm64, 4 vCPU, 8 GB), Helsinki, Ubuntu 26.04. It is also the development box. Claude Code sessions run as the unprivileged `claude` user (no sudo, no docker), administration as `ops`. SSH is key-only and the only inbound port is 22. |
| D13 | 2026-11-23 | Server changed from CAX21 to a smaller x86 type (2 vCPU, 4 GB, 40 GB; CX23 class). Enough for development plus one review at a time; rescale if needed. Replaces the hardware part of D12. |
| D14 | 2026-11-23 | Phase 3 review pages are hosted on the VM behind the Cloudflare Tunnel instead of GitHub Pages. Static site generated from `reviews/`, served by a localhost-only Python server with strict security headers. |
| D15 | 2026-11-24 | The system is UI-based only, like Sashiko: reviews are shown on our own website (`reviews.rmetzger.de`) and never posted to GitHub. People submit a Flink PR through a form and read the comments and verdict on the site. Drops the planned bot account and `post` step. |
| D16 | 2026-11-24 | The review service runs on the VM as two systemd user services sharing a SQLite queue: `flink-reviewer web` (pages rendered from stored reviews on each request; replaces D14's static site) and `flink-reviewer worker` (one review at a time). They run from a production checkout `~/reviewer` on `main`, with data in `~/reviewer-data`. Docker Compose is deferred. |
| D17 | 2026-11-24 | Submitting requires Cloudflare Access on `/submit`. The app verifies the Access token itself (signature, audience, issuer, expiry) and fails closed, plus a CSRF token and an origin check. Reading needs no login unless Access is added for the whole host. |
| D18 | 2026-11-24 | Answers from the quality evaluation: usage per review may go up (Q7). Review knowledge goes into Flink's own `AGENTS.md` where it fits (Q10). Second vendor: maybe Google, decided later (Q12). |
| D19 | 2026-12-23 | Skip Sashiko for now and add a v1 eval harness in `flink-pr-reviewer/src/flink_reviewer/eval/` with 10 historical Apache Flink bug-introducing/fix commit pairs (`eval/sets/bugs_10.toml` + isolated `eval/truth/*.json`). Compare `claude-code-review`, `mattpocock-code-review` (MIT), and `custom-flink-review` on detached local git worktrees. |
| D20 | 2026-12-23 | Add `AgyEvalBackend` (`agy --print --output-format json --sandbox --mode plan`) alongside `ClaudeCodeEvalBackend` in `eval/backends.py` to benchmark `gemini-helium-high` next to `claude-opus-5-6` and `claude-sonnet-5-6` (9 variants total). Pin the judge to `claude-sonnet-5-6` across all variants. |
| D21 | 2026-11-24 | Limits raised by Robert: 100 reviews per day (3000 per month, so the monthly cap doesn't bind first), diffs up to 30,000 changed lines, up to 200 queued PRs. On a model usage limit or GitHub rate limit, the worker re-queues the job at the front and pauses for 30 minutes instead of failing it. |
| D22 | 2026-12-24 | Exception to D15 for one-off reviews: `flink-reviewer post` shows a stored review as a GitHub review and posts it only with `--yes`, from the account of the local GitHub token (Robert's). Always event `COMMENT` with the verdict written as a recommendation (a committer account's `APPROVE` would count as a vote), plus a note that it's automated. The website and the worker still never post. Reviews also get a risk rating (`low`/`medium`/`high`), and `review --skill/--model` runs the pipeline with an eval skill. First use: apache/flink#30446. |
| D23 | 2026-12-24 | Multi-agent review (`multi-flink-opus-judge`): three Sonnet specialists and an Opus judge, orchestrated in Python so that each stage is cached and measured. On unseen bugs it catches 46 of 53 (old skill 40) and 80% of its findings are accepted (old 66%), at $2.18 instead of $0.38 per review. Details in `eval/MULTI_AGENT.md`. |
| D24 | 2026-12-24 | Mined bug/fix pairs need an LLM check before they enter an eval set, because `git blame` often names the wrong commit (19 of 96 checked pairs in `bugs_100`). Tune on `bugs_mined` dev; `bugs_100` and the `bugs_mined` holdout are test data. |
