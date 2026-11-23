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
