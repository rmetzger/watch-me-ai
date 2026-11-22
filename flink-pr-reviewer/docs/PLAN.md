# Flink PR Reviewer — Plan

Status: **DRAFT, waiting for review** · Last updated: 2026-11-22

This file is the source of truth for where the project stands. Work happens in a
Claude cloud session and on a laptop, so update this file whenever a decision is
made or a phase moves forward. Don't rely on chat history.

---

## 1. Goal

Raise PR quality on Apache Flink to a consistent level with an agentic reviewer
that reviews the way a senior Flink committer does:

- **Line level:** inline comments on correctness, error handling, error and log
  messages, naming, tests, Javadoc, Flink code style, and nits.
- **Design level:** is the change architecturally sound? Is it in the right layer
  or module? Does it match the JIRA ticket or FLIP? Does it keep public API,
  state, serializer and config compatibility? Is there a simpler way?
- **Verdict:** `APPROVE` / `COMMENT` / `REQUEST_CHANGES` with a short summary,
  laid out like a human GitHub review.

Copilot-style reviewers mostly cover the first bullet. The second bullet is
where this project should stand out.

**Constraint for now:** nothing gets posted to `apache/flink` until the community
agrees. Reviews are produced and shown only inside our own infrastructure.

### Non-goals (for now)

- Posting to `apache/flink` (later phase, gated on community buy-in).
- Auto-fixing PRs or pushing code.
- Reviewing repos other than `apache/flink` (keep the design open for
  `flink-connector-*`, `flink-kubernetes-operator` and so on).

---

## 2. Feedback on the proposal (where I disagree or see risks)

1. **GitHub Pages is not "internal".** Pages sites are public.
   **Decided (2026-11-22):** fine. `watch-me-ai` will be made public, which also
   makes Pages and Actions minutes free. Every Pages page still carries a clear
   disclaimer: experimental, not posted to the PR, and not the views of the
   Flink PMC. Because the repo is public, secrets must never be committed.

2. **"Like a human review" should still be clearly a bot.** A machine account
   is fine under GitHub's terms, but the account name, bio and a footer on each
   comment should say it's an AI reviewer run by you. Flink contributors (and
   ASF) will react far worse to an undisclosed AI than to a labelled one. Also,
   a non-committer's `APPROVE` doesn't count for merging, so phrase the verdict
   as a recommendation ("Ready to merge from the bot's point of view").
   Longer term, a GitHub App (shows as `[bot]`, higher rate limits) may fit
   better than a user account. Worth asking ASF INFRA once we get there.

3. **Subscription tokens in automation.** Running unattended reviews (CI, cron)
   on a personal subscription token works technically: Claude Code supports an
   OAuth token for headless and CI use. But check that your plan's terms allow
   this use, and expect usage windows and caps to limit throughput. That's one
   more reason for the configurable backend and a strict budget (sections 5.4
   and 5.6).

4. **"All state in the repo": agreed, with three exceptions:**
   - **Secrets** (tokens, API keys) never go in the repo. They live in env vars,
     GitHub Actions secrets, or a git-ignored local `.env`.
   - **The Flink checkout** (several GB) lives in a git-ignored cache.
     Everything we store records base and head SHAs, so diffs can always be
     regenerated with git.
   - **Large raw dumps** aren't committed. We store compact PR snapshots
     (metadata, file list, comments) plus our review outputs.

5. **Measure quality before scaling.** The fastest way to win the community over
   (and to tune prompts, and later to compare model providers when the
   subscription runs out) is a **backtest**: review historical PRs at their
   *first* revision, then compare against what human reviewers actually raised
   later. "The bot found 70% of what committers found, plus X real issues they
   missed" is a far stronger pitch than a demo. This is phase 2.

---

## 3. What this cloud environment can and cannot do

Tested on 2026-11-22:

| Capability | Status |
| --- | --- |
| Python 3.13, `uv`, `git`, Claude Code CLI | ✅ installed |
| Clone `apache/flink` and fetch PR heads (`refs/pull/<n>/head`) via git | ✅ works (anonymous git proxy) |
| GitHub **API and web** for `apache/flink` (PR title, description, review comments, `.diff` URLs) | ❌ Blocked by the Claude cloud GitHub proxy, not by GitHub. The proxy handles all GitHub traffic and allows only repos attached to the session, plus anonymous `git clone` and `git fetch` of public repos. Adding hosts to the allowlist doesn't help (`github.com` is already allowed). Attaching `apache/flink` would need the Claude GitHub App on the `apache` org, and it would put write-capable credentials in the session. **Workaround:** a GitHub Actions workflow in `watch-me-ai` fetches PR snapshots into `data/prs/` (its token can read public repos), and cloud sessions read them from the repo. |
| `issues.apache.org` (JIRA), `cwiki.apache.org` (FLIPs), `nightlies.apache.org` (docs), `lists.apache.org` (dev@) | Blocked on the Default environment. Proposed a `watch-me-ai` environment that allows them (2026-11-22). |
| `api.anthropic.com` | ✅ reachable |
| Push to `watch-me-ai` | ✅ on the session branch `claude/blissful-allen-6xq10k`. `main` only with your permission or through PRs. |

**What this means:** code, prompts and the review engine can be developed here,
and reviews can run here on fixtures or git-only data. **Fetching PR metadata**
needs a GitHub token, so it runs on your laptop (`gh auth`) or in GitHub Actions
(`GITHUB_TOKEN` can read public repos). The tool is written so each step
(fetch → review → render) runs separately and hands off through files in the
repo, so it doesn't matter which machine runs which step.

---

## 4. Architecture

```
            ┌────────────┐   pr.json + diff   ┌──────────────┐  review.json  ┌──────────┐
 apache/    │ 1. fetch   │ ─────────────────▶ │ 2. review    │ ────────────▶ │ 3. render│──▶ Markdown / static site
 flink  ──▶ │ (GH API,   │   (committed to    │ (agent with  │  (committed)  │          │
 + JIRA     │  git, JIRA)│    the repo)       │  read-only   │               └──────────┘
            └────────────┘                    │  Flink repo) │                ┌──────────┐
                                              └──────────────┘ ────────────▶  │ 4. post  │──▶ (later) GitHub review
                                                     │                        └──────────┘
                                                     ▼
                                              runs/ledger.jsonl (tokens, cost, duration)
```

### 4.1 Review pipeline (inside step 2)

1. **Context assembly** (no LLM): PR metadata, diff with explicit line
   numbers, commit messages, the linked JIRA ticket (`FLINK-xxxxx` parsed from
   the title), FLIP links, the touched modules, and the matching review
   guidelines from `guidelines/`.
2. **Triage** (short LLM call): classify the PR (bugfix / feature / refactor /
   test / docs / deps / hotfix), its size and risk, and the modules touched.
   Pick review depth and checklists, or skip it (for example a trivial
   dependency bump).
3. **Deep review** (agentic, can explore the Flink checkout at the PR head
   with read-only tools: read, grep, `git log`, `git blame`): produces
   candidate findings. The design pass and the line-level pass can be separate
   prompts, each switched on or off in config.
4. **Verification** (key to low noise): a sceptical second pass re-checks every
   finding. Is it real? Is it in the diff's scope? Is it actionable? Is it
   already handled elsewhere? Low-confidence findings are dropped or moved to
   the summary. Noise is what makes contributors ignore review bots, so this
   step matters.
5. **Anchor validation** (no LLM): every inline comment must point at a line
   that exists in a diff hunk (GitHub rejects other lines). Invalid anchors are
   fixed or moved into the summary.
6. **Verdict and summary:** what the PR does, overall assessment, blocking
   issues, suggestions, nits, and the verdict.

### 4.2 Output contract

`review.json`, validated with pydantic, close to the shape of GitHub's
"create review" API, so posting later is trivial:

```jsonc
{
  "pr": 27000, "head_sha": "66ab32e9…", "base_sha": "…",
  "verdict": "REQUEST_CHANGES",             // APPROVE | COMMENT | REQUEST_CHANGES
  "summary": "markdown…",
  "comments": [
    { "path": "flink-runtime/src/main/java/…/Foo.java",
      "line": 120, "side": "RIGHT", "start_line": null,
      "severity": "blocking",               // blocking | suggestion | nit | question
      "category": "error-handling",         // correctness, api-compat, architecture, tests, style, …
      "body": "markdown…", "confidence": 0.8 }
  ],
  "meta": { "backend": "claude-code", "models": {…}, "tokens": {…},
            "duration_s": 312, "tool_version": "0.1.0", "guidelines_rev": "<git sha>" }
}
```

### 4.3 Flink knowledge ("guidelines pack")

The design-level review depends on Flink-specific knowledge. It is kept as
plain Markdown in `flink-pr-reviewer/guidelines/` so the **community can
improve the reviewer through normal PRs**. This is also the collaboration
surface you're looking for.

- Flink Code Style and Quality Guide (from `apache/flink-web`, readable via git).
- Checklists per area: public API annotations (`@Public`, `@PublicEvolving`,
  `@Internal`) and compatibility, state and serializer compatibility,
  checkpointing and recovery, threading (mailbox model), config options and
  docs, metrics, exceptions and messages, logging, tests (no sleeps,
  `MiniCluster` use, AssertJ), Table/SQL planner specifics, and dependency or
  licence changes (NOTICE files).
- Notes per module: what lives where, and what belongs in which layer.

---

## 5. Key design decisions

### 5.1 Language and tooling
Python 3.12+, `uv`, `ruff`, `pytest`, `pydantic`, `typer` for the CLI. One
package, `flink_reviewer`, with the CLI `flink-reviewer` (`fetch`, `review`,
`render`, `select`, `backtest`, and later `post`).

### 5.2 Model backends (configurable)
The reviewer talks to models only through a small `Backend` interface:
"run this agent task with these tools against this workspace, return output
matching this schema".

| Backend | Covers | When |
| --- | --- | --- |
| `claude-code` | Runs Claude Code headless with read-only tools. Auth: **subscription OAuth token**, *or* an Anthropic API key, *or* Bedrock / Vertex / Foundry, all through Claude Code's own env vars. | **Phase 1 default.** Fastest path to high quality, uses your subscription. |
| `anthropic-api` | Anthropic SDK with our own tool definitions (read / grep / git) and the SDK tool runner. | If we need finer control or batch pricing. |
| `openai-compatible` / LiteLLM | Non-Claude models (if ASF, a sponsor, or self-hosting provides access). | Only once actually needed. The interface is in place from day one. |

Prompts, tools and the output schema are provider-neutral and live in the
repo. The backtest set (phase 2) doubles as a **regression benchmark** for
judging a model or provider switch before the subscription ends.

### 5.3 Configuration
One TOML file (`flink-pr-reviewer/config/default.toml`) plus env-var
overrides. It holds backend and auth mode, the model per stage (triage /
review / verify), which passes are on, budget limits, PR selection filters,
and output paths. Model IDs are set in config, never hard-coded.

### 5.4 Token budget
- Review each `(PR, head SHA)` **at most once**. Re-reviews after new pushes
  are incremental and reuse earlier findings.
- Skip filters: draft PRs, oversized diffs (configurable line limit), pure
  dependency bumps, docs-only changes (optionally a cheaper "docs" path).
- Daily and monthly caps on the number of reviews.
- Every run appends to `runs/ledger.jsonl`: tokens in/out, cache hits, model,
  backend, duration, and an estimated cost at API prices, even on the
  subscription, so we know what a provider switch would cost.

### 5.5 Repo layout and state
```
watch-me-ai/
├── CLAUDE.md                       # conventions for any Claude session (cloud or laptop)
├── .github/workflows/              # CI (lint and tests), later: Pages deploy, scheduled reviews
└── flink-pr-reviewer/
    ├── docs/PLAN.md                # this file, the living status
    ├── docs/DECISIONS.md           # short ADR-style log
    ├── pyproject.toml
    ├── config/default.toml
    ├── src/flink_reviewer/
    │   ├── cli.py
    │   ├── config.py
    │   ├── fetch/                  # GitHub API, git, JIRA
    │   ├── backends/               # base.py, claude_code.py, (anthropic_api.py, …)
    │   ├── review/                 # pipeline stages, schema, anchor validation
    │   ├── render/                 # Markdown and static site
    │   └── eval/                   # backtest and metrics
    ├── prompts/                    # stage prompts (versioned)
    ├── guidelines/                 # Flink review knowledge (community-editable)
    ├── data/prs/<n>/pr.json        # PR snapshots (metadata, files, comments, SHAs)
    ├── reviews/<n>/<sha>.json|.md  # review outputs
    ├── eval/                       # backtest sets, human labels of bot comments
    ├── runs/ledger.jsonl           # usage ledger
    └── tests/
```
Git-ignored: `.cache/` (Flink checkout), `.env`.

**Branching:** this cloud session pushes to `claude/blissful-allen-6xq10k`.
Proposal: everything lands on `main` through PRs, which you merge. On the
laptop you work from `main`. → Q3.

### 5.6 Where the reviews run
- **Manual (phases 1–2):** `flink-reviewer review <pr>` on the laptop, or here
  in a cloud session for the review step.
- **Automated (phase 4):** on the VM (section 5.7). A scheduler and a worker
  queue handle fetch, review and render, then export the results to the repo.
  GitHub Actions is used only for CI (lint, tests, image builds) and the Pages
  deploy.

### 5.7 Hosting and access control (proposal, pending decision → Q6)

Requirements (2026-11-22): GitHub login, so Flink committers can co-manage
later. Users can see token usage. Committers can approve extra reviews beyond
the default one. PR authors can request up to 3 follow-up reviews.

**Key point:** the system splits into two parts.
- **Control plane:** login, roles, quotas, approvals, dashboard. This part is light.
- **Worker plane:** a 10–20 minute agent run on a multi-GB Flink checkout with
  git and the Claude Code CLI. This part needs a real container or VM, so it
  **cannot** run on Cloudflare Workers itself.

| Option | Control plane | Worker | Cost | Notes |
| --- | --- | --- | --- | --- |
| A. GitHub-native | GitHub itself: Issues and labels as the request and approval UI, repo roles as permissions, Pages as the dashboard | GitHub Actions (free on public repos, 4 vCPU / 16 GB runners) | $0 | No auth code to write. All state stays in the repo. The UX is GitHub's UI, not a custom app. |
| B. Cloudflare Workers + Actions | Worker with GitHub OAuth, D1 database, small dashboard | GitHub Actions, triggered through the API | $0–5/mo | Proper UI. No server to patch. Co-managers don't need write access to the repo (see the security note below). |
| C. Single VM (Hetzner, about €5/mo) | Small web app and SQLite | Same VM | about €5/mo | Simplest to debug. You own patching, TLS, backups and hardening, and one box holds every secret. |

**Decided (2026-11-22): C, a single VM.** Proposed setup (provider still to be
confirmed by Robert):

- **VM: Hetzner Cloud**, a shared-vCPU (CX-class) server with 2 vCPU, 8 GB RAM
  and 80 GB disk, running Ubuntu LTS with unattended security upgrades. DDoS
  filtering is included at no charge. Hetzner raised prices sharply in 2026,
  so check the official price selector. Expect very roughly €5–10/month for
  this size, still cheaper than DigitalOcean or AWS Lightsail for the same
  specs. Go bigger only if the reviewer later has to compile Flink or run its
  tests.
  *Sizing (2026-11-22):* the minimum is about 2 GB RAM, which is enough for
  one review at a time with a 2–4 GB swapfile. CX23 and CX33 were shown as
  "not available" (prices incl. VAT: CX23 $8.51, CX33 $12.71; CPX12 with
  1 vCPU / 2 GB costs $13.91). Check the other locations first. Use CPX12 only
  as a stopgap, and rescale "CPU/RAM only" so the disk stays small and you
  can move back down later. The server isn't needed until phase 4. Keep IPv4:
  GitHub has historically been reachable only over IPv4.
- **In front: Cloudflare free plan and Cloudflare Tunnel.** The `cloudflared`
  container makes outbound-only connections to Cloudflare. HTTPS certificates,
  DDoS protection and WAF basics come from Cloudflare. **The Hetzner Cloud
  Firewall blocks all inbound traffic**, so the origin can't be attacked
  directly even if its IP leaks. This needs a domain whose DNS is on
  Cloudflare (about €10/year). Optional extra layer: Cloudflare Access (free
  up to 50 users) in front of `/admin`, with GitHub as the login provider.
- **SSH:** through Tailscale (free), so port 22 stays closed too. Or as a
  fallback, port 22 open only to your IP, with key-only login.
- **App:** Docker Compose with `web` (GitHub OAuth, dashboard, API), `worker`
  (review runner as an unprivileged user that can't see the web app's
  secrets), and `cloudflared`. Operational state lives in SQLite.
- **Backups, three layers:**
  1. Hetzner automated daily backups (paid add-on, 7 kept) to restore the
     whole VM.
  2. Litestream continuously replicates SQLite to Cloudflare R2 (free tier),
     for point-in-time restores of the database.
  3. Review outputs and the usage log are exported to this git repo, which is
     also the public archive behind Pages.
- **Rebuildable, not just backed up:** cloud-init, compose files and config
  live in `flink-pr-reviewer/deploy/`. A fresh VM takes about 15 minutes from
  the repo plus the secrets.
- **Deploys are pull-based:** the VM pulls `main` or images from GHCR on a
  timer, so CI never needs SSH keys to the box. (The Claude cloud session
  can't SSH out anyway.)
- **Monitoring:** a free external uptime check, plus alerts (email or Matrix)
  for failed reviews and budget thresholds.
- **Side effect:** the VM uses a normal GitHub token (the bot account), so the
  Claude-proxy limit on the GitHub API (section 3) doesn't apply there.

Rough total: about €7–13/month (VM, backups, domain). Cloudflare and R2 cost
€0 at this scale.

Needed from Robert: a Hetzner account, a Cloudflare account and domain, the
bot GitHub account plus a GitHub OAuth App, and a Claude token for the worker
(`claude setup-token`).

**Security note:** co-managers (committers) act only through the web app's
GitHub login. They never get SSH access or repo write access, so the Claude
token and the other secrets stay with Robert.

**Policy model (the same for A, B and C):**
- Roles: `admin` (you); `maintainer` (committers: approve extra reviews,
  adjust filters); `author` (may request follow-ups on their own PRs, checked
  against the PR's `user.login`); `public` (read only).
- Each PR gets 1 automatic initial review if it passes the filters.
- Up to 3 follow-up reviews requested by the author, and only after the head
  SHA has changed since the last review.
- Extra reviews approved by maintainers, limited only by the global budget.
- Global daily and monthly caps, plus a kill switch. Every trigger is logged
  with who asked.
- Committer check: a hand-maintained list of maintainers at first. Later this
  can be automatic by checking `permissions.push` on `apache/flink` with the
  user's own OAuth token.

### 5.8 Security
PR content is untrusted input (prompt injection is possible). The review agent
gets **read-only** tools on a local checkout, no network access, and no GitHub
write token. Posting (later) is a separate step that only reads the validated
`review.json`.

---

## 6. Phases

Each phase ends with something you can look at and review.

### Phase 0 — Scaffolding
- [ ] `CLAUDE.md` (repo conventions, "update PLAN.md" rule), `.gitignore`
- [ ] `pyproject.toml`, package skeleton, `config/default.toml`, config loader
- [ ] CI workflow: ruff and pytest
- [ ] `docs/DECISIONS.md` seeded with the decisions from this plan

### Phase 1 — First reviews, end to end
- [ ] `fetch`: PR snapshot via the GitHub API, plus a git-only fallback
      (commits and diff from `refs/pull/<n>/head`)
- [ ] Flink checkout cache: shallow clone, then check out the PR head into a worktree
- [ ] `claude-code` backend: headless run, read-only tools, JSON output, usage capture
- [ ] Pipeline v1: context → single deep-review pass → anchor validation → verdict
- [ ] `render`: Markdown report per PR (summary, verdict, comments with diff excerpts)
- [ ] Ledger
- [ ] Run on about 10 hand-picked PRs (mixed sizes and modules). You judge the quality.

### Phase 2 — Quality
- [ ] Guidelines pack v1 (code style guide plus area checklists)
- [ ] Triage stage, separate design pass, verification pass
- [ ] Backtest harness: historical PRs at their first revision compared with
      the human review comments that followed (an LLM judge matches them),
      plus verdict agreement
- [ ] Labelling format for bot comments (`useful` / `wrong` / `noise`) to
      measure precision
- [ ] Iterate prompts against the backtest, and record the numbers in this file

### Phase 3 — Publishing
- [ ] Static site generator: index of reviewed PRs, and one page per PR
      showing the diff hunks with inline comments and the verdict, linking to
      the real PR
- [ ] Pages deploy workflow (the repo goes public, so Pages can be used)

### Phase 4 — Automation and hosting (VM)
- [ ] `deploy/`: cloud-init, Docker Compose (web, worker, cloudflared), Litestream config
- [ ] Web app: GitHub OAuth login, roles, policy model (section 5.7), audit log
- [ ] `select` plus a scheduler on the VM: pick new or updated PRs within budget
- [ ] Worker queue: fetch → review → render → export to the repo
- [ ] Dashboard: reviews, token usage, budget; maintainer approvals; author follow-up requests
- [ ] Provision the VM, Cloudflare Tunnel, backups and the uptime check

### Phase 5 — Community rollout
- [ ] Showcase and backtest numbers shared on dev@flink.apache.org
- [ ] Create a bot account (clearly labelled) and decide between user and GitHub App
- [ ] `post` command: dry run → post to a test fork → opt-in on `apache/flink`
      (for example only when the PR author asks with a label or comment)

### Phase 6 — Model independence
- [ ] Second backend, chosen by whatever access is actually available then;
      check it against the backtest benchmark

---

## 7. Open questions for you

- ~~**Q1 — Visibility**~~ → **Decided:** the repo goes public, and Pages may be
  used from phase 3 on.
- **Q2 — Where automated runs execute:** GitHub Actions with your subscription
  token as a secret (my recommendation), your laptop, or scheduled Claude
  cloud sessions?
- **Q3 — Branching:** land work on `main` through PRs you merge, or may I push
  to `main` directly?
- **Q4 — PR scope for phase 1:** any modules you care about most (runtime,
  table/SQL, connectors, checkpointing)? Any specific PRs you already know
  are good or bad test cases?
- **Q5 — Python** for the implementation: OK?
- ~~**Q6 — Hosting**~~ → **Decided:** a single VM (option C). This also
  answers Q2. Provider proposal: Hetzner and Cloudflare Tunnel (section 5.7),
  waiting for confirmation.
