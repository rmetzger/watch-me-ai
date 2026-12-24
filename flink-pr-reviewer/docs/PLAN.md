# Flink PR Reviewer — Plan

Status: **Phase 3: review website live at `reviews.rmetzger.de`, worker
reviewing batches of PRs (submit form waiting for the GitHub OAuth app); phases
1 and 2 in progress** · Last updated: 2026-12-24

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

**UI-based only (decided 2026-11-24, D15):** the bot never posts to GitHub.
Like [Sashiko](https://github.com/sashiko-dev/sashiko), reviews live on our own
website (`reviews.rmetzger.de`): people submit a Flink PR through a form, and
read the comments and verdict there.
The one exception (D22, 2026-12-24): Robert can post a single stored review
by hand with `flink-reviewer post`, as a `COMMENT` review from his account.

### Principles

1. **All state in the repo.** Plan, decisions, config, prompts, outputs and
   usage logs live here. The exceptions are secrets and large caches.
2. **Fair use of upstream services.** GitHub and Apache infrastructure (JIRA,
   wiki, mailing lists) are shared resources, and the ASF is a non-profit.
   Fetch as rarely as possible, prefer git and local copies over HTTP APIs,
   cache everything, and never hammer anyone. Details in section 5.8.
3. **Low noise over high recall.** A wrong or pointless comment costs more
   trust than a missed nit.
4. **Transparency.** The bot is clearly labelled, and how it works (prompts,
   guidelines, numbers) is public.
5. **Least privilege.** The review agent runs read-only, without network
   access or write tokens.

### Non-goals (for now)

- Automatic posting to GitHub, on `apache/flink` or elsewhere (UI-based
  only, D15; one-off manual posts are D22).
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

2. **"Like a human review" should still be clearly a bot.** (Posting is off the
   table since D15; the labelling and wording advice applies to the website.)
   A machine account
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
 browser ──▶ Cloudflare Tunnel ──▶ web  (GitHub sign-in on /submit; localhost:8080, `flink-reviewer web`)
                                                         │ reviews, queue, submit form
                                                         ▼
                                                   queue (SQLite)
                                                         │ one job at a time
                                                         ▼
 apache/flink ──▶ worker (`flink-reviewer worker`): 1. fetch ──▶ 2. review ──▶ reviews/<pr>/<sha>.json
 (GH API, git)                                      (GH API,      (agent with     + runs/ledger.jsonl
                                                     git mirror)   read-only        │
                                                                   Flink checkout)  ▼
                                                                          shown by the web pages
```

The same steps also run by hand: `flink-reviewer fetch`, `review` and `render`
(development, evaluation). Since D15 there is no "post to GitHub" step.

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

Pipeline v1 (phase 1) is steps 1, 3 (one pass that both finds and filters),
5 and 6. [`QUALITY.md`](QUALITY.md) (issue #2) proposes the build-out, based on
ReviewBench, Sashiko, Bugbot and others:
- Split the deep review into an aggressive finder and a sceptical verifier.
  Both claims and dismissals need code evidence.
- Run single-focus specialist passes, picked by triage.
- Optionally repeat runs, or add a second model.
- Compute the verdict in code from the verified findings.

### 4.2 Output contract

`review.json`, validated with pydantic, close to the shape of GitHub's
"create review" API (comments anchored to diff lines), although nothing is
posted (D15):

```jsonc
{
  "pr": 27000, "head_sha": "66ab32e9…", "base_sha": "…",
  "verdict": "REQUEST_CHANGES",             // APPROVE | COMMENT | REQUEST_CHANGES
  "risk": "medium", "risk_reason": "…",     // low | medium | high (D22); rates the change, not the findings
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

**Update (2026-11-23):** `apache/flink` now has its own `AGENTS.md` at the root
and in `flink-table-planner` and `flink-table-runtime`. They include
"Architecture Boundaries", "Common Change Patterns" and "Coding Standards"
sections. Proposal ([`QUALITY.md`](QUALITY.md) R2):
- Read them from the PR's *base* commit and use them as quoted, scoped review
  rules.
- Keep `guidelines/` as a thin layer for what they don't cover: a Flink
  severity rubric and a false-positive guide.
- Propose improvements upstream where they fit. **Decided (2026-11-24, Q10):**
  yes, review knowledge goes into Flink's own `AGENTS.md` where it fits.

### 4.4 Evaluation (prompts, guidelines, models)

Any change to prompts, guidelines, pipeline stages or model choice is a
**variant**. A variant is checked against a frozen eval set before it becomes
the default.

- **A variant is a config override file** (`eval/variants/<name>.toml`),
  merged over the defaults by the normal config loader. It covers the model
  per stage, the backend, which passes are on, the prompt set
  (`prompts/<set>/`) and the guidelines revision. Comparing models or
  providers is just another variant (for example `backend.type =
  "anthropic-api"`).
- **Variant identity** is a hash of the effective config plus the prompt and
  guidelines files. Results are cached per `(variant hash, PR)`, so a variant
  that hasn't changed is never re-run.
- **Eval sets** (`eval/sets/<name>.yaml`) list PRs with base and head SHAs
  frozen at the PR's *first* revision.
  - Two sizes: `smoke` (about 10 PRs, run on every prompt change) and `full`
    (about 50–100 PRs, run before changing a default).
  - A `dev` split to iterate on, and a `holdout` split used only for final
    comparisons, so prompts aren't overfitted to the examples.
  - Proposed additions ([`QUALITY.md`](QUALITY.md) R1):
    - an **escaped bugs** set (Sashiko-style): merged changes whose bug was
      fixed later, found with git blame on fix commits and then validated;
    - a **clean** set of PRs that needed no follow-up fix, to measure noise;
    - the judge adapted from ReviewBench's published classifier;
    - a passive **shadow resolution rate** on PRs we reviewed at revision 1.
- **Ground truth is kept apart from the inputs.** Human review comments,
  the later commits that addressed them, and the final outcome are stored in
  `eval/truth/<pr>.json` and never enter the reviewer's context. The reviewer
  sees only the first revision.
  - Truth is fetched once per PR and committed (fair use).
- **Training-data leakage:** older Flink PRs and their reviews may be in a
  model's training data. The holdout set prefers PRs created after the
  evaluated models' training cutoffs, and results are also reported by PR
  date.
- **Metrics per variant:**
  - *Recall:* the share of substantive human comments the bot also raised. An
    LLM judge matches bot and human comments. The judge model is pinned
    separately, so it stays the same across comparisons.
  - *Precision:* the share of bot comments labelled `useful`. The judge
    pre-labels and a human confirms. Labels are keyed by a hash of
    (PR, path, line, normalised text), so they carry over between runs and
    only new findings need labelling.
  - *Verdict agreement* with what actually happened to the PR.
  - *Noise:* comments per PR and the share of nits.
  - *Robustness:* anchor validity and schema failures.
  - *Cost:* tokens per stage, estimated $ at API prices, and wall time.
- **Variance:** model output varies from run to run. Run the smoke set at
  least 3 times per variant and report mean ± spread. A difference only counts
  if it is bigger than the spread.
- **Outputs:** `eval/runs/<date>-<variant>/` (review JSON and metrics per PR)
  and a generated `eval/LEADERBOARD.md` (later also on Pages). Both are
  committed, so results stay comparable across machines and over time.
- **CLI:** `flink-reviewer eval run --set smoke --variant <name> --repeat 3`,
  `eval compare <run-a> <run-b>`, and `eval label` (a labelling helper).
- **Budget:** eval runs are logged in the same ledger but draw on a separate
  eval budget, so experiments can't eat into the review budget.

What makes the architecture eval-ready from phase 1:
- Context assembly is deterministic: the reviewer's input depends only on
  (snapshot, SHAs, variant).
- Prompts, guidelines and model choice live only in files and config.
- Every `review.json` records its variant hash.

---

## 5. Key design decisions

### 5.1 Language and tooling
Python 3.12+, `uv`, `ruff`, `pytest`, `pydantic`, `typer` for the CLI. One
package, `flink_reviewer`, with the CLI `flink-reviewer` (`fetch`, `review`,
`render`, `submit`, `queue`, `web`, `worker`, later `select` and `backtest`).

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
`flink-pr-reviewer/config/default.toml` holds every default. Override files are
merged on top: `config/local.toml` (git-ignored), then `--config` /
`FLINK_REVIEWER_CONFIG`. Eval variants use the same mechanism. Config covers
the backend, the model per stage (triage / review / verify), which passes are
on, budget limits, fair-use limits, PR selection filters and paths. Unknown
keys are rejected. Model IDs are set in config, never hard-coded. Secrets
come only from environment variables.

### 5.4 Token budget
- Review each `(PR, head SHA)` **at most once**. Re-reviews after new pushes
  are incremental and reuse earlier findings.
- Skip filters: draft PRs, oversized diffs (configurable line limit), pure
  dependency bumps, docs-only changes (optionally a cheaper "docs" path).
- Daily and monthly caps on the number of reviews (`[budget]`). The worker
  pauses when they're used up; waiting PRs start when the limit resets.
  **Raised (2026-11-24, D21):** 100 per day, 3000 per month, diffs up to
  30,000 changed lines.
- A model usage limit or a GitHub rate limit doesn't fail the review. The
  job goes back to the front of the queue and the worker pauses for 30
  minutes, or until the reset time GitHub sent if that is later. The pause is
  stored in the queue database and survives a worker restart.
- **Decided (2026-11-24, Q7):** quality work may raise the usage per review
  (verifier, specialist passes, repeated runs).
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
    │   ├── render/                 # Markdown report
    │   ├── service/                # web UI, submit auth, queue, worker
    │   └── eval/                   # backtest and metrics
    ├── prompts/                    # stage prompts (versioned)
    ├── guidelines/                 # Flink review knowledge (community-editable)
    ├── data/prs/<n>/pr.json        # PR snapshots (metadata, files, comments, SHAs)
    ├── reviews/<n>/<sha>.json|.md  # review outputs
    ├── eval/                       # sets, truth, variants, labels, runs, LEADERBOARD.md
    ├── runs/ledger.jsonl           # usage ledger
    ├── deploy/vm/                  # cloud-init, systemd units, SETUP.md
    └── tests/
```
Git-ignored: `.cache/` (Flink checkout), `.state/` (queue database), `.env`,
`config/local.toml`. On the VM, the production checkout keeps its data in
`~/reviewer-data` instead (section 5.7).

**Branching:** this cloud session pushes to `claude/blissful-allen-6xq10k`.
Proposal: everything lands on `main` through PRs, which you merge. On the
laptop you work from `main`. → Q3.

### 5.6 Where the reviews run
- **On the VM, through the website (phase 3, 2026-11-24):** a PR submitted
  through the form goes into the queue; the worker fetches and reviews it.
  Later a scheduler can queue PRs automatically (phase 4).
- **By hand:** `flink-reviewer review <pr>` for development and evaluation. A
  lock keeps it from overlapping with the worker when both share a cache.
- GitHub Actions is used only for CI (lint, tests).

### 5.7 Hosting and access control (decided: single VM)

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

**Decided (2026-11-22): C, a single VM, on Hetzner Cloud.**

**What runs now (2026-11-24, D16 and D17).** The list below is the full
target. What's built is smaller:
- Two systemd user services of the `claude` user: `reviewer-web`
  (`flink-reviewer web` on `127.0.0.1:8080`) and `reviewer-worker`. They share
  a SQLite queue (WAL mode).
- They run from a production checkout `~/reviewer` on `main`, separate from
  the development checkout. Data lives in `~/reviewer-data` (reviews,
  snapshots, ledger, queue, Flink mirror).
- The Cloudflare Tunnel routes `reviews.rmetzger.de` to the web service.
- `/submit` needs a GitHub sign-in (OAuth in the app, D24) by an account
  listed in `github_users`, and fails closed. Reading is public.
- Not yet: Docker Compose, roles, Litestream.
- Setup: `deploy/vm/SETUP.md` section 6.

- **VM: Hetzner Cloud, a small x86 server** (2 vCPU, 4 GB RAM, 40 GB disk;
  CX23 class), **Helsinki**, **Ubuntu 26.04**, with backups. (CAX21 was the
  first choice; Robert went with the smaller machine, 2026-11-23.) DDoS
  filtering is included at no charge. Unattended security upgrades, 2 GB swap.
  **The VM is also the development box** (Claude Code sessions run as the
  unprivileged `claude` user through Remote Control). Bootstrap and
  instructions: `deploy/vm/cloud-init.yaml` and `deploy/vm/SETUP.md`.
  - 4 GB is enough for development plus one review at a time. Reviews run
    one after another; rescale ("CPU and RAM only") if that becomes a bottleneck.
  - IPv4 is required: GitHub can't be reached over IPv6.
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

### 5.8 Fair use of upstream services (decided 2026-11-22)

Goal: be a good citizen towards GitHub and Apache infra. Every outbound call
has to be justified.

- **Git first.** One long-lived local mirror of `apache/flink`, updated with a
  single incremental `git fetch` of `master` and `refs/pull/*/head` on a
  schedule (default every 30 min). Reviews never fetch on their own. Code,
  diffs, commit messages and history come from the mirror, not the API.
- **Docs and style guide from git, not the website.** The Flink docs source is
  in `apache/flink/docs/`, and the code style guide is in `apache/flink-web`.
  We don't need to fetch `nightlies.apache.org` or `flink.apache.org`.
- **GitHub API only for what git can't provide:** PR title and description,
  labels, review comments.
  - One incremental "PRs updated since T" listing per sync, which stops at the
    first already-known PR.
  - **Conditional requests (ETag / `If-None-Match`).** Unchanged resources
    return 304, which doesn't count against the rate limit.
  - Fetch per-PR details only when `updated_at` has changed. GraphQL where one
    query replaces many REST calls.
  - Respect the rate-limit headers. Back off on secondary limits. One request
    at a time.
- **Apache JIRA / wiki / lists:** fetch on demand only for PRs we actually
  review, one request at a time with a minimum spacing per host. Long cache
  lifetimes: JIRA tickets refresh only when a PR is re-reviewed *and* the
  cached copy is older than 7 days. FLIP pages refresh after 30 days.
  Mailing-list archives are immutable and cached forever.
- **One HTTP client for everything** (`fetch/http.py`): an on-disk cache keyed
  by URL with its ETag or Last-Modified value, a per-host minimum spacing, a
  per-host daily request budget (it stops when exceeded), and a request
  counter per host per day for the ledger and dashboard. No other code makes
  HTTP calls.
- **Committed snapshots are the cache of record.** `data/prs/<n>/pr.json`
  means a laptop, the VM and a cloud session never re-fetch what someone has
  already fetched.
- **Tests never touch the network.** Fixtures are recorded once and committed.
- **Configurable `User-Agent`** that identifies the tool, so upstream admins
  can see who we are and contact us.

### 5.9 Security
PR content is untrusted input (prompt injection is possible). The review agent
gets **read-only** tools on a local checkout, no network access, and no GitHub
write token. Claude Code's restricted mode confines its file tools to the
checkout.

The website shows untrusted text (PR titles, model output) and is public:
- Markdown is rendered without raw HTML, everything else is escaped, and the
  pages contain no scripts (CSP).
- Submitting needs a signed-in, listed GitHub account, a CSRF token and a
  same-origin request. The queue has a size limit and reviews have daily
  caps.
- The web process holds no GitHub or model credentials except the OAuth client
  secret. User tokens have no scopes and are dropped after the sign-in.
- Error details stay out of the pages (`flink-reviewer queue` shows them).

---

## 6. Phases

Each phase ends with something you can look at and review.

### Phase 0 — Scaffolding ✅ (2026-11-22, waiting for PR merge)
- [x] `CLAUDE.md` (repo conventions, "update PLAN.md" rule), `.gitignore`
- [x] `pyproject.toml`, package skeleton, `config/default.toml`, config loader
      (deep-merged overrides, strict validation), `flink-reviewer config` CLI
- [x] Tests (network blocked by a fixture), CI workflow: ruff and pytest
- [x] `docs/DECISIONS.md` seeded with the decisions from this plan
- [x] VM bootstrap (`deploy/vm/`): cloud-init and setup guide
- [ ] VM created and set up by Robert (SETUP.md steps 1–4), with Remote
      Control running

### Phase 1 — First reviews, end to end (in progress, 2026-11-23)
- [x] Shared HTTP client (`fetch/http.py`): on-disk cache with ETag /
      Last-Modified revalidation, per-host spacing, daily budgets, request counter
- [x] `fetch`: PR snapshot via the GitHub API into `data/prs/<n>/pr.json`;
      skipped when `updated_at` is unchanged; stops at the first auth error
- [x] Flink mirror: bare clone of `master` with full history (481 MB, one-time),
      `master` refreshed at most every 30 min, PR heads fetched only if missing,
      one reused worktree for checkouts
- [x] `claude-code` backend: `--restricted`, tools `Read,Grep,Glob` only, no MCP,
      minimal environment (no GitHub token), JSON-schema output, usage and cost capture
- [x] Pipeline v1: context (metadata, description, commits, numbered diff) →
      one deep-review pass → anchor validation → verdict. Human review comments
      are not shown to the model (they're eval ground truth).
- [x] `render`: Markdown report per PR (summary, verdict, comments with diff excerpts)
- [x] Ledger (`runs/ledger.jsonl`) and provenance (variant hash in `review.json`)
- [x] Prompt v1: `prompts/default/system.md`
- [x] First reviews (2026-11-23): apache/flink #30060, #30062, #30022, #29831
      (picked by Robert). Results in `reviews/`, usage in `runs/ledger.jsonl`:
      20–150 s and about $0.20–0.95 each at API prices (run on the
      subscription); verdicts APPROVE, COMMENT (5 comments), APPROVE, APPROVE
      (1 nit). Note: reviewed at the current head, not the first revision.
- [ ] Robert judges the quality; adjust the prompt
- [ ] Known gap: repo instruction files (`AGENTS.md`, `CLAUDE.md`) in the PR
      checkout can be read by the agent; the prompt treats them as content.
      Flag PRs that change them. (Proposed fix: use `AGENTS.md` from the base
      commit as rules, [`QUALITY.md`](QUALITY.md) R2.)

### Phase 2 — Quality (measure first, then improve)
Plan and sources: [`QUALITY.md`](QUALITY.md) (evaluation for issue #2,
2026-11-23). The order below is the proposal in its section 6. Decided on
2026-11-24: Q7, Q10 and Q12 (section 7). Still open: Q8, Q9 and Q11. Every
step is a variant measured against the smoke set.
- [x] Evaluate how to improve review quality (issue #2): ReviewBench, Apache
      Magpie, Cursor pstack and Bugbot, Sashiko, Mason's review-prompts,
      Anthropic's code-review plugin, industry papers
- [x] Eval harness v1 for historical escaped bugs (`src/flink_reviewer/eval/`,
      `eval/sets/bugs_10.toml` smoke set, `eval/sets/bugs_100.toml` 100-bug set
      with 22 holdout + 78 dev mined 1:1 via git blame, isolated `eval/truth/*.json`,
      3 review skills, 9 variants across `claude-opus-5-6`, `claude-sonnet-5-6`, and
      `gemini-helium-high`, pinned `claude-sonnet-5-6` judge, hash-based
      caching, `runs/ledger.jsonl`, `flink-reviewer eval`). Baseline run on
      `bugs_10` (`eval/runs/20261223-bugs_10/report.md`, `repeat=1`, 90/90
      valid results, Claude spend `$36.66` reviews + `$3.15` judge):
      - `custom-flink-sonnet-5-6`: 80.0% recall (8C/2P/0M, 4/4 holdout), 0.6 noise/rev, `$0.371`/rev, 77.6s
      - `custom-flink-opus-5-6`: 80.0% recall (8C/2P/0M, 4/4 holdout), 0.4 noise/rev, `$0.917`/rev, 95.3s
      - `mattpocock-sonnet-5-6`: 70.0% recall (7C/3P/0M, 3/4 holdout), 4.9 noise/rev, `$0.516`/rev, 107.6s
      - `mattpocock-opus-5-6`: 70.0% recall (7C/2P/1M, 3/4 holdout), 4.4 noise/rev, `$0.908`/rev, 79.6s
      - `claude-review-opus-5-6`: 60.0% recall (6C/2P/2M, 2/4 holdout), 0.6 noise/rev, `$0.658`/rev, 52.4s
      - `claude-review-gemini-helium-high`: 60.0% recall (6C/3P/1M, 2/4 holdout), 0.9 noise/rev, 888k tok, 292.9s
      - `custom-flink-gemini-helium-high`: 50.0% recall (5C/3P/2M, 2/4 holdout), 1.3 noise/rev, 1.23M tok, 146.3s
      - `claude-review-sonnet-5-6`: 40.0% recall (4C/1P/5M, 1/4 holdout), 0.4 noise/rev, `$0.296`/rev, 54.5s
      - `mattpocock-gemini-helium-high`: 40.0% recall (4C/3P/3M, 1/4 holdout), 13.2 noise/rev, 516k tok, 205.9s
- [x] 100-bug run on `bugs_100` with `custom-flink-sonnet-5-6` using isolated
      shallow checkouts (`eval/runs/20261224-bugs_100-sonnet/report.md`,
      `repeat=1`, 100/100 valid, review cost `$34.66` + judge `$1.67` = `$36.34`,
      39m36s wall time at `--concurrency 4`):
      - Overall: 66.0% recall (66C/13P/21M), 4.10 findings/rev, 0.82 noise/rev,
        375k tok/rev, `$0.347`/rev mean (`$0.328` median, `$0.526` p90), 64.7s mean
      - Holdout (22 bugs, 2024-07 to 2026-09): 72.7% recall (16C/2P/4M)
      - Dev (78 bugs): 64.1% recall (50C/11P/17M)
      - `bugs_10` subset under isolated checkouts: 80.0% recall (8C/2P/0M),
        matching the earlier run
- [ ] Finish 100-bug run with `custom-flink-opus-5-6` (`eval/runs/20261224-bugs_100-opus/`,
      18/100 cached at 72.2% recall / 0.4 noise / `$0.878`/rev; resume command and
      `dev`-split failure analysis for skill iteration in `eval/HANDOFF.md`)
- [x] One-off reviews with an eval skill (2026-12-24, D22):
      `review --skill eval/skills/custom-flink-review.md --model claude-opus-5-6`
      inserts the skill into `prompts/default/skill.md` and keeps the
      structured output; every review now has a risk rating; `post` previews
      the GitHub review and sends it only with `--yes`. First use:
      apache/flink#30446, posted 2026-12-24 as review 6500321770 (5 inline
      comments; record in `data/prs/30446/posted-f3fc8143f3be.json`).
- [x] Multi-agent reviews of 15 new PRs with Opus 5.6 at xhigh in every stage,
      posted 2026-12-24: apache/flink #30430-#30432, #30434-#30436,
      #30438-#30445 and #30447. No eval has scored this setup. They were made
      before #28 landed, with a separate implementation that was not merged, so
      `meta.usage` also has the usage per stage and the judge's decisions.
- [x] The worker uses the evaluated setup by default: `custom-flink-review` on
      `claude-sonnet-5-6` (2026-12-24, D25). Two differences from the eval
      remain: the worker's model gets the diff in the prompt and has no `git`,
      and it returns structured output (`prompts/default/skill.md`).
- [x] Multi-agent review and larger bug set (2026-12-24, D27, D28): `bugs_mined`
      (131 checked pairs), `eval mine`, `eval audit`, comparison with human
      comments on 103 reviewed PRs. Results in `eval/MULTI_AGENT.md`.
- [x] Try one verification agent per finding (2026-12-24, D29): no gain, not adopted
- [x] Use the multi-agent review in `flink-reviewer review` and the worker
      (2026-12-24, D32); `pipeline = "worker"` variants score the worker's code
- [ ] Less noise in the worker's multi-agent review: a prompt wrapper written
      for the judge, no unverified points in the summary
- [x] Give the reviewer the Jira ticket with comments and the FLIP (R6)
      (2026-12-24, D34); compared on 20 PRs in `eval/MULTI_AGENT.md`
- [ ] Fewer findings about differences the author chose on purpose: treat commit
      messages and open points of the FLIP as explanations (`intent.md`)
- [ ] Rerun it on the PRs where people found bugs we missed
- [ ] Output schema v2 (R7): every finding structured (also outside the
      diff), `scope`, `evidence`, quoted `rule`, dismissed concerns, severity
      `high`/`medium`/`low`
- [ ] Full eval harness (section 4.4, R1): expand beyond `bugs_10` to three sets
      (committer comments at first revision; larger escaped-bug set; clean PRs),
      ReviewBench-style matcher, grounded/augmented metrics by severity, F0.5,
      3 runs per variant, `LEADERBOARD.md`
- [ ] Labelling helper on the review site (`useful` / `wrong` / `noise`);
      Robert labels about 50 findings to measure judge agreement
- [ ] Baseline: pipeline v1 on the smoke set
- [ ] Quick wins, each measured: Flink `AGENTS.md` from the base commit as
      rules (R2); git history and blame (R6); effort `high` vs
      `xhigh`
- [ ] Pipeline v2: finder → verifier with symmetric proof (done in the eval
      harness, D27), verdict computed in code (R3)
- [ ] Specialist passes picked by triage (R4; passes exist, triage doesn't)
- [ ] Repeated runs with voting; second model vendor if available (R5)
- [ ] Flink severity rubric and false-positive guide in `guidelines/`, grown
      from labels (R8)
- [ ] Model comparison: at least two models per stage on the full set
- [ ] Shadow resolution rate: once PRs reviewed at revision 1 are merged,
      check whether later commits fixed what the bot flagged
- [ ] Record headline numbers in this file

### Phase 3 — Review website on the VM (UI-based only; D14, D15, D16)
- [x] First version (2026-11-23): static site generated from `reviews/`,
      served by a localhost-only static server. Replaced by:
- [x] `flink-reviewer web` (2026-11-24): the website renders from the stored
      reviews on each request.
      - Index of reviewed PRs, one page per review (diff excerpts, inline
        comments, links to reviews of other commits).
      - Queue page with worker status and budget; status pages refresh
        themselves.
      - Markdown rendered without raw HTML, everything else escaped, no
        scripts, strict CSP.
- [x] Submit form and review queue (SQLite).
      - Accepts a PR number or URL (only `apache/flink`).
      - Optional "review again" and "allow large diff".
      - A PR that is already waiting isn't queued twice; the queue size is
        limited.
- [x] `flink-reviewer worker`: one job at a time.
      - Fetch, review, then store the review and a ledger entry.
      - Pauses when the daily or monthly cap is reached.
      - Interrupted jobs are queued again; a heartbeat shows on the website.
      - CLI: `flink-reviewer submit` and `flink-reviewer queue`.
- [x] Submit protection (D17).
      - Cloudflare Access on `/submit`, with the token verified in the app
        (fails closed).
      - CSRF token and origin check.
- [x] Deployment files: production checkout `~/reviewer`, data in
      `~/reviewer-data`, systemd user units, `deploy/vm/SETUP.md` section 6.
- [x] Smoke test on the VM (2026-11-24), on port 8099 with scratch data.
      - Form → queue → worker → GitHub (conditional requests) → skip at an
        already reviewed commit.
      - Then a forced real review of #30062 through the worker, shown on its
        page.
- [x] Tunnel route `reviews.rmetzger.de` → `http://localhost:8080` (Robert,
      2026-11-24)
- [x] Deployed on the VM (2026-11-24).
      - Production checkout `~/reviewer` and data in `~/reviewer-data`, with
        the reviews and the Flink mirror copied over.
      - The old static site is stopped.
      - Web and worker run as detached processes for now (SETUP.md section
        6.4, "Without systemd"). The systemd units are installed in
        `~/.config/systemd/user`.
      - The submit form refuses until Access is configured.
- [x] Lingering enabled (Robert); web and worker run as systemd user
      services since 2026-11-24.
- [x] First batches through the queue (2026-11-24): the 10, then the 100 most
      recently updated open PRs, queued with `flink-reviewer submit`.
      - The first batch found two bugs: backports were diffed against
        `master`, and non-UTF-8 bytes crashed the worker (fixed in #13).
- [x] GitHub sign-in for `/submit` in the app, with a list of allowed accounts
      (2026-12-24, D24; replaces the Cloudflare Access application)
- [ ] Robert: GitHub OAuth app, its client ID and secret on the VM, and "Always
      Use HTTPS" (SETUP.md sections 6.2 and 6.3)
- [x] Read access: public (Robert, 2026-12-24, D26)
- [x] Public pages (2026-12-24, D26): `/quality` with the skill and its eval
      results, `/status` with the system state and the queue. Review pages say
      whether the eval results apply to them.
- [x] New styles reach browsers with each deploy (2026-12-24, D31)
- [ ] Export new reviews from `~/reviewer-data` to the repo (a periodic PR),
      so they stay part of the public record

### Phase 4 — Automation and access control (VM)
- [x] GitHub login (OAuth in the app, D24)
- [ ] The policy model (section 5.7), on top of the GitHub login.
      - Committers queue reviews; authors request follow-ups on their own PRs.
      - Who-asked log on the website.
- [ ] `select` plus a scheduler: queue new or updated PRs automatically within
      the budget
- [ ] Dashboard: token usage and budget over time
- [ ] Hardening.
      - The worker runs as a separate service user.
      - Litestream backup of the queue database.
      - Uptime check; alerts for failed reviews and budget thresholds.

### Phase 5 — Community rollout
- [ ] Showcase and backtest numbers shared on dev@flink.apache.org, with a
      link to the website
- [ ] Open the submit form to Flink committers, and to PR authors for their
      own PRs
- ~~Bot account~~: dropped, the system is UI-based only (D15). A manual
  `post` command for one-off reviews exists since D22.

### Phase 6 — Model independence
- [ ] Second backend, chosen by whatever access is actually available then;
      check it against the backtest benchmark. Google (Gemini) is the likely
      candidate (Q12).

---

## 7. Open questions for you

- ~~**Q1 — Visibility**~~ → **Decided:** the repo goes public, and Pages may be
  used from phase 3 on.
- **Q2 — Where automated runs execute:** GitHub Actions with your subscription
  token as a secret (my recommendation), your laptop, or scheduled Claude
  cloud sessions?
- ~~**Q3 — Branching**~~ → **Decided:** work lands on `main` through PRs that
  Robert merges.
- **Q4 — PR scope for phase 1:** Robert will share example PRs later.
- ~~**Q5 — Python**~~ → **Decided:** Python.
- ~~**Q6 — Hosting**~~ → **Decided:** a single VM (option C). This also
  answers Q2. Provider proposal: Hetzner and Cloudflare Tunnel (section 5.7),
  waiting for confirmation.

From the quality evaluation ([`QUALITY.md`](QUALITY.md) section 8, 2026-11-23):

- ~~**Q7 — Budget for quality**~~ → **Decided (2026-11-24):** yes, usage per
  review may go up.
- **Q8 — Pre-existing issues:** report only closely related ones, listed
  separately and never affecting the verdict? (proposed)
- **Q9 — Headline metric:** F0.5 plus high-severity recall (proposed), or F1?
- ~~**Q10 — Upstream `AGENTS.md`**~~ → **Decided (2026-11-24):** yes, use and
  improve Flink's own `AGENTS.md`.
- **Q11 — Sashiko baseline:** run Sashiko itself on the smoke set for
  comparison?
- **Q12 — Second vendor:** maybe Google; to be decided later (2026-11-24).
