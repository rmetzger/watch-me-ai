# Review quality: evaluation and plan

Status: **Proposal, waiting for Robert's decisions** (section 8) · 2026-11-23 ·
GitHub issue [#2](https://github.com/rmetzger/watch-me-ai/issues/2)

Issue #2 asks how to improve the quality of our reviews, based on what
[ReviewBench](https://review-bench.ai/) has learned and on whether anything can
be borrowed from [Apache Magpie](https://magpie.apache.org/). This document also covers
Cursor's pstack and Bugbot, Sashiko (the Linux kernel reviewer), Chris Mason's
kernel review prompts, Anthropic's Claude Code review plugin and two industry
papers. Sources are listed in section 9. Everything was read on 2026-11-23.

---

## 1. Summary

The sources agree on a handful of points, and our pipeline v1 currently follows
almost none of them:

1. **Measure first, on our own domain.** Every team that improved its reviewer
   did it against a benchmark. Many changes that looked reasonable made things
   worse (Bugbot, Sashiko). We can't currently tell whether a change helps.
2. **Separate finding from verifying.** One pass looks broadly, even
   aggressively, for problems. A second, sceptical pass has to prove or
   disprove each one. Our single prompt does both, so it holds back on
   finding.
3. **Several narrow passes beat one generalist pass.** Single-focus specialist
   passes, independent repeated runs, or a second model each find things the
   others miss.
4. **Ground the review in rules the maintainers wrote,** scoped to the touched
   code and quoted when applied. Flink already has such rules: `AGENTS.md` at
   the root plus `flink-table-planner/AGENTS.md` and `flink-table-runtime/AGENTS.md`,
   with "Architecture Boundaries", "Common Change Patterns" and "Coding
   Standards" sections. Today our prompt deliberately treats them as untrusted
   content.
5. **Evidence over assertion.** A finding needs proof from the code. So does a
   dismissal: "some caller probably handles this" is not proof.
6. **Grow a project-specific false-positive guide and severity rubric** from
   feedback.

**Recommended order** (details in sections 5 and 6):

| # | Change | Cost | Why first |
| --- | --- | --- | --- |
| R1 | Eval harness: finding-level output, three eval sets (committer comments, escaped bugs, clean PRs), ReviewBench-style judge, "shadow resolution rate" | Medium | Without it, every other change is a guess |
| R2 | Use Flink's `AGENTS.md` files from the **base** commit as binding review rules | Small | Free maintainer-written knowledge |
| R3 | Pipeline v2: aggressive finder → sceptical verifier; verdict computed from verified findings | Medium | The largest structural gap |
| R4 | Specialist passes picked by a cheap planner | Medium | Sashiko's main design idea |
| R5 | Repeated runs with voting, later a second model vendor | Cost × N | Measured gains at Bugbot and GitHub |
| R6 | Deterministic context: git history of touched code, the JIRA ticket, FLIP | Small | Context for design-level review |
| R7 | Schema: `scope`, `evidence`, quoted `rule`; findings outside the diff are findings too | Small | Needed by R1 and R3 |
| R8 | Flink severity rubric and false-positive guide, grown from labels | Ongoing | Calibration |

Not recommended for now: running code or tests to prove findings, and fine-tuning
(section 5.9).

---

## 2. Where we are

Pipeline v1 (`src/flink_reviewer/review/pipeline.py`, `prompts/default/system.md`):
metadata, description, commits and a numbered diff go into **one** agentic pass
(Claude Code with `Read`, `Grep` and `Glob` on a checkout at the PR head). Then
anchor validation, and the verdict the model chose.

What the first four reviews show (`reviews/`, `runs/ledger.jsonl`):

| PR | Changed lines | Turns | Time | Verdict | Inline comments |
| --- | --- | --- | --- | --- | --- |
| #30060 | 16 | 7 | 20 s | APPROVE | 0 |
| #30062 | 439 | 12 | 82 s | COMMENT | 5 |
| #30022 | 1136 | 17 | 150 s | APPROVE | 0 |
| #29831 | 1286 | 13 | 58 s | APPROVE | 1 |

- **The investigation is shallow.** 7–17 turns per review. Sashiko averages
  about 100 tool calls per review. Its authors note that "LLMs often struggle
  to put in enough effort... they often tend to cut corners and dismiss
  concerns without proper investigation".
- **Findings hide in the summary.** On #30022 the bot independently raised the
  same case a human reviewer raised: an old savepoint, plus processing time
  going back, can reuse an `EventId` that is still in use. The author
  confirmed it reproduces with a 2.3.0 savepoint. The bot listed it under
  "minor points, none blocking" in the summary prose and approved. The finding
  was right. Its form (unstructured, unanchored, so it can't be scored) and its
  severity were not.
- **No scope.** The main suggestion on #30062 (shutdown order) is about code
  the PR didn't introduce. The bot said so in prose, but nothing in the output
  records it, and nothing stops such findings from driving the verdict.
- **Self-reported `confidence` is not used** for anything.
- **No Flink knowledge beyond a generic checklist.** Flink's own `AGENTS.md`
  files are excluded on purpose (prompt injection risk from the PR head).
- **No history or ticket context.** The agent can't see `git log` or
  `git blame`, the JIRA ticket or the FLIP.
- **No measurement.** The reviews ran at the PR's current head, after human
  comments had already been addressed (for example on #30060). So they can't be
  compared with what humans raised.

---

## 3. What the sources teach

### 3.1 ReviewBench (GitHub, MIT licence)

An offline benchmark: 219 PRs from 187 repositories in 19 languages. Its
[methodology](https://review-bench.ai/methodology.md) is close to our section
4.4 plan, but more developed.

- **Golden set from many producers:** human review comments, *inferred author
  actions* (an issue that a later commit fixed without anyone writing a
  comment), static analysis, and several LLM reviewers. These are
  deduplicated semantically, then each finding is labelled TP/FP under one
  rubric. A finding is TP if it is *true, relevant and non-trivial*. Severity,
  category, scope (introduced / exacerbated / pre-existing / unrelated),
  difficulty and context needed are recorded as separate axes.
- **Judge and matcher:** a Claude Sonnet 5 classifier with tool access to the
  checkout verifies each finding. Its [prompt](https://github.com/review-bench/ReviewBench/blob/main/scripts/classifier/prompts.ts)
  is published. It agreed with independently relabelling senior engineers
  96.6% of the time. An LLM matcher pairs candidate findings with golden
  findings per file, many-to-many.
- **Metrics:** *grounded* precision and recall (only against labelled golden
  findings, the fair cross-agent comparison) and *augmented* ones (unmatched
  findings get judged too, so novel finds count). Both are stratified by
  severity and category, with Fβ for a precision- or recall-first preference.
  Each agent is run 3 times and the results averaged.
- **It predicts production:** GitHub's offline results moved in the same
  direction as online A/B tests. Example: a multi-model *ensemble* raised
  addressed rate (online precision) by 8.0% and recall by 13.6%, and cut cost
  per review by 8.0%. The offline benchmark predicted 227% more critical
  comments; online it was 262%.
- **The leaderboard** (high severity, grounded) shows precision of 90–99% for
  every agent but recall of 20–76%. **Recall separates the best
  reviewers from the rest.** Claude Opus 5.5 based agents score 69–73% F1.

**What we take:** the finding-level data model, the TP definition and its
axes, the classifier prompt (adapted with Flink calibration examples), the
matcher design, grounded vs augmented metrics, severity stratification, 3 runs
per variant, and measuring judge agreement against human labels. **What we
don't:** the corpus. It has 7 Java PRs and none from a large systems project.
Its 25-PR test set could serve as an optional external sanity check later.

### 3.2 Apache Magpie (ASF, Apache-2.0)

Magpie is a library of agent skills for ASF maintainers. Its `code-review`
skill drafts reviews that a maintainer confirms one PR at a time. It is
interactive, so the workflow doesn't fit ours, but several rules do:

- **The project's own rules are authoritative, quoted verbatim.** The review
  reads the repo-wide `AGENTS.md`, plus every `AGENTS.md` between a touched
  file and the repository root. Each finding quotes the specific rule and links
  to it: "Do not invent new rules; do not soften documented ones... Summaries
  drift; links don't." More specific rules win over general ones.
- **"When in doubt, defer":** don't flag; surface the uncertainty in one line.
- **Adversarial second reviewer:** other vendors' CLIs (Codex, Copilot,
  Gemini/Antigravity, Grok, Claude) run read-only over an export of the PR head.
  Their findings are merged and marked `primary | adversarial | both`. Prompt:
  "Assume the change below is wrong, and find where it fails under real
  conditions... Report only problems you can support with evidence", answering
  with `{severity, file, line, claim, evidence}`.
- **Mechanical checks live in code, not prompts:** compiled artifacts in the
  diff, licence headers, the verdict rules ("a single `blocking` finding pushes
  the disposition to `REQUEST_CHANGES`; multiple `major` push to
  `REQUEST_CHANGES`; a pile of `minor` + `nit` is `COMMENT`"), never approving
  with red CI or unresolved threads, and AI-attribution footers.
- **Slop early exit**, AI-disclosure checks and prompt-injection *surfacing*
  (not just ignoring it).

**What we take:** `AGENTS.md` as quoted, scoped rules (R2), deterministic
verdict rules (R3), the adversarial prompt (R5), and mechanical checks in code.
Later, for posting (phase 5): CI and unresolved-thread gates.

### 3.3 Cursor plugins: pstack and thermos (MIT)

- **`/interrogate`:** several models try to break a change, and "a finding
  survives only when a run proves it". Anything not run is dropped, including
  style and hypothetical risks.
- **`/blast-radius`:** find "the one fact it's safe because of" and prove it.
  It uses a ladder of certainty: *you said so* (worthless) → *you pointed at the
  line* → *you showed the bad case can't happen* → *you ran it* → *you
  reproduced it in the app*. It also says where the search must go beyond
  grep: wire formats, configs, other languages reading the same bytes.
- **`/why`:** answer design questions "from the record, not the code", from
  the commits and PR discussions that introduced it.
- **`/arena`:** parallel attempts by different model families, with a judge
  from a different vendor than the parent.
- **thermo-nuclear-review:** don't report intended breakage unless the author
  likely misjudges its impact. Read other bots' and reviewers' comments *only
  after* your own audit, so you keep fresh eyes.

**What we take:** the certainty ladder as the `evidence` field (R7), the
"safety fact" in the summary, history as design context (R6), and
"fresh eyes first" for production re-reviews (5.8). Running code is out of
scope for now (5.9).

### 3.4 Cursor Bugbot (blog posts)

- **v1 pipeline:** 8 parallel passes, each with the diff in a different order,
  then bucketing of similar bugs and a majority vote that drops bugs found by
  only one pass. Then one merged description per bucket, a category filter, a
  validator model to catch false positives, and deduplication against earlier
  runs.
- **Resolution rate:** an LLM judge checks at merge time whether each flagged
  bug was fixed. It rose from 52% to over 70% over 40 experiments, and later
  to nearly 80%. "Many changes, surprisingly, regressed our metrics."
- **The largest gain came from a fully agentic design.** But the agent then was
  "too cautious", so they "shifted to aggressive prompts that encouraged the
  agent to investigate every suspicious pattern". Tool design had "an outsized
  impact".
- **Learned rules:** candidate rules come from downvotes, replies explaining
  what was wrong, and human comments on bugs Bugbot missed. They are promoted
  once they collect enough signal and disabled when they stop helping.

**What we take:** the resolution-rate metric, which we can compute without
posting (R1). Also the separate validator with an aggressive finder (R3),
repeated runs with voting (R5), and rules grown from feedback (R8).

### 3.5 Sashiko (Linux kernel; Google, now Linux Foundation; Apache-2.0)

This is the closest analogue to our project: a huge systems codebase, an
expert maintainer community, reviews delivered where the community works, and
everything open. It reviews about 1200 patches a day, and 75+ subsystem lists
have opted in.

- **Pipeline:** gather context (changed functions, structs, direct callers) and
  plan → up to 7 parallel **single-focus specialists** (commit intent,
  implementation vs description, control flow, resource lifetimes, locking,
  security, hardware). Each outputs `concerns` **and `dismissed_concerns`**
  with the supporting code → a **triage** by a lead verifier → a **per-bug
  verification agent** for each contested case. The verification rule is
  symmetric: "Neither a bug claim nor a dismissal is accepted without concrete
  code proof across all call sites". This also catches "shaky
  self-dismissals", where a specialist spotted a real bug and talked itself out
  of it.
- **Why single focus:** "It's pretty common for an LLM to find an obvious issue
  in the code and refuse to look deeper for other types of issues."
- **Three-layer prompts:**
  1. Universal procedures (review method, `severity.md`,
     `false-positive-guide.md`, output template).
  2. **Maintainer notes:** human-written policy, each scoped by `paths` and
     `symbols` in front matter and selected deterministically from the diff.
     They hold "policy, not code facts".
  3. **Code notes:** facts generated from the source tree, framed as subordinate
     to the actual code at the reviewed commit.
- **Benchmark of escaped bugs:** about 1000 real kernel bugs that passed human
  review, were merged and were later fixed. Each entry has `Commit`, `Fixed-by`
  and a `problem_description`, and an AI judge decides whether the review
  detected the bug. Result: 75.8% detected (GCC pilot: 58.5%). Sampled false
  positives are under 20%. There are also suites for multi-version patch
  series and "expect clean" neutral cases.
- **Real-world signal:** commits with a clean review needed a follow-up fix
  within 60 days 0.9% of the time. Commits merged despite a critical warning
  needed one 7.6% of the time.
- **Per-project calibration:** the GCC profile's false-positive guide has two
  halves, "patterns that are NOT bugs" and "invalid dismissals (real bugs you
  must NOT dismiss)". Its severity rubric is written in GCC terms (wrong-code =
  Critical, ice-on-valid = High, ...).
- **Other features:** re-reviews check whether earlier feedback was addressed;
  pre-existing bugs are reported separately and only when related
  (`--report-related-preexisting`).

**What we take:** almost the whole design. Specialists with dismissed concerns
and symmetric verification (R3, R4). The three-layer knowledge structure, with
Flink's `AGENTS.md` as layer 2 (R2, R8). The escaped-bug benchmark (R1). The
FP guide and severity rubric format (R8). Prior-version checks (5.8). Sashiko
already supports GCC, QEMU, Zephyr and GitHub PRs, so running it directly on
Flink is an alternative worth one experiment (section 8, Q11).

### 3.6 Chris Mason's review-prompts (MIT)

The kernel prompts Sashiko started from. Their false-positive guide: "If you
cannot prove an issue exists with concrete evidence in at least one execution
path, do not report it". But deadlocks and corruption must not be dismissed as
"unlikely in practice". Never ask for defensive checks without proving that
bad input can actually reach the code. Verify comment-based dismissals against
the implementation. The prompts also include a slop-indicator list. Sashiko's
lead said these prompts were "initially heavily biased towards avoiding false
positives, but it comes at the cost of missing real issues". That tension is
the reason to separate finding from verifying.

### 3.7 Anthropic's Claude Code `code-review` plugin (Apache-2.0)

The command (`plugins/code-review/commands/code-review.md` in
`anthropics/claude-plugins-official`) runs these steps:

1. Skip closed, draft, trivial or already-reviewed PRs.
2. Collect the relevant `CLAUDE.md` files.
3. Summarise the PR.
4. Run 4 parallel reviewers: 2 check compliance with the `CLAUDE.md` rules
   scoped to each file, and 2 Opus agents look for bugs (one diff-only, one in
   the introduced code).
5. Run **one validation subagent per issue**, and drop anything not validated.

The command also has an explicit do-not-flag list: pre-existing issues, things
a linter catches, pedantic nits, general quality concerns unless the rules ask
for them, and issues silenced in code. It posts one comment per unique issue,
and a suggestion block only if committing it fully fixes the issue.

**What we take:** rule compliance as its own pass (R2/R4), per-issue
validation (R3) and the do-not-flag list (R8).

### 3.8 Industry results

- **Atlassian RovoDev Code Reviewer** (ICSE-SEIP 2026, one year in
  production): "review-guided, context-aware, quality-checked" comment
  generation without fine-tuning. 38.7% of comments led to code changes, PR
  cycle time fell 30.8%, and human-written comments fell 35.6%.
- **HiThink SGCR** (ASE 2025): grounding reviews in human-written
  specifications. One path checks explicit rules, another discovers issues
  beyond them. Developer adoption rose from 22% to 42%.
- **Martian Code Review Bench** measures online developer action on public
  PRs. Its ranking differs from ReviewBench's (when ReviewBench launched,
  Copilot led it but was fourth on Martian). Benchmarks disagree, which is one more reason to
  measure on Flink data.

---

## 4. Cross-cutting lessons

| Lesson | Sources | Our gap |
| --- | --- | --- |
| Hill-climb on a domain benchmark; intuition misleads | Bugbot, Sashiko, ReviewBench | No eval yet |
| Finder and verifier are separate; the finder is aggressive, the verifier sceptical and symmetric | Sashiko, Bugbot, Anthropic plugin, pstack, Mason | One prompt does both |
| Single-focus passes, repeated runs or several models | Sashiko, Anthropic plugin, Bugbot, GitHub, Magpie, pstack | One generalist pass |
| Maintainer-written rules, scoped to touched paths, quoted | Magpie, Anthropic plugin, Sashiko, Bugbot rules, SGCR | `AGENTS.md` ignored |
| Every claim and every dismissal backed by code evidence | Sashiko, pstack, Magpie, Mason | Self-reported confidence only |
| Project FP guide and severity rubric, grown from feedback | Sashiko, Mason, Bugbot, ReviewBench disputes | Generic checklist |
| Severity matters more than comment count | GitHub, ReviewBench | Severity not calibrated |
| Introduced vs pre-existing kept apart | ReviewBench, Anthropic plugin, Sashiko | Not recorded |
| An online signal: was the finding fixed? | Bugbot, GitHub, Atlassian, Martian | None |

---

## 5. Recommendations

Each change is a variant (PLAN.md section 4.4) and is kept only if it improves
the eval metrics. Rough costs are in reviews' worth of subscription usage.

### 5.1 R1 — Eval harness, adapted from ReviewBench and Sashiko

**Three eval sets**, each with `dev` and `holdout` splits. The smoke set has
about 10 + 10 + 5 entries.

1. **Committer comments** (already planned): PRs frozen at their first
   revision. The golden set comes from human review comments plus *inferred
   author actions* (later commits that fixed something nobody wrote about), as
   in ReviewBench. Optionally, findings from strong LLM runs are added and
   labelled too, so the golden set isn't limited to what humans wrote. This
   measures "does the bot raise what committers raise", including design and
   tests.
2. **Escaped bugs** (new, Sashiko-style): Flink bugs that passed review, got
   merged and were later fixed. Flink has no `Fixes:` trailers: since 2024
   only 7 commit messages say "introduced in/by" and 8 say "caused by". So we
   mine with git only (fair use):
   - take the fix commits (about 1160 commit messages since 2024 mention
     "fix");
   - `git blame` the lines they changed to find the introducing commit (the
     standard SZZ method);
   - map that commit to its PR (31% of commit messages reference their PR
     number, the rest via the JIRA key);
   - write a `problem_description` from the fix and its JIRA ticket (fetched
     once and cached);
   - have an LLM check that each pair is a real defect visible in the
     introducing diff, then Robert spot-checks.

   Entry format as in Sashiko: `{pr, commit, fixed_by, problem_description,
   modules}`. This is the headline for the community: "found X% of bugs that
   passed committer review".
3. **Clean PRs** (new): merged PRs with no follow-up fix within 60 days and no
   substantive review comments. Every finding on them is a likely false
   positive, so this set measures noise.

**Judge:** ReviewBench's classifier prompt (MIT, attributed), plus Flink
calibration examples and our severity rubric (R8), and its matcher. Robert
labels about 50 findings so we can report judge agreement, as ReviewBench does.

**Metrics:**
- Grounded and augmented precision and recall, by severity and category.
- Escaped-bug detection rate and false positives per clean PR.
- Headline score: **F0.5** (precision-weighted, following our low-noise
  principle) and **recall on high-severity findings**.
- Every variant runs 3 times; results are reported as mean ± spread.

**Shadow resolution rate** (new, needs no posting): when a PR we reviewed at
its first revision is merged, an LLM checks whether the later commits changed
the code our finding pointed at in a way that addresses it. This is Bugbot's
resolution rate or GitHub's addressed rate, measured passively. It
underestimates usefulness, because humans miss things too, but it is a real
online signal and costs one cheap LLM call per finding.

### 5.2 R2 — Flink's `AGENTS.md` as binding rules (quick win)

- Load the root `AGENTS.md` and every `AGENTS.md` between a touched file and
  the root, **from the base commit** (merged by committers, so trusted), not
  from the PR head. If the PR changes one of these files, flag it for a human
  instead of using it (this also closes the phase 1 known gap).
- Tell the reviewer that these are the project's rules: a finding that applies
  one quotes it and names the section. "Common Change Patterns" doubles as a
  checklist for config options, state serializers, `@Public` APIs, SQL
  functions and so on.
- Add the Flink Code Style and Quality Guide from
  [`apache/flink-web`](https://github.com/apache/flink-web), read via git and
  pinned to a commit.
- Our own `guidelines/` pack then becomes a thin layer for what `AGENTS.md`
  doesn't cover (severity, false positives). Improvements we discover are
  better proposed upstream as `AGENTS.md` PRs, so the Flink community owns them
  (section 8, Q10).

### 5.3 R3 — Pipeline v2: finder → verifier

- **Finder:** asked to investigate every suspicious pattern. It outputs
  `concerns` and `dismissed_concerns`, both with evidence.
- **Verifier:** gets each concern and each shaky dismissal with one question:
  "prove or disprove this from the code at the head commit". The rule is
  symmetric. Unproven claims are dropped or moved to an "uncertain" list,
  which is shown separately and never counts towards the verdict.
- **Verdict computed in code** from the verified findings, with Magpie-style
  rules: any blocking or high finding → `REQUEST_CHANGES`; only medium/low →
  `COMMENT`; nothing above nit → `APPROVE`. The model's own verdict is kept for
  comparison only.
- **Cost:** about 1.5–2× a v1 review. **Measured by:** precision on clean PRs
  and recall on escaped bugs.

### 5.4 R4 — Specialist passes

A cheap planner (or simple rules on touched modules) picks the passes; each
runs in parallel with a single focus. Proposed Flink passes:

- **Intent and design:** does it match the JIRA ticket or FLIP? Right layer and
  module? Is there a simpler way? `AGENTS.md` "Architecture Boundaries".
- **Implementation vs description:** undocumented changes, missing pieces,
  unhandled cases of the feature.
- **Correctness and error paths.**
- **Concurrency and threading:** mailbox model, RPC main thread, async
  callbacks, timers.
- **State, checkpoint and serializer compatibility:** savepoint restore across
  versions, `TypeSerializerSnapshot`.
- **Public API, configuration and docs compatibility.**
- **Tests:** would they fail without the change? Flink test conventions.
- **SQL/Table planner specifics** when `flink-table` is touched: plan and
  ExecNode JSON compatibility, `AGENTS.md` of planner and runtime.
- **Performance** (only on hot paths).

An ablation on the eval sets shows what each pass adds. Passes that add
nothing are dropped.

### 5.5 R5 — Repeated runs and a second model

- N independent finder runs (Bugbot shuffles the order of the diff), then
  either a vote or union → verifier. Start with N = 3 and measure.
- Later, an adversarial run from a different vendor (Magpie's
  adversarial-review tool already wraps Codex, Copilot, Gemini and Grok CLIs).
  This also feeds phase 6 (model independence).
- Cost grows linearly with N, which matters on a subscription (Q7).

### 5.6 R6 — Deterministic context

Deterministic, cheap, mostly from the git mirror:

- For each touched file: the last commits that changed it (subject and JIRA
  key).
- `git blame` of the changed hunks, with the commit messages that introduced
  those lines. This answers "why is it like this?" (pstack `/why`, the history
  agent in Anthropic's plugin).
- Callers of changed methods.
- The JIRA ticket (type, description, fix version, links), fetched through the
  shared HTTP client and cached.
- The FLIP, if linked.

Alternatively, give the agent read-only `git log` and `git blame` tools, as
Sashiko does. That needs a small tool wrapper, since the `claude-code` backend
allows no `Bash`. Measure both.

### 5.7 R7 — Output schema changes

- Every finding is structured, including ones outside the diff. Each has a
  `path` and a line range. The anchor only decides whether it could become an
  inline comment. The summary no longer carries findings.
- New fields:
  - `scope`: introduced / exacerbated / pre-existing.
  - `evidence`: code quotes with `file:line`, plus the certainty level from
    pstack's ladder.
  - `rule`: the quoted `AGENTS.md` or code-style rule, when one applies.
  - `dismissed`: the concerns that were ruled out (for eval and debugging; not
    shown to authors).
- Severity becomes `high`/`medium`/`low`, matching ReviewBench and the judge,
  with a separate `kind` (`issue`, `nit`, `question`).
- Policy proposal: pre-existing issues are reported only if closely related to
  the change, are listed separately, and never affect the verdict (Q8).

### 5.8 R8 and re-reviews — calibration that grows

- **`guidelines/severity.md`**, a Flink rubric in the style of Sashiko's GCC
  one:
  - High: wrong results, data loss, exactly-once violations, state corruption,
    savepoint incompatibility, deadlocks on the task thread, public API breaks.
  - Medium: job failures in edge cases, resource leaks, misleading errors,
    missing tests for a bug fix.
  - Low: naming, Javadoc, small style issues.
- **`guidelines/false-positives.md`**, with Sashiko's two halves:
  - Not bugs in Flink: single-threaded mailbox access, `@VisibleForTesting`
    widening, generated config docs, shaded dependency names.
  - Invalid dismissals: serializer changes without snapshot compatibility,
    blocking calls in the mailbox or RPC thread, "the caller probably handles
    it".
- Both are written with Robert and grown from labels. Each wrong finding or
  missed human comment is a candidate rule (Bugbot's learned rules). Candidate
  rules land as PRs to `guidelines/` and are evaluated like any other variant.
- **Re-reviews** (author follow-ups, D10):
  - check whether earlier findings, ours and humans', were addressed (Sashiko);
  - drop duplicates of findings from earlier runs (Bugbot);
  - read existing human comments only *after* our own pass, to avoid repeating
    them (thermo-nuclear). This stays off in eval runs, where human comments
    are ground truth.

### 5.9 Not now

- **Running code or tests to prove findings** (pstack `/interrogate`, Bugbot's
  plans). It gives the strongest evidence, but Flink builds are heavy for the
  4 GB VM, and running PR code breaks least privilege. Revisit for single
  targeted unit tests in a sandbox once the rest is measured.
- **Fine-tuning.** None of the successful systems needed it (Atlassian says so
  explicitly).
- **Slop detection** (Magpie, Mason). Useful for triage (phase 4), not for
  review quality.

---

## 6. Proposed phase 2 order

1. R7 schema and R1 eval sets (smoke first), judge, metrics and a
   leaderboard. Robert labels about 50 findings for judge agreement.
2. Baseline: pipeline v1 on the smoke set, 3 runs.
3. Quick wins, each measured on its own: R2 (`AGENTS.md`), R6 (history and
   JIRA context), effort `high` vs `xhigh`.
4. R3 (finder → verifier), then R4 (specialists), then R5 (repeats).
5. R8 rubric and FP guide, iterated from labels.
6. Model comparison on the full set; shadow resolution rate once PRs we
   reviewed at revision 1 start merging.
7. Optional: one Sashiko run on the smoke set as an external baseline (Q11).

PLAN.md phase 2 mirrors this list.

---

## 7. Reusable material and licences

`watch-me-ai` is Apache-2.0. MIT and Apache-2.0 texts may be adapted, keeping
the copyright notice or attribution.

| Material | Licence | Use |
| --- | --- | --- |
| ReviewBench classifier and matcher prompts, methodology | MIT | Judge (R1) |
| Sashiko stage prompts, FP guide and severity formats, benchmark format | Apache-2.0 | R3, R4, R8, R1 |
| Chris Mason's review-prompts | MIT | FP guide ideas (R8) |
| Magpie adversarial-review prompt and tool, criteria approach | Apache-2.0 | R2, R5 |
| pstack skills (`interrogate`, `blast-radius`, `why`) | MIT | Evidence ladder, history context |
| Anthropic `code-review` plugin command | Apache-2.0 | Do-not-flag list, validation step |

---

## 8. Decisions needed from Robert

Also listed in PLAN.md section 7. Answered on 2026-11-24 (DECISIONS.md D18):
Q7, Q10 and Q12.

- **Q7 — Budget:** may eval runs and production reviews use 3–8× today's usage
  per review (repeated runs, verifier, specialists)? Eval runs are planned at
  3 repetitions × about 25 smoke entries per variant. **Answer:** yes, usage
  may go up.
- **Q8 — Pre-existing issues:** report only closely related ones, listed
  separately and never affecting the verdict? (proposed)
- **Q9 — Headline metric:** F0.5 plus high-severity recall (proposed), or F1 as
  on the ReviewBench leaderboard?
- **Q10 — Upstream `AGENTS.md`:** propose Flink review knowledge upstream to
  `apache/flink`'s `AGENTS.md` instead of keeping it only in our `guidelines/`?
  **Answer:** yes.
- **Q11 — Sashiko:** try running Sashiko itself on the smoke set as an external
  baseline? It has a Claude Code CLI provider, so it can run on the
  subscription. It is a Rust tool, and Flink would need a new project profile.
- **Q12 — Second vendor:** is there access to a non-Claude model (Gemini, GPT,
  ...) for adversarial runs? **Answer:** maybe Google; to be decided.
- **Labelling:** about 50 judge-calibration labels by Robert, through a small
  helper on the review site (now a dynamic app with Cloudflare Access, D16 and
  D17, so label buttons can reuse the submit form's sign-in).

---

## 9. Sources

- ReviewBench: [leaderboard](https://review-bench.ai/),
  [methodology](https://review-bench.ai/methodology.md),
  [repo](https://github.com/review-bench/ReviewBench) (classifier prompt in
  `scripts/classifier/prompts.ts`),
  [GitHub blog post](https://github.blog/ai-and-ml/github-copilot/reviewbench-an-open-benchmark-for-ai-code-review/)
- Apache Magpie: [site](https://magpie.apache.org/),
  [repo](https://github.com/apache/magpie)
  (`plugins/magpie-pr-management/skills/code-review/`, `tools/adversarial-review/`)
- Cursor: [pstack](https://github.com/cursor/plugins/tree/main/pstack)
  (`skills/interrogate`, `blast-radius`, `why`, `arena`),
  [thermos](https://github.com/cursor/plugins/tree/main/thermos),
  [Building a better Bugbot](https://cursor.com/blog/building-bugbot),
  [Bugbot learning](https://cursor.com/blog/bugbot-learning)
- Sashiko: [repo](https://github.com/sashiko-dev/sashiko) (`designs/MULTI_STAGE_REVIEW.md`,
  `designs/DESIGN_SASHIKO_THREE_LAYER_PROMPTS.md`, `docs/benchmarking.md`,
  `projects/gcc/prompts/`),
  [Lessons from building Sashiko](https://cloud.google.com/blog/products/application-development/lessons-from-building-sashiko-an-agentic-code-review-system)
- Chris Mason: [review-prompts](https://github.com/masoncl/review-prompts)
  (`kernel/false-positive-guide.md`)
- Anthropic: [claude-plugins-official](https://github.com/anthropics/claude-plugins-official)
  (`plugins/code-review/commands/code-review.md`)
- Papers: [RovoDev Code Reviewer, arXiv 2601.01129](https://arxiv.org/abs/2601.01129),
  [Specification-Grounded Code Review, arXiv 2512.17540](https://arxiv.org/abs/2512.17540)
- Martian Code Review Bench, via [The New Stack](https://thenewstack.io/github-reviewbench-code-review/)
- Flink: `AGENTS.md`, `flink-table/flink-table-planner/AGENTS.md` and
  `flink-table/flink-table-runtime/AGENTS.md` at `master` (`b1f051d09c4`).
  Counts of commit messages come from the local mirror.
