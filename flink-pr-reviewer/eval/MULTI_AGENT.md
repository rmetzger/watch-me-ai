# Multi-agent review: results of 2026-12-24

Variant `multi-flink-opus-judge`, skill `skills/custom-flink-review-multi/`, code in
`src/flink_reviewer/eval/multi_agent.py`. The structure follows Google's
[Sashiko post](https://cloud.google.com/blog/products/application-development/lessons-from-building-sashiko-an-agentic-code-review-system).

1. Three specialists (Sonnet 5.6) read the commit in parallel: `statements` executes the
   changed code by hand, `contracts` compares it with the rest of the codebase, `runtime`
   looks at threads, failures, recovery and ownership. Each returns a coverage ledger,
   concerns, and the candidates it dismissed.
2. One judge (Opus 5.6) checks concerns and dismissals against the code, merges duplicates,
   drops what no committer would act on, and writes the review.

Not implemented from Sashiko: the planner. One verification agent per bug was tried and not
adopted, see below.

## Results on bugs not used for tuning

Old is `custom-flink-sonnet-5-6`, new is `multi-flink-opus-judge`, one run each, scored
once after the skill was frozen in commit `5c335d1`.

| Set | Bugs | Old caught | New caught | Gained / lost |
| --- | ---: | ---: | ---: | ---: |
| `bugs_100` | 100 | 66 (66.0%) | 69 (69.0%) | 6 / 3 |
| `bugs_100`, label confirmed | 69 | 59 (85.5%) | 62 (89.9%) | 6 / 3 |
| `bugs_mined` holdout | 53 | 40 (75.5%) | 46 (86.8%) | 7 / 1 |

| On the `bugs_mined` holdout | Old | New |
| --- | ---: | ---: |
| Findings accepted by the auditor (24 bugs) | 60 of 91 (66%) | 70 of 88 (80%) |
| Findings refuted by the auditor | 10 | 3 |
| Cost per review (list price) | $0.38 | $2.18 |
| Time per review | 61 s | 187 s |

The recall gain is not significant on either set alone (sign test: p = 0.51 on `bugs_100`,
0.07 on the holdout). There were no repeats. The precision gain is the firmer result.

## `bugs_100` contains wrong labels

`git blame` finds the commit that last touched a line, which is often not the one that
broke it. An LLM check of the 96 pairs whose fix commit is known rejected 27: 19 name the
wrong introducing commit, 7 are uncertain, 1 is not a functional bug. Both variants catch
3 of these 27. Four of the 19 were checked by hand against the parent commit (FLINK-39355,
FLINK-40606, FLINK-34913, FLINK-31137) and all four labels are wrong.

So recall on `bugs_100` can hardly exceed about 75%, and 66% was already close to it.
Reasons are in `truth/label_check_bugs_100.json`. The check comes from the same model
family as the reviewers and may also reject bugs that are only hard.

`bugs_mined` was built with the check in place: 1791 fix commits by subject, 238 candidate
pairs, 131 accepted. (The "600 pairs" of the first mining session were 624 fix commits by
subject, of which 115 became pairs.)

## What helped and what didn't

Measured on 40 tuning bugs from `bugs_mined` dev. The old skill catches 36 of them, with
72% of its findings accepted.

| Version | Caught | Accepted | Cost |
| --- | ---: | ---: | ---: |
| v1: four overlapping specialists, Sonnet judge | 34 | 83% | $1.96 |
| v2: three specialists with separate jobs and a ledger | 35 | 80% | $1.59 |
| v2 with Opus judge | 37 | not audited | $2.06 |
| v3: value bar for the judge, lessons from human reviews | 36 | 88% | $1.59 |
| v3 with Opus judge (chosen) | 37 | 93% | $2.03 |

- More Sonnet agents add little recall. In v2 one specialist finds 30 to 34 of the 40 bugs
  and all three together 36, because they find the same ones.
- The judge model matters more. Opus finds bugs of its own while verifying.
- Most rejected findings are correct but not worth a change. Telling the judge what a
  committer would not act on removed many of them.
- Nine bugs the old skill missed were run separately. The old skill caught them in 2 of 27
  attempts, v2 in 5 of 27, single-agent Opus in 2 of 9, v3 with Opus in every stage in 5 of
  9 at $4.22 per review. That last setup (`x-multi-opus`) is the next one to try if recall
  is worth the price.

## One verification agent per finding (tried, not adopted)

Opus triage, one Opus verifier per open case and a report stage in place of the single
judge, on the same specialist reports for all 78 `bugs_mined` dev bugs, one run each:

| | Opus judge | Verifiers |
| --- | ---: | ---: |
| Caught | 70 of 78 | 68 of 78 |
| Findings accepted (48 bugs) | 164 of 183 (90%) | 168 of 180 (93%) |
| Cost per review | $1.92 | $2.58 |

Neither quality difference is significant. The specialists had named 72 of the 78 bugs and
the judge kept 70, so better verification has little to recover. More recall has to come
from the specialists. Code, prompts and results are in the closed PR #24, branch
`verify-per-finding`. That includes the Opus judge's results on 38 further dev bugs, the
baseline for a run with Opus in every stage.

## The review as the worker runs it

The worker's agents get the PR and its numbered diff, can only read files (no git), and the
judge writes the website's format (inline comments, verdict, risk). The variant
`worker-multi-flink` (`pipeline = "worker"`) runs exactly that code on an eval set. On the 40
tuning bugs (run `20261224-bugs_mined-worker`), one run each:

| | Eval pipeline (git) | Worker |
| --- | ---: | ---: |
| Caught | 37 of 40 | 36 of 40 |
| Findings accepted (24 bugs) | 98 of 105 (93%) | 89 of 112 (79%) |
| Findings refuted | 1 | 4 |
| Cost per review | $2.03 | $2.22 |
| Time per review (median) | 124 s | 134 s |

Recall carries over, the low noise doesn't fully. For comparison, the old single skill had
72% accepted on these bugs, in the eval pipeline. Most of the rejected points are real but not
worth a change. A few are in the summary, where `prompts/default/skill.md` asks for
design-level concerns. A wrapper written for the judge is the next thing to try.

## Comparison with human reviewers

103 reviews from reviews.rmetzger.de (2026-11-24, an earlier prompt) were compared with the
comments people left on those PRs afterwards. 32 PRs had comments from someone other than
the author. Points about the commit we had reviewed:

| Kind | Raised by people | Also raised by us (partly) |
| --- | ---: | ---: |
| Bug | 25 | 5 (1) |
| Design | 17 | 4 (3) |
| Simplification, reuse | 16 | 0 |
| Docs | 15 | 4 (2) |
| Missing test | 8 | 1 (1) |
| Question, process, style, API | 19 | 1 (2) |

30 of our points were independently raised or fixed. Eight of the 25 bugs come from one
unanswered comment on #30062 and are unverified. An LLM did the matching.

What people found and we didn't, and where it went in the skill:

- Failure paths on the second attempt: a counter that can't be started again after a failed
  start (#29290), a stream that still looks usable after a failed upload (#29890).
  → `runtime.md`, "The second time" and "Shared capacity".
- We called something safe that wasn't: list arguments after a removed conversion (#30095),
  a join change that alters NaN results (#30076). → `shared.md`, "Equivalent" and "safe"
  are claims.
- "Table and model renames already do it this way" (#28793), "there is a helper for this"
  (#29967). → `contracts.md`, "Precedent".

The bug sets can't show whether this helped, since they only score escaped bugs. Rerunning
the new skill on these PRs would.

## With the Jira ticket and FLIP

The worker's review (D32) of 20 real PRs, with and without the ticket and FLIP in the prompt.
With them, a fourth specialist (`prompts/default/intent.md`) compares the PR with the
documents. Ten of the PRs have human design comments on the commit we reviewed; the other ten
have other substantive comments. Ticket comments after 25 November were cut, and so were links
and status, because they carry no date. All 20 tickets loaded, and four PRs have a FLIP.

| 20 PRs, one run each | Without | With |
|---|---|---|
| Findings, counted by the auditor | 47 | 66 |
| Accepted (confirmed and worth fixing) | 32 (68%) | 41 (62%) |
| Refuted | 1 | 5 |
| Human points raised, of 78 | 8, and 5 partly | 11, and 3 partly |
| Cost per review at list prices | $3.08 | $3.69 |
| Median time | 165 s | 168 s |

Only two of the accepted findings rest on a document and are missing from the plain review: on
#29008, views of jobs inside the cached window aren't recorded, which FLIP-505 asks for; on
#30092, FLIP-618 and the ticket still say that duplicate keys aren't checked. The other extra
findings are ordinary bugs. They may come from the additional specialist or from chance, since
each setup ran once.

Most rejected document findings are differences the authors chose on purpose. On #29967 the
review misses `reset_ttl_on_duplicate`, although a commit of the PR is titled "Remove
reset_ttl_on_duplicate from DEDUPLICATE" and the FLIP lists the option as open. On #30097 the
auditor refuted "the rule isn't registered for batch", but a human reviewer had asked for just
that.

The documents hardly helped with what people say about design: both setups missed 14 of the 17
design points and all 16 simplifications. The reviews cost $135 at list prices, scoring $31.

## Limits

- The auditor and the final judge are both Opus 5.6, so the acceptance rate may flatter the
  new variant. Labels from Robert on some 50 findings would settle it.
- The models may have seen Flink's fixes in training. That affects both variants.
- No clean commits were tested, so the rate of findings on bug-free PRs is unknown.
- The worker version was only scored on tuning bugs, not on held-out ones.
