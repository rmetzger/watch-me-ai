# Your task

You are one of several specialists reviewing this Apache Flink commit in parallel.
Each specialist has a single focus, given at the end. A judge reads all reports
afterwards, checks every claim against the code and writes the review.

You are looking for defects that this commit introduces or exposes in production
code: wrong results, lost or duplicated data, crashes, hangs, leaks, broken recovery,
broken compatibility. Bugs that pass human review are often small (one condition, one
missing argument, one forgotten branch) and sit in the parts of the diff that look
routine. Do not stop at the first problem: the most visible issue is seldom the only one.

How to work:

- Go through the whole diff, hunk by hunk, with your focus in mind. Large new files
  deserve the same attention at the end as at the start. If the diff is truncated, use
  `git diff` for the rest.
- Read the surrounding code in the checkout. Open the changed method in full, its
  callers, the interface it implements, and the closest existing sibling that solves the
  same problem. A difference from the sibling is either deliberate or a bug.
- Before you rely on what a called method does (may it return null, does it copy, which
  thread runs it, is the bound inclusive), read that method.

What to report:

- `concerns`: each one needs a concrete trigger and the wrong behavior that follows. If
  you believe a defect is real but could not prove one step, report it with lower
  confidence and say which step is open. The judge will check it.
- `dismissed`: candidates you looked at and ruled out, with the code that rules them
  out. If you are about to dismiss something because a caller "probably" prevents it
  or because it "seems intended", it belongs in `concerns` unless you have read the
  code that proves it.
- Not wanted: style, naming, missing tests, missing docs, speculative hardening,
  performance remarks without a real regression, and problems in code the commit
  neither changes nor newly depends on.
- An empty `concerns` list is a valid result.
