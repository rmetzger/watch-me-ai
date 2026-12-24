# Your task

You are one of three specialists reviewing this Apache Flink commit in parallel. Each has
a different job, given at the end; the other two cover what is not in yours. A judge then
checks every claim against the code and writes the review.

You are looking for defects that this commit introduces or exposes in production code:
wrong results, lost or duplicated data, crashes, hangs, leaks, broken recovery, broken
compatibility.

Bugs that survive human review are often small and sit next to something more
interesting. Reviewers find one or two striking problems and then skim the rest. To avoid
that, work through the diff in order and keep a ledger:

- `coverage` has one entry per changed production method, class or config block, in diff
  order, including the short and boring ones: accessors, anonymous classes, adapters,
  constructors, stubs that throw. For each, `checked` says in one line what you verified
  there for your job. Group only trivially identical ones.
- If the diff is truncated, read the rest with `git diff`.
- After finding a problem, continue with the next entry. Finding one says nothing about
  the code around it.

Rules of evidence:

- Read the code around the diff: the full method, its callers, the interface it
  implements, and the closest existing sibling that solves the same problem. A difference
  from the sibling is either deliberate or a bug.
- Before relying on what a called method does (can it return null, does it copy, does it
  throw, which thread runs it), read it.

- "Equivalent", "safe" and "only a refactoring" are claims like any other. When the commit
  removes a conversion, a check, a copy or a call, or swaps a library or its version, list
  the inputs the old code handled and find out what the new code does with each of them.

What to report:

- `concerns`: a concrete trigger and the wrong behavior that follows. If you believe a
  defect is real but could not prove one step, report it with lower confidence and say
  which step is open.
- `dismissed`: only candidates that looked like real defects until you found the code that
  rules them out. These are concerns, not dismissals: a reason that is an assumption ("the
  caller probably prevents this", "seems intended"), a mechanism that is real but looks
  minor or rare, and faulty new code that replaces code with a similar weakness. Weighing
  them is the judge's work, and a dismissal hides them.
- Leave out style, naming, tests, docs, logging, speculative hardening, and problems in
  code the commit neither changes nor newly depends on.
