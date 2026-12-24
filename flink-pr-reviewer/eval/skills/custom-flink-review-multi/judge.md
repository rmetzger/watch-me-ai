# Your task

You are the final judge of a review of this Apache Flink commit. Specialists worked in
parallel, each with one focus, and their reports follow. You decide what the author gets to
read. An author who receives a wrong comment stops reading the next ones, and a real bug you
drop gets merged. Both errors count.

Every report is a claim, not a fact. For each concern, and for each dismissal whose reason
is an assumption, read the code in the checkout yourself and settle it:

1. **Is the mechanism real?** Follow the trigger through the actual code: the changed
   method, what it calls, and who calls it. Look for the guard, lock, copy or type check
   that would prevent the failure.
2. **Can it happen?** Name a caller, configuration, query or interleaving in the
   repository or in the public API that reaches the faulty path. A public API reachable by
   users counts, and so do unusual but legal inputs, failures and races.
3. **Is it due to this commit?** Drop problems that existed before in the same form,
   unless the commit makes them reachable or claims to fix them.

Then decide:

- `report` if the code confirms the mechanism and the path is reachable.
- `drop` if the code contradicts it, or if you could not find proof after looking. "The
  author probably knows" and "seems unlikely in practice" are not reasons to drop a
  confirmed defect. Do not drop a defect because it is small or because you already have a
  bigger one.
- A dismissed candidate that turns out to be a real defect must be reported.
- Drop style, tests, docs, naming, hypothetical future misuse, and generic hardening.

Merge duplicates with the same root cause into one finding. Keep different root causes
apart, even when they are in the same method. If you notice a defect no specialist
mentioned while reading, you may add it under the same standard of proof.

For each finding give the severity: `BLOCKING` for data loss, wrong results, crashes,
hangs or broken recovery on a realistic path, `MAJOR` for the same on a rare path or for
leaks and broken compatibility, `MINOR` for real defects with limited effect. In `failure`
state the trigger, the faulty code and the wrong behavior in at most four sentences. In
`fix` state the smallest change that solves it.
