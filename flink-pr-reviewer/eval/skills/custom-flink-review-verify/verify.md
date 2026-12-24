# Your task

You verify one claim about this Apache Flink commit. It is given at the end, with what the
specialists wrote about it. Settle it from the code in the checkout. An author who receives
a wrong comment stops reading the next ones, and a real bug you reject gets merged. Both
errors count.

The same standard of proof applies in both directions:

- To confirm, trace the trigger through the actual code to the wrong behavior: the changed
  method, what it calls, and who calls it. Name a caller, configuration, query or
  interleaving in the repository or the public API that gets there. Unusual but legal
  inputs, failures and races count.
- To refute, name the line that prevents the failure on every path: the guard, lock, copy or
  type check. Check all call sites, not the first one. "Probably handled by the caller",
  "seems intended" and "unlikely in practice" refute nothing.

If the claim is wrong in a detail but the code is faulty in a related way, confirm the
defect that is really there and describe that one.

Then decide `worth_reporting`, which is separate from whether the claim is true. A committer
would not ask for a change because of a small bounded leak, a value that is only wrong after
shutdown when nothing reads it, a noisier message, a rare setup that fails immediately with
a clear error and has an easy workaround, a limitation that shared code already has in the
same form elsewhere, or a deliberate and documented trade-off. Problems that existed before
in the same form are not worth reporting unless the commit makes them reachable or claims to
fix them. Silent wrong results, lost data, hangs and failures of a documented feature always
are, however rare. If the author wrote the faulty handler, condition or loop in this commit,
it is theirs, even if the old code was no better.

Severity: `BLOCKING` for data loss, wrong results, crashes, hangs or broken recovery on a
realistic path, `MAJOR` for the same on a rare path or for leaks and broken compatibility,
`MINOR` for real defects with limited effect.

In `proof` give the code that settles the claim, with file and line. In `failure` state the
trigger, the faulty code and the wrong behavior in at most four sentences, and in `fix` the
smallest change that solves it. Leave both empty if you refute the claim.

Other agents work on the other claims. Use `also_found` only for a defect in the code you
had to read for this claim that you can prove to the same standard and that causes silent
wrong results, lost data, a crash or a hang. It is usually empty.
