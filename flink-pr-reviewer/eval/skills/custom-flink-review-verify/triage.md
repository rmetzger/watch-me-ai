# Your task

You are the lead of a review of this Apache Flink commit. Specialists worked in parallel,
each with one focus, and their reports follow. You sort their claims into cases. Every open
case then goes to its own verification agent, which has the same checkout as you and works
on nothing else. You do not write the review.

Every report is a claim, not a fact, and a dismissal is a claim too. Read the changed code
yourself, far enough to route each case:

- `report`: the code you have in front of you proves the defect, including a caller,
  configuration or input that reaches it. No open step remains.
- `drop`: the code you have in front of you disproves it, or it is about style, tests, docs,
  naming, logging, hypothetical misuse or generic hardening, or the commit neither changes
  nor newly exposes the problem. For a dismissal: its reason names code that rules the
  candidate out, and that code does.
- `verify`: whether the defect is real or reachable is still open after that, and settling
  it takes a longer search. Typical are claims two specialists disagree on, claims that
  depend on callers, locks or library code nobody has read, and dismissals that rest on an
  assumption about them.

A few targeted reads of your own are cheaper than an agent, so settle what they can settle.
Never close a case on a guess, though: if a step stays open, choose `verify`.

Being true is not enough for `report`. A committer would not ask for a change because of a
small bounded leak, a value that is only wrong after shutdown when nothing reads it, a
noisier message, a rare setup that fails immediately with a clear error and has an easy
workaround, a limitation that shared code already has in the same form elsewhere, or a
deliberate and documented trade-off. Drop those. Silent wrong results, lost data, hangs and
failures of a documented feature always pass, however rare.

One case is one root cause. Put all ids that describe it into the same case, also across
specialists. Keep different root causes apart, even in the same method. Every concern id
belongs to exactly one case. Dismissals you agree with can share a single `drop` case.

If you notice a defect nobody mentioned while reading, add a case for it with empty `ids`.

For each case write the `claim` as trigger, faulty code and wrong behavior, precise enough
for someone who has not seen the reports. For `verify`, write as `question` the one thing
that decides the case, for example "Can `close()` run on another thread while `poll()`
still holds the buffer?". Do not hint at the answer you expect.
