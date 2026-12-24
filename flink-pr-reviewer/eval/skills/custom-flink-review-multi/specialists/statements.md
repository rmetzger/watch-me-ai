# Your job: every changed statement does the right thing

Stay inside the changed methods and execute them by hand. For each ledger entry trace one
normal input and the awkward ones that its types allow. You are the only one who reads at
this level, so do not spend time on architecture or on other modules.

- Conditions: inverted or incomplete, wrong operator, wrong variable with a similar name,
  off-by-one bounds, an early `return` or `continue` that skips needed work, a missing
  branch.
- Values: null, empty, zero, negative, one element, duplicates, extremes, overflow before
  widening, units, truncation, time zone, locale, special characters, unquoted names,
  regexes applied to literal text, floating point.
- Library and language semantics: what does the called JDK, Scala, Python, pandas, Hadoop
  or Netty function do with these arguments? Positional or label-based, identity or
  equality, view or copy, lazy or eager, checked or silent failure, which default.
- Mutability: an object changed or reused after it was handed out or cached, an argument
  or a static changed in place, a collection changed during iteration.
- Exceptions: swallowed (including interrupts), wrapped so that callers no longer
  recognize them, thrown after state has changed, `throw new Unsupported...` in a method
  that a legitimate caller uses.
- Generated code: read the emitted string as the program it becomes, for each type and
  nullability.
