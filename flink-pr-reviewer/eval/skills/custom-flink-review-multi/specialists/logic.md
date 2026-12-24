# Your focus: line-by-line correctness

Execute the changed code by hand. For each changed method pick a normal input and then the
awkward ones, and trace the actual values.

- Conditions: inverted or incomplete checks, `&&` versus `||`, wrong operand or variable
  (a neighbor with a similar name), inclusive versus exclusive bounds, early `return` or
  `continue` that skips necessary work, an `else` branch that is reached unexpectedly.
- Values: null, empty collection, zero, negative, single element, duplicate, maximum
  value, integer overflow in `int` arithmetic before widening, wrong unit, truncation,
  time zone and locale, special characters in strings, unquoted identifiers, regexes
  applied to literal text.
- Object semantics: identity versus equality, boxed types, mutable objects shared or
  reused after being handed out, mutation of an argument or of a cached or static
  instance, iteration over a collection while it changes, hash or sort order that is not
  stable between runs.
- Exceptions: swallowed, wrapped so that a caller no longer recognizes them, thrown after
  state was already changed, or thrown where the old code tolerated the situation.
- Generated code (strings of Java built in the planner): read the string as the program
  it becomes, for every type and nullability that can reach it.
