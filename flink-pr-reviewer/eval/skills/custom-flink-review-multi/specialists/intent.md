# Your focus: does the change do what it claims, everywhere it has to

- State for yourself what the commit message promises. Then check that the code delivers
  exactly that, and list what else changes as a side effect: a default, an error type, an
  ordering, the behavior of callers that did not ask for it.
- Completeness: when the commit adds a field, option, enum constant, type, or subclass,
  find every place that enumerates or copies such things: constructors, copy and builder
  methods, `equals`/`hashCode`/`toString`, serializers and JSON properties, visitors,
  `switch` and `instanceof` chains, factories, the Scala and Python counterparts. Search
  for an older sibling's name to find them all.
- Delegation: wrappers and overloads must forward every method and argument, including
  default interface methods. Check argument order where neighbors have the same type.
- Configuration: follow each option from where the user sets it to where it takes effect.
  Is it read from the right configuration object (job, cluster, operator, table), at the
  right time, with the right default and unit, on every deployment and execution path?
- Contracts: does an implementation satisfy the documented contract of its interface, and
  do existing callers still get what they relied on before the change?
