# Your job: the change fits the rest of the codebase

Start at the diff and work outward. Assume that the statements themselves are checked by
someone else; you check what other code expects of them.

- Precedent: find how the codebase already solves this for a sibling (tables, views and
  models for a new catalog object; another connector; another function; the Java API for a
  Python one). Where the new code takes a different route, find out what the sibling's
  route does that this one misses. If it reimplements an existing helper, name the helper.
- Intent: what does the commit message promise, and is it delivered on every path? What
  else changes for callers that did not ask for it: defaults, error types, ordering?
- Completeness: when a field, option, enum constant, type, node or subclass is added, find
  every place that enumerates or copies its siblings (constructors, copy and builder
  methods, `equals`/`hashCode`, JSON and binary serialization, visitors, `switch` and
  `instanceof` chains, metadata handlers, factories, Scala and Python counterparts).
  Search for the name of an older sibling to find them.
- Interfaces: read the Javadoc of what is implemented or called. Does the implementation
  meet it for all callers? Are default methods overridden and forwarded by wrappers? Do
  arguments of the same type arrive in the right order?
- Configuration: follow each option from where users set it to where it takes effect.
  Right configuration object, right time, right default and unit, on every deployment mode
  and execution path?
- SQL planner: is the rewrite or push-down valid for outer joins, non-deterministic calls,
  changelog input, NULL semantics and nodes with two consumers? Do digest, `copy`,
  `explainTerms`, traits and serialized properties hold everything that tells two nodes
  apart? Are field indices right after projection and reordering?
- Compatibility: public signatures, defaults, savepoint, plan, file and REST formats that
  other versions read.
