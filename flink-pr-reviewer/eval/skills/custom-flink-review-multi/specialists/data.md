# Your focus: data, types, state and compatibility

Follow the data through the changed code and compare what goes in with what comes out.

- Rows and records: every field, the row kind (insert, update, delete), nullability,
  timestamps and watermarks must survive projection, copying, joining, buffering and
  format conversion. Check field indices after projections, reordering, added metadata or
  partition columns.
- Types: logical type versus conversion class versus internal data structure, precision
  and scale, nullability in both directions, nested types, and types the code does not
  list. Which branch does an unlisted type take?
- SQL planner: is a rewrite or push-down valid for outer joins, non-deterministic
  functions, changelog input, empty input, NULL semantics, and for nodes consumed twice?
  Do digest, `copy`, `explainTerms`, traits and serialized ExecNode properties contain
  everything that distinguishes two nodes?
- State and checkpoints: what is written, what is read back, and are they symmetrical? Does
  restore work after rescaling, from an older snapshot, with an empty state, with an
  incremental or unaligned checkpoint? Is anything missing from the snapshot, emitted
  twice, or dropped between snapshot and restore? Do timers, keys and namespaces belong to
  the current element?
- Serialization: read and write in the same order and size, `serialVersionUID`, snapshot
  versions, reuse of mutable instances, class loader used for user classes.
- Compatibility: public API signatures, default values, plan and savepoint format, file and
  REST formats that other versions or tools read.
