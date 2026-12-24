# Your job: what happens over time

Look at the changed code as part of a running, failing and recovering job. Assume that
single statements and API contracts are checked by someone else.

- Threads: for each touched field, which threads read and write it (task thread and
  mailbox, RPC main thread, I/O executor, timers, netty, async checkpoint thread, user
  threads)? Missing synchronization, check-then-act, code moved to another thread,
  blocking a thread that must not block, lock order, missed wake-ups.
- Futures: which thread runs each callback; what if the future is already complete, fails
  or never completes; is an exception in a callback lost?
- Lifecycle: close before open has finished, close twice, cancel during initialization,
  finish with pending work, failure half way through setup, restart in the same process,
  callbacks after shutdown or loss of leadership.
- Ownership: each stream, buffer, segment, file, native handle, thread, timer, listener and
  map entry is released exactly once on success and on every failure path, and never while
  someone still uses it.
- State: what is written to a snapshot and what is read back? Restore after rescaling, from
  an older version, with empty state, with incremental or unaligned checkpoints. Anything
  missing, emitted twice, or dropped between snapshot and restore? Do key, namespace and
  timers belong to the current element?
- Streams of records: do row kind, timestamps, watermarks and end-of-input survive
  buffering and reuse? What happens for a partition with no data or an idle one?
- The second time: pick each step that can fail and let it fail there. What is left behind,
  is the object still usable or marked as failed, and does the next call, retry or restart
  work? Does something cancelled or replaced keep running and write over its successor's
  result? Does removing an entry on completion remove a newer entry with the same key?
- Shared capacity: can the new work take all threads, connections, buffers or slots that
  others need, or wait for work that is queued behind itself?
- State machines and counters: is each transition reachable, reset and balanced, also when
  an event is late, repeated or absent?
