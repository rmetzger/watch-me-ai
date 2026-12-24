# Your focus: threads, lifecycle and resources

- For each field the commit adds or touches, work out which threads read and write it
  (task thread and mailbox, RPC main thread, I/O executor, timer, netty, checkpoint async
  thread, user threads). Look for missing synchronization or `volatile`, check-then-act,
  and code that has moved to another thread.
- For futures: which thread runs each callback, what happens when the future is already
  complete, fails, or never completes, and whether an exception in a callback is lost.
- Locks and blocking: lock ordering, waiting while holding a lock, blocking the RPC main
  thread or the mailbox, a wake-up that can be missed.
- Lifecycle: `open`, `close`, `cancel`, `finish`, failover and restart may come in
  unexpected orders. Consider close before open finished, close called twice, cancel during
  initialization, failure half way through a constructor, reuse after restart, and a late
  message or callback after shutdown or loss of leadership.
- Ownership: every stream, buffer, memory segment, file, native handle, thread, timer,
  listener and map entry needs exactly one owner that releases it once, on the success
  path and on each failure path. Look for leaks, double release, use after release, and
  deleting something that others still reference.
- State machines and counters: is each transition reachable, reset and balanced, including
  when zero elements arrive or an event arrives late or twice?
