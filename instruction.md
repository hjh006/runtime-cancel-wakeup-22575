# Instruction

You are working in `/workspace`, which contains a deterministic cooperative concurrency runtime in `engine.py`, a sample workload in `sample.json`, and baseline smoke tests in `test_base.py`.

`test_base.py` currently passes, but `engine.py` contains multiple subtle concurrency-runtime defects around post-init cancellation, cancel-vs-wakeup handoff races, stale waiter ghost entries, nested cancellation shields, LIFO exception-resilient `defer` cleanup, structured scope closure, double-cancel idempotency, and channel close broadcast wakeups.

## Requirements

Fix `/workspace/engine.py` so that it satisfies the complete runtime specification:

1. **Cancel-vs-Wakeup Handoff (No Lost Wakeups)**:
   - Cancelling a `READY` task holding a `pending_wakeup` on a semaphore (`("sem", name)`) must release its `pending_handoffs` entry, restore `sem.available += 1`, and immediately hand off the permit to the next live waiter in `sem.waiters` (chaining across consecutive cancellations).
   - Cancelling a `READY` task holding a `pending_wakeup` on a bounded channel (`("ch_recv", name)` or `("ch_send", name)`) must release its reservation and immediately pump the channel to wake the next live receiver/sender (or deliver EOF once closed and drained).
2. **No Stale Ghost Waiters & Post-Init Cancellation**:
   - Cancelling a `WAITING` task must eagerly remove it from its wait queue (`sem.waiters`, `ch.recv_waiters`, `ch.send_waiters`, or `scope.join_waiters`), and wakeup pumping must loop cleanly past any non-waiting entries without starving live FIFO waiters.
   - Cancelling a `SCHEDULED` task (`start_tick > current_tick`) must immediately cancel it before activation.
   - Spawning dynamically into an already-closed scope must fail with `ScopeClosed:<scope>`; spawning into a cancelled (not yet closed) scope must cancel the new task immediately post-init without running its body.
3. **Nested Shielding & Deferred Cancellation**:
   - `shield_enter` / `shield_exit` must maintain an integer nesting counter `shield_depth` (`+= 1` / `-= 1`).
   - Cancelling a task while `shield_depth > 0` must record `cancel_requested = True` without interrupting it (even while parked or holding a `pending_wakeup`), and immediately deliver the pending cancellation once `shield_exit` returns `shield_depth` to `0`.
4. **LIFO Exception-Resilient `defer` Cleanup & Structured Scope Closure**:
   - Registered `defer` finalizers must run in strict **LIFO** order while `in_cleanup == True`.
   - If a `defer` op fails, record `{"defer_id", "error"}` in `cleanup_errors`, emit `defer_error` and `defer_finished(status="error")`, abort only the remaining ops of that failing defer, and continue running all remaining defers in LIFO order.
   - A scope must only close (`scope_closed`) after all direct tasks reach terminal states (cleanup complete) **and** all child scopes are closed.
   - Cancelling an unshielded task parked on `wait_scope(target)` where `target` is a descendant of `task.scope` must cascade cancellation to `target` and keep the task parked until `target` closes before entering its own cancellation cleanup. Cancelling a task parked on a non-descendant `wait_scope` must unpark and cancel it immediately.
5. **Double-Cancel Idempotency & Safe Broadcast Wakeup**:
   - Cancelling a task that is already terminal (`COMPLETED`, `CANCELLED`, `FAILED`) or already in `CLEANING_UP` must be a strict no-op (no duplicate terminal events, no aborted defers, no leaked permits).
   - Repeating `cancel_scope` on an already-cancelled scope must not emit duplicate `scope_cancelled` events.
   - `close_channel` must only broadcast EOF to `recv_waiters` once `len(ch.buffer) == 0` (preserving buffered items for reserved receivers or handoff on cancel) and must never wake non-waiting/cancelled tasks.
6. **Constraints**:
   - Pure Python 3.9+ standard library only (zero third-party imports).
   - Preserve exact CLI (`python3 engine.py <workload.json>`), `run(workload: dict) -> dict` signature, and output JSON schema.
   - All tests in `test_base.py` must continue to pass.
