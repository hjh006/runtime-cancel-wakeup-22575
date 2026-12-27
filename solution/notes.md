# Solution Notes — Cooperative Concurrency Runtime Bug Fixes (Order #22575)

This document summarizes the root causes of all five concurrency-runtime defects in `starter/engine.py` and the exact fixes implemented in `solution/engine.py`.

## 1. Cancel-vs-Wakeup Lost-Wakeup Race (`_release_pending_wakeup`)

- **Root Cause**: When `release(sem)` hands a permit to a parked waiter, or a bounded channel `send`/`recv` reserves an item/slot and wakes a parked waiter into `ready_queue`, that task holds an in-flight wakeup reservation (`pending_wakeup`). In `starter/engine.py`, `_discard_pending_wakeup()` removed the task ID from `pending_handoffs` / `pending_recv_wakeups` / `pending_send_wakeups` on cancellation **without** returning the semaphore permit (`sem.available += 1`) and **without** re-pumping `_pump_semaphore()` / `_pump_channel()`. The permit or wakeup notification was permanently dropped, leaking capacity and deadlocking live waiters.
- **Fix**: Replaced `_discard_pending_wakeup()` with `_release_pending_wakeup()`:
  - For `("sem", name)`: removes from `sem.pending_handoffs`, increments `sem.available += 1`, and calls `_pump_semaphore(sem)` to forward the permit to the next live FIFO waiter (chaining cleanly across multi-hop cancellations).
  - For `("ch_recv", name)` / `("ch_send", name)`: removes from `pending_recv_wakeups` / `pending_send_wakeups` and calls `_pump_channel(ch)` to forward the buffered item or free send slot to the next live waiter (or deliver EOF on closed drained channels).

## 2. Stale Waiter Ghost Entries & Post-Init Cancellation (`_remove_from_wait_queue`, `_pump_*`, `_register_task`, `_cancel_task`)

- **Root Cause**:
  1. Cancelling a `WAITING` task cleared `task.waiting_on` without removing `task.id` from `sem.waiters` / `ch.recv_waiters` / `ch.send_waiters` / `scope.join_waiters`.
  2. `_pump_semaphore` and `_pump_channel` used a single `if` branch instead of `while` loops, allowing a stale ghost waiter at the head of the queue to consume the wakeup attempt and starve live waiters behind it.
  3. `_cancel_task` ignored `SCHEDULED` tasks (`start_tick > current_tick`), and `_register_task` did not check `sc.cancelled` when spawning dynamically into a cancelled scope.
- **Fix**:
  - Added `_remove_from_wait_queue()` to eagerly unlink cancelled tasks from whichever queue they are waiting on.
  - Converted `_pump_semaphore` and `_pump_channel` wakeup drains to `while` loops that skip any non-waiting entries defensively.
  - Added explicit `SCHEDULED` cancellation in `_cancel_task`, and immediate post-init cancellation when spawning into an already-cancelled (still open) scope in `_register_task`.

## 3. Nested Shielding & Deferred Cancellation Loss (`shield_enter`, `shield_exit`, `_cancel_task`)

- **Root Cause**:
  1. `shield_enter` / `shield_exit` overwrote `task.shield_depth` with `1` / `0` instead of incrementing / decrementing a nesting depth counter, causing an inner `shield_exit` to drop protection prematurely inside an outer shield.
  2. `_cancel_task` returned early when `task.shield_depth > 0` *before* setting `task.cancel_requested = True`, permanently losing outer cancellations instead of re-delivering them upon exiting the outermost shield.
- **Fix**:
  - Changed `shield_enter` to `task.shield_depth += 1` and `shield_exit` to `task.shield_depth -= 1`.
  - Recorded `task.cancel_requested = True` before checking `task.shield_depth > 0` in `_cancel_task`, so `_step_task` immediately delivers the pending cancellation as soon as `shield_depth` returns to `0`.

## 4. Finalizer Cleanup Order, Exception Resilience & Premature Scope Exit (`_step_cleanup`, `_check_scope_closure`, `_cancel_task`)

- **Root Cause**:
  1. `_step_cleanup` popped defers with `task.defers.pop(0)` (FIFO) instead of `task.defers.pop()` (strict LIFO).
  2. An error inside one `defer` called `task.defers.clear()` and terminated cleanup immediately, skipping earlier resource-releasing finalizers.
  3. `_enter_cleanup_or_finish` triggered `_check_scope_closure`, which treated `in_cleanup` tasks as already done and ignored unclosed child scopes, closing parent scopes and unblocking `wait_scope` before children finished cleanup.
  4. Cancelling a parent task parked on `wait_scope(descendant)` unparked the parent immediately without cancelling and awaiting the descendant scope.
- **Fix**:
  - Switched defer pop to `task.defers.pop()` (strict LIFO).
  - On defer error, record `cleanup_errors`, emit `defer_error`/`defer_finished(status="error")`, and continue executing all remaining `task.defers`.
  - Updated `_check_scope_closure` to require **all** direct tasks in `TERMINAL_STATES` AND **all** child scopes `closed == True`, removing the premature call in `_enter_cleanup_or_finish`.
  - Added `_is_descendant_scope` so cancelling a parent waiting on a descendant scope cascades cancellation to that scope and keeps the parent waiting until child cleanup finishes before running the parent's own defers.

## 5. Double-Cancel Idempotency & Safe Broadcast Wakeup (`_cancel_task`, `_cancel_scope`, `_finalize_task`, `_pump_channel`)

- **Root Cause**:
  1. `_cancel_task` lacked an early guard for `task.state in TERMINAL_STATES or task.in_cleanup`, causing repeated cancellations to emit duplicate `task_cancelled` events, overwrite `COMPLETED` tasks, or abort `CLEANING_UP` midway (leaking permits).
  2. `_cancel_scope` emitted duplicate `scope_cancelled` events on repeated calls.
  3. `_pump_channel` on `ch.closed` unconditionally woke all `recv_waiters` (even while buffered items were still reserved for pending receivers!) and woke dead/cancelled ghost entries back into `READY`.
- **Fix**:
  - Guarded `_cancel_task`, `_finalize_task`, and `_enter_cleanup_or_finish` against terminal/in-cleanup state re-entry; guarded `_cancel_scope` against duplicate `scope_cancelled` events.
  - Updated `_pump_channel` so EOF broadcast only fires once `len(ch.buffer) == 0`, and strictly verifies `w.state == WAITING and w.waiting_on == ...` before waking any waiter.
