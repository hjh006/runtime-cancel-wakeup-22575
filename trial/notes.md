# Engineering Summary (`Order #22575`)

## Root Causes Fixed in `engine.py`

1. **Input isolation (`RuntimeEngine.__init__`)**: Deep-copied incoming `workload` so `run(workload)` never mutates caller-owned nested dicts/lists and remains deterministic across repeated calls.
2. **Post-init cancellation on dynamic spawn (`_register_task`)**: When spawning into a scope that is already `cancelled` (and not yet `closed`), the new task is cancelled immediately post-init without entering `ready_queue` or executing body ops (including spawns with a future `start_tick`).
3. **Cancel-vs-wakeup lost wakeups (`_discard_pending_wakeup`)**:
   - Semaphore: when removing a cancelled `READY` task from `sem.pending_handoffs`, now returns the permit (`sem.available += 1`) and calls `_pump_semaphore(sem)` so consecutive cancellations chain cleanly to the next live waiter.
   - Channel: when removing a cancelled `READY` task from `ch.pending_recv_wakeups` or `ch.pending_send_wakeups`, now calls `_pump_channel(ch)` to forward the buffered item or free send slot (or EOF once closed and drained).
4. **Broadcast wakeup & FIFO pumping (`_pump_semaphore`, `_pump_channel`)**:
   - Switched single-shot `if` checks to `while` loops so stale entries cannot block live waiters and multiple available permits/items/slots are handed off in FIFO order.
   - Gated `ch_recv_eof` wakeups on `len(ch.buffer) == 0` so buffered items reserved in `pending_recv_wakeups` are never bypassed by EOF.
   - Guarded both `ch_recv_eof` and `ch_send_closed` wakeups with `w.state == WAITING and w.waiting_on == ...` so dead/non-waiting tasks are never woken.
5. **Structured scope closure (`_enter_cleanup_or_finish`, `_check_scope_closure`)**:
   - Removed the premature `_check_scope_closure` call when entering `CLEANING_UP`.
   - Required all direct tasks to be in `TERMINAL_STATES` (cleanup finished) and all child scopes to be `closed` before closing a scope.
   - When closing a scope, unshielded non-cleanup `join_waiters` with `cancel_requested` transition directly into cancellation cleanup/finalization instead of running a redundant resume step.
6. **Cancellation semantics & waiter hygiene (`_cancel_task`, `_remove_from_wait_queue`, `_is_descendant_scope`, `_finalize_task`)**:
   - Made cancellation a strict no-op for tasks already in `TERMINAL_STATES` or with `in_cleanup == True` (both `CLEANING_UP` and `WAITING` during a `defer`). Added a terminal-state guard in `_finalize_task`.
   - Recorded `task.cancel_requested = True` before checking `task.shield_depth > 0` so cancellations arriving while shielded (including while parked or holding a `pending_wakeup`) are deferred until `shield_exit` drops depth to `0`.
   - Cancelled `SCHEDULED` tasks immediately before `start_tick`.
   - Removed cancelled `WAITING` tasks immediately from their wait queues (`sem.waiters`, `ch.recv_waiters`, `ch.send_waiters`, or `scope.join_waiters`) to eliminate ghost entries.
   - For a `WAITING` task parked on `wait_scope(target)` where `target` is a strict descendant of `task.scope`, cascaded cancellation to `target` and kept the waiter parked until `target` closes before entering its own cancellation cleanup.
7. **Idempotent scope cancellation (`_cancel_scope`)**: Emits `scope_cancelled` at most once per scope (`if not sc.cancelled:`).
8. **Nested shielding (`_exec_op`)**: Changed `shield_enter` / `shield_exit` from assigning `1`/`0` to incrementing/decrementing `task.shield_depth`.
9. **LIFO exception-resilient `defer` execution (`_step_cleanup`)**:
   - Changed `task.defers.pop(0)` to `task.defers.pop()` for strict LIFO execution.
   - On a defer error, aborted only the failing defer and continued running all remaining defers in LIFO order instead of clearing `task.defers`.

## Verification

- `python3 -m unittest test_base.py -v`: 8/8 passed (`0.027s`).
- `python3 -m unittest test.py -v`: 24/24 passed (`0.073s`), covering all bug classes, edge cases, CLI execution, and a 40-case deterministic randomized stress suite asserting structural, queue, lifecycle, and conservation invariants after every phase and tick.
- `python3 engine.py sample.json`: exited `0`, returned `status: "ok"`, `ticks: 10`, with `workers` closing at tick `7` (after `release_pool` defer and `worker` completion) and `root` closing at tick `9`.
- Standard library only (`copy`, `json`, `sys`, `collections`, `dataclasses`, `typing`); no modifications made to `test_base.py`, `sample.json`, `SEED.txt`, or `README.md`.
