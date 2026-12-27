# Task Specification — Deterministic Cooperative Concurrency Runtime Bug Fixing (`Order #22575`)

## Problem Statement

You are given a deterministic, step-driven cooperative concurrency runtime in `starter/engine.py` supporting structured task scopes (parent/child nurseries), counting semaphore permit pools, bounded FIFO channels, nested cancellation shields, and `defer` cleanup finalizers.

The starter runtime passes all 8 baseline smoke tests in `starter/test_base.py`, but suffers from subtle concurrency-runtime defects involving **post-init cancellation, cancel-vs-wakeup lost-wakeup races, waiter handoff, stale waiter ghost entries, nested shielding, LIFO exception-resilient cleanup, structured scope exit, idempotent cancellation, and broadcast wakeup handling**.

Your task is to fix `engine.py` so that it strictly satisfies every rule and invariant in this specification, passes all baseline tests, passes all hidden conformance/invariant tests with zero blockers, and uses **pure Python 3.9+ standard library only** (zero third-party dependencies).

---

## Public Interface Contract

1. **Python API**:
   ```python
   def run(workload: dict) -> dict: ...
   ```
   Must be deterministic across repeated calls and must not mutate the caller's input dictionary.
2. **CLI**:
   ```bash
   python3 engine.py <workload.json>
   ```
   Reads `<workload.json>` and writes the resulting JSON snapshot to `stdout` with exit code `0`.

---

## Workload Schema

```json
{
  "max_ticks": 1000,
  "semaphores": {
    "<sem_name>": {"capacity": 1}
  },
  "channels": {
    "<ch_name>": {"capacity": 1}
  },
  "scopes": {
    "root": {"parent": null},
    "<child_scope>": {"parent": "root"}
  },
  "tasks": [
    {
      "id": "<task_id>",
      "scope": "root",
      "start_tick": 0,
      "ops": [ ... ]
    }
  ],
  "events": [
    {"tick": 3, "action": "cancel_task", "task": "<task_id>"},
    {"tick": 4, "action": "cancel_scope", "scope": "<scope_name>"},
    {"tick": 5, "action": "close_channel", "ch": "<ch_name>"}
  ]
}
```

- `"root"` scope always exists (`parent: null`), even if omitted from `scopes`.
- Semaphore and channel capacities are integers `>= 1`.
- Default `scope` for initial tasks is `"root"`; default `start_tick` is `0`; default `max_ticks` is `1000`.

---

## Deterministic Execution Model

### Initialization (Before Tick 0)
- All scopes, semaphores (with `available = capacity`), channels (`buffer = []`, `closed = false`), and initial tasks are initialized and registered with their scopes.
- Tasks with `start_tick <= 0` start in state `READY` and are appended to the FIFO `ready_queue` in workload definition order.
- Tasks with `start_tick > 0` start in state `SCHEDULED`.

### Tick Loop (`tick = 0, 1, ..., max_ticks - 1`)
Each tick executes strictly in three phases:
1. **Phase A (Scheduled Activation)**: In task registration order, any task currently in state `SCHEDULED` with `start_tick == tick` transitions to `READY` and is appended to `ready_queue`.
2. **Phase B (External Events)**: All entries in `events` with `event["tick"] == tick` execute in list order (`cancel_task`, `cancel_scope`, `close_channel` with `by="external"`).
3. **Phase C (Single Cooperative Step)**:
   - If `ready_queue` is non-empty, pop the leftmost task ID and execute **one** operation step.
   - If `ready_queue` is empty and no future `SCHEDULED` tasks (`start_tick > tick`) or future `events` (`event["tick"] > tick`) remain, terminate the loop immediately.

### Task Lifecycle States
- `SCHEDULED`: Registered, waiting for `start_tick` (not in `ready_queue`, not in any wait queue).
- `READY`: In `ready_queue`, executing main `ops` (`in_cleanup == False`).
- `CLEANING_UP`: In `ready_queue`, executing `defer` finalizers (`in_cleanup == True`).
- `WAITING`: Parked in exactly one wait queue (`sem.waiters`, `ch.recv_waiters`, `ch.send_waiters`, or `scope.join_waiters`), not in `ready_queue`. (`in_cleanup` may be `True` if a `defer` op parks.)
- Terminal states (`COMPLETED`, `CANCELLED`, `FAILED`): Immutable. A terminal task must NEVER re-enter `ready_queue`, must NEVER remain in any wait queue or pending wakeup list, and must emit **exact one** terminal trace event.

### Ready Queue Invariant
- A task ID appears **at most once** in `ready_queue` at any point.
- After executing one non-parking, non-terminating op, the running task is appended to the right of `ready_queue` (after any tasks woken or spawned during that op).

---

## Supported Operations (15 Ops)

1. `{"op": "yield"}`: Cooperative yield point; advances `pc`.
2. `{"op": "emit", "msg": "..."}`: Appends `msg` to `task.emits` and emits trace event `emit`.
3. `{"op": "acquire", "sem": "<name>"}`:
   - If resuming with `pending_wakeup == ("sem", name)`: clears `pending_wakeup`, removes task from `sem.pending_handoffs`, increments `sem.holders[tid]`, emits `sem_acquired`, advances `pc`.
   - Else if `sem.available > 0` and `sem.waiters` is empty (no barging): decrements `sem.available`, increments `sem.holders[tid]`, emits `sem_acquired`, advances `pc`.
   - Else: parks task in `sem.waiters`.
4. `{"op": "release", "sem": "<name>"}`:
   - If task holds `0` permits on `sem`: fails op with `"PermitNotHeld:<name>"`.
   - Else decrements `sem.holders[tid]` (deleting key when 0), increments `sem.available`, emits `sem_released`, and hands off available permits in FIFO order to live parked waiters in `sem.waiters` (moving each woken waiter to `sem.pending_handoffs`, setting `pending_wakeup = ("sem", name)`, appending to `ready_queue`, and emitting `sem_handoff`).
5. `{"op": "send", "ch": "<name>", "value": <val>}`:
   - Consumes any `pending_wakeup` (`("ch_send", name)` or `("ch_send_closed", name)`), removing from `ch.pending_send_wakeups`.
   - If `ch.closed`: fails op with `"ChannelClosed:<name>"`.
   - If fresh (not woken via reservation) and (`len(ch.buffer) + len(ch.pending_send_wakeups) >= ch.capacity` or `ch.send_waiters` is non-empty): parks task in `ch.send_waiters`.
   - Otherwise: appends `value` to `ch.buffer`, increments `ch.sent_count`, emits `ch_sent`, and pumps channel wakeups (`_pump_channel`).
6. `{"op": "recv", "ch": "<name>"}`:
   - If `pending_wakeup == ("ch_recv", name)`: clears `pending_wakeup`, removes from `ch.pending_recv_wakeups`, pops `val = ch.buffer.popleft()`, increments `ch.recv_count`, appends `val` to `task.received`, emits `ch_recv(value=val, eof=False)`, pumps channel wakeups.
   - If `pending_wakeup == ("ch_recv_eof", name)`: clears `pending_wakeup`, increments `task.eof_received`, emits `ch_recv(value=None, eof=True)`.
   - Else if `len(ch.buffer) > len(ch.pending_recv_wakeups)` and `ch.recv_waiters` is empty: pops `val`, emits `ch_recv(eof=False)`, pumps channel wakeups.
   - Else if `ch.closed` and `len(ch.buffer) == 0`: increments `task.eof_received`, emits `ch_recv(value=None, eof=True)`.
   - Else: parks task in `ch.recv_waiters`.
7. `{"op": "close_channel", "ch": "<name>"}`:
   - Idempotent if already closed. Sets `ch.closed = True`, emits `ch_closed`, and pumps channel wakeups:
     - Buffered items reserved for `pending_recv_wakeups` are **not** bypassed by EOF; `recv_waiters` only receive EOF once `len(ch.buffer) == 0`.
     - All live `send_waiters` are woken with `("ch_send_closed", name)`.
     - Dead/cancelled tasks are never woken.
8. `{"op": "shield_enter"}`: Increments `task.shield_depth += 1` (supports arbitrary nesting depth).
9. `{"op": "shield_exit"}`: If `task.shield_depth == 0`, fails op with `"ShieldUnderflow"`; else decrements `task.shield_depth -= 1`. When `shield_depth` reaches `0` and `cancel_requested` is `True` (and task is not `in_cleanup`), pending cancellation is delivered immediately before the next op executes.
10. `{"op": "defer", "id": "<did>", "ops": [...]}`: Pushes a cleanup handler onto `task.defers`.
11. `{"op": "cancel_task", "task": "<tid>"}`: Requests cancellation of target task `<tid>`.
12. `{"op": "cancel_scope", "scope": "<sname>"}`: Cancels `<sname>` (emitting `scope_cancelled` at most once per scope), all tasks in `<sname>`, and recursively all descendant scopes.
13. `{"op": "wait_scope", "scope": "<sname>"}`:
    - If `sc.closed` (or resuming from `("scope", sname)`): advances `pc` immediately.
    - Else parks in `sc.join_waiters` until `sc` closes.
14. `{"op": "spawn", "task": {...}}`:
    - Dynamically creates and registers a new task in `spec.get("scope", task.scope)`.
    - Fails with `"DuplicateTask:<tid>"`, `"UnknownScope:<sname>"`, or `"ScopeClosed:<sname>"` if the target scope is already closed.
    - If the target scope is already cancelled (and not yet closed), the newly spawned task is cancelled immediately post-init without executing body ops.
15. `{"op": "fail", "error": "<msg>"}`: Fails the current op with `<msg>`.

---

## Required Concurrency & Resource Invariants

1. **Cancel-vs-Wakeup Handoff (No Lost Wakeups)**:
   - If a `READY` task holding `pending_wakeup == ("sem", S)` is cancelled before running `acquire(S)`, its permit MUST be removed from `S.pending_handoffs`, returned (`S.available += 1`), and immediately handed off to the next live waiter in `S.waiters` (chaining across consecutive cancellations).
   - If a `READY` task holding `pending_wakeup == ("ch_recv", C)` or `("ch_send", C)` is cancelled before running, its reservation MUST be released and `_pump_channel(C)` MUST immediately forward the buffered item / free send slot (or EOF if closed and drained) to the next live waiter.
2. **Zero Stale Ghost Waiters & Post-Init Cancellation**:
   - Cancelling a `WAITING` task immediately removes it from its wait queue (`sem.waiters`, `ch.recv_waiters`, `ch.send_waiters`, or `scope.join_waiters`).
   - Cancelling a `SCHEDULED` task immediately transitions it to `CANCELLED` (before `start_tick`).
   - Spawning into a cancelled (still open) scope cancels the spawned task immediately post-init.
   - Live waiters are always served in strict FIFO order without starvation.
3. **Nested Shielding & Deferred Cancellation**:
   - `shield_depth` is a true nesting counter (`>= 0`).
   - Cancellation arriving while `shield_depth > 0` MUST set `cancel_requested = True` without interrupting the task (even if parked or holding a `pending_wakeup`).
   - Pending cancellation is re-delivered immediately when `shield_exit` brings `shield_depth` back to `0`.
4. **LIFO Exception-Resilient `defer` Cleanup & Structured Scope Closure**:
   - All registered `defer` handlers execute in **strict LIFO** order whenever a task exits its main body (`completed`, `cancelled`, or `failed`), while the task is in `CLEANING_UP` (implicitly shielded against further cancellation).
   - If an op inside a `defer` fails, record `{"defer_id": did, "error": err}` in `task.cleanup_errors`, emit `defer_error` and `defer_finished(status="error")`, abort only the remaining ops of *that* failing `defer`, and **continue executing all remaining `defer` handlers in LIFO order**.
   - Terminal state after all defers finish:
     - `exit_reason == "cancelled"` -> `CANCELLED`
     - `exit_reason == "failed"` -> `FAILED`
     - `exit_reason == "completed"` and `cleanup_errors` non-empty -> `FAILED` (with `error = cleanup_errors[0]["error"]`)
     - `exit_reason == "completed"` and `cleanup_errors` empty -> `COMPLETED`
   - A scope closes (`scope_closed`) **only after** all its direct tasks are in terminal states (cleanup completely finished!) **and** all its child scopes have closed.
   - If a task parked on `wait_scope(target)` where `target` is a descendant of `task.scope` is cancelled (while unshielded), cancellation cascades to `target`, and the task stays parked until `target` closes before entering its own cancellation cleanup. If `target` is NOT a descendant of `task.scope`, cancelling the task immediately removes it from `target.join_waiters` and cancels it.
5. **Idempotent Cancellation & Conservation Laws**:
   - Cancelling a task that is already in a terminal state or already in `CLEANING_UP` is a strict no-op (no state change, no aborted defers, no duplicate terminal events).
   - Semaphore conservation holds at every tick: `available + len(pending_handoffs) + sum(holders.values()) == capacity`.
   - Channel conservation holds at every tick: `0 <= len(buffer) <= capacity` and `sent_count == recv_count + len(buffer)`.

---

## Output JSON Schema

`run(workload)` must return a JSON-serializable dict with keys:
- `status`: `"ok"` | `"deadlock"` | `"max_ticks_exceeded"`
- `ticks`: `int`
- `tasks`: `{tid: {state, scope, emits, received, eof_received, error, cleanup_errors, defers_run, shield_depth, held_permits}}`
- `scopes`: `{sname: {parent, cancelled, closed, closed_tick}}`
- `semaphores`: `{sname: {capacity, available, holders, waiters, pending_handoffs}}`
- `channels`: `{cname: {capacity, closed, buffer, sent_count, recv_count, recv_waiters, send_waiters, pending_recv_wakeups, pending_send_wakeups}}`
- `deadlocked_tasks`: `list[str]`
- `trace`: list of `{"tick": int, "seq": int, "event": str, ...}` containing canonical events (`emit`, `sem_acquired`, `sem_released`, `ch_sent`, `ch_recv`, `ch_closed`, `defer_started`, `defer_error`, `defer_finished`, `task_completed`, `task_cancelled`, `task_failed`, `scope_cancelled`, `scope_closed`, plus optional `sem_handoff`).
