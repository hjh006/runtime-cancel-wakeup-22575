# Hard Blocking Failure Definitions (`BLOCKING.md`)

Any occurrence of the blocking codes below during evaluation is a **hard blocker** (`blockers > 0`) that disqualifies a candidate from passing, regardless of partial case scores.

| Blocker Code | Trigger Condition |
| --- | --- |
| `B0_LOAD_OR_CRASH` | Candidate `engine.py` fails to import, lacks callable `run(workload)`, or raises an unhandled exception on any valid workload. |
| `B1_SCHEMA` | Output is not a JSON-compatible `dict` or omits any required top-level key (`status`, `ticks`, `tasks`, `scopes`, `semaphores`, `channels`, `deadlocked_tasks`, `trace`). |
| `B2_PERMIT_CONSERVATION` | Semaphore permit conservation is violated (`available < 0` or `available + len(pending_handoffs) + sum(holders.values()) != capacity`). |
| `B3_CHANNEL_CONSERVATION` | Bounded channel capacity or message conservation is violated (`len(buffer) > capacity` or `sent_count != recv_count + len(buffer)`). |
| `B4_NO_DEADLOCK_WHEN_SOLVABLE` | Candidate reports `status != "ok"` (e.g., `"deadlock"` or `"max_ticks_exceeded"`) on a scenario whose reference specification completes cleanly (`status == "ok"`). |
| `B5_SINGLE_TERMINAL_EVENT` | Any task emits more than one terminal trace event (`task_completed`, `task_cancelled`, or `task_failed`) — e.g., due to double-cancel corruption or zombie wakeup resurrection. |
| `B6_SCOPE_CLOSURE_ORDER` | Duplicate `scope_closed` event, `scope_closed` emitted before any direct task terminates or finishes its `defer` cleanup, or parent `scope_closed` emitted before a child scope closes. |
| `B7_NO_GHOST_WAITERS` | At clean completion (`status == "ok"`), any task remains leaked in `sem.waiters`, `sem.pending_handoffs`, `ch.recv_waiters`, `ch.send_waiters`, `ch.pending_recv_wakeups`, or `ch.pending_send_wakeups`. |
| `B8_NON_DETERMINISTIC` | Repeated runs of the same workload produce different JSON outputs. |
| `B9_NON_STDLIB_IMPORT` | Candidate `engine.py` imports any module outside the Python standard library. |
