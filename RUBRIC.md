# Scoring Rubric — `runtime-cancel-wakeup-22575` (Order #22575)

## Evaluation Components

A candidate implementation (`engine.py`) is evaluated across four gates:

1. **Static & Environment Gate**:
   - Python >= 3.9 syntax validity.
   - Standard-library-only imports verified via AST inspection (`B9_NON_STDLIB_IMPORT` on any third-party import).
2. **Baseline Smoke Tests (`starter/test_base.py`)**:
   - All **8/8** baseline tests MUST pass (CLI invocation, round-robin yield/emit, basic semaphore contention, bounded channel backpressure, single defer, basic shield, normal `wait_scope`, basic `close_channel` drain/EOF).
3. **Hidden Test Suite & Independent Invariant Oracle (`tests/cases.py` + `tests/oracle.py`)**:
   - **42 deterministic scenarios** audited against a 100% independent reference state-machine oracle plus universal runtime invariants (permit conservation, channel message conservation, single terminal event, scope closure post-order, zero ghost waiters, and repeatability/determinism).
4. **Hard Blocking Failure Gate (`BLOCKING.md`)**:
   - Must record **0 blockers** across all 42 scenarios.

## Category Weights (`tests/weights.json`)

| Category | Case Count | Weight | Focus Areas |
| --- | ---: | ---: | --- |
| `core` | 16 | 55% | Core manifestations of all 5 bug classes: semaphore & channel cancel-vs-wakeup handoff, ghost waiter removal, post-init READY & SCHEDULED cancellation, single & nested shield deferred cancel, LIFO defers, defer error resilience, premature scope exit, double-cancel idempotency, safe close_channel broadcast |
| `edge` | 20 | 35% | 3-hop handoff chains (sem / ch_recv / ch_send), FIFO fairness under interleaved ghosts, spawn into cancelled open scope, 3-level nested shields, shielded parked acquire & pending handoff, multi-failure defer chains, 3-level scope hierarchy closure, cascading cancel on descendant `wait_scope`, non-descendant `wait_scope` unpark, `close_channel` vs pending recv cancel race, blocked sender close cleanup, self-cancel, blocking defer under repeat cancel, normal exit defer failure, 8-task mega-stress conservation audit |
| `legacy` | 6 | 10% | Empty-op task, multi-permit per task, `PermitNotHeld` cleanup, `ShieldUnderflow` cleanup, `wait_scope` on already-closed scope, `max_ticks` graceful termination |
| **Total** | **42** | **100%** | Full pass requires `score == 1.0000`, `42/42` hidden cases, `8/8` base tests, and `0` blockers |

## Benchmark Quality Checks (`verify.py --all --skip-frozen`)

- **`starter`**: `8/8` base tests PASS; hidden cases discriminate cleanly (`6/42` pass, failing all 5 target bug classes).
- **`solution`**: `8/8` base tests PASS; `18/18` solution regression tests PASS; `solution/answer.patch` cleanly transforms `starter/engine.py` into `solution/engine.py`; `42/42` hidden cases PASS (`score = 1.0000`, `0` blockers).
- **`mutant`**: Single subtle fault patch (`tests/mutation.json` — skipping semaphore permit re-handoff on cancelled woken waiter) still passes `8/8` base tests and is cleanly caught by hidden cases (`core_01`, `edge_01`) with conservation/deadlock blockers.
