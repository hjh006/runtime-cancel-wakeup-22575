# Cooperative Concurrency Runtime Bug Fixing Benchmark (`Order #22575`)

**Benchmark ID**: `runtime-cancel-wakeup-22575`  
**Domain**: Concurrency Runtime · Bug Fixing · Expert (并发运行时 · Bug 修复 · 专家)  
**Topic**: Deterministic Cooperative Concurrency Runtime — Post-Init Cancellation, Lost-Wakeup / Cancel-vs-Wakeup Race, Waiter Handoff, Shielded Cleanup, and Leak-Free Resource Reclamation (初始化后取消、等待者唤醒与资源清理 Bug 修复)

---

## Overview

This benchmark evaluates an AI agent's ability to diagnose and fix five subtle, realistic concurrency-runtime bugs inside a pure-Python deterministic step-driven cooperative concurrency runtime (`starter/engine.py`):

1. **Cancel-vs-Wakeup Lost-Wakeup Race**: Cancelling a woken task holding an in-flight semaphore permit or bounded-channel wakeup reservation drops the handoff instead of forwarding it to the next live FIFO waiter (or returning the permit to the pool), deadlocking healthy waiters.
2. **Stale Waiter Ghost Entries & Post-Init Cancellation**: Cancelling parked waiters leaves ghost entries in wait queues that absorb subsequent wakeups and starve live waiters; cancelling `SCHEDULED` tasks or spawning into already-cancelled scopes fails to cancel post-init.
3. **Nested Shielding & Deferred Cancellation Loss**: Non-nested boolean shield tracking exits protection prematurely on inner `shield_exit`, and cancellations arriving inside a shield are dropped instead of being re-delivered upon exiting the outermost shield.
4. **Finalizer (`defer`) Cleanup Order, Exception Resilience & Premature Scope Exit**: Finalizers run in FIFO instead of strict LIFO order, an error in one finalizer aborts remaining finalizers (leaking permits), and scopes close / unblock `wait_scope` before cancelled children finish cleanup and descendant scopes close.
5. **Double-Cancel Idempotency & Broadcast Wakeup Corruption**: Repeated cancellations on terminal or cleaning-up tasks emit duplicate terminal events, overwrite completed states, or abort cleanup (leaking permits); `close_channel` broadcasts prematurely before draining reserved buffered items and resurrects cancelled ghost waiters.

## Repository Layout

```text
runtime-cancel-wakeup-22575/
├── README.md                  # Benchmark overview and usage
├── task.md                    # Complete runtime & invariant specification
├── instruction.md             # Harbor-compatible agent instruction prompt
├── task.toml                  # Harbor task configuration metadata
├── ENVIRONMENT.md             # Runtime environment requirements
├── RUBRIC.md                  # Scoring weights and evaluation criteria
├── BLOCKING.md                # Hard blocking failure definitions
├── SOURCES.md                 # Provenance, MIT license & AI training/eval grant
├── verify.py                  # Offline verifier (--all, --case, --list, --candidate, --skip-frozen)
├── environment/
│   └── Dockerfile             # Harbor-compatible container definition
├── starter/
│   ├── README.md              # Starter quickstart
│   ├── SEED.txt               # Deterministic seed & order metadata
│   ├── sample.json            # Sample workload JSON
│   ├── engine.py              # Starter runtime with 5 subtle concurrency bugs
│   └── test_base.py           # 8 baseline smoke tests (100% pass on starter)
├── solution/
│   ├── engine.py              # Fixed reference implementation
│   ├── test.py                # 18 regression unit tests
│   ├── notes.md               # Root-cause and fix engineering notes
│   ├── answer.patch           # Unified diff (starter/engine.py -> solution/engine.py)
│   ├── solve.sh               # Harbor-compatible solution applier
│   └── review.json            # Benchmark review summary
└── tests/
    ├── oracle.py              # 100% independent reference state-machine & invariant auditor
    ├── cases.py               # 42 hidden scenarios (16 core, 20 edge, 6 legacy)
    ├── mutation.json          # Subtle single-fault mutation caught by hidden suite
    ├── weights.json           # Category weights and blocker definitions
    ├── runner.py              # Hidden suite evaluator & weighted scorer
    └── test.sh                # Harbor-compatible verification entrypoint
```

## Quick Verification

Requires **Python >= 3.9** with standard library only (macOS and Linux supported, zero third-party packages):

```bash
# Full offline verification (starter, solution, mutant, and trial if present)
python3 verify.py --all --skip-frozen

# List all 42 hidden test cases
python3 verify.py --list

# Evaluate a single candidate directory
python3 verify.py --candidate solution

# Run a single case
python3 verify.py --candidate solution --case core_01_sem_cancel_vs_wakeup_handoff
```
