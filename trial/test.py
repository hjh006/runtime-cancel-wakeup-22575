from __future__ import annotations

import copy
import json
import random
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List

BASE_DIR = Path(__file__).resolve().parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

import engine  # noqa: E402


def assert_invariants(tc: unittest.TestCase, eng: engine.RuntimeEngine) -> None:
    """Verify all structural, queue, lifecycle, and conservation invariants."""
    # Ready queue uniqueness and consistency with _ready_set and task states.
    ready_list = list(eng.ready_queue)
    tc.assertEqual(len(ready_list), len(set(ready_list)), f"Duplicate in ready_queue: {ready_list}")
    tc.assertEqual(set(ready_list), eng._ready_set)
    for tid in ready_list:
        t = eng.tasks[tid]
        tc.assertIn(t.state, {engine.READY, engine.CLEANING_UP}, f"Bad state in ready_queue: {tid}={t.state}")
        tc.assertIsNone(t.waiting_on, f"Ready task still waiting_on: {tid}")

    # Collect wait queue memberships across all resources.
    wait_memberships: Dict[str, List[str]] = {tid: [] for tid in eng.tasks}
    for sname, sem in eng.semaphores.items():
        # Semaphore conservation law.
        held_sum = sum(sem.holders.values())
        for holder, count in sem.holders.items():
            tc.assertGreater(count, 0, f"Zero/negative holder count for {holder} on {sname}")
        tc.assertEqual(
            sem.available + len(sem.pending_handoffs) + held_sum,
            sem.capacity,
            f"Semaphore conservation broken on {sname}: avail={sem.available}, pending={sem.pending_handoffs}, holders={sem.holders}",
        )
        tc.assertGreaterEqual(sem.available, 0)
        tc.assertEqual(len(sem.pending_handoffs), len(set(sem.pending_handoffs)))
        for tid in sem.waiters:
            wait_memberships[tid].append(f"sem:{sname}")
            t = eng.tasks[tid]
            tc.assertEqual(t.state, engine.WAITING, f"Stale waiter {tid} ({t.state}) in sem:{sname}")
            tc.assertEqual(t.waiting_on, ("sem", sname))
        for tid in sem.pending_handoffs:
            t = eng.tasks[tid]
            tc.assertIn(t.state, {engine.READY, engine.CLEANING_UP})
            tc.assertEqual(t.pending_wakeup, ("sem", sname))

    for cname, ch in eng.channels.items():
        # Channel conservation law.
        tc.assertGreaterEqual(len(ch.buffer), 0)
        tc.assertLessEqual(len(ch.buffer), ch.capacity)
        tc.assertEqual(ch.sent_count, ch.recv_count + len(ch.buffer))
        tc.assertLessEqual(len(ch.pending_recv_wakeups), len(ch.buffer))
        tc.assertLessEqual(len(ch.buffer) + len(ch.pending_send_wakeups), ch.capacity)
        tc.assertEqual(len(ch.pending_recv_wakeups), len(set(ch.pending_recv_wakeups)))
        tc.assertEqual(len(ch.pending_send_wakeups), len(set(ch.pending_send_wakeups)))
        for tid in ch.recv_waiters:
            wait_memberships[tid].append(f"ch_recv:{cname}")
            t = eng.tasks[tid]
            tc.assertEqual(t.state, engine.WAITING, f"Stale recv waiter {tid} ({t.state}) in ch:{cname}")
            tc.assertEqual(t.waiting_on, ("ch_recv", cname))
        for tid in ch.send_waiters:
            wait_memberships[tid].append(f"ch_send:{cname}")
            t = eng.tasks[tid]
            tc.assertEqual(t.state, engine.WAITING, f"Stale send waiter {tid} ({t.state}) in ch:{cname}")
            tc.assertEqual(t.waiting_on, ("ch_send", cname))
        for tid in ch.pending_recv_wakeups:
            t = eng.tasks[tid]
            tc.assertIn(t.state, {engine.READY, engine.CLEANING_UP})
            tc.assertEqual(t.pending_wakeup, ("ch_recv", cname))
        for tid in ch.pending_send_wakeups:
            t = eng.tasks[tid]
            tc.assertIn(t.state, {engine.READY, engine.CLEANING_UP})
            tc.assertEqual(t.pending_wakeup, ("ch_send", cname))

    for sname, sc in eng.scopes.items():
        if sc.closed:
            for tid in sc.tasks:
                tc.assertIn(eng.tasks[tid].state, engine.TERMINAL_STATES, f"Closed scope {sname} has live task {tid}")
            for child in sc.children:
                tc.assertTrue(eng.scopes[child].closed, f"Closed scope {sname} has open child {child}")
        for tid in sc.join_waiters:
            wait_memberships[tid].append(f"scope:{sname}")
            t = eng.tasks[tid]
            tc.assertEqual(t.state, engine.WAITING, f"Stale join waiter {tid} ({t.state}) in scope:{sname}")
            tc.assertEqual(t.waiting_on, ("scope", sname))

    # Per-task exclusivity checks.
    for tid, t in eng.tasks.items():
        tc.assertGreaterEqual(t.shield_depth, 0)
        if t.state == engine.WAITING:
            tc.assertEqual(len(wait_memberships[tid]), 1, f"Task {tid} wait queues: {wait_memberships[tid]}")
            tc.assertNotIn(tid, eng._ready_set)
            tc.assertIsNone(t.pending_wakeup)
        else:
            tc.assertEqual(wait_memberships[tid], [], f"Non-WAITING task {tid} ({t.state}) in wait queues: {wait_memberships[tid]}")
        if t.state in engine.TERMINAL_STATES:
            tc.assertNotIn(tid, eng._ready_set)
            tc.assertIsNone(t.pending_wakeup)
            tc.assertIsNone(t.waiting_on)
            tc.assertFalse(t.in_cleanup)
        if t.state == engine.SCHEDULED:
            tc.assertNotIn(tid, eng._ready_set)
            tc.assertIsNone(t.pending_wakeup)

    # Trace sequence monotonicity and event cardinality.
    terminal_counts: Dict[str, int] = {}
    scope_cancelled_counts: Dict[str, int] = {}
    scope_closed_counts: Dict[str, int] = {}
    prev_tick = -1
    for i, ev in enumerate(eng.trace):
        tc.assertEqual(ev["seq"], i)
        tc.assertGreaterEqual(ev["tick"], prev_tick)
        prev_tick = ev["tick"]
        name = ev["event"]
        if name in {"task_completed", "task_cancelled", "task_failed"}:
            tid = ev["task"]
            terminal_counts[tid] = terminal_counts.get(tid, 0) + 1
        elif name == "scope_cancelled":
            scope_cancelled_counts[ev["scope"]] = scope_cancelled_counts.get(ev["scope"], 0) + 1
        elif name == "scope_closed":
            scope_closed_counts[ev["scope"]] = scope_closed_counts.get(ev["scope"], 0) + 1
    for tid, cnt in terminal_counts.items():
        tc.assertEqual(cnt, 1, f"Task {tid} emitted {cnt} terminal events")
    for sname, cnt in scope_cancelled_counts.items():
        tc.assertEqual(cnt, 1, f"Scope {sname} emitted {cnt} scope_cancelled events")
    for sname, cnt in scope_closed_counts.items():
        tc.assertEqual(cnt, 1, f"Scope {sname} emitted {cnt} scope_closed events")


def run_with_invariants(tc: unittest.TestCase, workload: Dict[str, Any]) -> Dict[str, Any]:
    """Run RuntimeEngine one tick at a time, asserting all invariants after every phase."""
    orig = copy.deepcopy(workload)
    eng = engine.RuntimeEngine(workload)
    tc.assertEqual(workload, orig, "RuntimeEngine mutated caller workload in __init__")
    assert_invariants(tc, eng)

    for tick in range(eng.max_ticks):
        eng.current_tick = tick
        for tid in eng.task_order:
            t = eng.tasks[tid]
            if t.state == engine.SCHEDULED and t.start_tick == tick:
                t.state = engine.READY
                eng._enqueue_ready(t)
        assert_invariants(tc, eng)
        ext_events = eng.events_by_tick.get(tick) or []
        for ev in ext_events:
            action = ev["action"]
            if action == "cancel_task":
                eng._cancel_task(eng.tasks[str(ev["task"])])
            elif action == "cancel_scope":
                eng._cancel_scope(str(ev["scope"]))
            elif action == "close_channel":
                eng._close_channel(str(ev["ch"]), by="external")
            else:
                raise ValueError(action)
            assert_invariants(tc, eng)
        if eng.ready_queue:
            tid = eng.ready_queue.popleft()
            eng._ready_set.discard(tid)
            eng._step_task(eng.tasks[tid])
            assert_invariants(tc, eng)
            continue
        has_future = any(
            t.state == engine.SCHEDULED and t.start_tick > tick for t in eng.tasks.values()
        ) or any(et > tick for et in eng.events_by_tick)
        if not has_future:
            break

    res = engine.run(workload)
    tc.assertEqual(workload, orig, "engine.run mutated caller workload")
    tc.assertEqual(res["trace"], eng.trace, "Non-deterministic trace")
    return res


class RuntimeConformanceTests(unittest.TestCase):
    def test_determinism_and_no_input_mutation(self) -> None:
        workload = {
            "channels": {"q": {"capacity": 1}},
            "tasks": [
                {"id": "p", "ops": [{"op": "send", "ch": "q", "value": {"k": [1, 2]}}]},
                {"id": "c", "ops": [{"op": "recv", "ch": "q"}]},
            ],
        }
        snapshot = copy.deepcopy(workload)
        r1 = engine.run(workload)
        r2 = engine.run(workload)
        self.assertEqual(r1, r2)
        self.assertEqual(workload, snapshot)

    def test_sem_cancel_vs_wakeup_chained_handoff(self) -> None:
        workload = {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {
                    "id": "holder",
                    "ops": [
                        {"op": "acquire", "sem": "s"},   # t0
                        {"op": "yield"},                 # t5
                        {"op": "yield"},                 # t6
                        {"op": "yield"},                 # t7
                        {"op": "release", "sem": "s"},   # t8 -> wakes w1
                    ],
                },
                {"id": "w1", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w1"}, {"op": "release", "sem": "s"}]},  # t1 park
                {"id": "w2", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w2"}, {"op": "release", "sem": "s"}]},  # t2 park
                {"id": "w3", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w3"}, {"op": "release", "sem": "s"}]},  # t3 park
                {"id": "w4", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w4"}, {"op": "release", "sem": "s"}]},  # t4 park
            ],
            "events": [
                {"tick": 9, "action": "cancel_task", "task": "w1"},
                {"tick": 9, "action": "cancel_task", "task": "w2"},
                {"tick": 9, "action": "cancel_task", "task": "w3"},
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        for wid in ("w1", "w2", "w3"):
            self.assertEqual(res["tasks"][wid]["state"], "CANCELLED")
            self.assertEqual(res["tasks"][wid]["emits"], [])
        self.assertEqual(res["tasks"]["w4"]["state"], "COMPLETED")
        self.assertEqual(res["tasks"]["w4"]["emits"], ["w4"])
        self.assertEqual(res["semaphores"]["s"]["available"], 1)
        self.assertEqual(res["semaphores"]["s"]["pending_handoffs"], [])
        self.assertEqual(res["semaphores"]["s"]["holders"], {})

    def test_sem_cancel_middle_waiter_no_ghost_strict_fifo(self) -> None:
        workload = {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {"id": "h", "ops": [{"op": "acquire", "sem": "s"}, {"op": "yield"}, {"op": "yield"}, {"op": "yield"}, {"op": "release", "sem": "s"}]},
                {"id": "a", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "a"}, {"op": "release", "sem": "s"}]},
                {"id": "b", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "b"}, {"op": "release", "sem": "s"}]},
                {"id": "c", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "c"}, {"op": "release", "sem": "s"}]},
            ],
            "events": [{"tick": 5, "action": "cancel_task", "task": "b"}],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["b"]["state"], "CANCELLED")
        emits = [e["msg"] for e in res["trace"] if e["event"] == "emit"]
        self.assertEqual(emits, ["a", "c"])
        self.assertEqual(res["semaphores"]["s"]["waiters"], [])

    def test_sem_pump_multiple_permits_and_stale_waiter_guard(self) -> None:
        eng = engine.RuntimeEngine(
            {
                "semaphores": {"s": {"capacity": 2}},
                "tasks": [
                    {"id": "ghost", "ops": [{"op": "yield"}]},
                    {"id": "w1", "ops": [{"op": "acquire", "sem": "s"}]},
                    {"id": "w2", "ops": [{"op": "acquire", "sem": "s"}]},
                ],
            }
        )
        sem = eng.semaphores["s"]
        eng.tasks["ghost"].state = engine.CANCELLED
        eng.tasks["w1"].state = engine.WAITING
        eng.tasks["w1"].waiting_on = ("sem", "s")
        eng.tasks["w2"].state = engine.WAITING
        eng.tasks["w2"].waiting_on = ("sem", "s")
        eng.ready_queue.clear()
        eng._ready_set.clear()
        sem.waiters.extend(["ghost", "w1", "w2"])
        eng._pump_semaphore(sem)
        self.assertEqual(sem.available, 0)
        self.assertEqual(sem.pending_handoffs, ["w1", "w2"])
        self.assertEqual(list(sem.waiters), [])

    def test_ch_recv_cancel_handoff_preserves_buffered_item_before_eof(self) -> None:
        # r1, r2, r3 park on empty channel. s sends "only", then closes channel.
        # At tick 5: r1 holds pending_wakeup ("ch_recv", "c"). Cancelling r1 must
        # hand "only" to r2, NOT send EOF to r2 or r3 while buffer is non-empty.
        # r3 receives EOF only after r2 pops "only".
        workload = {
            "channels": {"c": {"capacity": 2}},
            "tasks": [
                {"id": "r1", "ops": [{"op": "recv", "ch": "c"}]},  # t0 park
                {"id": "r2", "ops": [{"op": "recv", "ch": "c"}]},  # t1 park
                {"id": "r3", "ops": [{"op": "recv", "ch": "c"}]},  # t2 park
                {"id": "s", "ops": [{"op": "send", "ch": "c", "value": "only"}]},  # t3 wakes r1
            ],
            "events": [
                {"tick": 4, "action": "close_channel", "ch": "c"},
                {"tick": 4, "action": "cancel_task", "task": "r1"},
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["r1"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["r2"]["received"], ["only"])
        self.assertEqual(res["tasks"]["r2"]["eof_received"], 0)
        self.assertEqual(res["tasks"]["r3"]["received"], [])
        self.assertEqual(res["tasks"]["r3"]["eof_received"], 1)
        self.assertEqual(res["channels"]["c"]["buffer"], [])

    def test_ch_recv_cancel_chain_on_closed_channel(self) -> None:
        workload = {
            "channels": {"c": {"capacity": 1}},
            "tasks": [
                {"id": "r1", "ops": [{"op": "recv", "ch": "c"}]},  # t0 park
                {"id": "r2", "ops": [{"op": "recv", "ch": "c"}]},  # t1 park
                {"id": "r3", "ops": [{"op": "recv", "ch": "c"}]},  # t2 park
                {"id": "r4", "ops": [{"op": "recv", "ch": "c"}]},  # t3 park
                {"id": "s", "ops": [{"op": "send", "ch": "c", "value": "v"}]},  # t4 wakes r1
            ],
            "events": [
                {"tick": 5, "action": "close_channel", "ch": "c"},
                {"tick": 5, "action": "cancel_task", "task": "r1"},
                {"tick": 5, "action": "cancel_task", "task": "r2"},
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["r1"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["r2"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["r3"]["received"], ["v"])
        self.assertEqual(res["tasks"]["r3"]["eof_received"], 0)
        self.assertEqual(res["tasks"]["r4"]["eof_received"], 1)

    def test_ch_send_cancel_vs_wakeup_handoff(self) -> None:
        # Fill cap=1 channel, park s2 and s3. Receiver pops 1 -> wakes s2.
        # Cancel s2 before s2 runs -> s3 MUST receive the freed send slot.
        workload = {
            "channels": {"c": {"capacity": 1}},
            "tasks": [
                {"id": "s1", "ops": [{"op": "send", "ch": "c", "value": "1"}]},  # t0 sends "1"
                {"id": "s2", "ops": [{"op": "send", "ch": "c", "value": "2"}]},  # t1 parks
                {"id": "s3", "ops": [{"op": "send", "ch": "c", "value": "3"}]},  # t2 parks
                {"id": "r", "ops": [{"op": "recv", "ch": "c"}, {"op": "recv", "ch": "c"}]},  # t3 pops "1", wakes s2
            ],
            "events": [
                {"tick": 4, "action": "cancel_task", "task": "s2"},
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["s2"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["s3"]["state"], "COMPLETED")
        self.assertEqual(res["tasks"]["r"]["received"], ["1", "3"])

    def test_ch_close_broadcasts_send_closed_and_skips_dead_waiters(self) -> None:
        workload = {
            "channels": {"c": {"capacity": 1}},
            "tasks": [
                {"id": "fill", "ops": [{"op": "send", "ch": "c", "value": "x"}]},
                {"id": "s1", "ops": [{"op": "send", "ch": "c", "value": "a"}]},
                {"id": "s2", "ops": [{"op": "send", "ch": "c", "value": "b"}]},
                {"id": "s3", "ops": [{"op": "send", "ch": "c", "value": "c"}]},
            ],
            "events": [
                {"tick": 5, "action": "cancel_task", "task": "s2"},
                {"tick": 6, "action": "close_channel", "ch": "c"},
                {"tick": 7, "action": "close_channel", "ch": "c"},  # idempotent
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["s2"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["s1"]["state"], "FAILED")
        self.assertEqual(res["tasks"]["s1"]["error"], "ChannelClosed:c")
        self.assertEqual(res["tasks"]["s3"]["state"], "FAILED")
        self.assertEqual(res["tasks"]["s3"]["error"], "ChannelClosed:c")
        close_events = [e for e in res["trace"] if e["event"] == "ch_closed"]
        self.assertEqual(len(close_events), 1)

    def test_ch_close_with_pending_send_wakeup(self) -> None:
        workload = {
            "channels": {"c": {"capacity": 1}},
            "tasks": [
                {"id": "s1", "ops": [{"op": "send", "ch": "c", "value": "1"}]},
                {"id": "s2", "ops": [{"op": "send", "ch": "c", "value": "2"}]},
                {"id": "r", "ops": [{"op": "recv", "ch": "c"}]},
            ],
            "events": [
                {"tick": 3, "action": "close_channel", "ch": "c"},
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["s2"]["state"], "FAILED")
        self.assertEqual(res["tasks"]["s2"]["error"], "ChannelClosed:c")
        self.assertEqual(res["channels"]["c"]["pending_send_wakeups"], [])

    def test_cancel_scheduled_task_before_start_tick(self) -> None:
        workload = {
            "tasks": [
                {"id": "later", "start_tick": 10, "ops": [{"op": "emit", "msg": "never"}]},
                {"id": "canceller", "ops": [{"op": "cancel_task", "task": "later"}]},
            ]
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["later"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["later"]["emits"], [])
        self.assertTrue(res["scopes"]["root"]["closed"])
        self.assertLess(res["ticks"], 10)

    def test_spawn_into_cancelled_closed_duplicate_unknown_scope(self) -> None:
        workload = {
            "scopes": {
                "root": {"parent": None},
                "cancelling": {"parent": "root"},
                "done": {"parent": "root"},
            },
            "tasks": [
                {
                    "id": "keeper",
                    "scope": "cancelling",
                    "ops": [
                        {"op": "shield_enter"},
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "shield_exit"},
                    ],
                },
                {
                    "id": "finisher",
                    "scope": "done",
                    "ops": [{"op": "emit", "msg": "done"}],
                },
                {
                    "id": "spawner",
                    "scope": "root",
                    "start_tick": 4,
                    "ops": [
                        {
                            "op": "spawn",
                            "task": {
                                "id": "born_dead",
                                "scope": "cancelling",
                                "ops": [{"op": "emit", "msg": "should_not_run"}],
                            },
                        },
                        {
                            "op": "spawn",
                            "task": {
                                "id": "born_dead_future",
                                "scope": "cancelling",
                                "start_tick": 50,
                                "ops": [{"op": "emit", "msg": "never_future"}],
                            },
                        },
                    ],
                },
                {
                    "id": "bad_closed",
                    "scope": "root",
                    "start_tick": 5,
                    "ops": [{"op": "spawn", "task": {"id": "x1", "scope": "done", "ops": []}}],
                },
                {
                    "id": "bad_dup",
                    "scope": "root",
                    "start_tick": 5,
                    "ops": [{"op": "spawn", "task": {"id": "finisher", "scope": "root", "ops": []}}],
                },
                {
                    "id": "bad_unknown",
                    "scope": "root",
                    "start_tick": 5,
                    "ops": [{"op": "spawn", "task": {"id": "x2", "scope": "nope", "ops": []}}],
                },
            ],
            "events": [
                {"tick": 2, "action": "cancel_scope", "scope": "cancelling"},
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["born_dead"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["born_dead"]["emits"], [])
        self.assertEqual(res["tasks"]["born_dead_future"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["born_dead_future"]["emits"], [])
        self.assertEqual(res["tasks"]["bad_closed"]["error"], "ScopeClosed:done")
        self.assertEqual(res["tasks"]["bad_dup"]["error"], "DuplicateTask:finisher")
        self.assertEqual(res["tasks"]["bad_unknown"]["error"], "UnknownScope:nope")

    def test_nested_shield_and_deferred_cancellation(self) -> None:
        workload = {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {
                    "id": "holder",
                    "ops": [{"op": "acquire", "sem": "s"}, {"op": "yield"}, {"op": "yield"}, {"op": "release", "sem": "s"}],
                },
                {
                    "id": "t",
                    "ops": [
                        {"op": "shield_enter"},          # depth 1
                        {"op": "shield_enter"},          # depth 2
                        {"op": "acquire", "sem": "s"},   # parks while shielded, cancel arrives
                        {"op": "defer", "id": "d1", "ops": [{"op": "release", "sem": "s"}]},
                        {"op": "shield_exit"},           # depth 1 -> still shielded
                        {"op": "emit", "msg": "still_shielded"},
                        {"op": "shield_enter"},          # depth 2
                        {"op": "shield_exit"},           # depth 1
                        {"op": "shield_exit"},           # depth 0 -> immediate cancel!
                        {"op": "emit", "msg": "never"},
                    ],
                },
            ],
            "events": [
                {"tick": 4, "action": "cancel_task", "task": "t"},  # while WAITING
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["t"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["t"]["emits"], ["still_shielded"])
        self.assertEqual(res["tasks"]["t"]["defers_run"], ["d1"])
        self.assertEqual(res["tasks"]["t"]["shield_depth"], 0)
        self.assertEqual(res["semaphores"]["s"]["available"], 1)

    def test_shield_last_op_cancel_and_ready_pending_wakeup_and_underflow(self) -> None:
        workload = {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {"id": "h", "ops": [{"op": "acquire", "sem": "s"}, {"op": "yield"}, {"op": "release", "sem": "s"}]},
                {
                    "id": "t_last",
                    "ops": [
                        {"op": "shield_enter"},
                        {"op": "acquire", "sem": "s"},  # woken with pending_wakeup at t4, cancelled at t5
                        {"op": "release", "sem": "s"},
                        {"op": "shield_exit"},
                    ],
                },
            ],
            "events": [
                {"tick": 5, "action": "cancel_task", "task": "t_last"},
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["t_last"]["state"], "CANCELLED")
        self.assertEqual(res["semaphores"]["s"]["available"], 1)

        misc_wl = {
            "tasks": [
                {"id": "t_underflow", "ops": [{"op": "shield_exit"}]},
                {
                    "id": "t_self_shield",
                    "ops": [
                        {"op": "shield_enter"},
                        {"op": "cancel_task", "task": "t_self_shield"},
                        {"op": "emit", "msg": "after_self_cancel"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "never"},
                    ],
                },
            ]
        }
        res2 = run_with_invariants(self, misc_wl)
        self.assertEqual(res2["status"], "ok")
        self.assertEqual(res2["tasks"]["t_underflow"]["state"], "FAILED")
        self.assertEqual(res2["tasks"]["t_underflow"]["error"], "ShieldUnderflow")
        self.assertEqual(res2["tasks"]["t_self_shield"]["state"], "CANCELLED")
        self.assertEqual(res2["tasks"]["t_self_shield"]["emits"], ["after_self_cancel"])

    def test_ch_close_skips_stale_waiters_and_spawn_nested_defer(self) -> None:
        eng = engine.RuntimeEngine(
            {
                "channels": {"c": {"capacity": 1}},
                "tasks": [
                    {"id": "dead_r", "ops": [{"op": "recv", "ch": "c"}]},
                    {"id": "live_r", "ops": [{"op": "recv", "ch": "c"}]},
                    {"id": "dead_s", "ops": [{"op": "send", "ch": "c", "value": 1}]},
                    {"id": "live_s", "ops": [{"op": "send", "ch": "c", "value": 2}]},
                ],
            }
        )
        ch = eng.channels["c"]
        eng.ready_queue.clear()
        eng._ready_set.clear()
        eng.tasks["dead_r"].state = engine.CANCELLED
        eng.tasks["dead_s"].state = engine.CANCELLED
        eng.tasks["live_r"].state = engine.WAITING
        eng.tasks["live_r"].waiting_on = ("ch_recv", "c")
        eng.tasks["live_s"].state = engine.WAITING
        eng.tasks["live_s"].waiting_on = ("ch_send", "c")
        ch.recv_waiters.extend(["dead_r", "live_r"])
        ch.send_waiters.extend(["dead_s", "live_s"])
        eng._close_channel("c", by="external")
        self.assertEqual(eng.tasks["dead_r"].state, engine.CANCELLED)
        self.assertEqual(eng.tasks["dead_s"].state, engine.CANCELLED)
        self.assertEqual(eng.tasks["live_r"].pending_wakeup, ("ch_recv_eof", "c"))
        self.assertEqual(eng.tasks["live_s"].pending_wakeup, ("ch_send_closed", "c"))

        nested_wl = {
            "tasks": [
                {
                    "id": "t",
                    "ops": [
                        {"op": "defer", "id": "outer", "ops": [{"op": "emit", "msg": "outer"}]},
                        {
                            "op": "defer",
                            "id": "reg",
                            "ops": [{"op": "defer", "id": "inner", "ops": [{"op": "emit", "msg": "inner"}]}],
                        },
                    ],
                }
            ]
        }
        res = run_with_invariants(self, nested_wl)
        self.assertEqual(res["tasks"]["t"]["defers_run"], ["reg", "inner", "outer"])
        self.assertEqual(res["tasks"]["t"]["emits"], ["inner", "outer"])

    def test_ch_recv_ready_wakeup_verified_before_cancel(self) -> None:
        eng = engine.RuntimeEngine(
            {
                "channels": {"c": {"capacity": 2}},
                "tasks": [
                    {"id": "r1", "ops": [{"op": "recv", "ch": "c"}]},
                    {"id": "r2", "ops": [{"op": "recv", "ch": "c"}]},
                    {"id": "r3", "ops": [{"op": "recv", "ch": "c"}]},
                    {"id": "s", "ops": [{"op": "send", "ch": "c", "value": "item"}]},
                ],
            }
        )
        for tick in range(4):
            eng.current_tick = tick
            tid = eng.ready_queue.popleft()
            eng._ready_set.discard(tid)
            eng._step_task(eng.tasks[tid])
            assert_invariants(self, eng)
        # Exactly at this point, r1 MUST hold pending_wakeup ("ch_recv", "c").
        self.assertEqual(eng.tasks["r1"].pending_wakeup, ("ch_recv", "c"))
        self.assertEqual(eng.channels["c"].pending_recv_wakeups, ["r1"])
        eng.current_tick = 4
        eng._close_channel("c", by="external")
        # Buffer still non-empty -> r2 and r3 MUST remain WAITING (no premature EOF).
        self.assertEqual(eng.tasks["r2"].state, engine.WAITING)
        self.assertEqual(eng.tasks["r3"].state, engine.WAITING)
        eng._cancel_task(eng.tasks["r1"])
        self.assertEqual(eng.tasks["r1"].state, engine.CANCELLED)
        self.assertEqual(eng.tasks["r2"].pending_wakeup, ("ch_recv", "c"))
        self.assertEqual(eng.tasks["r3"].state, engine.WAITING)
        assert_invariants(self, eng)
        # Drain remaining steps.
        while eng.ready_queue:
            eng.current_tick += 1
            tid = eng.ready_queue.popleft()
            eng._ready_set.discard(tid)
            eng._step_task(eng.tasks[tid])
            assert_invariants(self, eng)
        self.assertEqual(eng.tasks["r2"].received, ["item"])
        self.assertEqual(eng.tasks["r3"].eof_received, 1)

    def test_lifo_defers_resilient_to_errors_and_exit_state_rules(self) -> None:
        workload = {
            "tasks": [
                {
                    "id": "complete_with_defer_err",
                    "ops": [
                        {"op": "defer", "id": "d1", "ops": [{"op": "emit", "msg": "d1"}]},
                        {"op": "defer", "id": "d_empty", "ops": []},
                        {
                            "op": "defer",
                            "id": "d2",
                            "ops": [
                                {"op": "emit", "msg": "d2_before"},
                                {"op": "fail", "error": "DeferBoom"},
                                {"op": "emit", "msg": "d2_never"},
                            ],
                        },
                        {"op": "defer", "id": "d3", "ops": [{"op": "fail", "error": "DeferFirst"}]},
                    ],
                },
                {
                    "id": "fail_with_defer_err",
                    "ops": [
                        {"op": "defer", "id": "f1", "ops": [{"op": "emit", "msg": "f1"}]},
                        {"op": "defer", "id": "f2", "ops": [{"op": "fail", "error": "CleanupErr"}]},
                        {"op": "fail", "error": "BodyErr"},
                    ],
                },
                {
                    "id": "cancel_with_defer_err",
                    "ops": [
                        {"op": "defer", "id": "c1", "ops": [{"op": "emit", "msg": "c1"}]},
                        {"op": "defer", "id": "c2", "ops": [{"op": "fail", "error": "CancelCleanupErr"}]},
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "yield"},
                    ],
                },
            ],
            "events": [
                {"tick": 12, "action": "cancel_task", "task": "cancel_with_defer_err"},
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")

        t1 = res["tasks"]["complete_with_defer_err"]
        self.assertEqual(t1["defers_run"], ["d3", "d2", "d_empty", "d1"])
        self.assertEqual(t1["emits"], ["d2_before", "d1"])
        self.assertEqual(
            t1["cleanup_errors"],
            [
                {"defer_id": "d3", "error": "DeferFirst"},
                {"defer_id": "d2", "error": "DeferBoom"},
            ],
        )
        self.assertEqual(t1["state"], "FAILED")
        self.assertEqual(t1["error"], "DeferFirst")

        t2 = res["tasks"]["fail_with_defer_err"]
        self.assertEqual(t2["defers_run"], ["f2", "f1"])
        self.assertEqual(t2["emits"], ["f1"])
        self.assertEqual(t2["state"], "FAILED")
        self.assertEqual(t2["error"], "BodyErr")
        self.assertEqual(t2["cleanup_errors"], [{"defer_id": "f2", "error": "CleanupErr"}])

        t3 = res["tasks"]["cancel_with_defer_err"]
        self.assertEqual(t3["defers_run"], ["c2", "c1"])
        self.assertEqual(t3["emits"], ["c1"])
        self.assertEqual(t3["state"], "CANCELLED")
        self.assertEqual(t3["cleanup_errors"], [{"defer_id": "c2", "error": "CancelCleanupErr"}])

    def test_idempotent_cancel_on_terminal_and_cleaning_up_tasks(self) -> None:
        workload = {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {"id": "done_ok", "ops": [{"op": "emit", "msg": "ok"}]},
                {"id": "done_fail", "ops": [{"op": "fail", "error": "boom"}]},
                {"id": "h", "ops": [{"op": "acquire", "sem": "s"}, {"op": "yield"}, {"op": "yield"}, {"op": "yield"}, {"op": "release", "sem": "s"}]},
                {
                    "id": "cleaning_parked",
                    "ops": [
                        {
                            "op": "defer",
                            "id": "d_wait",
                            "ops": [
                                {"op": "acquire", "sem": "s"},
                                {"op": "emit", "msg": "cleanup_done"},
                                {"op": "release", "sem": "s"},
                            ],
                        },
                        {"op": "emit", "msg": "body_done"},
                    ],
                },
            ],
            "events": [
                {"tick": 10, "action": "cancel_task", "task": "done_ok"},
                {"tick": 10, "action": "cancel_task", "task": "done_fail"},
                {"tick": 10, "action": "cancel_task", "task": "cleaning_parked"},
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["done_ok"]["state"], "COMPLETED")
        self.assertEqual(res["tasks"]["done_fail"]["state"], "FAILED")
        self.assertEqual(res["tasks"]["done_fail"]["error"], "boom")
        self.assertEqual(res["tasks"]["cleaning_parked"]["state"], "COMPLETED")
        self.assertEqual(res["tasks"]["cleaning_parked"]["emits"], ["body_done", "cleanup_done"])
        self.assertEqual(res["tasks"]["cleaning_parked"]["defers_run"], ["d_wait"])

    def test_scope_closure_waits_for_cleanup_and_children(self) -> None:
        workload = {
            "scopes": {
                "root": {"parent": None},
                "mid": {"parent": "root"},
                "leaf": {"parent": "mid"},
            },
            "tasks": [
                {
                    "id": "watcher",
                    "scope": "root",
                    "ops": [{"op": "wait_scope", "scope": "mid"}, {"op": "emit", "msg": "mid_closed"}],
                },
                {
                    "id": "leaf_task",
                    "scope": "leaf",
                    "ops": [
                        {"op": "defer", "id": "ld", "ops": [{"op": "yield"}, {"op": "emit", "msg": "leaf_cleanup"}]},
                        {"op": "emit", "msg": "leaf_body"},
                    ],
                },
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        idx_leaf_cleanup = next(i for i, e in enumerate(res["trace"]) if e["event"] == "emit" and e["msg"] == "leaf_cleanup")
        idx_leaf_done = next(i for i, e in enumerate(res["trace"]) if e["event"] == "task_cancelled" or (e["event"] == "task_completed" and e["task"] == "leaf_task"))
        idx_leaf_closed = next(i for i, e in enumerate(res["trace"]) if e["event"] == "scope_closed" and e["scope"] == "leaf")
        idx_mid_closed = next(i for i, e in enumerate(res["trace"]) if e["event"] == "scope_closed" and e["scope"] == "mid")
        idx_watcher_emit = next(i for i, e in enumerate(res["trace"]) if e["event"] == "emit" and e["msg"] == "mid_closed")
        idx_root_closed = next(i for i, e in enumerate(res["trace"]) if e["event"] == "scope_closed" and e["scope"] == "root")
        self.assertLess(idx_leaf_cleanup, idx_leaf_done)
        self.assertLess(idx_leaf_done, idx_leaf_closed)
        self.assertLess(idx_leaf_closed, idx_mid_closed)
        self.assertLess(idx_mid_closed, idx_watcher_emit)
        self.assertLess(idx_watcher_emit, idx_root_closed)

    def test_cancel_wait_scope_descendant_cascades_and_waits_for_close(self) -> None:
        workload = {
            "scopes": {
                "root": {"parent": None},
                "child": {"parent": "root"},
                "grand": {"parent": "child"},
            },
            "tasks": [
                {
                    "id": "parent",
                    "scope": "root",
                    "ops": [
                        {"op": "defer", "id": "p_def", "ops": [{"op": "emit", "msg": "parent_cleanup"}]},
                        {"op": "wait_scope", "scope": "grand"},
                        {"op": "emit", "msg": "parent_never"},
                    ],
                },
                {
                    "id": "g_worker",
                    "scope": "grand",
                    "ops": [
                        {"op": "defer", "id": "g_def", "ops": [{"op": "yield"}, {"op": "emit", "msg": "grand_cleanup"}]},
                        {"op": "shield_enter"},
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "grand_never"},
                    ],
                },
            ],
            "events": [
                {"tick": 4, "action": "cancel_scope", "scope": "root"},
                {"tick": 5, "action": "cancel_scope", "scope": "child"},
                {"tick": 6, "action": "cancel_task", "task": "parent"},
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["parent"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["g_worker"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["parent"]["emits"], ["parent_cleanup"])
        self.assertEqual(res["tasks"]["g_worker"]["emits"], ["grand_cleanup"])
        idx_grand_closed = next(i for i, e in enumerate(res["trace"]) if e["event"] == "scope_closed" and e["scope"] == "grand")
        idx_parent_defer = next(i for i, e in enumerate(res["trace"]) if e["event"] == "defer_started" and e["task"] == "parent")
        idx_parent_cancelled = next(i for i, e in enumerate(res["trace"]) if e["event"] == "task_cancelled" and e["task"] == "parent")
        idx_root_closed = next(i for i, e in enumerate(res["trace"]) if e["event"] == "scope_closed" and e["scope"] == "root")
        self.assertLess(idx_grand_closed, idx_parent_defer)
        self.assertLess(idx_parent_defer, idx_parent_cancelled)
        self.assertLess(idx_parent_cancelled, idx_root_closed)

    def test_cancel_wait_scope_non_descendant_detaches_immediately(self) -> None:
        workload = {
            "scopes": {
                "root": {"parent": None},
                "sib1": {"parent": "root"},
                "sib2": {"parent": "root"},
            },
            "tasks": [
                {"id": "w", "scope": "sib1", "ops": [{"op": "wait_scope", "scope": "sib2"}, {"op": "emit", "msg": "never"}]},
                {"id": "s", "scope": "sib2", "ops": [{"op": "yield"}, {"op": "yield"}, {"op": "emit", "msg": "sib2_ok"}]},
            ],
            "events": [
                {"tick": 2, "action": "cancel_task", "task": "w"},
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["w"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["s"]["state"], "COMPLETED")
        self.assertEqual(res["tasks"]["s"]["emits"], ["sib2_ok"])
        self.assertFalse(res["scopes"]["sib2"]["cancelled"])

    def test_shielded_wait_scope_descendant_does_not_cascade(self) -> None:
        workload = {
            "scopes": {"root": {"parent": None}, "sub": {"parent": "root"}},
            "tasks": [
                {
                    "id": "parent",
                    "scope": "root",
                    "ops": [
                        {"op": "shield_enter"},
                        {"op": "wait_scope", "scope": "sub"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "never"},
                    ],
                },
                {
                    "id": "child",
                    "scope": "sub",
                    "ops": [{"op": "yield"}, {"op": "emit", "msg": "child_ok"}],
                },
            ],
            "events": [
                {"tick": 3, "action": "cancel_task", "task": "parent"},
            ],
        }
        res = run_with_invariants(self, workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["child"]["state"], "COMPLETED")
        self.assertEqual(res["tasks"]["child"]["emits"], ["child_ok"])
        self.assertFalse(res["scopes"]["sub"]["cancelled"])
        self.assertEqual(res["tasks"]["parent"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["parent"]["emits"], [])

    def test_deadlock_and_max_ticks_and_permit_not_held(self) -> None:
        deadlock_wl = {
            "semaphores": {"a": {"capacity": 1}, "b": {"capacity": 1}},
            "tasks": [
                {"id": "t1", "ops": [{"op": "acquire", "sem": "a"}, {"op": "acquire", "sem": "b"}]},
                {"id": "t2", "ops": [{"op": "acquire", "sem": "b"}, {"op": "acquire", "sem": "a"}]},
            ],
        }
        r_dl = run_with_invariants(self, deadlock_wl)
        self.assertEqual(r_dl["status"], "deadlock")
        self.assertEqual(r_dl["deadlocked_tasks"], ["t1", "t2"])

        short_wl = {"max_ticks": 1, "tasks": [{"id": "t", "ops": [{"op": "yield"}, {"op": "yield"}]}]}
        r_short = engine.run(short_wl)
        self.assertEqual(r_short["status"], "max_ticks_exceeded")

        pnh_wl = {"semaphores": {"a": {"capacity": 1}}, "tasks": [{"id": "t", "ops": [{"op": "release", "sem": "a"}]}]}
        r_pnh = run_with_invariants(self, pnh_wl)
        self.assertEqual(r_pnh["tasks"]["t"]["state"], "FAILED")
        self.assertEqual(r_pnh["tasks"]["t"]["error"], "PermitNotHeld:a")

    def test_randomized_stress_invariants(self) -> None:
        rng = random.Random(22575)
        for case_idx in range(40):
            scopes = {"root": {"parent": None}, "a": {"parent": "root"}, "b": {"parent": "a"}}
            scope_names = list(scopes.keys())
            sems = {"s1": {"capacity": rng.randint(1, 2)}, "s2": {"capacity": rng.randint(1, 2)}}
            chs = {"c1": {"capacity": rng.randint(1, 2)}, "c2": {"capacity": rng.randint(1, 2)}}
            tasks = []
            task_ids = [f"t{i}" for i in range(rng.randint(3, 6))]
            for tid in task_ids:
                sc = rng.choice(scope_names)
                ops: List[Dict[str, Any]] = []
                for _ in range(rng.randint(2, 7)):
                    choice = rng.choice(
                        ["yield", "emit", "acq_rel", "send", "recv", "shield", "defer", "wait_scope", "close_ch"]
                    )
                    if choice == "yield":
                        ops.append({"op": "yield"})
                    elif choice == "emit":
                        ops.append({"op": "emit", "msg": f"{tid}_{len(ops)}"})
                    elif choice == "acq_rel":
                        sname = rng.choice(["s1", "s2"])
                        ops.append({"op": "acquire", "sem": sname})
                        ops.append({"op": "defer", "id": f"rel_{len(ops)}", "ops": [{"op": "release", "sem": sname}]})
                    elif choice == "send":
                        ops.append({"op": "send", "ch": rng.choice(["c1", "c2"]), "value": f"v_{tid}_{len(ops)}"})
                    elif choice == "recv":
                        ops.append({"op": "recv", "ch": rng.choice(["c1", "c2"])})
                    elif choice == "shield":
                        ops.append({"op": "shield_enter"})
                        ops.append({"op": "yield"})
                        ops.append({"op": "shield_exit"})
                    elif choice == "defer":
                        dops = [{"op": "emit", "msg": f"d_{tid}_{len(ops)}"}]
                        if rng.random() < 0.3:
                            dops.append({"op": "fail", "error": "derr"})
                        ops.append({"op": "defer", "id": f"d_{len(ops)}", "ops": dops})
                    elif choice == "wait_scope" and sc == "root":
                        ops.append({"op": "wait_scope", "scope": rng.choice(["a", "b"])})
                    elif choice == "close_ch":
                        ops.append({"op": "close_channel", "ch": rng.choice(["c1", "c2"])})
                tasks.append({"id": tid, "scope": sc, "start_tick": rng.randint(0, 4), "ops": ops})
            events = []
            for _ in range(rng.randint(1, 6)):
                action = rng.choice(["cancel_task", "cancel_scope", "close_channel"])
                tick = rng.randint(0, 15)
                if action == "cancel_task":
                    events.append({"tick": tick, "action": action, "task": rng.choice(task_ids)})
                elif action == "cancel_scope":
                    events.append({"tick": tick, "action": action, "scope": rng.choice(scope_names)})
                else:
                    events.append({"tick": tick, "action": action, "ch": rng.choice(["c1", "c2"])})
            workload = {
                "max_ticks": 120,
                "semaphores": sems,
                "channels": chs,
                "scopes": scopes,
                "tasks": tasks,
                "events": events,
            }
            res = run_with_invariants(self, workload)
            self.assertIn(res["status"], {"ok", "deadlock", "max_ticks_exceeded"}, f"case {case_idx}")

    def test_cli_custom_workload_json(self) -> None:
        workload = {
            "semaphores": {"pool": {"capacity": 1}},
            "tasks": [
                {"id": "a", "ops": [{"op": "acquire", "sem": "pool"}, {"op": "defer", "id": "d", "ops": [{"op": "release", "sem": "pool"}]}]},
                {"id": "b", "ops": [{"op": "acquire", "sem": "pool"}, {"op": "emit", "msg": "got"}]},
            ],
        }
        with tempfile.NamedTemporaryFile("w", suffix=".json", dir=str(BASE_DIR), delete=False) as tf:
            json.dump(workload, tf)
            tmp_path = Path(tf.name)
        try:
            proc = subprocess.run(
                [sys.executable, str(BASE_DIR / "engine.py"), str(tmp_path)],
                capture_output=True,
                text=True,
                check=True,
            )
            data = json.loads(proc.stdout)
            self.assertEqual(data["status"], "ok")
            self.assertEqual(data["tasks"]["b"]["emits"], ["got"])
        finally:
            tmp_path.unlink(missing_ok=True)


if __name__ == "__main__":
    unittest.main()
