from __future__ import annotations

import copy
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SOL_DIR = Path(__file__).resolve().parent
if str(SOL_DIR) not in sys.path:
    sys.path.insert(0, str(SOL_DIR))

import engine  # noqa: E402


class SolutionRegressionTests(unittest.TestCase):
    def test_01_sem_cancel_vs_wakeup_forwards_permit(self) -> None:
        wl = {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {"id": "h", "ops": [{"op": "acquire", "sem": "s"}, {"op": "yield"}, {"op": "release", "sem": "s"}]},
                {"id": "w1", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w1"}, {"op": "release", "sem": "s"}]},
                {"id": "w2", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w2"}, {"op": "release", "sem": "s"}]},
                {"id": "c", "ops": [{"op": "yield"}, {"op": "yield"}, {"op": "cancel_task", "task": "w1"}]},
            ],
        }
        res = engine.run(wl)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["w1"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["w2"]["state"], "COMPLETED")
        self.assertEqual(res["tasks"]["w2"]["emits"], ["w2"])
        self.assertEqual(res["semaphores"]["s"]["available"], 1)
        self.assertEqual(res["semaphores"]["s"]["pending_handoffs"], [])

    def test_02_sem_multi_hop_handoff_chain(self) -> None:
        wl = {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {"id": "h", "ops": [{"op": "acquire", "sem": "s"}, {"op": "yield"}, {"op": "release", "sem": "s"}]},
                {"id": "w1", "ops": [{"op": "acquire", "sem": "s"}, {"op": "release", "sem": "s"}]},
                {"id": "w2", "ops": [{"op": "acquire", "sem": "s"}, {"op": "release", "sem": "s"}]},
                {"id": "w3", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w3_ok"}, {"op": "release", "sem": "s"}]},
            ],
            "events": [
                {"tick": 6, "action": "cancel_task", "task": "w1"},
                {"tick": 6, "action": "cancel_task", "task": "w2"},
            ],
        }
        res = engine.run(wl)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["w1"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["w2"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["w3"]["emits"], ["w3_ok"])
        self.assertEqual(res["semaphores"]["s"]["available"], 1)

    def test_03_ch_recv_cancel_vs_wakeup_handoff(self) -> None:
        wl = {
            "channels": {"ch": {"capacity": 1}},
            "tasks": [
                {"id": "r1", "ops": [{"op": "recv", "ch": "ch"}, {"op": "emit", "msg": "r1"}]},
                {"id": "r2", "ops": [{"op": "recv", "ch": "ch"}, {"op": "emit", "msg": "r2"}]},
                {"id": "s", "ops": [{"op": "yield"}, {"op": "send", "ch": "ch", "value": 42}]},
                {"id": "c", "ops": [{"op": "yield"}, {"op": "cancel_task", "task": "r1"}]},
            ],
        }
        res = engine.run(wl)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["r1"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["r2"]["received"], [42])
        self.assertEqual(res["channels"]["ch"]["buffer"], [])

    def test_04_ch_send_cancel_vs_wakeup_handoff(self) -> None:
        wl = {
            "channels": {"ch": {"capacity": 1}},
            "tasks": [
                {"id": "init", "ops": [{"op": "send", "ch": "ch", "value": "v0"}]},
                {"id": "s1", "ops": [{"op": "send", "ch": "ch", "value": "v1"}]},
                {"id": "s2", "ops": [{"op": "send", "ch": "ch", "value": "v2"}]},
                {"id": "r", "ops": [{"op": "yield"}, {"op": "recv", "ch": "ch"}, {"op": "yield"}, {"op": "recv", "ch": "ch"}]},
            ],
            "events": [{"tick": 5, "action": "cancel_task", "task": "s1"}],
        }
        res = engine.run(wl)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["s1"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["s2"]["state"], "COMPLETED")
        self.assertEqual(res["tasks"]["r"]["received"], ["v0", "v2"])

    def test_05_ghost_waiters_evicted_with_strict_fifo(self) -> None:
        wl = {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {"id": "h", "ops": [{"op": "acquire", "sem": "s"}, {"op": "yield"}, {"op": "yield"}, {"op": "release", "sem": "s"}]},
                {"id": "w1", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w1"}, {"op": "release", "sem": "s"}]},
                {"id": "w2", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w2"}, {"op": "release", "sem": "s"}]},
                {"id": "w3", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w3"}, {"op": "release", "sem": "s"}]},
                {"id": "w4", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w4"}, {"op": "release", "sem": "s"}]},
            ],
            "events": [
                {"tick": 5, "action": "cancel_task", "task": "w1"},
                {"tick": 5, "action": "cancel_task", "task": "w3"},
            ],
        }
        res = engine.run(wl)
        self.assertEqual(res["status"], "ok")
        emits = [e["msg"] for e in res["trace"] if e["event"] == "emit"]
        self.assertEqual(emits, ["w2", "w4"])
        self.assertEqual(res["semaphores"]["s"]["waiters"], [])

    def test_06_post_init_scheduled_cancel_closes_scope_immediately(self) -> None:
        wl = {
            "scopes": {"root": {"parent": None}, "late": {"parent": "root"}},
            "tasks": [
                {"id": "ctrl", "scope": "root", "ops": [{"op": "cancel_scope", "scope": "late"}, {"op": "wait_scope", "scope": "late"}, {"op": "emit", "msg": "done"}]},
                {"id": "future", "scope": "late", "start_tick": 50, "ops": [{"op": "emit", "msg": "bad"}]},
            ],
        }
        res = engine.run(wl)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["future"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["future"]["emits"], [])
        self.assertLess(res["scopes"]["late"]["closed_tick"], 5)

    def test_07_spawn_into_cancelled_open_scope_cancels_post_init(self) -> None:
        wl = {
            "scopes": {"root": {"parent": None}, "w": {"parent": "root"}},
            "tasks": [
                {
                    "id": "w0",
                    "scope": "w",
                    "ops": [
                        {"op": "defer", "id": "d", "ops": [{"op": "yield"}, {"op": "emit", "msg": "w0_clean"}]},
                        {"op": "yield"},
                    ],
                },
                {
                    "id": "sp",
                    "scope": "root",
                    "ops": [
                        {"op": "yield"},
                        {"op": "cancel_scope", "scope": "w"},
                        {"op": "spawn", "task": {"id": "late", "scope": "w", "ops": [{"op": "emit", "msg": "bad"}]}},
                        {"op": "wait_scope", "scope": "w"},
                    ],
                },
            ],
        }
        res = engine.run(wl)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["late"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["late"]["emits"], [])

    def test_08_nested_shields_preserve_depth_and_redeliver_cancel(self) -> None:
        wl = {
            "tasks": [
                {
                    "id": "t",
                    "ops": [
                        {"op": "shield_enter"},
                        {"op": "shield_enter"},
                        {"op": "emit", "msg": "d2"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "d1"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "d0_bad"},
                    ],
                }
            ],
            "events": [{"tick": 2, "action": "cancel_task", "task": "t"}],
        }
        res = engine.run(wl)
        self.assertEqual(res["tasks"]["t"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["t"]["emits"], ["d2", "d1"])
        self.assertEqual(res["tasks"]["t"]["shield_depth"], 0)

    def test_09_shielded_parked_waiter_completes_shield_before_cancel(self) -> None:
        wl = {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {"id": "h", "ops": [{"op": "acquire", "sem": "s"}, {"op": "yield"}, {"op": "yield"}, {"op": "release", "sem": "s"}]},
                {
                    "id": "sw",
                    "ops": [
                        {"op": "shield_enter"},
                        {"op": "acquire", "sem": "s"},
                        {"op": "defer", "id": "rel", "ops": [{"op": "release", "sem": "s"}]},
                        {"op": "emit", "msg": "inside"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "outside_bad"},
                    ],
                },
            ],
            "events": [{"tick": 4, "action": "cancel_task", "task": "sw"}],
        }
        res = engine.run(wl)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["sw"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["sw"]["emits"], ["inside"])
        self.assertEqual(res["semaphores"]["s"]["available"], 1)

    def test_10_lifo_defer_order_and_exception_resilience(self) -> None:
        wl = {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {
                    "id": "t",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "defer", "id": "d1", "ops": [{"op": "release", "sem": "s"}, {"op": "emit", "msg": "c1"}]},
                        {"op": "defer", "id": "d2", "ops": [{"op": "fail", "error": "boom"}]},
                        {"op": "defer", "id": "d3", "ops": [{"op": "emit", "msg": "c3"}]},
                        {"op": "yield"},
                    ],
                }
            ],
            "events": [{"tick": 4, "action": "cancel_task", "task": "t"}],
        }
        res = engine.run(wl)
        self.assertEqual(res["tasks"]["t"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["t"]["defers_run"], ["d3", "d2", "d1"])
        self.assertEqual(res["tasks"]["t"]["emits"], ["c3", "c1"])
        self.assertEqual(res["tasks"]["t"]["cleanup_errors"], [{"defer_id": "d2", "error": "boom"}])
        self.assertEqual(res["semaphores"]["s"]["available"], 1)

    def test_11_normal_exit_with_failing_defer_marks_failed(self) -> None:
        wl = {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {
                    "id": "t",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "defer", "id": "d1", "ops": [{"op": "release", "sem": "s"}]},
                        {"op": "defer", "id": "d2", "ops": [{"op": "fail", "error": "disk_full"}]},
                        {"op": "emit", "msg": "body_ok"},
                    ],
                }
            ],
        }
        res = engine.run(wl)
        self.assertEqual(res["tasks"]["t"]["state"], "FAILED")
        self.assertEqual(res["tasks"]["t"]["error"], "disk_full")
        self.assertEqual(res["tasks"]["t"]["defers_run"], ["d2", "d1"])
        self.assertEqual(res["semaphores"]["s"]["available"], 1)

    def test_12_nested_scopes_wait_for_descendant_cleanup(self) -> None:
        wl = {
            "semaphores": {"s": {"capacity": 1}},
            "scopes": {"root": {"parent": None}, "mid": {"parent": "root"}, "leaf": {"parent": "mid"}},
            "tasks": [
                {"id": "p", "scope": "root", "ops": [{"op": "wait_scope", "scope": "mid"}, {"op": "emit", "msg": "p_after"}]},
                {"id": "m", "scope": "mid", "ops": [{"op": "emit", "msg": "m_done"}]},
                {
                    "id": "l",
                    "scope": "leaf",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "defer", "id": "l_d", "ops": [{"op": "yield"}, {"op": "release", "sem": "s"}, {"op": "emit", "msg": "l_clean"}]},
                        {"op": "yield"},
                    ],
                },
            ],
            "events": [{"tick": 5, "action": "cancel_scope", "scope": "mid"}],
        }
        res = engine.run(wl)
        emits = [e["msg"] for e in res["trace"] if e["event"] == "emit"]
        self.assertLess(emits.index("l_clean"), emits.index("p_after"))
        self.assertLessEqual(res["scopes"]["leaf"]["closed_tick"], res["scopes"]["mid"]["closed_tick"])
        self.assertLessEqual(res["scopes"]["mid"]["closed_tick"], res["scopes"]["root"]["closed_tick"])

    def test_13_cancel_parent_on_descendant_wait_scope_cascades(self) -> None:
        wl = {
            "scopes": {"root": {"parent": None}, "child": {"parent": "root"}},
            "tasks": [
                {
                    "id": "parent",
                    "scope": "root",
                    "ops": [
                        {"op": "defer", "id": "p_d", "ops": [{"op": "emit", "msg": "p_clean"}]},
                        {"op": "wait_scope", "scope": "child"},
                        {"op": "emit", "msg": "p_never"},
                    ],
                },
                {
                    "id": "worker",
                    "scope": "child",
                    "ops": [
                        {"op": "defer", "id": "w_d", "ops": [{"op": "yield"}, {"op": "emit", "msg": "w_clean"}]},
                        {"op": "yield"},
                        {"op": "yield"},
                    ],
                },
            ],
            "events": [{"tick": 4, "action": "cancel_task", "task": "parent"}],
        }
        res = engine.run(wl)
        self.assertEqual(res["tasks"]["parent"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["worker"]["state"], "CANCELLED")
        emits = [e["msg"] for e in res["trace"] if e["event"] == "emit"]
        self.assertEqual(emits, ["w_clean", "p_clean"])

    def test_14_double_cancel_terminal_and_cleaning_tasks_idempotent(self) -> None:
        wl = {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {"id": "done", "ops": [{"op": "emit", "msg": "ok"}]},
                {
                    "id": "cleaning",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "defer", "id": "d", "ops": [{"op": "yield"}, {"op": "release", "sem": "s"}]},
                        {"op": "yield"},
                        {"op": "yield"},
                    ],
                },
            ],
            "events": [
                {"tick": 3, "action": "cancel_task", "task": "done"},
                {"tick": 3, "action": "cancel_task", "task": "cleaning"},
                {"tick": 4, "action": "cancel_task", "task": "cleaning"},
                {"tick": 4, "action": "cancel_scope", "scope": "root"},
            ],
        }
        res = engine.run(wl)
        self.assertEqual(res["tasks"]["done"]["state"], "COMPLETED")
        self.assertEqual(res["tasks"]["cleaning"]["state"], "CANCELLED")
        self.assertEqual(res["semaphores"]["s"]["available"], 1)
        term_events = [e for e in res["trace"] if e["event"] in ("task_completed", "task_cancelled", "task_failed")]
        self.assertEqual(len(term_events), 2)

    def test_15_close_channel_with_pending_recv_cancel_delivers_item_to_next(self) -> None:
        wl = {
            "channels": {"ch": {"capacity": 1}},
            "tasks": [
                {"id": "r1", "ops": [{"op": "recv", "ch": "ch"}]},
                {"id": "r2", "ops": [{"op": "recv", "ch": "ch"}]},
                {"id": "p", "start_tick": 2, "ops": [{"op": "send", "ch": "ch", "value": "gold"}]},
            ],
            "events": [
                {"tick": 3, "action": "close_channel", "ch": "ch"},
                {"tick": 3, "action": "cancel_task", "task": "r1"},
            ],
        }
        res = engine.run(wl)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["r1"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["r2"]["received"], ["gold"])
        self.assertEqual(res["tasks"]["r2"]["eof_received"], 0)

    def test_16_close_channel_does_not_resurrect_cancelled_waiters(self) -> None:
        wl = {
            "channels": {"ch": {"capacity": 1}},
            "tasks": [
                {"id": "r1", "ops": [{"op": "recv", "ch": "ch"}]},
                {"id": "r2", "ops": [{"op": "recv", "ch": "ch"}, {"op": "emit", "msg": "bad"}]},
                {"id": "r3", "ops": [{"op": "recv", "ch": "ch"}]},
            ],
            "events": [
                {"tick": 4, "action": "cancel_task", "task": "r2"},
                {"tick": 5, "action": "close_channel", "ch": "ch"},
            ],
        }
        res = engine.run(wl)
        self.assertEqual(res["tasks"]["r2"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["r2"]["eof_received"], 0)
        self.assertEqual(res["tasks"]["r1"]["eof_received"], 1)
        self.assertEqual(res["tasks"]["r3"]["eof_received"], 1)

    def test_17_determinism_across_repeated_runs(self) -> None:
        wl = {
            "semaphores": {"s": {"capacity": 1}},
            "channels": {"c": {"capacity": 1}},
            "tasks": [
                {"id": "t1", "ops": [{"op": "acquire", "sem": "s"}, {"op": "send", "ch": "c", "value": 1}, {"op": "release", "sem": "s"}]},
                {"id": "t2", "ops": [{"op": "acquire", "sem": "s"}, {"op": "recv", "ch": "c"}, {"op": "release", "sem": "s"}]},
            ],
        }
        r1 = engine.run(copy.deepcopy(wl))
        r2 = engine.run(copy.deepcopy(wl))
        self.assertEqual(json.dumps(r1, sort_keys=True), json.dumps(r2, sort_keys=True))

    def test_18_cli_entrypoint_json_roundtrip(self) -> None:
        wl = {"tasks": [{"id": "cli_t", "ops": [{"op": "emit", "msg": "cli_ok"}]}]}
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "wl.json"
            p.write_text(json.dumps(wl), encoding="utf-8")
            proc = subprocess.run(
                [sys.executable, str(SOL_DIR / "engine.py"), str(p)],
                capture_output=True,
                text=True,
                check=True,
            )
            out = json.loads(proc.stdout)
            self.assertEqual(out["status"], "ok")
            self.assertEqual(out["tasks"]["cli_t"]["emits"], ["cli_ok"])


if __name__ == "__main__":
    unittest.main()
