from __future__ import annotations

import json
import subprocess
import sys
import unittest
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

import engine  # noqa: E402


class BaseRuntimeTests(unittest.TestCase):
    def test_round_robin_yield_and_emit(self) -> None:
        workload = {
            "tasks": [
                {
                    "id": "a",
                    "ops": [
                        {"op": "emit", "msg": "a1"},
                        {"op": "yield"},
                        {"op": "emit", "msg": "a2"},
                    ],
                },
                {
                    "id": "b",
                    "ops": [
                        {"op": "emit", "msg": "b1"},
                        {"op": "yield"},
                        {"op": "emit", "msg": "b2"},
                    ],
                },
            ]
        }
        res = engine.run(workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["a"]["state"], "COMPLETED")
        self.assertEqual(res["tasks"]["b"]["state"], "COMPLETED")
        emits = [
            (e["task"], e["msg"]) for e in res["trace"] if e["event"] == "emit"
        ]
        self.assertEqual(emits, [("a", "a1"), ("b", "b1"), ("a", "a2"), ("b", "b2")])

    def test_semaphore_basic_contention(self) -> None:
        workload = {
            "semaphores": {"db": {"capacity": 1}},
            "tasks": [
                {
                    "id": "t1",
                    "ops": [
                        {"op": "acquire", "sem": "db"},
                        {"op": "emit", "msg": "t1_in"},
                        {"op": "release", "sem": "db"},
                    ],
                },
                {
                    "id": "t2",
                    "ops": [
                        {"op": "acquire", "sem": "db"},
                        {"op": "emit", "msg": "t2_in"},
                        {"op": "release", "sem": "db"},
                    ],
                },
            ],
        }
        res = engine.run(workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["semaphores"]["db"]["available"], 1)
        self.assertEqual(res["semaphores"]["db"]["holders"], {})
        self.assertEqual(res["semaphores"]["db"]["waiters"], [])
        self.assertEqual(res["tasks"]["t1"]["state"], "COMPLETED")
        self.assertEqual(res["tasks"]["t2"]["state"], "COMPLETED")

    def test_bounded_channel_fifo_backpressure(self) -> None:
        workload = {
            "channels": {"q": {"capacity": 1}},
            "tasks": [
                {
                    "id": "producer",
                    "ops": [
                        {"op": "send", "ch": "q", "value": "m1"},
                        {"op": "send", "ch": "q", "value": "m2"},
                        {"op": "send", "ch": "q", "value": "m3"},
                    ],
                },
                {
                    "id": "consumer",
                    "ops": [
                        {"op": "recv", "ch": "q"},
                        {"op": "recv", "ch": "q"},
                        {"op": "recv", "ch": "q"},
                    ],
                },
            ],
        }
        res = engine.run(workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["consumer"]["received"], ["m1", "m2", "m3"])
        self.assertEqual(res["channels"]["q"]["buffer"], [])
        self.assertEqual(res["channels"]["q"]["sent_count"], 3)
        self.assertEqual(res["channels"]["q"]["recv_count"], 3)

    def test_single_defer_on_normal_and_cancel(self) -> None:
        workload = {
            "semaphores": {"s": {"capacity": 2}},
            "tasks": [
                {
                    "id": "normal",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "defer", "id": "d_norm", "ops": [{"op": "release", "sem": "s"}]},
                        {"op": "emit", "msg": "work"},
                    ],
                },
                {
                    "id": "victim",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "defer", "id": "d_vic", "ops": [{"op": "release", "sem": "s"}]},
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "emit", "msg": "never"},
                    ],
                },
            ],
            "events": [
                {"tick": 5, "action": "cancel_task", "task": "victim"},
            ],
        }
        res = engine.run(workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["normal"]["state"], "COMPLETED")
        self.assertEqual(res["tasks"]["normal"]["defers_run"], ["d_norm"])
        self.assertEqual(res["tasks"]["victim"]["state"], "CANCELLED")
        self.assertEqual(res["tasks"]["victim"]["defers_run"], ["d_vic"])
        self.assertEqual(res["tasks"]["victim"]["emits"], [])
        self.assertEqual(res["semaphores"]["s"]["available"], 2)

    def test_basic_shield_without_cancellation(self) -> None:
        workload = {
            "tasks": [
                {
                    "id": "t1",
                    "ops": [
                        {"op": "shield_enter"},
                        {"op": "emit", "msg": "inside"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "outside"},
                    ],
                }
            ]
        }
        res = engine.run(workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["t1"]["state"], "COMPLETED")
        self.assertEqual(res["tasks"]["t1"]["emits"], ["inside", "outside"])
        self.assertEqual(res["tasks"]["t1"]["shield_depth"], 0)

    def test_wait_scope_normal_completion(self) -> None:
        workload = {
            "scopes": {
                "root": {"parent": None},
                "workers": {"parent": "root"},
            },
            "tasks": [
                {
                    "id": "parent",
                    "scope": "root",
                    "ops": [
                        {"op": "wait_scope", "scope": "workers"},
                        {"op": "emit", "msg": "after_workers"},
                    ],
                },
                {
                    "id": "child",
                    "scope": "workers",
                    "ops": [
                        {"op": "yield"},
                        {"op": "emit", "msg": "child_done"},
                    ],
                },
            ],
        }
        res = engine.run(workload)
        self.assertEqual(res["status"], "ok")
        self.assertTrue(res["scopes"]["workers"]["closed"])
        self.assertTrue(res["scopes"]["root"]["closed"])
        emits = [e["msg"] for e in res["trace"] if e["event"] == "emit"]
        self.assertEqual(emits, ["child_done", "after_workers"])

    def test_close_channel_drain_and_eof(self) -> None:
        workload = {
            "channels": {"ch": {"capacity": 2}},
            "tasks": [
                {
                    "id": "sender",
                    "ops": [
                        {"op": "send", "ch": "ch", "value": "payload"},
                        {"op": "close_channel", "ch": "ch"},
                    ],
                },
                {
                    "id": "receiver",
                    "start_tick": 3,
                    "ops": [
                        {"op": "recv", "ch": "ch"},
                        {"op": "recv", "ch": "ch"},
                    ],
                },
            ],
        }
        res = engine.run(workload)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["tasks"]["receiver"]["received"], ["payload"])
        self.assertEqual(res["tasks"]["receiver"]["eof_received"], 1)
        self.assertTrue(res["channels"]["ch"]["closed"])

    def test_cli_runs_sample_json(self) -> None:
        proc = subprocess.run(
            [sys.executable, str(BASE_DIR / "engine.py"), str(BASE_DIR / "sample.json")],
            capture_output=True,
            text=True,
            check=True,
        )
        data = json.loads(proc.stdout)
        self.assertEqual(data["status"], "ok")
        self.assertEqual(data["tasks"]["worker"]["received"], ["job-1"])
        self.assertEqual(data["tasks"]["coordinator"]["emits"], ["coordinator_done"])
        self.assertEqual(data["semaphores"]["pool"]["available"], 1)


if __name__ == "__main__":
    unittest.main()
