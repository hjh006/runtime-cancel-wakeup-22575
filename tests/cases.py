from __future__ import annotations

"""42 deterministic hidden test cases across core (16), edge (20), and legacy (6)."""

from typing import Any, Dict, List


def build_cases() -> List[Dict[str, Any]]:
    cases: List[Dict[str, Any]] = []

    def add(case_id: str, category: str, description: str, workload: Dict[str, Any]) -> None:
        cases.append(
            {
                "id": case_id,
                "category": category,
                "description": description,
                "workload": workload,
            }
        )

    # =========================================================================
    # CORE (16 cases)
    # =========================================================================

    # 1. Semaphore cancel-vs-wakeup handoff race
    add(
        "core_01_sem_cancel_vs_wakeup_handoff",
        "core",
        "Woken semaphore waiter cancelled before resuming must forward permit to next live waiter.",
        {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {
                    "id": "holder",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "yield"},
                        {"op": "release", "sem": "s"},
                    ],
                },
                {
                    "id": "w1",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "emit", "msg": "w1_got_it"},
                        {"op": "release", "sem": "s"},
                    ],
                },
                {
                    "id": "w2",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "emit", "msg": "w2_got_it"},
                        {"op": "release", "sem": "s"},
                    ],
                },
                {
                    "id": "canceller",
                    "ops": [
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "cancel_task", "task": "w1"},
                    ],
                },
            ],
        },
    )

    # 2. Bounded channel recv cancel-vs-wakeup handoff race
    add(
        "core_02_ch_recv_cancel_vs_wakeup_handoff",
        "core",
        "Woken channel receiver cancelled before resuming must forward buffered item wakeup to next live receiver.",
        {
            "channels": {"ch": {"capacity": 1}},
            "tasks": [
                {
                    "id": "r1",
                    "ops": [
                        {"op": "recv", "ch": "ch"},
                        {"op": "emit", "msg": "r1_done"},
                    ],
                },
                {
                    "id": "r2",
                    "ops": [
                        {"op": "recv", "ch": "ch"},
                        {"op": "emit", "msg": "r2_done"},
                    ],
                },
                {
                    "id": "sender",
                    "ops": [
                        {"op": "yield"},
                        {"op": "send", "ch": "ch", "value": "payload_1"},
                    ],
                },
                {
                    "id": "canceller",
                    "ops": [
                        {"op": "yield"},
                        {"op": "cancel_task", "task": "r1"},
                    ],
                },
            ],
        },
    )

    # 3. Bounded channel send cancel-vs-wakeup handoff race
    add(
        "core_03_ch_send_cancel_vs_wakeup_handoff",
        "core",
        "Woken channel sender cancelled before resuming must forward free send slot to next live sender.",
        {
            "channels": {"ch": {"capacity": 1}},
            "tasks": [
                {
                    "id": "prime",
                    "ops": [{"op": "send", "ch": "ch", "value": "m0"}],
                },
                {
                    "id": "s1",
                    "ops": [
                        {"op": "send", "ch": "ch", "value": "m1"},
                        {"op": "emit", "msg": "s1_sent"},
                    ],
                },
                {
                    "id": "s2",
                    "ops": [
                        {"op": "send", "ch": "ch", "value": "m2"},
                        {"op": "emit", "msg": "s2_sent"},
                    ],
                },
                {
                    "id": "reader",
                    "ops": [
                        {"op": "yield"},
                        {"op": "recv", "ch": "ch"},
                        {"op": "yield"},
                        {"op": "recv", "ch": "ch"},
                    ],
                },
            ],
            "events": [
                {"tick": 5, "action": "cancel_task", "task": "s1"},
            ],
        },
    )

    # 4. Semaphore stale ghost waiter removal
    add(
        "core_04_sem_stale_ghost_waiter",
        "core",
        "Cancelling a parked semaphore waiter must remove it cleanly so release wakes the next live waiter.",
        {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {
                    "id": "holder",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "release", "sem": "s"},
                    ],
                },
                {
                    "id": "ghost",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "emit", "msg": "ghost_should_not_run"},
                        {"op": "release", "sem": "s"},
                    ],
                },
                {
                    "id": "live",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "emit", "msg": "live_acquired"},
                        {"op": "release", "sem": "s"},
                    ],
                },
            ],
            "events": [
                {"tick": 4, "action": "cancel_task", "task": "ghost"},
            ],
        },
    )

    # 5. Channel recv stale ghost waiter removal
    add(
        "core_05_ch_recv_stale_ghost_waiter",
        "core",
        "Cancelling a parked channel receiver must remove it cleanly so send wakes the next live receiver.",
        {
            "channels": {"ch": {"capacity": 1}},
            "tasks": [
                {
                    "id": "r_ghost",
                    "ops": [
                        {"op": "recv", "ch": "ch"},
                        {"op": "emit", "msg": "bad"},
                    ],
                },
                {
                    "id": "r_live",
                    "ops": [
                        {"op": "recv", "ch": "ch"},
                        {"op": "emit", "msg": "good"},
                    ],
                },
                {
                    "id": "sender",
                    "start_tick": 4,
                    "ops": [{"op": "send", "ch": "ch", "value": "ok_msg"}],
                },
            ],
            "events": [
                {"tick": 3, "action": "cancel_task", "task": "r_ghost"},
            ],
        },
    )

    # 6. Channel send stale ghost waiter removal
    add(
        "core_06_ch_send_stale_ghost_waiter",
        "core",
        "Cancelling a parked channel sender must remove it cleanly so recv wakes the next live sender.",
        {
            "channels": {"ch": {"capacity": 1}},
            "tasks": [
                {"id": "filler", "ops": [{"op": "send", "ch": "ch", "value": "v0"}]},
                {
                    "id": "s_ghost",
                    "ops": [
                        {"op": "send", "ch": "ch", "value": "v_bad"},
                        {"op": "emit", "msg": "bad"},
                    ],
                },
                {
                    "id": "s_live",
                    "ops": [
                        {"op": "send", "ch": "ch", "value": "v_good"},
                        {"op": "emit", "msg": "good"},
                    ],
                },
                {
                    "id": "consumer",
                    "start_tick": 5,
                    "ops": [
                        {"op": "recv", "ch": "ch"},
                        {"op": "recv", "ch": "ch"},
                    ],
                },
            ],
            "events": [
                {"tick": 4, "action": "cancel_task", "task": "s_ghost"},
            ],
        },
    )

    # 7. Post-init pre-start READY cancellation at tick 0
    add(
        "core_07_post_init_ready_pre_start_cancel",
        "core",
        "Task cancelled at tick 0 after init before its first step must never run any op.",
        {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {
                    "id": "t_cancelled",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "emit", "msg": "must_not_run"},
                        {"op": "release", "sem": "s"},
                    ],
                },
                {
                    "id": "t_healthy",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "emit", "msg": "healthy_ran"},
                        {"op": "release", "sem": "s"},
                    ],
                },
            ],
            "events": [
                {"tick": 0, "action": "cancel_task", "task": "t_cancelled"},
            ],
        },
    )

    # 8. Post-init SCHEDULED cancellation before start_tick
    add(
        "core_08_post_init_scheduled_cancel",
        "core",
        "Cancelling a scope with SCHEDULED tasks must cancel them immediately before their start_tick.",
        {
            "scopes": {
                "root": {"parent": None},
                "batch": {"parent": "root"},
            },
            "tasks": [
                {
                    "id": "controller",
                    "scope": "root",
                    "ops": [
                        {"op": "yield"},
                        {"op": "cancel_scope", "scope": "batch"},
                        {"op": "wait_scope", "scope": "batch"},
                        {"op": "emit", "msg": "batch_closed_early"},
                    ],
                },
                {
                    "id": "delayed",
                    "scope": "batch",
                    "start_tick": 20,
                    "ops": [
                        {"op": "emit", "msg": "must_never_activate"},
                    ],
                },
            ],
        },
    )

    # 9. Shield defers outer cancellation and re-delivers on shield_exit
    add(
        "core_09_shield_defers_outer_cancel",
        "core",
        "Outer cancellation arriving inside a shield must stay pending and trigger upon shield_exit.",
        {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {
                    "id": "worker",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "defer", "id": "rel_s", "ops": [{"op": "release", "sem": "s"}]},
                        {"op": "shield_enter"},
                        {"op": "emit", "msg": "in_shield_1"},
                        {"op": "emit", "msg": "in_shield_2"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "after_shield_never"},
                    ],
                }
            ],
            "events": [
                {"tick": 4, "action": "cancel_task", "task": "worker"},
            ],
        },
    )

    # 10. Nested shield inner exit stays protected
    add(
        "core_10_nested_shield_inner_exit_stays_protected",
        "core",
        "Exiting an inner shield must keep shield_depth > 0 so outer shield remains protected until outer shield_exit.",
        {
            "tasks": [
                {
                    "id": "worker",
                    "ops": [
                        {"op": "shield_enter"},
                        {"op": "shield_enter"},
                        {"op": "emit", "msg": "depth_2"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "depth_1_still_protected"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "depth_0_must_not_run"},
                    ],
                }
            ],
            "events": [
                {"tick": 2, "action": "cancel_task", "task": "worker"},
                {"tick": 4, "action": "cancel_task", "task": "worker"},
            ],
        },
    )

    # 11. Strict LIFO defer order
    add(
        "core_11_defer_strict_lifo_order",
        "core",
        "Multiple registered defers must run in strict LIFO order upon cancellation.",
        {
            "tasks": [
                {
                    "id": "t",
                    "ops": [
                        {"op": "defer", "id": "d1", "ops": [{"op": "emit", "msg": "clean_1"}]},
                        {"op": "defer", "id": "d2", "ops": [{"op": "emit", "msg": "clean_2"}]},
                        {"op": "defer", "id": "d3", "ops": [{"op": "emit", "msg": "clean_3"}]},
                        {"op": "yield"},
                        {"op": "emit", "msg": "never"},
                    ],
                }
            ],
            "events": [
                {"tick": 4, "action": "cancel_task", "task": "t"},
            ],
        },
    )

    # 12. Exception in one defer must still run remaining defers
    add(
        "core_12_defer_exception_continues_remaining",
        "core",
        "Failure inside a later defer must be recorded while still executing all earlier defers in LIFO order.",
        {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {
                    "id": "t",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "defer", "id": "d_release", "ops": [{"op": "release", "sem": "s"}]},
                        {"op": "defer", "id": "d_boom", "ops": [{"op": "fail", "error": "boom_cleanup"}]},
                        {"op": "yield"},
                        {"op": "emit", "msg": "never"},
                    ],
                }
            ],
            "events": [
                {"tick": 4, "action": "cancel_task", "task": "t"},
            ],
        },
    )

    # 13. No premature scope exit during child shielded cleanup
    add(
        "core_13_no_premature_scope_exit_during_cleanup",
        "core",
        "Parent waiting on wait_scope must not unblock until cancelled child finishes multi-step defer cleanup.",
        {
            "semaphores": {"s": {"capacity": 1}},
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
                        {"op": "acquire", "sem": "s"},
                        {"op": "emit", "msg": "parent_after_cleanup"},
                        {"op": "release", "sem": "s"},
                    ],
                },
                {
                    "id": "child",
                    "scope": "workers",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {
                            "op": "defer",
                            "id": "child_cleanup",
                            "ops": [
                                {"op": "emit", "msg": "cleanup_step_1"},
                                {"op": "yield"},
                                {"op": "release", "sem": "s"},
                                {"op": "emit", "msg": "cleanup_step_2"},
                            ],
                        },
                        {"op": "yield"},
                        {"op": "emit", "msg": "never"},
                    ],
                },
            ],
            "events": [
                {"tick": 4, "action": "cancel_scope", "scope": "workers"},
            ],
        },
    )

    # 14. Double-cancel on already completed task is idempotent
    add(
        "core_14_double_cancel_completed_task_idempotent",
        "core",
        "Cancelling an already COMPLETED task must be a strict no-op with zero duplicate terminal events.",
        {
            "tasks": [
                {
                    "id": "fast",
                    "ops": [{"op": "emit", "msg": "done"}],
                }
            ],
            "events": [
                {"tick": 3, "action": "cancel_task", "task": "fast"},
                {"tick": 4, "action": "cancel_scope", "scope": "root"},
            ],
        },
    )

    # 15. Double-cancel during CLEANING_UP must not abort cleanup or leak permits
    add(
        "core_15_double_cancel_during_cleanup_no_permit_leak",
        "core",
        "Repeated cancellations while a task is in CLEANING_UP must not abort defers or leak held permits.",
        {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {
                    "id": "t",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {
                            "op": "defer",
                            "id": "d_rel",
                            "ops": [
                                {"op": "emit", "msg": "releasing_1"},
                                {"op": "yield"},
                                {"op": "release", "sem": "s"},
                                {"op": "emit", "msg": "releasing_2"},
                            ],
                        },
                        {"op": "yield"},
                        {"op": "emit", "msg": "never"},
                    ],
                }
            ],
            "events": [
                {"tick": 3, "action": "cancel_task", "task": "t"},
                {"tick": 4, "action": "cancel_task", "task": "t"},
                {"tick": 5, "action": "cancel_scope", "scope": "root"},
            ],
        },
    )

    # 16. Broadcast close_channel must skip cancelled waiters and not resurrect them
    add(
        "core_16_close_channel_broadcast_skips_cancelled_waiters",
        "core",
        "close_channel broadcast wakeup must wake only live waiters and never resurrect cancelled tasks.",
        {
            "channels": {"ch": {"capacity": 1}},
            "tasks": [
                {"id": "r1", "ops": [{"op": "recv", "ch": "ch"}, {"op": "emit", "msg": "r1_eof"}]},
                {"id": "r2", "ops": [{"op": "recv", "ch": "ch"}, {"op": "emit", "msg": "r2_bad"}]},
                {"id": "r3", "ops": [{"op": "recv", "ch": "ch"}, {"op": "emit", "msg": "r3_eof"}]},
            ],
            "events": [
                {"tick": 4, "action": "cancel_task", "task": "r2"},
                {"tick": 5, "action": "close_channel", "ch": "ch"},
            ],
        },
    )

    # =========================================================================
    # EDGE (20 cases)
    # =========================================================================

    # 17. 3-hop semaphore cancel-vs-wakeup handoff chain
    add(
        "edge_01_sem_three_hop_cancel_handoff_chain",
        "edge",
        "Permit handoff must propagate cleanly across 3 consecutively cancelled woken waiters to w4.",
        {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {
                    "id": "holder",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "yield"},
                        {"op": "release", "sem": "s"},
                    ],
                },
                {"id": "w1", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w1"}, {"op": "release", "sem": "s"}]},
                {"id": "w2", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w2"}, {"op": "release", "sem": "s"}]},
                {"id": "w3", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w3"}, {"op": "release", "sem": "s"}]},
                {"id": "w4", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w4_wins"}, {"op": "release", "sem": "s"}]},
            ],
            "events": [
                {"tick": 7, "action": "cancel_task", "task": "w1"},
                {"tick": 7, "action": "cancel_task", "task": "w2"},
                {"tick": 7, "action": "cancel_task", "task": "w3"},
            ],
        },
    )

    # 18. 3-hop channel recv cancel-vs-wakeup handoff chain
    add(
        "edge_02_ch_recv_three_hop_cancel_handoff_chain",
        "edge",
        "Buffered channel message must forward across 3 consecutively cancelled woken receivers to r4.",
        {
            "channels": {"ch": {"capacity": 2}},
            "tasks": [
                {"id": "r1", "ops": [{"op": "recv", "ch": "ch"}, {"op": "emit", "msg": "r1"}]},
                {"id": "r2", "ops": [{"op": "recv", "ch": "ch"}, {"op": "emit", "msg": "r2"}]},
                {"id": "r3", "ops": [{"op": "recv", "ch": "ch"}, {"op": "emit", "msg": "r3"}]},
                {"id": "r4", "ops": [{"op": "recv", "ch": "ch"}, {"op": "emit", "msg": "r4_got"}]},
                {"id": "s", "start_tick": 5, "ops": [{"op": "send", "ch": "ch", "value": "alpha"}]},
            ],
            "events": [
                {"tick": 6, "action": "cancel_task", "task": "r1"},
                {"tick": 6, "action": "cancel_task", "task": "r2"},
                {"tick": 6, "action": "cancel_task", "task": "r3"},
            ],
        },
    )

    # 19. 3-hop channel send cancel-vs-wakeup handoff chain
    add(
        "edge_03_ch_send_three_hop_cancel_handoff_chain",
        "edge",
        "Free send slot must forward across 3 consecutively cancelled woken senders to s4.",
        {
            "channels": {"ch": {"capacity": 1}},
            "tasks": [
                {"id": "init", "ops": [{"op": "send", "ch": "ch", "value": "init_v"}]},
                {"id": "s1", "ops": [{"op": "send", "ch": "ch", "value": "v1"}, {"op": "emit", "msg": "s1"}]},
                {"id": "s2", "ops": [{"op": "send", "ch": "ch", "value": "v2"}, {"op": "emit", "msg": "s2"}]},
                {"id": "s3", "ops": [{"op": "send", "ch": "ch", "value": "v3"}, {"op": "emit", "msg": "s3"}]},
                {"id": "s4", "ops": [{"op": "send", "ch": "ch", "value": "v4"}, {"op": "emit", "msg": "s4_ok"}]},
                {
                    "id": "r",
                    "start_tick": 6,
                    "ops": [
                        {"op": "recv", "ch": "ch"},
                        {"op": "yield"},
                        {"op": "recv", "ch": "ch"},
                    ],
                },
            ],
            "events": [
                {"tick": 7, "action": "cancel_task", "task": "s1"},
                {"tick": 7, "action": "cancel_task", "task": "s2"},
                {"tick": 7, "action": "cancel_task", "task": "s3"},
            ],
        },
    )

    # 20. Strict FIFO fairness with interleaved cancelled waiters
    add(
        "edge_04_fifo_fairness_interleaved_ghost_waiters",
        "edge",
        "With interleaved cancelled waiters (w1, w3), live waiters must acquire in strict FIFO order w2->w4->w5.",
        {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {"id": "h", "ops": [{"op": "acquire", "sem": "s"}, {"op": "yield"}, {"op": "yield"}, {"op": "release", "sem": "s"}]},
                {"id": "w1", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w1"}, {"op": "release", "sem": "s"}]},
                {"id": "w2", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w2"}, {"op": "release", "sem": "s"}]},
                {"id": "w3", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w3"}, {"op": "release", "sem": "s"}]},
                {"id": "w4", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w4"}, {"op": "release", "sem": "s"}]},
                {"id": "w5", "ops": [{"op": "acquire", "sem": "s"}, {"op": "emit", "msg": "w5"}, {"op": "release", "sem": "s"}]},
            ],
            "events": [
                {"tick": 6, "action": "cancel_task", "task": "w1"},
                {"tick": 6, "action": "cancel_task", "task": "w3"},
            ],
        },
    )

    # 21. Spawn into an already-cancelled (still open) scope cancels post-init
    add(
        "edge_05_spawn_into_cancelled_scope_post_init",
        "edge",
        "Spawning a task into a cancelled (not yet closed) scope must cancel it immediately post-init without running body ops.",
        {
            "scopes": {
                "root": {"parent": None},
                "workers": {"parent": "root"},
            },
            "tasks": [
                {
                    "id": "w0",
                    "scope": "workers",
                    "ops": [
                        {
                            "op": "defer",
                            "id": "w0_clean",
                            "ops": [
                                {"op": "emit", "msg": "w0_cleaning_1"},
                                {"op": "yield"},
                                {"op": "emit", "msg": "w0_cleaning_2"},
                            ],
                        },
                        {"op": "yield"},
                        {"op": "emit", "msg": "w0_bad"},
                    ],
                },
                {
                    "id": "spawner",
                    "scope": "root",
                    "ops": [
                        {"op": "yield"},
                        {"op": "cancel_scope", "scope": "workers"},
                        {
                            "op": "spawn",
                            "task": {
                                "id": "late_child",
                                "scope": "workers",
                                "ops": [{"op": "emit", "msg": "late_must_not_run"}],
                            },
                        },
                        {"op": "wait_scope", "scope": "workers"},
                        {"op": "emit", "msg": "spawner_done"},
                    ],
                },
            ],
        },
    )

    # 22. 3-level nested shield hit by repeated cancels
    add(
        "edge_06_three_level_nested_shield_repeated_cancels",
        "edge",
        "3-level nested shields hit by cancels at depth 3, 2, and 1 must only cancel when outermost shield_exit reaches depth 0.",
        {
            "tasks": [
                {
                    "id": "t",
                    "ops": [
                        {"op": "shield_enter"},
                        {"op": "shield_enter"},
                        {"op": "shield_enter"},
                        {"op": "emit", "msg": "d3"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "d2"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "d1"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "d0_never"},
                    ],
                }
            ],
            "events": [
                {"tick": 3, "action": "cancel_task", "task": "t"},
                {"tick": 5, "action": "cancel_task", "task": "t"},
                {"tick": 7, "action": "cancel_scope", "scope": "root"},
            ],
        },
    )

    # 23. Shielded task parked on acquire gets cancelled while parked, completes shield, cancels on exit
    add(
        "edge_07_shielded_parked_acquire_then_cancel_on_exit",
        "edge",
        "A shielded task parked on acquire must not be evicted on cancel; it acquires, finishes shielded work, and cancels at shield_exit.",
        {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {
                    "id": "holder",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "release", "sem": "s"},
                    ],
                },
                {
                    "id": "shielded_w",
                    "ops": [
                        {"op": "shield_enter"},
                        {"op": "acquire", "sem": "s"},
                        {"op": "defer", "id": "rel_s", "ops": [{"op": "release", "sem": "s"}]},
                        {"op": "emit", "msg": "shielded_work_ok"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "after_shield_never"},
                    ],
                },
            ],
            "events": [
                {"tick": 4, "action": "cancel_task", "task": "shielded_w"},
            ],
        },
    )

    # 24. Shielded task holding pending handoff in ready queue stays shielded on cancel
    add(
        "edge_08_shielded_pending_handoff_not_dropped",
        "edge",
        "A shielded task sitting in ready_queue with a semaphore handoff keeps its handoff until shield_exit.",
        {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {
                    "id": "holder",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "yield"},
                        {"op": "release", "sem": "s"},
                    ],
                },
                {
                    "id": "shielded_w",
                    "ops": [
                        {"op": "shield_enter"},
                        {"op": "acquire", "sem": "s"},
                        {"op": "defer", "id": "rel_s", "ops": [{"op": "release", "sem": "s"}]},
                        {"op": "emit", "msg": "kept_handoff"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "never_after"},
                    ],
                },
            ],
            "events": [
                {"tick": 5, "action": "cancel_task", "task": "shielded_w"},
            ],
        },
    )

    # 25. Multi-defer chain with multiple failing defers still releases all permits
    add(
        "edge_09_multi_defer_multiple_failures_still_releases",
        "edge",
        "Multiple failing defers in a 4-defer stack must all record errors while non-failing defers release both semaphores.",
        {
            "semaphores": {
                "s1": {"capacity": 1},
                "s2": {"capacity": 1},
            },
            "tasks": [
                {
                    "id": "t",
                    "ops": [
                        {"op": "acquire", "sem": "s1"},
                        {"op": "defer", "id": "d1_rel_s1", "ops": [{"op": "release", "sem": "s1"}]},
                        {"op": "defer", "id": "d2_fail", "ops": [{"op": "fail", "error": "err_2"}]},
                        {"op": "acquire", "sem": "s2"},
                        {"op": "defer", "id": "d3_rel_s2", "ops": [{"op": "release", "sem": "s2"}]},
                        {"op": "defer", "id": "d4_fail", "ops": [{"op": "fail", "error": "err_4"}]},
                        {"op": "yield"},
                        {"op": "emit", "msg": "never"},
                    ],
                }
            ],
            "events": [
                {"tick": 7, "action": "cancel_task", "task": "t"},
            ],
        },
    )

    # 26. 3-level nested scope hierarchy (root -> mid -> leaf) post-order closure
    add(
        "edge_10_three_level_scope_hierarchy_cleanup_order",
        "edge",
        "Parent waiting on mid must wait until leaf finishes multi-step cleanup and closes before mid closes.",
        {
            "semaphores": {"s": {"capacity": 1}},
            "scopes": {
                "root": {"parent": None},
                "mid": {"parent": "root"},
                "leaf": {"parent": "mid"},
            },
            "tasks": [
                {
                    "id": "root_p",
                    "scope": "root",
                    "ops": [
                        {"op": "wait_scope", "scope": "mid"},
                        {"op": "acquire", "sem": "s"},
                        {"op": "emit", "msg": "root_after_mid"},
                        {"op": "release", "sem": "s"},
                    ],
                },
                {
                    "id": "mid_t",
                    "scope": "mid",
                    "ops": [{"op": "emit", "msg": "mid_quick"}],
                },
                {
                    "id": "leaf_t",
                    "scope": "leaf",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {
                            "op": "defer",
                            "id": "leaf_clean",
                            "ops": [
                                {"op": "emit", "msg": "leaf_clean_1"},
                                {"op": "yield"},
                                {"op": "release", "sem": "s"},
                                {"op": "emit", "msg": "leaf_clean_2"},
                            ],
                        },
                        {"op": "yield"},
                        {"op": "emit", "msg": "never"},
                    ],
                },
            ],
            "events": [
                {"tick": 6, "action": "cancel_scope", "scope": "mid"},
            ],
        },
    )

    # 27. Cancelling parent task on descendant wait_scope cascades & waits for child cleanup
    add(
        "edge_11_cancel_parent_on_descendant_wait_scope_cascades",
        "edge",
        "Cancelling a parent parked on wait_scope(child) must cancel child scope, wait for child cleanup, then run parent defer.",
        {
            "semaphores": {"s": {"capacity": 1}},
            "scopes": {
                "root": {"parent": None},
                "workers": {"parent": "root"},
            },
            "tasks": [
                {
                    "id": "parent",
                    "scope": "root",
                    "ops": [
                        {"op": "defer", "id": "parent_defer", "ops": [{"op": "emit", "msg": "parent_cleaned"}]},
                        {"op": "wait_scope", "scope": "workers"},
                        {"op": "emit", "msg": "parent_after_never"},
                    ],
                },
                {
                    "id": "child",
                    "scope": "workers",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {
                            "op": "defer",
                            "id": "child_defer",
                            "ops": [
                                {"op": "emit", "msg": "child_cleaning"},
                                {"op": "release", "sem": "s"},
                            ],
                        },
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "emit", "msg": "child_never"},
                    ],
                },
            ],
            "events": [
                {"tick": 5, "action": "cancel_task", "task": "parent"},
            ],
        },
    )

    # 28. Cancelling task waiting on non-descendant sibling scope unparks immediately
    add(
        "edge_12_cancel_waiter_on_non_descendant_wait_scope",
        "edge",
        "Cancelling a task parked on wait_scope of a sibling scope unparks it immediately without cancelling the sibling.",
        {
            "scopes": {
                "root": {"parent": None},
                "s1": {"parent": "root"},
                "s2": {"parent": "root"},
            },
            "tasks": [
                {
                    "id": "watcher",
                    "scope": "s1",
                    "ops": [
                        {"op": "wait_scope", "scope": "s2"},
                        {"op": "emit", "msg": "watcher_never"},
                    ],
                },
                {
                    "id": "worker",
                    "scope": "s2",
                    "ops": [
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "emit", "msg": "s2_finished_ok"},
                    ],
                },
            ],
            "events": [
                {"tick": 2, "action": "cancel_task", "task": "watcher"},
            ],
        },
    )

    # 29. close_channel while item is reserved for r1, then r1 cancels -> r2 gets item (not EOF)
    add(
        "edge_13_close_channel_then_pending_recv_cancelled_hands_off_item",
        "edge",
        "If channel closes while buffered item is reserved for woken r1, cancelling r1 must hand the item to r2 instead of EOF.",
        {
            "channels": {"ch": {"capacity": 1}},
            "tasks": [
                {"id": "r1", "ops": [{"op": "recv", "ch": "ch"}, {"op": "emit", "msg": "r1_bad"}]},
                {"id": "r2", "ops": [{"op": "recv", "ch": "ch"}, {"op": "emit", "msg": "r2_done"}]},
                {
                    "id": "producer",
                    "start_tick": 2,
                    "ops": [
                        {"op": "send", "ch": "ch", "value": "precious"},
                        {"op": "close_channel", "ch": "ch"},
                    ],
                },
            ],
            "events": [
                {"tick": 3, "action": "close_channel", "ch": "ch"},
                {"tick": 3, "action": "cancel_task", "task": "r1"},
            ],
        },
    )

    # 30. close_channel while item is reserved for r1, r1 succeeds -> r2 gets EOF
    add(
        "edge_14_close_channel_pending_recv_succeeds_next_gets_eof",
        "edge",
        "If channel closes while buffered item is reserved for woken r1 and r1 runs normally, r1 gets item and r2 gets EOF.",
        {
            "channels": {"ch": {"capacity": 1}},
            "tasks": [
                {"id": "r1", "ops": [{"op": "recv", "ch": "ch"}, {"op": "emit", "msg": "r1_ok"}]},
                {"id": "r2", "ops": [{"op": "recv", "ch": "ch"}, {"op": "emit", "msg": "r2_eof"}]},
                {
                    "id": "producer",
                    "start_tick": 2,
                    "ops": [
                        {"op": "send", "ch": "ch", "value": "precious"},
                    ],
                },
            ],
            "events": [
                {"tick": 3, "action": "close_channel", "ch": "ch"},
            ],
        },
    )

    # 31. close_channel wakes blocked senders with ChannelClosed and runs their defers, skipping cancelled ghost senders
    add(
        "edge_15_close_channel_wakes_blocked_senders_with_error_and_defers",
        "edge",
        "Closing a full channel wakes live blocked senders with ChannelClosed (running defers) without resurrecting cancelled senders.",
        {
            "semaphores": {"s": {"capacity": 2}},
            "channels": {"ch": {"capacity": 1}},
            "tasks": [
                {"id": "fill", "ops": [{"op": "send", "ch": "ch", "value": "full_item"}]},
                {
                    "id": "s_cancelled",
                    "ops": [
                        {"op": "send", "ch": "ch", "value": "x0"},
                        {"op": "emit", "msg": "s_cancelled_bad"},
                    ],
                },
                {
                    "id": "s1",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "defer", "id": "d_s1", "ops": [{"op": "release", "sem": "s"}]},
                        {"op": "send", "ch": "ch", "value": "x1"},
                    ],
                },
                {
                    "id": "s2",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "defer", "id": "d_s2", "ops": [{"op": "release", "sem": "s"}]},
                        {"op": "send", "ch": "ch", "value": "x2"},
                    ],
                },
                {
                    "id": "drainer",
                    "start_tick": 15,
                    "ops": [{"op": "recv", "ch": "ch"}],
                },
            ],
            "events": [
                {"tick": 9, "action": "cancel_task", "task": "s_cancelled"},
                {"tick": 10, "action": "close_channel", "ch": "ch"},
            ],
        },
    )

    # 32. Idempotent double cancel_scope and double cancel_task on cancelled tasks
    add(
        "edge_16_idempotent_double_cancel_scope_and_task",
        "edge",
        "Cancelling the same scope and already-cancelled task multiple times emits single events only.",
        {
            "scopes": {
                "root": {"parent": None},
                "sub": {"parent": "root"},
            },
            "tasks": [
                {"id": "t1", "scope": "sub", "ops": [{"op": "yield"}, {"op": "yield"}, {"op": "emit", "msg": "bad"}]},
                {"id": "t2", "scope": "sub", "ops": [{"op": "yield"}, {"op": "yield"}, {"op": "emit", "msg": "bad"}]},
            ],
            "events": [
                {"tick": 1, "action": "cancel_task", "task": "t1"},
                {"tick": 1, "action": "cancel_task", "task": "t1"},
                {"tick": 2, "action": "cancel_scope", "scope": "sub"},
                {"tick": 3, "action": "cancel_scope", "scope": "sub"},
                {"tick": 4, "action": "cancel_scope", "scope": "root"},
            ],
        },
    )

    # 33. Self-cancellation unshielded vs shielded
    add(
        "edge_17_self_cancel_unshielded_vs_shielded",
        "edge",
        "Unshielded self-cancel stops immediately after the op; shielded self-cancel defers until shield_exit.",
        {
            "tasks": [
                {
                    "id": "t_unshielded",
                    "ops": [
                        {"op": "emit", "msg": "u1"},
                        {"op": "cancel_task", "task": "t_unshielded"},
                        {"op": "emit", "msg": "u_never"},
                    ],
                },
                {
                    "id": "t_shielded",
                    "ops": [
                        {"op": "shield_enter"},
                        {"op": "cancel_task", "task": "t_shielded"},
                        {"op": "emit", "msg": "s_inside"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "s_never"},
                    ],
                },
            ],
        },
    )

    # 34. Defer executing blocking acquire/release while hit by repeated cancel
    add(
        "edge_18_blocking_defer_acquire_release_hit_by_repeat_cancel",
        "edge",
        "A defer that parks on acquire(lock) during cleanup must ignore repeated cancel_task and finish cleanly.",
        {
            "semaphores": {"lock": {"capacity": 1}},
            "tasks": [
                {
                    "id": "holder",
                    "ops": [
                        {"op": "acquire", "sem": "lock"},
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "yield"},
                        {"op": "release", "sem": "lock"},
                    ],
                },
                {
                    "id": "cleaner",
                    "ops": [
                        {
                            "op": "defer",
                            "id": "flush_with_lock",
                            "ops": [
                                {"op": "acquire", "sem": "lock"},
                                {"op": "emit", "msg": "flushed_safely"},
                                {"op": "release", "sem": "lock"},
                            ],
                        },
                        {"op": "yield"},
                        {"op": "emit", "msg": "never"},
                    ],
                },
            ],
            "events": [
                {"tick": 2, "action": "cancel_task", "task": "cleaner"},
                {"tick": 5, "action": "cancel_task", "task": "cleaner"},
            ],
        },
    )

    # 35. Normal completion where a defer fails marks task FAILED while running outer defers
    add(
        "edge_19_normal_exit_defer_failure_marks_task_failed_runs_all",
        "edge",
        "When main body completes normally but a defer fails, remaining defers still run and task ends FAILED.",
        {
            "semaphores": {"s": {"capacity": 1}},
            "tasks": [
                {
                    "id": "t",
                    "ops": [
                        {"op": "acquire", "sem": "s"},
                        {"op": "defer", "id": "d_outer", "ops": [{"op": "release", "sem": "s"}, {"op": "emit", "msg": "outer_ok"}]},
                        {"op": "defer", "id": "d_inner", "ops": [{"op": "fail", "error": "flush_err"}]},
                        {"op": "emit", "msg": "body_done"},
                    ],
                }
            ],
        },
    )

    # 36. Mega stress: 8 tasks, 2 semaphores, 1 channel, 3 nested scopes, handoffs, shields, failing defers, spawn
    add(
        "edge_20_mega_stress_eight_tasks_conservation_audit",
        "edge",
        "Combined high-contention stress scenario auditing permit/message conservation, shields, handoffs, and scope closure.",
        {
            "semaphores": {
                "db": {"capacity": 1},
                "io": {"capacity": 2},
            },
            "channels": {
                "pipe": {"capacity": 2},
            },
            "scopes": {
                "root": {"parent": None},
                "svc": {"parent": "root"},
                "workers": {"parent": "svc"},
            },
            "tasks": [
                {
                    "id": "coord",
                    "scope": "root",
                    "ops": [
                        {"op": "wait_scope", "scope": "svc"},
                        {"op": "acquire", "sem": "db"},
                        {"op": "emit", "msg": "coord_verified"},
                        {"op": "release", "sem": "db"},
                    ],
                },
                {
                    "id": "svc_mgr",
                    "scope": "svc",
                    "ops": [
                        {"op": "send", "ch": "pipe", "value": "task_a"},
                        {"op": "send", "ch": "pipe", "value": "task_b"},
                        {"op": "wait_scope", "scope": "workers"},
                        {"op": "close_channel", "ch": "pipe"},
                    ],
                },
                {
                    "id": "w1",
                    "scope": "workers",
                    "ops": [
                        {"op": "acquire", "sem": "db"},
                        {"op": "defer", "id": "w1_rel_db", "ops": [{"op": "release", "sem": "db"}]},
                        {"op": "defer", "id": "w1_bad", "ops": [{"op": "fail", "error": "w1_clean_err"}]},
                        {"op": "shield_enter"},
                        {"op": "shield_enter"},
                        {"op": "recv", "ch": "pipe"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "w1_outer_shield"},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "w1_after_never"},
                    ],
                },
                {
                    "id": "w2",
                    "scope": "workers",
                    "ops": [
                        {"op": "acquire", "sem": "db"},
                        {"op": "defer", "id": "w2_rel_db", "ops": [{"op": "release", "sem": "db"}]},
                        {"op": "emit", "msg": "w2_ran"},
                    ],
                },
                {
                    "id": "w3",
                    "scope": "workers",
                    "ops": [
                        {"op": "acquire", "sem": "db"},
                        {"op": "defer", "id": "w3_rel_db", "ops": [{"op": "release", "sem": "db"}]},
                        {"op": "acquire", "sem": "io"},
                        {"op": "defer", "id": "w3_rel_io", "ops": [{"op": "release", "sem": "io"}]},
                        {"op": "recv", "ch": "pipe"},
                        {"op": "emit", "msg": "w3_ran"},
                    ],
                },
                {
                    "id": "w4",
                    "scope": "workers",
                    "ops": [
                        {"op": "acquire", "sem": "io"},
                        {"op": "defer", "id": "w4_rel_io", "ops": [{"op": "release", "sem": "io"}]},
                        {"op": "yield"},
                        {"op": "emit", "msg": "w4_done"},
                    ],
                },
                {
                    "id": "w5_delayed",
                    "scope": "workers",
                    "start_tick": 40,
                    "ops": [{"op": "emit", "msg": "w5_never"}],
                },
                {
                    "id": "observer",
                    "scope": "root",
                    "start_tick": 10,
                    "ops": [
                        {"op": "cancel_task", "task": "w2"},
                        {"op": "cancel_task", "task": "w1"},
                        {"op": "cancel_task", "task": "w5_delayed"},
                        {"op": "cancel_task", "task": "w2"},
                        {"op": "emit", "msg": "observer_done"},
                    ],
                },
            ],
        },
    )

    # =========================================================================
    # LEGACY / COMPATIBILITY (6 cases)
    # =========================================================================

    # 37. Empty ops task
    add(
        "legacy_01_empty_ops_task",
        "legacy",
        "Task with an empty op list completes cleanly and closes its scope.",
        {
            "tasks": [{"id": "noop", "ops": []}],
        },
    )

    # 38. Multi-permit acquisition and release by same task
    add(
        "legacy_02_multi_permit_same_task",
        "legacy",
        "A task may hold multiple permits from a semaphore and release them sequentially.",
        {
            "semaphores": {"pool": {"capacity": 2}},
            "tasks": [
                {
                    "id": "heavy",
                    "ops": [
                        {"op": "acquire", "sem": "pool"},
                        {"op": "acquire", "sem": "pool"},
                        {"op": "emit", "msg": "holds_two"},
                        {"op": "release", "sem": "pool"},
                        {"op": "release", "sem": "pool"},
                    ],
                },
                {
                    "id": "light",
                    "ops": [
                        {"op": "yield"},
                        {"op": "acquire", "sem": "pool"},
                        {"op": "emit", "msg": "got_one"},
                        {"op": "release", "sem": "pool"},
                    ],
                },
            ],
        },
    )

    # 39. Release unheld permit fails cleanly and runs defers
    add(
        "legacy_03_release_unheld_permit_error_runs_defer",
        "legacy",
        "Releasing an unheld permit triggers PermitNotHeld error and runs registered defers cleanly.",
        {
            "semaphores": {"a": {"capacity": 1}, "b": {"capacity": 1}},
            "tasks": [
                {
                    "id": "t",
                    "ops": [
                        {"op": "acquire", "sem": "a"},
                        {"op": "defer", "id": "rel_a", "ops": [{"op": "release", "sem": "a"}]},
                        {"op": "release", "sem": "b"},
                        {"op": "emit", "msg": "never"},
                    ],
                }
            ],
        },
    )

    # 40. Shield underflow error triggers cleanup
    add(
        "legacy_04_shield_underflow_error_runs_defer",
        "legacy",
        "Calling shield_exit at shield_depth=0 fails with ShieldUnderflow and runs defers.",
        {
            "tasks": [
                {
                    "id": "t",
                    "ops": [
                        {"op": "defer", "id": "d1", "ops": [{"op": "emit", "msg": "cleaned"}]},
                        {"op": "shield_exit"},
                        {"op": "emit", "msg": "never"},
                    ],
                }
            ],
        },
    )

    # 41. wait_scope on already-closed scope returns immediately
    add(
        "legacy_05_wait_scope_already_closed",
        "legacy",
        "wait_scope targeting a scope that is already closed advances immediately without parking.",
        {
            "scopes": {
                "root": {"parent": None},
                "fast": {"parent": "root"},
            },
            "tasks": [
                {"id": "f", "scope": "fast", "ops": [{"op": "emit", "msg": "fast_done"}]},
                {
                    "id": "late",
                    "scope": "root",
                    "start_tick": 5,
                    "ops": [
                        {"op": "wait_scope", "scope": "fast"},
                        {"op": "emit", "msg": "late_ok"},
                    ],
                },
            ],
        },
    )

    # 42. max_ticks graceful bound
    add(
        "legacy_06_max_ticks_bound_graceful",
        "legacy",
        "Workload exceeding max_ticks terminates cleanly with status='max_ticks_exceeded'.",
        {
            "max_ticks": 5,
            "tasks": [
                {
                    "id": "spinner",
                    "ops": [{"op": "yield"} for _ in range(20)],
                }
            ],
        },
    )

    return cases


CASES = build_cases()
