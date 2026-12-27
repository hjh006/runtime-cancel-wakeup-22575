from __future__ import annotations

"""Independent reference state-machine specification and invariant oracle.

This module implements the deterministic cooperative concurrency runtime
specification from first principles (without importing starter/ or solution/)
and audits candidate outputs against both universal runtime invariants and
exact reference semantics.
"""

from collections import deque
from typing import Any, Deque, Dict, List, Optional, Tuple

TERMINAL = frozenset({"COMPLETED", "CANCELLED", "FAILED"})
CANONICAL_EVENTS = frozenset(
    {
        "emit",
        "sem_acquired",
        "sem_released",
        "ch_sent",
        "ch_recv",
        "ch_closed",
        "defer_started",
        "defer_error",
        "defer_finished",
        "task_completed",
        "task_cancelled",
        "task_failed",
        "scope_cancelled",
        "scope_closed",
    }
)


def _new_task_record(spec: Dict[str, Any], scope: str, start_tick: int) -> Dict[str, Any]:
    return {
        "id": str(spec["id"]),
        "scope": scope,
        "ops": [dict(o) for o in (spec.get("ops") or [])],
        "start_tick": start_tick,
        "pc": 0,
        "state": "SCHEDULED",
        "shield_depth": 0,
        "cancel_pending": False,
        "cleaning": False,
        "exit_reason": None,
        "error": None,
        "wait_target": None,
        "wakeup_token": None,
        "defer_stack": [],
        "running_defer": None,
        "defers_run": [],
        "cleanup_errors": [],
        "emits": [],
        "received": [],
        "eof_received": 0,
    }


def _check_internal_invariants(st: Dict[str, Any]) -> None:
    """Assert core runtime invariants hold after every transition in the spec model."""
    ready_list = list(st["ready"])
    assert len(ready_list) == len(set(ready_list)), f"Duplicate in ready queue: {ready_list}"

    for tid, t in st["tasks"].items():
        assert t["shield_depth"] >= 0, f"Negative shield_depth on {tid}"
        if tid in st["ready_set"]:
            assert t["state"] in ("READY", "CLEANING_UP"), f"Bad ready state on {tid}: {t['state']}"
        if t["state"] in TERMINAL:
            assert tid not in st["ready_set"], f"Terminal task {tid} in ready queue"
            assert t["wait_target"] is None, f"Terminal task {tid} still waiting"
            assert t["wakeup_token"] is None, f"Terminal task {tid} holds wakeup token"

    for sname, sem in st["sems"].items():
        held_total = sum(sem["holders"].values())
        conserved = sem["available"] + len(sem["handoffs"]) + held_total
        assert sem["available"] >= 0, f"Negative permits on {sname}"
        assert conserved == sem["capacity"], (
            f"Permit conservation violated on {sname}: "
            f"avail={sem['available']} handoffs={len(sem['handoffs'])} "
            f"held={held_total} cap={sem['capacity']}"
        )
        for wid in sem["waiters"]:
            wt = st["tasks"][wid]
            assert wt["state"] == "WAITING" and wt["wait_target"] == ("sem", sname), (
                f"Stale waiter {wid} in semaphore {sname}"
            )
        if sem["waiters"]:
            assert sem["available"] == 0, f"Waiters queued on {sname} with available={sem['available']}"

    for cname, ch in st["chs"].items():
        assert 0 <= len(ch["buffer"]) <= ch["capacity"], f"Buffer bounds violated on {cname}"
        assert ch["sent"] == ch["recv"] + len(ch["buffer"]), f"Message conservation violated on {cname}"
        assert len(ch["pend_recv"]) <= len(ch["buffer"]), f"Over-reserved recv on {cname}"
        assert len(ch["buffer"]) + len(ch["pend_send"]) <= ch["capacity"], (
            f"Over-reserved send on {cname}"
        )
        for wid in ch["recv_waiters"]:
            wt = st["tasks"][wid]
            assert wt["state"] == "WAITING" and wt["wait_target"] == ("ch_recv", cname), (
                f"Stale recv waiter {wid} on {cname}"
            )
        for wid in ch["send_waiters"]:
            wt = st["tasks"][wid]
            assert wt["state"] == "WAITING" and wt["wait_target"] == ("ch_send", cname), (
                f"Stale send waiter {wid} on {cname}"
            )


def simulate_reference(workload: Dict[str, Any]) -> Dict[str, Any]:
    """Run the independent reference specification state machine on workload."""
    max_ticks = int(workload.get("max_ticks", 1000))
    st: Dict[str, Any] = {
        "tick": 0,
        "seq": 0,
        "active_tid": None,
        "scopes": {},
        "sems": {},
        "chs": {},
        "tasks": {},
        "order": [],
        "ready": deque(),
        "ready_set": set(),
        "trace": [],
        "events": {},
    }

    def record(event: str, **kw: Any) -> None:
        st["trace"].append({"tick": st["tick"], "seq": st["seq"], "event": event, **kw})
        st["seq"] += 1

    def push_ready(tid: str) -> None:
        if tid not in st["ready_set"]:
            st["ready"].append(tid)
            st["ready_set"].add(tid)

    def drop_ready(tid: str) -> None:
        if tid in st["ready_set"]:
            st["ready_set"].remove(tid)
            st["ready"].remove(tid)

    def is_descendant(child_scope: str, ancestor_scope: str) -> bool:
        p = st["scopes"][child_scope]["parent"]
        while p is not None:
            if p == ancestor_scope:
                return True
            p = st["scopes"][p]["parent"]
        return False

    def wake(tid: str, token: Tuple[str, str]) -> None:
        t = st["tasks"][tid]
        t["wait_target"] = None
        t["wakeup_token"] = token
        t["state"] = "CLEANING_UP" if t["cleaning"] else "READY"
        push_ready(tid)

    def pump_sem(sname: str) -> None:
        sem = st["sems"][sname]
        while sem["available"] > 0 and sem["waiters"]:
            wid = sem["waiters"].popleft()
            wt = st["tasks"][wid]
            if wt["state"] != "WAITING" or wt["wait_target"] != ("sem", sname):
                continue
            sem["available"] -= 1
            sem["handoffs"].append(wid)
            wake(wid, ("sem", sname))
            record("sem_handoff", task=wid, sem=sname)

    def pump_ch(cname: str) -> None:
        ch = st["chs"][cname]
        while len(ch["buffer"]) > len(ch["pend_recv"]) and ch["recv_waiters"]:
            wid = ch["recv_waiters"].popleft()
            wt = st["tasks"][wid]
            if wt["state"] == "WAITING" and wt["wait_target"] == ("ch_recv", cname):
                ch["pend_recv"].append(wid)
                wake(wid, ("ch_recv", cname))
        if ch["closed"]:
            if len(ch["buffer"]) == 0:
                while ch["recv_waiters"]:
                    wid = ch["recv_waiters"].popleft()
                    wt = st["tasks"][wid]
                    if wt["state"] == "WAITING" and wt["wait_target"] == ("ch_recv", cname):
                        wake(wid, ("ch_recv_eof", cname))
            while ch["send_waiters"]:
                wid = ch["send_waiters"].popleft()
                wt = st["tasks"][wid]
                if wt["state"] == "WAITING" and wt["wait_target"] == ("ch_send", cname):
                    wake(wid, ("ch_send_closed", cname))
        else:
            while len(ch["buffer"]) + len(ch["pend_send"]) < ch["capacity"] and ch["send_waiters"]:
                wid = ch["send_waiters"].popleft()
                wt = st["tasks"][wid]
                if wt["state"] == "WAITING" and wt["wait_target"] == ("ch_send", cname):
                    ch["pend_send"].append(wid)
                    wake(wid, ("ch_send", cname))

    def try_close_scope(sname: str) -> None:
        sc = st["scopes"][sname]
        if sc["closed"]:
            return
        if any(st["tasks"][tid]["state"] not in TERMINAL for tid in sc["tasks"]):
            return
        if any(not st["scopes"][c]["closed"] for c in sc["children"]):
            return
        sc["closed"] = True
        sc["closed_tick"] = st["tick"]
        record("scope_closed", scope=sname)
        while sc["join_waiters"]:
            wid = sc["join_waiters"].popleft()
            wt = st["tasks"][wid]
            if wt["state"] != "WAITING" or wt["wait_target"] != ("scope", sname):
                continue
            wt["wait_target"] = None
            if wt["cancel_pending"] and wt["shield_depth"] == 0 and not wt["cleaning"]:
                begin_exit(wid, "cancelled")
            else:
                wake(wid, ("scope", sname))
        if sc["parent"] is not None:
            try_close_scope(sc["parent"])

    def finish_task(tid: str) -> None:
        t = st["tasks"][tid]
        if t["state"] in TERMINAL:
            return
        drop_ready(tid)
        t["cleaning"] = False
        t["running_defer"] = None
        if t["exit_reason"] == "cancelled":
            t["state"] = "CANCELLED"
            record("task_cancelled", task=tid)
        elif t["exit_reason"] == "failed":
            t["state"] = "FAILED"
            record("task_failed", task=tid, error=t["error"] or "error")
        elif t["cleanup_errors"]:
            t["error"] = t["cleanup_errors"][0]["error"]
            t["state"] = "FAILED"
            record("task_failed", task=tid, error=t["error"])
        else:
            t["state"] = "COMPLETED"
            record("task_completed", task=tid)
        try_close_scope(t["scope"])

    def begin_exit(tid: str, reason: str, err: Optional[str] = None) -> None:
        t = st["tasks"][tid]
        if t["state"] in TERMINAL:
            return
        t["exit_reason"] = reason
        if err is not None and t["error"] is None:
            t["error"] = err
        if t["defer_stack"]:
            t["cleaning"] = True
            t["state"] = "CLEANING_UP"
            push_ready(tid)
        else:
            finish_task(tid)

    def unqueue_waiter(tid: str) -> None:
        t = st["tasks"][tid]
        wt = t["wait_target"]
        if wt is None:
            return
        t["wait_target"] = None
        kind, target = wt
        q: Optional[Deque[str]] = None
        if kind == "sem":
            q = st["sems"][target]["waiters"]
        elif kind == "ch_recv":
            q = st["chs"][target]["recv_waiters"]
        elif kind == "ch_send":
            q = st["chs"][target]["send_waiters"]
        elif kind == "scope":
            q = st["scopes"][target]["join_waiters"]
        if q is not None:
            try:
                q.remove(tid)
            except ValueError:
                pass

    def handoff_cancelled_token(tid: str) -> None:
        t = st["tasks"][tid]
        tok = t["wakeup_token"]
        if tok is None:
            return
        t["wakeup_token"] = None
        kind, target = tok
        if kind == "sem":
            sem = st["sems"][target]
            if tid in sem["handoffs"]:
                sem["handoffs"].remove(tid)
                sem["available"] += 1
                pump_sem(target)
        elif kind == "ch_recv":
            ch = st["chs"][target]
            if tid in ch["pend_recv"]:
                ch["pend_recv"].remove(tid)
                pump_ch(target)
        elif kind == "ch_send":
            ch = st["chs"][target]
            if tid in ch["pend_send"]:
                ch["pend_send"].remove(tid)
                pump_ch(target)

    def cancel_task(tid: str) -> None:
        t = st["tasks"][tid]
        if t["state"] in TERMINAL or t["cleaning"]:
            return
        t["cancel_pending"] = True
        if tid == st["active_tid"] or t["shield_depth"] > 0:
            return
        if t["state"] == "WAITING" and t["wait_target"] is not None:
            kind, target = t["wait_target"]
            if kind == "scope" and is_descendant(target, t["scope"]):
                cancel_scope(target)
                return
            unqueue_waiter(tid)
            begin_exit(tid, "cancelled")
        elif t["state"] == "SCHEDULED":
            begin_exit(tid, "cancelled")
        elif t["state"] == "READY":
            handoff_cancelled_token(tid)
            if not t["defer_stack"]:
                drop_ready(tid)
            begin_exit(tid, "cancelled")

    def cancel_scope(sname: str) -> None:
        sc = st["scopes"][sname]
        if not sc["cancelled"]:
            sc["cancelled"] = True
            record("scope_cancelled", scope=sname)
        for tid in list(sc["tasks"]):
            cancel_task(tid)
        for child in list(sc["children"]):
            cancel_scope(child)
        try_close_scope(sname)

    def close_channel(cname: str, by: str) -> None:
        ch = st["chs"][cname]
        if not ch["closed"]:
            ch["closed"] = True
            record("ch_closed", ch=cname, by=by)
            pump_ch(cname)

    def add_task(spec: Dict[str, Any], default_scope: str, init_phase: bool) -> Optional[str]:
        tid = str(spec["id"])
        if tid in st["tasks"]:
            if init_phase:
                raise ValueError(f"Duplicate task {tid}")
            return f"DuplicateTask:{tid}"
        sname = str(spec.get("scope", default_scope))
        if sname not in st["scopes"]:
            if init_phase:
                raise ValueError(f"Unknown scope {sname}")
            return f"UnknownScope:{sname}"
        sc = st["scopes"][sname]
        if not init_phase and sc["closed"]:
            return f"ScopeClosed:{sname}"
        start_tick = int(spec.get("start_tick", 0 if init_phase else st["tick"]))
        t = _new_task_record(spec, sname, start_tick)
        st["tasks"][tid] = t
        st["order"].append(tid)
        sc["tasks"].append(tid)
        if sc["cancelled"]:
            t["cancel_pending"] = True
            begin_exit(tid, "cancelled")
        elif start_tick <= st["tick"]:
            t["state"] = "READY"
            push_ready(tid)
        else:
            t["state"] = "SCHEDULED"
        return None

    # Initialize state
    raw_scopes = dict(workload.get("scopes") or {})
    if "root" not in raw_scopes:
        raw_scopes = {"root": {"parent": None}, **raw_scopes}
    for sname, cfg in raw_scopes.items():
        st["scopes"][sname] = {
            "name": sname,
            "parent": cfg.get("parent") if isinstance(cfg, dict) else None,
            "children": [],
            "tasks": [],
            "join_waiters": deque(),
            "cancelled": False,
            "closed": False,
            "closed_tick": None,
        }
    for sname, sc in st["scopes"].items():
        if sc["parent"] is not None:
            st["scopes"][sc["parent"]]["children"].append(sname)
    for sname, cfg in (workload.get("semaphores") or {}).items():
        cap = int(cfg["capacity"])
        st["sems"][sname] = {
            "capacity": cap,
            "available": cap,
            "waiters": deque(),
            "handoffs": [],
            "holders": {},
        }
    for cname, cfg in (workload.get("channels") or {}).items():
        cap = int(cfg["capacity"])
        st["chs"][cname] = {
            "capacity": cap,
            "closed": False,
            "buffer": deque(),
            "recv_waiters": deque(),
            "send_waiters": deque(),
            "pend_recv": [],
            "pend_send": [],
            "sent": 0,
            "recv": 0,
        }
    for spec in workload.get("tasks") or []:
        add_task(spec, "root", True)
    for ev in workload.get("events") or []:
        st["events"].setdefault(int(ev["tick"]), []).append(dict(ev))

    def run_op(tid: str, op: Dict[str, Any]) -> Any:
        t = st["tasks"][tid]
        kind = op["op"]
        if kind == "yield":
            return "advance"
        if kind == "emit":
            msg = str(op["msg"])
            t["emits"].append(msg)
            record("emit", task=tid, msg=msg)
            return "advance"
        if kind == "acquire":
            sname = str(op["sem"])
            sem = st["sems"][sname]
            if t["wakeup_token"] == ("sem", sname):
                t["wakeup_token"] = None
                sem["handoffs"].remove(tid)
            elif sem["available"] > 0 and not sem["waiters"]:
                sem["available"] -= 1
            else:
                t["state"] = "WAITING"
                t["wait_target"] = ("sem", sname)
                sem["waiters"].append(tid)
                return "parked"
            sem["holders"][tid] = sem["holders"].get(tid, 0) + 1
            record("sem_acquired", task=tid, sem=sname)
            return "advance"
        if kind == "release":
            sname = str(op["sem"])
            sem = st["sems"][sname]
            held = sem["holders"].get(tid, 0)
            if held <= 0:
                return ("error", f"PermitNotHeld:{sname}")
            if held == 1:
                del sem["holders"][tid]
            else:
                sem["holders"][tid] = held - 1
            sem["available"] += 1
            record("sem_released", task=tid, sem=sname)
            pump_sem(sname)
            return "advance"
        if kind == "send":
            cname, val = str(op["ch"]), op.get("value")
            ch = st["chs"][cname]
            tok = t["wakeup_token"]
            if tok == ("ch_send", cname):
                t["wakeup_token"] = None
                if tid in ch["pend_send"]:
                    ch["pend_send"].remove(tid)
                if ch["closed"]:
                    return ("error", f"ChannelClosed:{cname}")
            elif tok == ("ch_send_closed", cname):
                t["wakeup_token"] = None
                return ("error", f"ChannelClosed:{cname}")
            elif ch["closed"]:
                return ("error", f"ChannelClosed:{cname}")
            elif len(ch["buffer"]) + len(ch["pend_send"]) >= ch["capacity"] or ch["send_waiters"]:
                t["state"] = "WAITING"
                t["wait_target"] = ("ch_send", cname)
                ch["send_waiters"].append(tid)
                return "parked"
            ch["buffer"].append(val)
            ch["sent"] += 1
            record("ch_sent", task=tid, ch=cname, value=val)
            pump_ch(cname)
            return "advance"
        if kind == "recv":
            cname = str(op["ch"])
            ch = st["chs"][cname]
            tok = t["wakeup_token"]
            if tok == ("ch_recv", cname):
                t["wakeup_token"] = None
                ch["pend_recv"].remove(tid)
            elif tok == ("ch_recv_eof", cname):
                t["wakeup_token"] = None
                t["eof_received"] += 1
                record("ch_recv", task=tid, ch=cname, value=None, eof=True)
                return "advance"
            elif len(ch["buffer"]) > len(ch["pend_recv"]) and not ch["recv_waiters"]:
                pass
            elif ch["closed"] and len(ch["buffer"]) == 0:
                t["eof_received"] += 1
                record("ch_recv", task=tid, ch=cname, value=None, eof=True)
                return "advance"
            else:
                t["state"] = "WAITING"
                t["wait_target"] = ("ch_recv", cname)
                ch["recv_waiters"].append(tid)
                return "parked"
            val = ch["buffer"].popleft()
            ch["recv"] += 1
            t["received"].append(val)
            record("ch_recv", task=tid, ch=cname, value=val, eof=False)
            pump_ch(cname)
            return "advance"
        if kind == "close_channel":
            close_channel(str(op["ch"]), by=tid)
            return "advance"
        if kind == "shield_enter":
            t["shield_depth"] += 1
            return "advance"
        if kind == "shield_exit":
            if t["shield_depth"] <= 0:
                return ("error", "ShieldUnderflow")
            t["shield_depth"] -= 1
            return "advance"
        if kind == "defer":
            t["defer_stack"].append(
                {"id": str(op["id"]), "ops": [dict(x) for x in (op.get("ops") or [])]}
            )
            return "advance"
        if kind == "cancel_task":
            cancel_task(str(op["task"]))
            return "advance"
        if kind == "cancel_scope":
            cancel_scope(str(op["scope"]))
            return "advance"
        if kind == "wait_scope":
            sname = str(op["scope"])
            if t["wakeup_token"] == ("scope", sname):
                t["wakeup_token"] = None
                return "advance"
            sc = st["scopes"][sname]
            if sc["closed"]:
                return "advance"
            t["state"] = "WAITING"
            t["wait_target"] = ("scope", sname)
            sc["join_waiters"].append(tid)
            return "parked"
        if kind == "spawn":
            err = add_task(op["task"], t["scope"], False)
            return ("error", err) if err else "advance"
        if kind == "fail":
            return ("error", str(op.get("error", "TaskError")))
        return ("error", f"UnknownOp:{kind}")

    def step(tid: str) -> None:
        t = st["tasks"][tid]
        if t["state"] in TERMINAL:
            return
        st["active_tid"] = tid
        try:
            if t["cleaning"]:
                if t["running_defer"] is None:
                    while t["defer_stack"]:
                        frame = t["defer_stack"].pop()
                        did, dops = frame["id"], frame["ops"]
                        t["defers_run"].append(did)
                        record("defer_started", task=tid, defer_id=did)
                        if not dops:
                            record("defer_finished", task=tid, defer_id=did, status="ok")
                            continue
                        t["running_defer"] = {"id": did, "ops": dops, "pc": 0}
                        break
                    if t["running_defer"] is None:
                        finish_task(tid)
                        return
                res = run_op(tid, t["running_defer"]["ops"][t["running_defer"]["pc"]])
                if res == "parked":
                    return
                did = t["running_defer"]["id"]
                if isinstance(res, tuple) and res[0] == "error":
                    t["cleanup_errors"].append({"defer_id": did, "error": res[1]})
                    record("defer_error", task=tid, defer_id=did, error=res[1])
                    record("defer_finished", task=tid, defer_id=did, status="error")
                    t["running_defer"] = None
                    push_ready(tid) if t["defer_stack"] else finish_task(tid)
                    return
                t["running_defer"]["pc"] += 1
                if t["running_defer"]["pc"] >= len(t["running_defer"]["ops"]):
                    record("defer_finished", task=tid, defer_id=did, status="ok")
                    t["running_defer"] = None
                    push_ready(tid) if t["defer_stack"] else finish_task(tid)
                else:
                    push_ready(tid)
                return

            if t["pc"] >= len(t["ops"]):
                begin_exit(tid, "completed")
                return
            res = run_op(tid, t["ops"][t["pc"]])
            if res == "parked":
                return
            if isinstance(res, tuple) and res[0] == "error":
                begin_exit(tid, "failed", res[1])
                return
            t["pc"] += 1
            if t["cancel_pending"] and t["shield_depth"] == 0:
                begin_exit(tid, "cancelled")
            elif t["pc"] >= len(t["ops"]):
                begin_exit(tid, "completed")
            else:
                push_ready(tid)
        finally:
            st["active_tid"] = None

    ticks_executed = 0
    for tick in range(max_ticks):
        st["tick"] = tick
        activated = False
        for tid in st["order"]:
            t = st["tasks"][tid]
            if t["state"] == "SCHEDULED" and t["start_tick"] == tick:
                t["state"] = "READY"
                push_ready(tid)
                activated = True
        evs = st["events"].get(tick) or []
        for ev in evs:
            act = ev["action"]
            if act == "cancel_task":
                cancel_task(str(ev["task"]))
            elif act == "cancel_scope":
                cancel_scope(str(ev["scope"]))
            elif act == "close_channel":
                close_channel(str(ev["ch"]), by="external")
            else:
                raise ValueError(f"Unknown event {act}")
        if st["ready"]:
            tid = st["ready"].popleft()
            st["ready_set"].discard(tid)
            step(tid)
            _check_internal_invariants(st)
            ticks_executed = tick + 1
            continue
        _check_internal_invariants(st)
        has_future = any(
            t["state"] == "SCHEDULED" and t["start_tick"] > tick for t in st["tasks"].values()
        ) or any(et > tick for et in st["events"])
        if activated or evs or has_future:
            ticks_executed = tick + 1
        if not has_future:
            break

    deadlocked = [tid for tid in st["order"] if st["tasks"][tid]["state"] == "WAITING"]
    all_done = all(t["state"] in TERMINAL for t in st["tasks"].values())
    has_work = bool(st["ready"]) or any(t["state"] == "SCHEDULED" for t in st["tasks"].values())
    status = "ok" if all_done else ("deadlock" if deadlocked and not has_work else "max_ticks_exceeded")

    held: Dict[str, Dict[str, int]] = {tid: {} for tid in st["order"]}
    for sname, sem in st["sems"].items():
        for tid, cnt in sem["holders"].items():
            if cnt > 0:
                held[tid][sname] = cnt

    return {
        "status": status,
        "ticks": ticks_executed,
        "tasks": {
            tid: {
                "state": st["tasks"][tid]["state"],
                "scope": st["tasks"][tid]["scope"],
                "emits": list(st["tasks"][tid]["emits"]),
                "received": list(st["tasks"][tid]["received"]),
                "eof_received": st["tasks"][tid]["eof_received"],
                "error": st["tasks"][tid]["error"],
                "cleanup_errors": [dict(x) for x in st["tasks"][tid]["cleanup_errors"]],
                "defers_run": list(st["tasks"][tid]["defers_run"]),
                "shield_depth": st["tasks"][tid]["shield_depth"],
                "held_permits": dict(held[tid]),
            }
            for tid in st["order"]
        },
        "scopes": {
            s: {
                "parent": sc["parent"],
                "cancelled": sc["cancelled"],
                "closed": sc["closed"],
                "closed_tick": sc["closed_tick"],
            }
            for s, sc in st["scopes"].items()
        },
        "semaphores": {
            s: {
                "capacity": sem["capacity"],
                "available": sem["available"],
                "holders": dict(sem["holders"]),
                "waiters": list(sem["waiters"]),
                "pending_handoffs": list(sem["handoffs"]),
            }
            for s, sem in st["sems"].items()
        },
        "channels": {
            c: {
                "capacity": ch["capacity"],
                "closed": ch["closed"],
                "buffer": list(ch["buffer"]),
                "sent_count": ch["sent"],
                "recv_count": ch["recv"],
                "recv_waiters": list(ch["recv_waiters"]),
                "send_waiters": list(ch["send_waiters"]),
                "pending_recv_wakeups": list(ch["pend_recv"]),
                "pending_send_wakeups": list(ch["pend_send"]),
            }
            for c, ch in st["chs"].items()
        },
        "deadlocked_tasks": deadlocked,
        "trace": list(st["trace"]),
    }


def _canonical_trace(trace: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for entry in trace:
        ev = entry.get("event")
        if ev in CANONICAL_EVENTS:
            cleaned = {k: v for k, v in entry.items() if k not in ("tick", "seq")}
            out.append(cleaned)
    return out


def audit_result(
    workload: Dict[str, Any], actual: Any
) -> Tuple[bool, List[str], List[str]]:
    """Verify candidate output against independent reference + universal invariants.

    Returns (passed, errors, blockers).
    """
    errors: List[str] = []
    blockers: List[str] = []

    required_keys = (
        "status",
        "ticks",
        "tasks",
        "scopes",
        "semaphores",
        "channels",
        "deadlocked_tasks",
        "trace",
    )
    if not isinstance(actual, dict):
        return False, ["Output is not a dict"], ["B1_SCHEMA"]
    for key in required_keys:
        if key not in actual:
            errors.append(f"Missing top-level key {key!r}")
            blockers.append("B1_SCHEMA")
    if blockers:
        return False, errors, sorted(set(blockers))

    expected = simulate_reference(workload)

    # 1. Blocker audit: Semaphore permit conservation & no leaked waiters
    for sname, exp_sem in expected["semaphores"].items():
        act_sem = actual["semaphores"].get(sname)
        if not isinstance(act_sem, dict):
            errors.append(f"Missing semaphore {sname!r} in output")
            blockers.append("B2_PERMIT_CONSERVATION")
            continue
        cap = exp_sem["capacity"]
        avail = act_sem.get("available")
        holders = act_sem.get("holders") or {}
        handoffs = act_sem.get("pending_handoffs") or []
        waiters = act_sem.get("waiters") or []
        if not isinstance(avail, int) or avail < 0:
            errors.append(f"Invalid available permits on {sname}: {avail}")
            blockers.append("B2_PERMIT_CONSERVATION")
        elif avail + len(handoffs) + sum(holders.values()) != cap:
            errors.append(
                f"Permit conservation violated on {sname}: avail={avail}, "
                f"handoffs={len(handoffs)}, holders={holders}, cap={cap}"
            )
            blockers.append("B2_PERMIT_CONSERVATION")
        if expected["status"] == "ok" and (waiters or handoffs):
            errors.append(f"Leaked semaphore queue state on {sname}: waiters={waiters}, handoffs={handoffs}")
            blockers.append("B7_NO_GHOST_WAITERS")

    # 2. Blocker audit: Channel message conservation, capacity & no leaked waiters
    for cname, exp_ch in expected["channels"].items():
        act_ch = actual["channels"].get(cname)
        if not isinstance(act_ch, dict):
            errors.append(f"Missing channel {cname!r} in output")
            blockers.append("B3_CHANNEL_CONSERVATION")
            continue
        cap = exp_ch["capacity"]
        buf = act_ch.get("buffer") or []
        sent_c = act_ch.get("sent_count", -1)
        recv_c = act_ch.get("recv_count", -1)
        if len(buf) > cap:
            errors.append(f"Channel {cname} buffer overflow: len={len(buf)} > cap={cap}")
            blockers.append("B3_CHANNEL_CONSERVATION")
        if sent_c != recv_c + len(buf):
            errors.append(
                f"Channel {cname} message conservation violated: sent={sent_c}, recv={recv_c}, buf={len(buf)}"
            )
            blockers.append("B3_CHANNEL_CONSERVATION")
        if expected["status"] == "ok":
            leaked = (
                act_ch.get("recv_waiters")
                or act_ch.get("send_waiters")
                or act_ch.get("pending_recv_wakeups")
                or act_ch.get("pending_send_wakeups")
            )
            if leaked:
                errors.append(f"Leaked channel queue state on {cname}")
                blockers.append("B7_NO_GHOST_WAITERS")

    # 3. Blocker audit: No deadlock when solvable
    if expected["status"] == "ok" and actual["status"] != "ok":
        errors.append(
            f"Expected status='ok', got status={actual['status']!r}, deadlocked={actual.get('deadlocked_tasks')}"
        )
        blockers.append("B4_NO_DEADLOCK_WHEN_SOLVABLE")

    # 4. Blocker audit: Single terminal event per task & scope closure post-order
    trace = actual.get("trace")
    if not isinstance(trace, list):
        errors.append("trace must be a list")
        blockers.append("B1_SCHEMA")
    else:
        term_counts: Dict[str, int] = {}
        task_end_idx: Dict[str, int] = {}
        scope_close_idx: Dict[str, int] = {}
        for idx, ev in enumerate(trace):
            etype = ev.get("event")
            if etype in ("task_completed", "task_cancelled", "task_failed"):
                tid = ev.get("task")
                term_counts[tid] = term_counts.get(tid, 0) + 1
                task_end_idx[tid] = idx
            elif etype == "scope_closed":
                sname = ev.get("scope")
                if sname in scope_close_idx:
                    errors.append(f"Duplicate scope_closed event for {sname!r}")
                    blockers.append("B6_SCOPE_CLOSURE_ORDER")
                scope_close_idx[sname] = idx

        for tid, cnt in term_counts.items():
            if cnt != 1:
                errors.append(f"Task {tid!r} emitted {cnt} terminal events (expected 1)")
                blockers.append("B5_SINGLE_TERMINAL_EVENT")

        # Verify scope_closed happens AFTER every task in that scope and AFTER every child scope
        for sname, close_i in scope_close_idx.items():
            for tid, tinfo in actual["tasks"].items():
                if tinfo.get("scope") == sname:
                    if tid in task_end_idx and task_end_idx[tid] > close_i:
                        errors.append(
                            f"Premature scope_closed for {sname!r} (idx={close_i}) "
                            f"before task {tid!r} terminated (idx={task_end_idx[tid]})"
                        )
                        blockers.append("B6_SCOPE_CLOSURE_ORDER")
            for cname, cinfo in actual["scopes"].items():
                if cinfo.get("parent") == sname:
                    if cname not in scope_close_idx or scope_close_idx[cname] > close_i:
                        errors.append(
                            f"Premature scope_closed for parent {sname!r} before child {cname!r}"
                        )
                        blockers.append("B6_SCOPE_CLOSURE_ORDER")

        # Verify tasks with deferred cleanup didn't emit defer events AFTER scope closed
        for idx, ev in enumerate(trace):
            if ev.get("event") in ("defer_started", "defer_finished", "defer_error"):
                tid = ev.get("task")
                tinfo = actual["tasks"].get(tid) or {}
                sname = tinfo.get("scope")
                if sname in scope_close_idx and idx > scope_close_idx[sname]:
                    errors.append(
                        f"Cleanup event {ev.get('event')} for {tid!r} occurred after scope {sname!r} closed"
                    )
                    blockers.append("B6_SCOPE_CLOSURE_ORDER")

    # 5. Exact reference state & trace equivalence
    if actual["status"] != expected["status"]:
        errors.append(f"status mismatch: expected {expected['status']!r}, got {actual['status']!r}")
    if actual["deadlocked_tasks"] != expected["deadlocked_tasks"]:
        errors.append(
            f"deadlocked_tasks mismatch: expected {expected['deadlocked_tasks']}, got {actual['deadlocked_tasks']}"
        )

    if set(actual["tasks"].keys()) != set(expected["tasks"].keys()):
        errors.append(
            f"task keys mismatch: expected {sorted(expected['tasks'])}, got {sorted(actual['tasks'])}"
        )
    else:
        for tid, exp_t in expected["tasks"].items():
            act_t = actual["tasks"][tid]
            for field_name in (
                "state",
                "scope",
                "emits",
                "received",
                "eof_received",
                "error",
                "cleanup_errors",
                "defers_run",
                "held_permits",
            ):
                if act_t.get(field_name) != exp_t[field_name]:
                    errors.append(
                        f"task {tid!r}.{field_name}: expected {exp_t[field_name]!r}, got {act_t.get(field_name)!r}"
                    )

    for sname, exp_sc in expected["scopes"].items():
        act_sc = actual["scopes"].get(sname)
        if not isinstance(act_sc, dict):
            errors.append(f"Missing scope {sname!r}")
            continue
        for field_name in ("parent", "cancelled", "closed"):
            if act_sc.get(field_name) != exp_sc[field_name]:
                errors.append(
                    f"scope {sname!r}.{field_name}: expected {exp_sc[field_name]!r}, got {act_sc.get(field_name)!r}"
                )

    for sname, exp_sem in expected["semaphores"].items():
        act_sem = actual["semaphores"].get(sname, {})
        for field_name in ("capacity", "available", "holders", "waiters", "pending_handoffs"):
            if act_sem.get(field_name) != exp_sem[field_name]:
                errors.append(
                    f"semaphore {sname!r}.{field_name}: expected {exp_sem[field_name]!r}, got {act_sem.get(field_name)!r}"
                )

    for cname, exp_ch in expected["channels"].items():
        act_ch = actual["channels"].get(cname, {})
        for field_name in (
            "capacity",
            "closed",
            "buffer",
            "sent_count",
            "recv_count",
            "recv_waiters",
            "send_waiters",
            "pending_recv_wakeups",
            "pending_send_wakeups",
        ):
            if act_ch.get(field_name) != exp_ch[field_name]:
                errors.append(
                    f"channel {cname!r}.{field_name}: expected {exp_ch[field_name]!r}, got {act_ch.get(field_name)!r}"
                )

    if isinstance(trace, list):
        exp_canon = _canonical_trace(expected["trace"])
        act_canon = _canonical_trace(trace)
        if act_canon != exp_canon:
            errors.append(
                f"canonical trace mismatch: expected {len(exp_canon)} events, got {len(act_canon)} events"
            )
            for i in range(min(len(exp_canon), len(act_canon))):
                if exp_canon[i] != act_canon[i]:
                    errors.append(
                        f"  first diff at canonical event #{i}: expected {exp_canon[i]}, got {act_canon[i]}"
                    )
                    break

    return (len(errors) == 0 and len(blockers) == 0), errors, sorted(set(blockers))
