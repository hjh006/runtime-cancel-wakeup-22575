from __future__ import annotations

import copy
import json
import sys
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

SCHEDULED, READY, WAITING, CLEANING_UP = "SCHEDULED", "READY", "WAITING", "CLEANING_UP"
COMPLETED, CANCELLED, FAILED = "COMPLETED", "CANCELLED", "FAILED"
TERMINAL_STATES = frozenset({COMPLETED, CANCELLED, FAILED})


@dataclass
class Task:
    id: str
    scope: str
    ops: List[Dict[str, Any]]
    start_tick: int = 0
    pc: int = 0
    state: str = SCHEDULED
    shield_depth: int = 0
    cancel_requested: bool = False
    in_cleanup: bool = False
    exit_reason: Optional[str] = None
    error: Optional[str] = None
    waiting_on: Optional[Tuple[str, str]] = None
    pending_wakeup: Optional[Tuple[str, str]] = None
    defers: List[Dict[str, Any]] = field(default_factory=list)
    active_defer: Optional[Dict[str, Any]] = None
    defers_run: List[str] = field(default_factory=list)
    cleanup_errors: List[Dict[str, str]] = field(default_factory=list)
    emits: List[str] = field(default_factory=list)
    received: List[Any] = field(default_factory=list)
    eof_received: int = 0


@dataclass
class Scope:
    name: str
    parent: Optional[str]
    children: List[str] = field(default_factory=list)
    tasks: List[str] = field(default_factory=list)
    join_waiters: Deque[str] = field(default_factory=deque)
    cancelled: bool = False
    closed: bool = False
    closed_tick: Optional[int] = None


@dataclass
class Semaphore:
    name: str
    capacity: int
    available: int
    waiters: Deque[str] = field(default_factory=deque)
    pending_handoffs: List[str] = field(default_factory=list)
    holders: Dict[str, int] = field(default_factory=dict)


@dataclass
class Channel:
    name: str
    capacity: int
    closed: bool = False
    buffer: Deque[Any] = field(default_factory=deque)
    recv_waiters: Deque[str] = field(default_factory=deque)
    send_waiters: Deque[str] = field(default_factory=deque)
    pending_recv_wakeups: List[str] = field(default_factory=list)
    pending_send_wakeups: List[str] = field(default_factory=list)
    sent_count: int = 0
    recv_count: int = 0


class RuntimeEngine:
    """Deterministic step-driven cooperative concurrency runtime."""

    def __init__(self, workload: Dict[str, Any]) -> None:
        workload = copy.deepcopy(workload)
        self.max_ticks = int(workload.get("max_ticks", 1000))
        self.current_tick = 0
        self._seq = 0
        self._current_task_id: Optional[str] = None
        self.scopes: Dict[str, Scope] = {}
        self.semaphores: Dict[str, Semaphore] = {}
        self.channels: Dict[str, Channel] = {}
        self.tasks: Dict[str, Task] = {}
        self.task_order: List[str] = []
        self.ready_queue: Deque[str] = deque()
        self._ready_set: Set[str] = set()
        self.trace: List[Dict[str, Any]] = []
        self.events_by_tick: Dict[int, List[Dict[str, Any]]] = {}

        raw_scopes = dict(workload.get("scopes") or {})
        if "root" not in raw_scopes:
            raw_scopes = {"root": {"parent": None}, **raw_scopes}
        for sname, cfg in raw_scopes.items():
            self.scopes[sname] = Scope(sname, cfg.get("parent") if isinstance(cfg, dict) else None)
        for sname, sc in self.scopes.items():
            if sc.parent is not None:
                if sc.parent not in self.scopes:
                    raise ValueError(f"Unknown parent scope {sc.parent!r}")
                self.scopes[sc.parent].children.append(sname)
        for name, cfg in (workload.get("semaphores") or {}).items():
            cap = int(cfg["capacity"])
            if cap < 1:
                raise ValueError(f"Semaphore {name!r} capacity must be >= 1")
            self.semaphores[name] = Semaphore(name, cap, cap)
        for name, cfg in (workload.get("channels") or {}).items():
            cap = int(cfg["capacity"])
            if cap < 1:
                raise ValueError(f"Channel {name!r} capacity must be >= 1")
            self.channels[name] = Channel(name, cap)
        for spec in workload.get("tasks") or []:
            self._register_task(spec, default_scope="root", initial=True)
        for ev in workload.get("events") or []:
            self.events_by_tick.setdefault(int(ev["tick"]), []).append(dict(ev))

    def _register_task(
        self, spec: Dict[str, Any], default_scope: str, initial: bool = False
    ) -> Optional[str]:
        tid = str(spec["id"])
        if tid in self.tasks:
            if initial:
                raise ValueError(f"Duplicate task id {tid!r}")
            return f"DuplicateTask:{tid}"
        sname = str(spec.get("scope", default_scope))
        if sname not in self.scopes:
            if initial:
                raise ValueError(f"Unknown scope {sname!r}")
            return f"UnknownScope:{sname}"
        sc = self.scopes[sname]
        if not initial and sc.closed:
            return f"ScopeClosed:{sname}"
        start_tick = int(spec.get("start_tick", 0 if initial else self.current_tick))
        task = Task(tid, sname, [dict(op) for op in (spec.get("ops") or [])], start_tick)
        self.tasks[tid] = task
        self.task_order.append(tid)
        sc.tasks.append(tid)
        if not initial and sc.cancelled:
            task.state = READY if start_tick <= self.current_tick else SCHEDULED
            self._cancel_task(task)
        elif start_tick <= self.current_tick:
            task.state = READY
            self._enqueue_ready(task)
        else:
            task.state = SCHEDULED
        return None

    def _emit_trace(self, event: str, **fields: Any) -> None:
        self.trace.append({"tick": self.current_tick, "seq": self._seq, "event": event, **fields})
        self._seq += 1

    def _enqueue_ready(self, task: Task) -> None:
        if task.id not in self._ready_set:
            self.ready_queue.append(task.id)
            self._ready_set.add(task.id)

    def _remove_ready(self, task_id: str) -> None:
        if task_id in self._ready_set:
            self._ready_set.remove(task_id)
            self.ready_queue.remove(task_id)

    def _park(self, task: Task, kind: str, name: str, queue: Deque[str]) -> str:
        task.state = WAITING
        task.waiting_on = (kind, name)
        queue.append(task.id)
        return "parked"

    def _wake_waiter(self, task: Task, wakeup: Tuple[str, str]) -> None:
        task.waiting_on = None
        task.pending_wakeup = wakeup
        task.state = CLEANING_UP if task.in_cleanup else READY
        self._enqueue_ready(task)

    def _is_descendant_scope(self, candidate: str, ancestor: str) -> bool:
        cur = self.scopes[candidate].parent
        while cur is not None:
            if cur == ancestor:
                return True
            cur = self.scopes[cur].parent
        return False

    def _remove_from_wait_queue(self, task: Task) -> None:
        if task.waiting_on is None:
            return
        kind, name = task.waiting_on
        task.waiting_on = None
        if kind == "sem":
            q = self.semaphores[name].waiters
        elif kind == "ch_recv":
            q = self.channels[name].recv_waiters
        elif kind == "ch_send":
            q = self.channels[name].send_waiters
        elif kind == "scope":
            q = self.scopes[name].join_waiters
        else:
            return
        if task.id in q:
            q.remove(task.id)

    def _discard_pending_wakeup(self, task: Task) -> None:
        if task.pending_wakeup is None:
            return
        kind, name = task.pending_wakeup
        task.pending_wakeup = None
        if kind == "sem":
            sem = self.semaphores[name]
            if task.id in sem.pending_handoffs:
                sem.pending_handoffs.remove(task.id)
                sem.available += 1
                self._pump_semaphore(sem)
        elif kind == "ch_recv":
            ch = self.channels[name]
            if task.id in ch.pending_recv_wakeups:
                ch.pending_recv_wakeups.remove(task.id)
                self._pump_channel(ch)
        elif kind == "ch_send":
            ch = self.channels[name]
            if task.id in ch.pending_send_wakeups:
                ch.pending_send_wakeups.remove(task.id)
                self._pump_channel(ch)

    def _pump_semaphore(self, sem: Semaphore) -> None:
        while sem.available > 0 and sem.waiters:
            tid = sem.waiters.popleft()
            w = self.tasks[tid]
            if w.state == WAITING and w.waiting_on == ("sem", sem.name):
                sem.available -= 1
                sem.pending_handoffs.append(tid)
                self._wake_waiter(w, ("sem", sem.name))
                self._emit_trace("sem_handoff", task=tid, sem=sem.name)

    def _pump_channel(self, ch: Channel) -> None:
        while len(ch.buffer) > len(ch.pending_recv_wakeups) and ch.recv_waiters:
            tid = ch.recv_waiters.popleft()
            w = self.tasks[tid]
            if w.state == WAITING and w.waiting_on == ("ch_recv", ch.name):
                ch.pending_recv_wakeups.append(tid)
                self._wake_waiter(w, ("ch_recv", ch.name))
        if ch.closed:
            if len(ch.buffer) == 0:
                while ch.recv_waiters:
                    w = self.tasks[ch.recv_waiters.popleft()]
                    if w.state == WAITING and w.waiting_on == ("ch_recv", ch.name):
                        self._wake_waiter(w, ("ch_recv_eof", ch.name))
            while ch.send_waiters:
                w = self.tasks[ch.send_waiters.popleft()]
                if w.state == WAITING and w.waiting_on == ("ch_send", ch.name):
                    self._wake_waiter(w, ("ch_send_closed", ch.name))
        else:
            while len(ch.buffer) + len(ch.pending_send_wakeups) < ch.capacity and ch.send_waiters:
                tid = ch.send_waiters.popleft()
                w = self.tasks[tid]
                if w.state == WAITING and w.waiting_on == ("ch_send", ch.name):
                    ch.pending_send_wakeups.append(tid)
                    self._wake_waiter(w, ("ch_send", ch.name))

    def _close_channel(self, ch_name: str, by: str) -> None:
        ch = self.channels[ch_name]
        if not ch.closed:
            ch.closed = True
            self._emit_trace("ch_closed", ch=ch_name, by=by)
            self._pump_channel(ch)

    def _finalize_task(self, task: Task) -> None:
        if task.state in TERMINAL_STATES:
            return
        self._remove_ready(task.id)
        task.in_cleanup = False
        task.active_defer = None
        if task.exit_reason == "cancelled":
            task.state = CANCELLED
            self._emit_trace("task_cancelled", task=task.id)
        elif task.exit_reason == "failed":
            task.state = FAILED
            self._emit_trace("task_failed", task=task.id, error=task.error or "error")
        elif task.cleanup_errors:
            task.error = task.cleanup_errors[0]["error"]
            task.state = FAILED
            self._emit_trace("task_failed", task=task.id, error=task.error)
        else:
            task.state = COMPLETED
            self._emit_trace("task_completed", task=task.id)
        self._check_scope_closure(task.scope)

    def _enter_cleanup_or_finish(
        self, task: Task, exit_reason: str, error: Optional[str] = None
    ) -> None:
        task.exit_reason = exit_reason
        if error is not None and task.error is None:
            task.error = error
        if task.defers:
            task.in_cleanup = True
            task.state = CLEANING_UP
            self._enqueue_ready(task)
        else:
            self._finalize_task(task)

    def _check_scope_closure(self, scope_name: str) -> None:
        sc = self.scopes[scope_name]
        if sc.closed:
            return
        for tid in sc.tasks:
            if self.tasks[tid].state not in TERMINAL_STATES:
                return
        for child_name in sc.children:
            if not self.scopes[child_name].closed:
                return
        sc.closed = True
        sc.closed_tick = self.current_tick
        self._emit_trace("scope_closed", scope=sc.name)
        while sc.join_waiters:
            w = self.tasks[sc.join_waiters.popleft()]
            if w.state == WAITING and w.waiting_on == ("scope", sc.name):
                if w.cancel_requested and w.shield_depth == 0 and not w.in_cleanup:
                    w.waiting_on = None
                    self._enter_cleanup_or_finish(w, "cancelled")
                else:
                    self._wake_waiter(w, ("scope", sc.name))
        if sc.parent is not None:
            self._check_scope_closure(sc.parent)

    def _cancel_task(self, task: Task) -> None:
        if task.state in TERMINAL_STATES or task.in_cleanup:
            return
        task.cancel_requested = True
        if task.shield_depth > 0 or task.id == self._current_task_id:
            return
        if task.state == SCHEDULED:
            self._enter_cleanup_or_finish(task, "cancelled")
        elif task.state == WAITING:
            if task.waiting_on is not None and task.waiting_on[0] == "scope":
                target_scope = task.waiting_on[1]
                if self._is_descendant_scope(target_scope, task.scope):
                    self._cancel_scope(target_scope)
                    return
            self._remove_from_wait_queue(task)
            self._enter_cleanup_or_finish(task, "cancelled")
        elif task.state == READY:
            self._discard_pending_wakeup(task)
            if not task.defers:
                self._remove_ready(task.id)
            self._enter_cleanup_or_finish(task, "cancelled")

    def _cancel_scope(self, scope_name: str) -> None:
        sc = self.scopes[scope_name]
        if not sc.cancelled:
            sc.cancelled = True
            self._emit_trace("scope_cancelled", scope=sc.name)
        for tid in list(sc.tasks):
            self._cancel_task(self.tasks[tid])
        for child_name in list(sc.children):
            self._cancel_scope(child_name)
        self._check_scope_closure(sc.name)

    def _exec_op(self, task: Task, op: Dict[str, Any]) -> Any:
        kind = op["op"]
        if kind == "yield":
            return "advance"
        if kind == "emit":
            msg = str(op["msg"])
            task.emits.append(msg)
            self._emit_trace("emit", task=task.id, msg=msg)
            return "advance"
        if kind == "acquire":
            name, sem = str(op["sem"]), self.semaphores[str(op["sem"])]
            if task.pending_wakeup == ("sem", name):
                task.pending_wakeup = None
                sem.pending_handoffs.remove(task.id)
            elif sem.available > 0 and not sem.waiters:
                sem.available -= 1
            else:
                return self._park(task, "sem", name, sem.waiters)
            sem.holders[task.id] = sem.holders.get(task.id, 0) + 1
            self._emit_trace("sem_acquired", task=task.id, sem=name)
            return "advance"
        if kind == "release":
            name, sem = str(op["sem"]), self.semaphores[str(op["sem"])]
            held = sem.holders.get(task.id, 0)
            if held <= 0:
                return ("error", f"PermitNotHeld:{name}")
            if held == 1:
                del sem.holders[task.id]
            else:
                sem.holders[task.id] = held - 1
            sem.available += 1
            self._emit_trace("sem_released", task=task.id, sem=name)
            self._pump_semaphore(sem)
            return "advance"
        if kind == "send":
            name, val, ch = str(op["ch"]), op.get("value"), self.channels[str(op["ch"])]
            if task.pending_wakeup == ("ch_send", name):
                task.pending_wakeup = None
                if task.id in ch.pending_send_wakeups:
                    ch.pending_send_wakeups.remove(task.id)
                if ch.closed:
                    return ("error", f"ChannelClosed:{name}")
            elif task.pending_wakeup == ("ch_send_closed", name):
                task.pending_wakeup = None
                return ("error", f"ChannelClosed:{name}")
            elif ch.closed:
                return ("error", f"ChannelClosed:{name}")
            elif len(ch.buffer) + len(ch.pending_send_wakeups) >= ch.capacity or ch.send_waiters:
                return self._park(task, "ch_send", name, ch.send_waiters)
            ch.buffer.append(val)
            ch.sent_count += 1
            self._emit_trace("ch_sent", task=task.id, ch=name, value=val)
            self._pump_channel(ch)
            return "advance"
        if kind == "recv":
            name, ch = str(op["ch"]), self.channels[str(op["ch"])]
            if task.pending_wakeup == ("ch_recv", name):
                task.pending_wakeup = None
                ch.pending_recv_wakeups.remove(task.id)
            elif task.pending_wakeup == ("ch_recv_eof", name):
                task.pending_wakeup = None
                task.eof_received += 1
                self._emit_trace("ch_recv", task=task.id, ch=name, value=None, eof=True)
                return "advance"
            elif len(ch.buffer) > len(ch.pending_recv_wakeups) and not ch.recv_waiters:
                pass
            elif ch.closed and len(ch.buffer) == 0:
                task.eof_received += 1
                self._emit_trace("ch_recv", task=task.id, ch=name, value=None, eof=True)
                return "advance"
            else:
                return self._park(task, "ch_recv", name, ch.recv_waiters)
            val = ch.buffer.popleft()
            ch.recv_count += 1
            task.received.append(val)
            self._emit_trace("ch_recv", task=task.id, ch=name, value=val, eof=False)
            self._pump_channel(ch)
            return "advance"
        if kind == "close_channel":
            self._close_channel(str(op["ch"]), by=task.id)
            return "advance"
        if kind == "shield_enter":
            task.shield_depth += 1
            return "advance"
        if kind == "shield_exit":
            if task.shield_depth <= 0:
                return ("error", "ShieldUnderflow")
            task.shield_depth -= 1
            return "advance"
        if kind == "defer":
            task.defers.append({"id": str(op["id"]), "ops": [dict(s) for s in (op.get("ops") or [])]})
            return "advance"
        if kind == "cancel_task":
            self._cancel_task(self.tasks[str(op["task"])])
            return "advance"
        if kind == "cancel_scope":
            self._cancel_scope(str(op["scope"]))
            return "advance"
        if kind == "wait_scope":
            sname = str(op["scope"])
            if task.pending_wakeup == ("scope", sname):
                task.pending_wakeup = None
                return "advance"
            sc = self.scopes[sname]
            return "advance" if sc.closed else self._park(task, "scope", sname, sc.join_waiters)
        if kind == "spawn":
            err = self._register_task(op["task"], default_scope=task.scope, initial=False)
            return ("error", err) if err else "advance"
        if kind == "fail":
            return ("error", str(op.get("error", "TaskError")))
        return ("error", f"UnknownOp:{kind}")

    def _step_cleanup(self, task: Task) -> None:
        if task.active_defer is None:
            while task.defers:
                frame = task.defers.pop()
                did, ops = frame["id"], frame["ops"]
                task.defers_run.append(did)
                self._emit_trace("defer_started", task=task.id, defer_id=did)
                if not ops:
                    self._emit_trace("defer_finished", task=task.id, defer_id=did, status="ok")
                    continue
                task.active_defer = {"id": did, "ops": ops, "pc": 0}
                break
            if task.active_defer is None:
                self._finalize_task(task)
                return
        outcome = self._exec_op(task, task.active_defer["ops"][task.active_defer["pc"]])
        if outcome == "parked":
            return
        did = task.active_defer["id"]
        if isinstance(outcome, tuple) and outcome[0] == "error":
            task.cleanup_errors.append({"defer_id": did, "error": outcome[1]})
            self._emit_trace("defer_error", task=task.id, defer_id=did, error=outcome[1])
            self._emit_trace("defer_finished", task=task.id, defer_id=did, status="error")
            task.active_defer = None
            if task.defers:
                self._enqueue_ready(task)
            else:
                self._finalize_task(task)
            return
        task.active_defer["pc"] += 1
        if task.active_defer["pc"] >= len(task.active_defer["ops"]):
            self._emit_trace("defer_finished", task=task.id, defer_id=did, status="ok")
            task.active_defer = None
            self._enqueue_ready(task) if task.defers else self._finalize_task(task)
        else:
            self._enqueue_ready(task)

    def _step_task(self, task: Task) -> None:
        if task.state in TERMINAL_STATES:
            return
        self._current_task_id = task.id
        try:
            if task.in_cleanup:
                self._step_cleanup(task)
                return
            if task.pc >= len(task.ops):
                self._enter_cleanup_or_finish(task, "completed")
                return
            outcome = self._exec_op(task, task.ops[task.pc])
            if outcome == "parked":
                return
            if isinstance(outcome, tuple) and outcome[0] == "error":
                self._enter_cleanup_or_finish(task, "failed", error=outcome[1])
                return
            task.pc += 1
            if task.cancel_requested and task.shield_depth == 0:
                self._enter_cleanup_or_finish(task, "cancelled")
            elif task.pc >= len(task.ops):
                self._enter_cleanup_or_finish(task, "completed")
            else:
                self._enqueue_ready(task)
        finally:
            self._current_task_id = None

    def run(self) -> Dict[str, Any]:
        ticks_executed = 0
        for tick in range(self.max_ticks):
            self.current_tick = tick
            activated = False
            for tid in self.task_order:
                t = self.tasks[tid]
                if t.state == SCHEDULED and t.start_tick == tick:
                    t.state = READY
                    self._enqueue_ready(t)
                    activated = True
            ext_events = self.events_by_tick.get(tick) or []
            for ev in ext_events:
                action = ev["action"]
                if action == "cancel_task":
                    self._cancel_task(self.tasks[str(ev["task"])])
                elif action == "cancel_scope":
                    self._cancel_scope(str(ev["scope"]))
                elif action == "close_channel":
                    self._close_channel(str(ev["ch"]), by="external")
                else:
                    raise ValueError(f"Unknown external event action {action!r}")
            if self.ready_queue:
                tid = self.ready_queue.popleft()
                self._ready_set.discard(tid)
                self._step_task(self.tasks[tid])
                ticks_executed = tick + 1
                continue
            has_future = any(
                t.state == SCHEDULED and t.start_tick > tick for t in self.tasks.values()
            ) or any(et > tick for et in self.events_by_tick)
            if activated or ext_events or has_future:
                ticks_executed = tick + 1
            if not has_future:
                break
        deadlocked = [tid for tid in self.task_order if self.tasks[tid].state == WAITING]
        all_terminal = all(t.state in TERMINAL_STATES for t in self.tasks.values())
        has_work = bool(self.ready_queue) or any(t.state == SCHEDULED for t in self.tasks.values())
        status = "ok" if all_terminal else ("deadlock" if deadlocked and not has_work else "max_ticks_exceeded")
        held: Dict[str, Dict[str, int]] = {tid: {} for tid in self.task_order}
        for sname, sem in self.semaphores.items():
            for tid, count in sem.holders.items():
                if count > 0:
                    held[tid][sname] = count
        return {
            "status": status,
            "ticks": ticks_executed,
            "tasks": {
                tid: {
                    "state": self.tasks[tid].state, "scope": self.tasks[tid].scope,
                    "emits": list(self.tasks[tid].emits), "received": list(self.tasks[tid].received),
                    "eof_received": self.tasks[tid].eof_received, "error": self.tasks[tid].error,
                    "cleanup_errors": [dict(e) for e in self.tasks[tid].cleanup_errors],
                    "defers_run": list(self.tasks[tid].defers_run),
                    "shield_depth": self.tasks[tid].shield_depth, "held_permits": dict(held[tid]),
                }
                for tid in self.task_order
            },
            "scopes": {
                s: {"parent": sc.parent, "cancelled": sc.cancelled, "closed": sc.closed, "closed_tick": sc.closed_tick}
                for s, sc in self.scopes.items()
            },
            "semaphores": {
                s: {"capacity": sem.capacity, "available": sem.available, "holders": dict(sem.holders),
                    "waiters": list(sem.waiters), "pending_handoffs": list(sem.pending_handoffs)}
                for s, sem in self.semaphores.items()
            },
            "channels": {
                c: {"capacity": ch.capacity, "closed": ch.closed, "buffer": list(ch.buffer),
                    "sent_count": ch.sent_count, "recv_count": ch.recv_count,
                    "recv_waiters": list(ch.recv_waiters), "send_waiters": list(ch.send_waiters),
                    "pending_recv_wakeups": list(ch.pending_recv_wakeups),
                    "pending_send_wakeups": list(ch.pending_send_wakeups)}
                for c, ch in self.channels.items()
            },
            "deadlocked_tasks": deadlocked,
            "trace": list(self.trace),
        }


def run(workload: Dict[str, Any]) -> Dict[str, Any]:
    """Execute a deterministic concurrency workload and return the final runtime state."""
    return RuntimeEngine(workload).run()


def main(argv: Optional[List[str]] = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        sys.stderr.write("Usage: python3 engine.py <workload.json>\n")
        return 2
    with open(args[0], "r", encoding="utf-8") as fh:
        workload = json.load(fh)
    sys.stdout.write(json.dumps(run(workload), indent=2, sort_keys=False) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
