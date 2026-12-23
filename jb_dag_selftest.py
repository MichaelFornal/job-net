#!/usr/bin/env python3
"""
jb_dag_selftest.py -- offline proof of the jb_dag engine: plan validation,
dependency semantics, resource pools, the egress priority rule, stop.

    python3 jb_dag_selftest.py        # no network, writes nothing

Every run() goes through run_bounded(), which runs it on a daemon thread and
joins with a generous timeout, so a scheduler deadlock reads as a FAIL rather
than a hung selftest.  Concurrency checks are ordered with Events and polled
state (wait_until), never with a race between two sleeps; the sleeps that
remain (<= 50 ms) only make overlap observable.
"""
from __future__ import annotations

import contextlib
import dataclasses
import functools
import io
import json
import os
import sys
import threading
import time

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)

import jb_dag as D  # noqa: E402

_results = []


def check(name, cond, detail=""):
    _results.append(bool(cond))
    print(("PASS " if cond else "FAIL ") + name
          + ("" if cond or not detail else f"  {detail}"), flush=True)


def quiet(_msg):
    pass


def R(name, chain="t", cls="refresh", **kw):
    """A row in the shared chain "t" (id t/<name>)."""
    return D.Row(chain=chain, name=name, cls=cls, **kw)


def E(name, w, prio=0, **kw):
    """An egress row: its own single-row chain, id <name>/<name>."""
    res = dict(kw.pop("resources", {}))
    res["egress"] = w
    return D.Row(chain=name, name=name, cls="refresh", resources=res,
                 priority=prio, **kw)


def problems(rows, **kw):
    """build() problems, or None when the plan is accepted."""
    try:
        D.build(rows, warn=quiet, **kw)
        return None
    except D.PlanError as e:
        return e.problems


def wait_until(pred, timeout=3.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        time.sleep(0.005)
    return pred()


class Rec:
    """execute() stand-in: records start order, threads, in-use per pool."""

    def __init__(self, behave=None, sleep=0.0):
        self.behave = behave or {}
        self.sleep = sleep
        self.lock = threading.Lock()
        self.started = []
        self.ended = []
        self.thread = {}
        self.cur = {}
        self.max = {}
        self.running = 0
        self.max_running = 0

    def __call__(self, row):
        with self.lock:
            self.started.append(row.id)
            self.thread[row.id] = threading.get_ident()
            self.running += 1
            self.max_running = max(self.max_running, self.running)
            for r, w in row.resources.items():
                self.cur[r] = self.cur.get(r, 0) + w
                self.max[r] = max(self.max.get(r, 0), self.cur[r])
        try:
            fn = self.behave.get(row.id)
            if fn is not None:
                return fn(row)
            if self.sleep:
                time.sleep(self.sleep)
            return True
        finally:
            with self.lock:
                self.running -= 1
                for r, w in row.resources.items():
                    self.cur[r] -= w
                self.ended.append(row.id)


def run_bounded(graph, execute, caps=None, stop=None, timeout=10.0,
                pools=None, **kw):
    """run() on a daemon thread; box["res"] is its result, box["timeout"]
    is set when it did not return in time (a deadlock)."""
    pools = pools if pools is not None else D.Pools(caps or {})
    stop = stop if stop is not None else threading.Event()
    box = {"pools": pools, "stop": stop}

    def go():
        box["caller"] = threading.get_ident()
        try:
            box["res"] = D.run(graph, execute, pools=pools, stop=stop, **kw)
        except BaseException as e:      # noqa: BLE001 -- reported as FAIL
            box["err"] = e

    t = threading.Thread(target=go, daemon=True)
    t.start()
    t.join(timeout)
    if t.is_alive():
        box["timeout"] = True
        stop.set()
    return box


def _fail(_row):
    return False


TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


# ------------------------------------------------------------ plan checks
@test
def t_unknown_dep():
    p = problems([R("a"), R("b", after=("t/nope",))])
    check("unknown_dep_errors", p is not None
          and any("t/nope" in x for x in p), p)
    p = problems([R("a"), R("b", needs=D.Dep("t/gone"))])
    check("unknown_needs_dep_errors", p is not None
          and any("t/gone" in x for x in p), p)


@test
def t_optional_unplanned():
    rows = [R("b", after=D.Dep("x/absent", optional=True),
              needs=(D.Dep("y/absent", optional=True),))]
    g = D.build(rows, warn=quiet)
    check("optional_dep_unplanned_resolves", g.preds("t/b") == [],
          g.preds("t/b"))
    box = run_bounded(g, Rec())
    check("optional_dep_unplanned_runs (no wait forever)",
          box.get("res") == {"t/b": "ok"}, box)
    g = D.build([R("a"), R("b", after=D.Dep("t/a", optional=True))],
                warn=quiet)
    check("optional_dep_planned_kept",
          g.preds("t/b") == [D.Dep("t/a", "after", True)]
          and g.reach("t/a", "t/b"), g.preds("t/b"))


@test
def t_cycle():
    p = problems([R("a", after=("t/b",)), R("b", needs=("t/a",)), R("c")])
    check("cycle_errors", p is not None
          and any("cycle" in x and "t/a" in x and "t/b" in x for x in p), p)
    p = problems([R("a", after=("t/a",))])
    check("self_dep_is_cycle", p is not None
          and any("cycle" in x for x in p), p)


@test
def t_duplicate():
    p = problems([R("a"), R("a")])
    check("duplicate_id_errors", p is not None
          and any("t/a" in x and "duplicate" in x for x in p), p)


@test
def t_writes():
    W = D.Write
    p = problems([R("a", writes=(W("logs/x.json", "rmw"),)),
                  R("b", writes=(W("logs/x.json", "rmw"),))])
    check("rmw_rmw_concurrent_conflict_errors", p is not None
          and any("logs/x.json" in x and "t/a" in x and "t/b" in x
                  for x in p), p)
    rows = [R("a", writes=(W("logs/x.json", "rmw"),)),
            R("m", needs=("t/a",)),
            R("b", needs=("t/m",), writes=(W("logs/x.json", "rmw"),))]
    p = problems(rows)
    g = D.build(rows, warn=quiet) if p is None else None
    check("rmw_ordered_ok", p is None and g.reach("t/a", "t/b")
          and not g.concurrent("t/a", "t/b"), p)
    p = problems([R("a", writes=(W("db", "locked"),)),
                  R("b", writes=(W("db", "locked"),))])
    check("locked_locked_ok", p is None, p)
    p = problems([R("a", writes=(W("db", "locked"),)),
                  R("b", writes=(W("db", "rmw"),))])
    check("locked_rmw_conflict_errors", p is not None, p)
    p = problems([R("a", writes=(W("f.jsonl", "append"),)),
                  R("b", writes=(W("f.jsonl", "replace"),))])
    check("append_replace_conflict_errors", p is not None, p)
    p = problems([R("a", writes=(W("f.jsonl", "append"),)),
                  R("b", writes=(W("f.jsonl", "append"),))])
    check("append_append_ok", p is None, p)
    p = problems([R("a", writes=(W("f.jsonl", "append"),)),
                  R("b", writes=(W("f.jsonl", "rmw"),),
                    waivers=("t/a",))])
    check("waiver_clears_conflict", p is None, p)
    p = problems([R("a", writes=(W("f", "sideways"),))])
    check("bad_write_mode_errors", p is not None, p)


@test
def t_deadline():
    def fn(_row):
        return True
    rows = [R("a", argv=["x.py"]), R("f", func=fn)]
    warns = []
    try:
        D.build(rows, warn=warns.append)
        ok = True
    except D.PlanError as e:
        ok = e
    dl = [w for w in warns if "deadline" in w]
    p = problems(rows, deadline_required=True)
    check("missing_deadline_warns_then_errors",
          ok is True and any("t/a" in w for w in dl)
          and not any("t/f" in w for w in dl)
          and p is not None and any("t/a" in x and "deadline" in x
                                    for x in p)
          and not any("t/f" in x for x in p), (ok, warns, p))
    p = problems([R("a", argv=["x.py"], deadline=60)], deadline_required=True)
    check("deadline_set_passes_when_required", p is None, p)


@test
def t_egress_rules():
    p = problems([E("solo", 10), R("x", chain="solo")])
    check("egress_only_on_single_row_chains", p is not None
          and any("egress" in x for x in p), p)
    p = problems([R("a", priority=1)])
    check("priority_only_with_egress", p is not None
          and any("priority" in x for x in p), p)
    p = problems([E("w", 64, prio=1), E("z", 0)])
    check("egress_weight_zero_and_priority_ok", p is None, p)


@test
def t_topo():
    g = D.build([R("x", after=("t/y",)), R("y"), R("z")], warn=quiet)
    check("topo_order_table_tiebreak", g.order == ["t/y", "t/x", "t/z"],
          g.order)


# --------------------------------------------------------- run semantics
@test
def t_needs_after():
    rows = [R("a"), R("b", needs="t/a"), R("c", needs=("t/b",)),
            R("d", after=("t/a",)), R("e", after=("t/c",))]
    g = D.build(rows, warn=quiet)
    rec = Rec({"t/a": _fail})
    events = []
    box = run_bounded(g, rec, on_event=lambda ev, row, det:
                      events.append((ev, row.id, det)))
    res = box.get("res") or {}
    check("needs_failure_skips_chain",
          res.get("t/a") == "failed" and res.get("t/b") == "dep-skipped"
          and res.get("t/c") == "dep-skipped"
          and "t/b" not in rec.started and "t/c" not in rec.started
          and ("dep-skipped", "t/b", "t/a") in events, (box, events))
    check("after_failure_still_runs",
          res.get("t/d") == "ok" and res.get("t/e") == "ok"
          and rec.started.index("t/d") > rec.started.index("t/a")
          and rec.ended.index("t/a") < rec.started.index("t/d"),
          (res, rec.started, rec.ended))


@test
def t_execute_raises():
    def boom(_row):
        raise RuntimeError("selftest boom")
    g = D.build([R("a"), R("b", needs=("t/a",))], warn=quiet)
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        box = run_bounded(g, Rec({"t/a": boom}))
    check("execute_exception_is_failed (traceback printed)",
          box.get("res") == {"t/a": "failed", "t/b": "dep-skipped"}
          and "selftest boom" in err.getvalue(), (box, err.getvalue()))


@test
def t_launch_failures_are_terminal():
    """Every row gets exactly one terminal on_event, even when its pool
    acquire raises or its thread cannot start (run_all's per-chain bookkeeping
    keys off these events)."""
    class BadPools(D.Pools):
        def acquire(self, row, stop):
            if row.id == "t/a":
                raise RuntimeError("selftest acquire boom")
            return super().acquire(row, stop)

    g = D.build([R("a"), R("b", needs=("t/a",)), R("c")], warn=quiet)
    ev = []
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        box = run_bounded(g, Rec(), pools=BadPools({}),
                          on_event=lambda e, row, d: ev.append((e, row.id, d)))
    term = [x for x in ev if x[0] != "start"]
    check("acquire_raise_emits_terminal_end",
          box.get("res") == {"t/a": "failed", "t/b": "dep-skipped",
                             "t/c": "ok"}
          and ("end", "t/a", "failed") in ev
          and ("start", "t/a", "") not in ev
          and sorted(x[1] for x in term) == ["t/a", "t/b", "t/c"],
          (box, ev))

    # A PRIORITY row whose acquire raises was already queued by register();
    # left in the queue it would hold every lower egress row back for ever.
    class BadPrio(D.Pools):
        def acquire(self, row, stop):
            if row.id == "hi/hi":
                raise RuntimeError("selftest acquire boom")
            return super().acquire(row, stop)

    g = D.build([E("hi", 10, prio=1), E("lo", 10)], warn=quiet)
    with contextlib.redirect_stderr(io.StringIO()):
        box = run_bounded(g, Rec(), pools=BadPrio({"egress": 100}),
                          timeout=5.0)
    check("acquire_raise_leaves_no_priority_waiter (a lower egress row "
          "still runs)",
          box.get("res") == {"hi/hi": "failed", "lo/lo": "ok"}
          and not box.get("timeout"), box)

    real = D.threading.Thread

    class NoStart(real):
        def start(self):
            if self.name == "dag:t/a":
                raise RuntimeError("can't start new thread (selftest)")
            return super().start()

    ev2 = []
    D.threading.Thread = NoStart
    try:
        with contextlib.redirect_stderr(io.StringIO()):
            res = D.run(D.build([R("a"), R("b", needs=("t/a",))],
                                warn=quiet),
                        Rec(), pools=D.Pools({}), stop=threading.Event(),
                        on_event=lambda e, row, d: ev2.append((e, row.id, d)))
    finally:
        D.threading.Thread = real
    check("thread_start_failure_emits_terminal_end",
          res == {"t/a": "failed", "t/b": "dep-skipped"}
          and ("end", "t/a", "failed") in ev2
          and [x[1] for x in ev2 if x[0] != "start"] == ["t/a", "t/b"],
          (res, ev2))


@test
def t_dump_tags():
    """run_all names its closures with `_plan_tag` (truncate(<paths>),
    rowcheck:<chain>, built:<name>) and may hand a compiled regex as
    partial_ok: dump() renders the tag and the bare pattern."""
    import re

    def _t():
        pass
    _t._plan_tag = "truncate(/x/a.jsonl)"
    g = D.build([R("a", argv=["a.py"], pre=_t,
                   skip_if=lambda: False, partial_ok=re.compile(r"Done\. \d+"))],
                warn=quiet)
    ra = g.dump()["rows"]["t/a"]
    check("dump_prefers_plan_tag_and_regex_pattern",
          ra["pre"] == "truncate(/x/a.jsonl)" and ra["skip_if"] == "<lambda>"
          and ra["partial_ok"] == r"Done\. \d+", ra)


@test
def t_egress_cap():
    g = D.build([E(f"e{i}", 30) for i in range(10)], warn=quiet)
    rec = Rec(sleep=0.03)
    box = run_bounded(g, rec, caps={"egress": 100})
    res = box.get("res") or {}
    check("egress_cap_never_exceeded",
          len(res) == 10 and set(res.values()) == {"ok"}
          and rec.max.get("egress", 0) <= 100
          and rec.max.get("egress", 0) >= 60, (box, rec.max))
    g = D.build([E("big", 500), E("small", 30)], warn=quiet)
    rec = Rec(sleep=0.02)
    box = run_bounded(g, rec, caps={"egress": 100})
    check("weight_clamped_to_cap (heavier than cap runs alone)",
          box.get("res") == {"big/big": "ok", "small/small": "ok"}
          and rec.max_running == 1, (box, rec.max_running))


@test
def t_priority_first():
    rows = [E(f"p{i}", 10) for i in range(3)] + [E("workday", 64, prio=1)] \
        + [E(f"p{i}", 10) for i in range(3, 6)]
    g = D.build(rows, warn=quiet)
    rec = Rec(sleep=0.03)
    box = run_bounded(g, rec, caps={"egress": 100})
    pools = box["pools"]
    res = box.get("res") or {}
    check("priority_admitted_first",
          len(res) == 7 and set(res.values()) == {"ok"}
          and pools.admitted[:1] == ["workday/workday"]
          and rec.max.get("egress", 0) <= 100, (box, pools.admitted))


@test
def t_no_backfill():
    pools = D.Pools({"egress": 100})
    stop = threading.Event()
    r0, h, s = E("r0", 50), E("h", 64, prio=1), E("s", 10)
    got = {}

    def take(row):
        if pools.acquire(row, stop):
            got[row.id] = time.monotonic()

    first = pools.acquire(r0, stop)
    th = threading.Thread(target=take, args=(h,), daemon=True)
    th.start()
    reg_h = wait_until(lambda: "h/h" in pools._waiting)
    ts = threading.Thread(target=take, args=(s,), daemon=True)
    ts.start()
    reg_s = wait_until(lambda: "s/s" in pools._waiting)
    time.sleep(0.05)
    held_back = "s/s" not in got and "h/h" not in got
    pools.release(r0)
    th.join(5)
    ts.join(5)
    check("no_backfill_past_waiting_priority",
          first and reg_h and reg_s and held_back
          and pools.admitted == ["r0/r0", "h/h", "s/s"],
          (reg_h, reg_s, held_back, pools.admitted))
    pools.release(h)
    pools.release(s)
    check("pools_release_returns_permits", pools._free == {"egress": 100},
          pools._free)


@test
def t_weight_zero():
    box_pools = {}
    rec = None

    def t_exec(_row):
        # B must hold its 50 before H registers, or H would simply win.
        return wait_until(lambda: "b/b" in box_pools["p"].admitted)

    def n_exec(_row):
        # H is waiting (50 free < 64); Z (weight 0) must queue behind it.
        ok = wait_until(lambda: "h/h" in box_pools["p"]._waiting
                        and "z/z" in box_pools["p"]._waiting)
        time.sleep(0.05)
        n_exec.z_held = ok and "z/z" not in rec.started
        release_b.set()
        return True

    release_b = threading.Event()
    rows = [E("b", 50), R("t"),
            E("h", 64, prio=1, after=("t/t",)),
            E("z", 0, after=("t/t",)),
            R("n", after=("t/t",))]
    g = D.build(rows, warn=quiet)
    pools = D.Pools({"egress": 100})
    box_pools["p"] = pools
    rec = Rec({"b/b": lambda _r: release_b.wait(5), "t/t": t_exec,
               "t/n": n_exec})
    box = run_bounded(g, rec, pools=pools)
    res = box.get("res") or {}
    adm = pools.admitted
    check("weight_zero_participant_orders_behind_priority",
          set(res.values()) == {"ok"} and len(res) == 5
          and getattr(n_exec, "z_held", False)
          and adm.index("h/h") < adm.index("z/z")
          and rec.started.index("t/n") < rec.started.index("h/h"),
          (box, adm, rec.started, getattr(n_exec, "z_held", None)))


@test
def t_heavy_triage():
    g = D.build([R(f"h{i}", resources={"heavy": 1}) for i in range(5)],
                warn=quiet)
    rec = Rec(sleep=0.04)
    box = run_bounded(g, rec, caps={"heavy": 2, "triage_db": 1})
    res = box.get("res") or {}
    check("heavy_cap_two", len(res) == 5 and set(res.values()) == {"ok"}
          and rec.max_running == 2, (box, rec.max_running))
    g = D.build([R(f"w{i}", resources={"triage_db": 1}) for i in range(4)],
                warn=quiet)
    rec = Rec(sleep=0.02)
    box = run_bounded(g, rec, caps={"heavy": 2, "triage_db": 1})
    res = box.get("res") or {}
    check("triage_db_exclusive", len(res) == 4
          and set(res.values()) == {"ok"} and rec.max_running == 1,
          (box, rec.max_running))
    g = D.build([R("x", resources={"nope": 1})], warn=quiet)
    box = run_bounded(g, Rec(), caps={"heavy": 2})
    check("unknown_resource_refused_before_start",
          isinstance(box.get("err"), D.PlanError), box)


@test
def t_stop():
    stop = threading.Event()
    pools = D.Pools({"egress": 10})

    def x_exec(_row):
        wait_until(lambda: "y/y" in pools._waiting)
        stop.set()
        time.sleep(0.02)
        return True

    rows = [E("x", 10, prio=1), E("y", 10), R("z", after=("x/x",))]
    g = D.build(rows, warn=quiet)
    rec = Rec({"x/x": x_exec})
    t0 = time.monotonic()
    box = run_bounded(g, rec, pools=pools, stop=stop)
    check("stop_prevents_new_starts",
          box.get("res") == {"x/x": "ok", "y/y": "not-started",
                             "t/z": "not-started"}
          and rec.started == ["x/x"] and time.monotonic() - t0 < 5,
          (box, rec.started))
    stop = threading.Event()
    stop.set()
    rec = Rec()
    box = run_bounded(D.build([R("a"), R("b", needs=("t/a",))], warn=quiet),
                      rec, stop=stop)
    check("stop_before_run_starts_nothing",
          box.get("res") == {"t/a": "not-started", "t/b": "not-started"}
          and rec.started == [], box)


@test
def t_abort():
    rows = [R("rotate", chain="@rotate", cls="internal",
              abort_on_error=True),
            R("after_rot", after=("@rotate/rotate",))]
    g = D.build(rows, warn=quiet)
    rec = Rec({"@rotate/rotate": _fail})
    box = run_bounded(g, rec)
    check("abort_on_error_halts_new_starts",
          box.get("res") == {"@rotate/rotate": "failed",
                             "t/after_rot": "not-started"}
          and not box["stop"].is_set(), box)


@test
def t_internal():
    rows = [R("i1", chain="@a", cls="internal"), R("w"),
            R("i2", chain="@b", cls="internal", after=("t/w",))]
    g = D.build(rows, warn=quiet)
    rec = Rec()
    box = run_bounded(g, rec)
    caller = box.get("caller")
    check("internal_rows_run_in_main_thread",
          box.get("res") == {"@a/i1": "ok", "t/w": "ok", "@b/i2": "ok"}
          and rec.thread.get("@a/i1") == caller
          and rec.thread.get("@b/i2") == caller
          and rec.thread.get("t/w") not in (None, caller),
          (box, rec.thread, caller))
    via = []
    rec = Rec()
    box = run_bounded(g, rec, main_thread=lambda row: via.append(row.id)
                      or True)
    check("main_thread_callable_used_for_internal_only",
          sorted(via) == ["@a/i1", "@b/i2"] and rec.started == ["t/w"]
          and box.get("res", {}).get("@b/i2") == "ok", (box, via))


# ----------------------------------------------------------- graph tools
@test
def t_critical():
    rows = [R("a"), R("b", needs=("t/a",)), R("c", after=("t/a",)),
            R("d", needs=("t/b", "t/c")), R("e")]
    g = D.build(rows, warn=quiet)
    total, path = g.critical_path({"t/a": 10, "t/b": 5, "t/c": 20,
                                   "t/d": 1, "t/e": 3})
    check("critical_path_sums_longest_chain",
          total == 31.0 and path == ["t/a", "t/c", "t/d"], (total, path))
    total, path = g.critical_path({"a": 2, "c": 4})
    check("critical_path_falls_back_to_name_keys",
          total == 6.0 and path[:2] == ["t/a", "t/c"], (total, path))


def _named(row):
    return True


def _part(row, tag):
    return True


def _table():
    return [
        R("a", argv=["a.py", "--x"], env={"K": "1", "J": "2"}, deadline=60,
          writes=(D.Write("out/a.jsonl", "append"),), out=("out/a.jsonl",)),
        R("b", func=_named, pre=lambda r: None,
          skip_if=functools.partial(_part, tag="b"),
          needs=("t/a",), after=(D.Dep("t/absent", optional=True),)),
        R("c", after=("t/b",), resources={"heavy": 1}, ok_rc=(0, 2)),
    ]


@test
def t_dump():
    g1 = D.build(_table(), warn=quiet)
    g2 = D.build(_table(), warn=quiet)
    d1, d2 = g1.dump(), g2.dump()
    try:
        j1 = json.dumps(d1, sort_keys=True)
        j2 = json.dumps(d2, sort_keys=True)
        raw_equal = json.dumps(d1) == json.dumps(d2)
    except (TypeError, ValueError) as e:
        j1, j2, raw_equal = str(e), "", False
    rb = d1.get("rows", {}).get("t/b", {})
    check("dump_is_json_and_stable",
          j1 == j2 and raw_equal
          and rb.get("func") == "_named" and rb.get("pre") == "<lambda>"
          and "0x" not in rb.get("skip_if", "0x")
          and rb.get("needs") == ["t/a"] and rb.get("after") == []
          and ["t/a", "t/c"] in d1.get("closure_after", [])
          and ["t/a", "t/b"] in d1.get("closure_needs", [])
          and ["t/a", "t/c"] not in d1.get("closure_needs", []),
          (j1[:400], rb))
    check("dump_rows_carry_all_fields",
          set(d1["rows"]["t/a"]) == {f.name for f in
                                     dataclasses.fields(D.Row)}
          and d1["rows"]["t/a"]["writes"] == [{"path": "out/a.jsonl",
                                               "mode": "append"}],
          sorted(d1["rows"]["t/a"]))


# ------------------------------------------------------------------ main
for _t in TESTS:
    try:
        _t()
    except Exception as _e:            # noqa: BLE001 -- a crash is a FAIL
        check(_t.__name__ + " (crashed)", False, f"{type(_e).__name__}: {_e}")

n_fail = _results.count(False)
print(f"\n{len(_results) - n_fail}/{len(_results)} checks passed")
sys.exit(1 if n_fail else 0)
