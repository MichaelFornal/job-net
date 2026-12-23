#!/usr/bin/env python3
"""
jb_dag.py -- a declarative step table, its plan-time validator, and a
resource-pool scheduler.  Stdlib only; imports nothing from the pipeline.

Two callers use it: run_all.py's step table and the night runner.  Each
describes its work as a list of `Row`s and hands it to `build()`, which
refuses a bad plan before anything runs, then to `run()`, which executes the
rows through the caller's own `execute(row) -> bool`.  The engine knows
nothing about subprocesses, retries, logs or deadlines -- those stay in
`execute`.  It decides only WHEN a row may start.

DEPENDENCIES.  A row waits until every dep is terminal.
  - `after`  orders only: the row runs whatever the dep's outcome was.
  - `needs`  also requires the dep to have ended "ok"; otherwise the row is
             "dep-skipped" (not run, not recorded), and that propagates to its
             own `needs` dependents.
  - `Dep(..., optional=True)` is dropped at plan time when its ref is not in
    this run's table (e.g. `--only portals`), so it can never wait forever.

RESOURCES.  `row.resources` maps a pool name to a weight.  A row takes ALL
its resources at once, and only after its deps are terminal -- it never holds
a permit while it waits on anything, which is what makes the scheduler
deadlock-free (the rule run_all's Gate enforced by hand).  Permits are
released in a finally.  A weight above the pool's cap is clamped to the cap,
so the row runs alone instead of waiting for a permit that cannot exist.
The pool named "egress" is also a priority gate: an egress row is admitted
only when no HIGHER-priority egress row is waiting (no backfill past it, even
when the lower row would fit), and an egress weight of 0 needs no permits but
still queues behind higher priorities -- that is how chains wait for workday's
ADMISSION rather than for its run.  Rows that become ready on the same tick
are registered together before any is admitted, so thread start order cannot
let a low-priority row in ahead of a high one.  A row with no "egress" key is
not a participant and is never held back by priority.

STOP.  Once `stop` is set (or a row with `abort_on_error` fails) no new row
starts: rows waiting on deps or on a pool end "not-started"; running rows
finish.  Signal handling stays with the caller, which sets `stop`.

    python3 jb_dag_selftest.py          # the proof
"""
from __future__ import annotations

import dataclasses
import heapq
import os
import re
import sys
import threading
import traceback
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

KINDS = ("after", "needs")
MODES = ("append", "rmw", "replace", "locked")
CLASSES = ("discovery", "refresh", "sheet", "build", "internal", "tail")
EGRESS = "egress"


@dataclass(frozen=True)
class Dep:
    ref: str                 # the other row's id, "chain/name"
    kind: str = "after"      # "after" (order only) | "needs" (skip on failure)
    optional: bool = False   # dropped at plan time when ref is not planned


@dataclass(frozen=True)
class Write:
    path: str
    mode: str                # append | rmw | replace | locked


@dataclass
class Row:
    chain: str
    name: str
    cls: str                 # one of CLASSES; "internal" runs in the caller
    fatal: bool = True
    argv: Optional[List[str]] = None
    func: Optional[Callable] = None
    env: Dict[str, str] = field(default_factory=dict)
    first_env: Dict[str, str] = field(default_factory=dict)
    # Each of after/needs: one ref (str or Dep) or a tuple of them.  A Dep in
    # `needs` is always kind "needs"; a Dep in `after` keeps its own kind.
    after: Any = ()
    needs: Any = ()
    resources: Dict[str, int] = field(default_factory=dict)
    priority: int = 0
    tries: int = 6
    attempt_timeout: Optional[float] = None
    deadline: Optional[float] = None
    ok_rc: Tuple[int, ...] = (0,)
    partial_ok: Any = None
    inputs: Tuple[str, ...] = ()
    soft_inputs: Tuple[str, ...] = ()
    out: Tuple[str, ...] = ()
    progress: Tuple[str, ...] = ()
    pre: Optional[Callable] = None
    skip_if: Optional[Callable] = None
    when: Optional[Callable] = None
    marks_built: bool = False
    cleanup: Tuple[str, ...] = ()
    reads: Tuple[str, ...] = ()
    writes: Tuple[Write, ...] = ()
    background: bool = False
    record: bool = True
    abort_on_error: bool = False
    phase: Optional[str] = None
    waivers: Tuple[str, ...] = ()

    @property
    def id(self) -> str:
        return f"{self.chain}/{self.name}"


class PlanError(Exception):
    """The table was refused; `.problems` lists every reason found."""

    def __init__(self, problems):
        self.problems = list(problems)
        super().__init__("; ".join(self.problems))


# ------------------------------------------------------------------ build
def _as_seq(value):
    if value is None:
        return ()
    if isinstance(value, (str, Dep)):
        return (value,)
    return tuple(value)


def _deps_of(row, problems):
    """The row's declared deps as Deps, deduped by ref (needs beats after;
    optional only when every mention is optional)."""
    merged = {}
    for fname in KINDS:
        for d in _as_seq(getattr(row, fname)):
            if isinstance(d, str):
                d = Dep(d, fname)
            elif not isinstance(d, Dep):
                problems.append(f"{row.id}: {fname} entry {d!r} is not a "
                                f"ref string or Dep")
                continue
            elif fname == "needs" and d.kind != "needs":
                d = Dep(d.ref, "needs", d.optional)
            if d.kind not in KINDS:
                problems.append(f"{row.id}: dep {d.ref!r} has kind "
                                f"{d.kind!r} (want after|needs)")
                continue
            old = merged.get(d.ref)
            if old is not None:
                d = Dep(d.ref,
                        "needs" if "needs" in (old.kind, d.kind) else "after",
                        old.optional and d.optional)
            merged[d.ref] = d
    return list(merged.values())


def _check_row(row, problems):
    if row.cls not in CLASSES:
        problems.append(f"{row.id}: cls {row.cls!r} is not one of "
                        f"{'|'.join(CLASSES)}")
    if row.argv is not None and row.func is not None:
        problems.append(f"{row.id}: both argv and func are set")
    for r, w in row.resources.items():
        if isinstance(w, bool) or not isinstance(w, int) or w < 0:
            problems.append(f"{row.id}: resource {r!r} weight {w!r} must be "
                            f"an int >= 0")
    if row.priority and EGRESS not in row.resources:
        problems.append(f"{row.id}: priority {row.priority} without egress "
                        f"(priority only orders egress admission)")
    for w in row.writes:
        if not isinstance(w, Write):
            problems.append(f"{row.id}: writes entry {w!r} is not a Write")
        elif w.mode not in MODES:
            problems.append(f"{row.id}: write {w.path!r} mode {w.mode!r} is "
                            f"not one of {'|'.join(MODES)}")


def _write_conflict(ma, mb):
    if ma == "locked" and mb == "locked":
        return False
    if "rmw" in (ma, mb):
        return True
    return {ma, mb} == {"append", "replace"}


def build(rows, *, deadline_required=False, warn=print):
    """Validate the table and return its Graph, or raise PlanError listing
    every problem.  A missing deadline on an argv row is a problem only when
    `deadline_required`; otherwise it, and the no-writes lint, go to `warn`."""
    problems = []
    table = {}
    for row in rows:
        if row.id in table:
            problems.append(f"{row.id}: duplicate row id")
            continue
        table[row.id] = row
    ids = list(table)
    index = {rid: i for i, rid in enumerate(ids)}

    deps = {}
    for rid, row in table.items():
        _check_row(row, problems)
        kept = []
        for d in _deps_of(row, problems):
            if d.ref in table:
                kept.append(d)
            elif not d.optional:
                problems.append(f"{rid}: unknown dep {d.ref!r} ({d.kind})")
        deps[rid] = kept

    per_chain = {}
    for row in table.values():
        per_chain[row.chain] = per_chain.get(row.chain, 0) + 1
    for rid, row in table.items():
        if EGRESS in row.resources and per_chain[row.chain] > 1:
            problems.append(f"{rid}: egress on chain {row.chain!r} which has "
                            f"{per_chain[row.chain]} rows (egress is only for "
                            f"single-row chains)")

    no_deadline = [rid for rid, row in table.items()
                   if row.argv is not None and row.deadline is None]
    if deadline_required:
        problems.extend(f"{rid}: argv row without a deadline"
                        for rid in no_deadline)
    elif no_deadline:
        warn(f"WARN {len(no_deadline)} argv row(s) without a deadline: "
             + ", ".join(no_deadline))
    unwritten = [rid for rid, row in table.items()
                 if row.cls != "internal" and not row.writes]
    if unwritten:
        warn(f"LINT {len(unwritten)} row(s) declare no writes: "
             + ", ".join(unwritten))

    # Kahn's algorithm; among ready rows the earliest in the table goes first.
    succ = {rid: [] for rid in ids}
    indeg = {rid: 0 for rid in ids}
    for rid in ids:
        for d in deps[rid]:
            succ[d.ref].append(rid)
            indeg[rid] += 1
    heap = [index[rid] for rid in ids if indeg[rid] == 0]
    heapq.heapify(heap)
    order = []
    while heap:
        rid = ids[heapq.heappop(heap)]
        order.append(rid)
        for s in succ[rid]:
            indeg[s] -= 1
            if indeg[s] == 0:
                heapq.heappush(heap, index[s])
    if len(order) < len(ids):
        left = {rid for rid in ids if indeg[rid] > 0}
        # Every leftover row has a leftover pred, so walking preds must loop.
        walk, seen = [], {}
        cur = min(left, key=index.get)
        while cur not in seen:
            seen[cur] = len(walk)
            walk.append(cur)
            cur = next(d.ref for d in deps[cur] if d.ref in left)
        loop = walk[seen[cur]:][::-1]
        problems.append("cycle: " + " -> ".join(loop + [loop[0]]))
        raise PlanError(problems)

    graph = Graph(table, order, deps)
    by_path = {}
    for rid in order:
        for w in table[rid].writes:
            if isinstance(w, Write) and w.mode in MODES:
                by_path.setdefault(os.path.normpath(w.path), []).append(
                    (rid, w.mode))
    for path, writers in by_path.items():
        for i, (a, ma) in enumerate(writers):
            for b, mb in writers[i + 1:]:
                if a == b or not graph.concurrent(a, b):
                    continue
                if b in table[a].waivers or a in table[b].waivers:
                    continue
                if _write_conflict(ma, mb):
                    problems.append(f"write conflict on {path}: {a} ({ma}) "
                                    f"and {b} ({mb}) can run concurrently")
    if problems:
        raise PlanError(problems)
    return graph


# ------------------------------------------------------------------ graph
_ADDR = re.compile(r" at 0x[0-9a-fA-F]+")


def _jsonable(v):
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, (Dep, Write)):
        return {f.name: getattr(v, f.name) for f in dataclasses.fields(v)}
    if isinstance(v, dict):
        return {str(k): _jsonable(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_jsonable(x) for x in v]
    if isinstance(v, (set, frozenset)):
        return sorted(_jsonable(x) for x in v)
    if isinstance(v, re.Pattern):
        return v.pattern
    if callable(v):
        # A caller's closure can name itself for the dump (run_all tags
        # truncate(<paths>), rowcheck:<chain>, built:<name>); otherwise its
        # __name__, else its repr without addresses.
        tag = getattr(v, "_plan_tag", None)
        if isinstance(tag, str):
            return tag
        name = getattr(v, "__name__", None)
        return name if isinstance(name, str) else _ADDR.sub("", repr(v))
    return _ADDR.sub("", str(v))


def _bits(x):
    while x:
        low = x & -x
        yield low.bit_length() - 1
        x ^= low


class Graph:
    """A validated table: `rows` (table order), `order` (topological, table
    order as tie-break) and reachability as per-row bitsets over `order`."""

    def __init__(self, rows, order, deps):
        self.rows = rows
        self.order = order
        self._deps = deps
        self._pos = {rid: i for i, rid in enumerate(order)}
        n = len(order)
        self._desc = [0] * n     # descendants over every edge
        self._ndesc = [0] * n    # descendants over `needs` edges only
        succ = {rid: [] for rid in order}
        for rid in order:
            for d in deps[rid]:
                succ[d.ref].append((rid, d.kind))
        for i in range(n - 1, -1, -1):
            for s, kind in succ[order[i]]:
                j = self._pos[s]
                self._desc[i] |= (1 << j) | self._desc[j]
                if kind == "needs":
                    self._ndesc[i] |= (1 << j) | self._ndesc[j]

    def preds(self, rid):
        return list(self._deps[rid])

    def reach(self, a, b):
        """True when a path a -> b exists: b starts only after a is done."""
        return bool(self._desc[self._pos[a]] >> self._pos[b] & 1)

    def concurrent(self, a, b):
        return a != b and not self.reach(a, b) and not self.reach(b, a)

    def critical_path(self, medians):
        """Longest chain by duration: (seconds, ids).  `medians` is keyed by
        row id, falling back to the row name (run_all history keys by step
        name); rows with neither weigh 0.  A lower bound on the run's wall
        clock, since pools can only serialise further."""
        best, prev = {}, {}
        for rid in self.order:
            row = self.rows[rid]
            cost = float(medians.get(rid, medians.get(row.name, 0.0)) or 0.0)
            top, via = 0.0, None
            for d in self._deps[rid]:
                if via is None or best[d.ref] > top:
                    top, via = best[d.ref], d.ref
            best[rid], prev[rid] = top + cost, via
        if not best:
            return 0.0, []
        end = max(self.order, key=lambda r: (best[r], -self._pos[r]))
        path = []
        while end is not None:
            path.append(end)
            end = prev[end]
        return best[path[0]], path[::-1]

    def dump(self):
        """Normalized, JSON-able plan.  Every Row field per row (callables
        become their `_plan_tag` attribute when they carry one, else their
        __name__, else their repr without addresses; a compiled regex its
        pattern; after/needs
        are the RESOLVED refs, sorted), plus `closure_after` -- every [a, b]
        where b runs only after a is terminal -- and `closure_needs` -- every
        [a, b] where a failing dep-skips b."""
        rows = {}
        for rid in self.order:
            row = self.rows[rid]
            d = {}
            for f in dataclasses.fields(Row):
                if f.name in KINDS:
                    d[f.name] = sorted(x.ref for x in self._deps[rid]
                                       if x.kind == f.name)
                else:
                    d[f.name] = _jsonable(getattr(row, f.name))
            rows[rid] = d

        def pairs(desc):
            return sorted([a, self.order[j]]
                          for i, a in enumerate(self.order)
                          for j in _bits(desc[i]))
        return {"rows": rows, "closure_after": pairs(self._desc),
                "closure_needs": pairs(self._ndesc)}


# ------------------------------------------------------------------ pools
class Pools:
    """Named counting pools.  `acquire` takes all of a row's resources at
    once or none; see the module docstring for the egress priority rule."""

    POLL = 0.1   # seconds between `stop` checks while waiting

    def __init__(self, caps):
        self.caps = {k: max(1, int(v)) for k, v in caps.items()}
        self._free = dict(self.caps)
        self._cv = threading.Condition()
        self._waiting = {}     # id -> (priority, egress participant)
        self._held = {}        # id -> {pool: weight}
        self.admitted = []     # ids in grant order (traces and tests)

    def _need(self, row):
        need = {}
        for r, w in row.resources.items():
            if r not in self.caps:
                raise PlanError([f"{row.id}: unknown resource {r!r} "
                                 f"(pools: {', '.join(sorted(self.caps))})"])
            w = min(max(0, int(w)), self.caps[r])
            if w:
                need[r] = w
        return need

    def register(self, rows):
        """Queue rows as waiters in one step, before any of them is admitted
        (rows that became ready on the same tick)."""
        with self._cv:
            for row in rows:
                self._waiting.setdefault(
                    row.id, (row.priority, EGRESS in row.resources))

    def _fits(self, row, need):
        if any(self._free[r] < w for r, w in need.items()):
            return False
        if EGRESS in row.resources:
            p = row.priority
            for oid, (op, part) in self._waiting.items():
                if part and op > p and oid != row.id:
                    return False
        return True

    def acquire(self, row, stop):
        """Block until every resource of `row` is granted -> True, or until
        `stop` is set -> False (nothing held)."""
        need = self._need(row)
        with self._cv:
            self._waiting.setdefault(
                row.id, (row.priority, EGRESS in row.resources))
            try:
                while True:
                    if stop.is_set():
                        return False
                    if self._fits(row, need):
                        for r, w in need.items():
                            self._free[r] -= w
                        self._held[row.id] = need
                        self.admitted.append(row.id)
                        return True
                    self._cv.wait(self.POLL)
            finally:
                # Leaving the queue (granted or not) can unblock lower
                # priorities.
                self._waiting.pop(row.id, None)
                self._cv.notify_all()

    def release(self, row):
        """Return the row's permits and drop it from the queue; a no-op for
        a row holding nothing."""
        with self._cv:
            self._waiting.pop(row.id, None)
            for r, w in self._held.pop(row.id, {}).items():
                self._free[r] += w
            self._cv.notify_all()


# -------------------------------------------------------------------- run
class _Either:
    """is_set() of two Events, for Pools.acquire's `stop`."""

    def __init__(self, a, b):
        self.a, self.b = a, b

    def is_set(self):
        return self.a.is_set() or self.b.is_set()


def run(graph, execute, *, pools, stop, main_thread=None, on_event=None):
    """Run every row of `graph`; return {id: ok|failed|dep-skipped|
    not-started} in topological order.

    Non-internal rows each run `execute(row)` in their own thread; rows with
    cls "internal" run `main_thread(row)` (default `execute`) in the calling
    thread, one at a time.  `on_event(event, row, detail)` is called, one at
    a time, with "start" / "end" (detail ok|failed) / "dep-skipped" (detail:
    the needs dep that did not end ok) / "not-started" (detail stop|abort).
    Every row gets exactly ONE terminal event (end, dep-skipped or
    not-started) -- also a row whose pool acquire raised or whose thread
    could not start ("end" failed, with no "start" before it).
    """
    main_thread = main_thread or execute
    bad = [f"{rid}: unknown resource {r!r} (pools: "
           f"{', '.join(sorted(pools.caps))})"
           for rid, row in graph.rows.items() for r in row.resources
           if r not in pools.caps]
    if bad:
        raise PlanError(bad)

    cv = threading.Condition()
    aborted = threading.Event()
    halt = _Either(stop, aborted)
    ev_lock = threading.Lock()
    results = {}
    pending = list(graph.order)
    running = set()
    internal_q = []
    threads = []
    gen = [0]

    def emit(event, row, detail):
        if on_event is None:
            return
        with ev_lock:
            try:
                on_event(event, row, detail)
            except Exception:
                traceback.print_exc()

    def finish(rid, outcome):
        with cv:
            results[rid] = outcome
            running.discard(rid)
            if outcome == "failed" and graph.rows[rid].abort_on_error:
                aborted.set()
            gen[0] += 1
            cv.notify_all()

    def run_row(row, fn):
        outcome, started = "failed", False
        try:
            try:
                granted = pools.acquire(row, halt)
            except BaseException:
                # register() queued it: a priority waiter left in the queue
                # would hold every lower egress row back for the whole run.
                pools.release(row)
                raise
            if not granted:
                outcome = "not-started"
                return
            try:
                if halt.is_set():
                    outcome = "not-started"
                    return
                emit("start", row, "")
                started = True
                try:
                    outcome = "ok" if fn(row) else "failed"
                except Exception:
                    traceback.print_exc()
                    outcome = "failed"
            finally:
                pools.release(row)
        finally:
            if started:
                emit("end", row, outcome)
            elif outcome == "not-started":
                emit("not-started", row, "abort" if aborted.is_set()
                     else "stop")
            else:
                # acquire() raised: no "start", but every row still gets
                # exactly one terminal event.
                emit("end", row, outcome)
            finish(row.id, outcome)

    try:
        while True:
            launch, notes = [], []
            with cv:
                seen = gen[0]
                why = "abort" if aborted.is_set() else "stop"
                if halt.is_set():
                    for rid in pending + internal_q:
                        results[rid] = "not-started"
                        notes.append(("not-started", rid, why))
                    pending, internal_q = [], []
                # One pass in topological order settles a whole dep-skip
                # cascade: a row's preds are always visited before it.
                for rid in list(pending):
                    preds = graph.preds(rid)
                    if any(d.ref not in results for d in preds):
                        continue
                    pending.remove(rid)
                    failed = next((d.ref for d in preds if d.kind == "needs"
                                   and results[d.ref] != "ok"), None)
                    if failed is not None:
                        results[rid] = "dep-skipped"
                        notes.append(("dep-skipped", rid, failed))
                    elif graph.rows[rid].cls == "internal":
                        internal_q.append(rid)
                    else:
                        running.add(rid)
                        launch.append(graph.rows[rid])
                done = not (pending or running or internal_q)
            for event, rid, detail in notes:
                emit(event, graph.rows[rid], detail)
            if launch:
                pools.register(launch)
            for row in launch:
                t = threading.Thread(target=run_row, args=(row, execute),
                                     name=f"dag:{row.id}")
                try:
                    t.start()
                    threads.append(t)
                except RuntimeError:
                    traceback.print_exc()
                    pools.release(row)
                    emit("end", row, "failed")
                    finish(row.id, "failed")
            if done:
                break
            if internal_q and not halt.is_set():
                run_row(graph.rows[internal_q.pop(0)], main_thread)
                continue
            with cv:
                if gen[0] == seen:
                    cv.wait(1.0)
    except BaseException:
        # A KeyboardInterrupt/SystemExit out of an internal row or the wait:
        # rows still queued on a pool must not start behind the caller's back.
        aborted.set()
        raise
    for t in threads:
        t.join()
    return {rid: results[rid] for rid in graph.order}


if __name__ == "__main__":
    sys.exit("jb_dag is a library; run python3 jb_dag_selftest.py")
