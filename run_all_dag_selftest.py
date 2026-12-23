#!/usr/bin/env python3
"""
run_all_dag_selftest.py -- the RUNTIME proof that run_all.py's jb_dag engine
runs the night the way run_all_legacy.py (the pre-table wiring) did.

    python3 run_all_dag_selftest.py            # ~40 s; temp dirs only
    python3 run_all_dag_selftest.py main fail  # just those scenarios

tools/plan_selftest.py proves the two PLAN the same thing (26 goldens).  This
proves they RUN it the same way: every scenario builds two identical temp
RUN_ALL_BASEs, generates a stub for every script the plan launches from
`run_all.py --dump-plan <argv>` (same env, same base), and runs the whole
night under RUN_ALL_ENGINE=legacy and under the DAG engine on the same
fixtures.  Then it compares what happened.

THE STUBS.  One per script (argv[0]); a script two rows share (ats_fetch.py,
atstail_fetch.py, the build sheets) names its row from the env keys that tell
the rows apart (ATS_PLATFORMS, ATSTAIL_ONLY, ...).  Each launch appends one
JSON line {step, t0, t1, phase, attempt, env, probe} to <base>/trace.jsonl
with O_APPEND, sleeps 0-200 ms (seeded random), appends lines to each of its
out= files, and exits per <base>/stub_behaviour.json (step -> ok | fail |
shrink | partial | exit1).  "_hold" makes a stub finish only once a
condition holds ("started:<step>", "done:<step>", "phase:<phase>"), so the
races the checks need (workday READY while its permits are taken, a
background chain still running in the build phase) happen on every run
instead of on a fast enough machine.  The marker's phase sequence is captured
by a sitecustomize audit hook (os.replace onto logs/run_all.state.json), so
no line of run_all is instrumented.

Nothing touches the live tree: every run gets RUN_ALL_BASE in a fresh temp
dir and a scrubbed env (PATH, a temp HOME, TMPDIR).  Exit 1 on any FAIL.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time

REPO = os.path.dirname(os.path.abspath(__file__))
RUN_ALL = os.path.join(REPO, "run_all.py")
ROOT = tempfile.mkdtemp(prefix="run_all_dag_selftest_")
if os.path.realpath(ROOT).startswith(os.path.realpath(REPO) + os.sep):
    raise SystemExit(f"REFUSING: temp root {ROOT} is inside the repo")
SCRUB_PATH = "/usr/bin:/bin:/usr/sbin:/sbin"
CAP = 70                    # RUN_ALL_CONC for every scenario but starvation

# run_all imported against a placeholder base, for its pure helpers only
# (rotate_jsonls, TENANT_WAITERS): nothing here calls anything that writes.
_PLACEHOLDER = os.path.join(ROOT, "placeholder")
os.makedirs(_PLACEHOLDER)
os.environ["RUN_ALL_BASE"] = _PLACEHOLDER
sys.dont_write_bytecode = True
sys.path.insert(0, REPO)
import run_all as ra  # noqa: E402

if os.path.realpath(ra.BASE) != os.path.realpath(_PLACEHOLDER):
    raise SystemExit(f"REFUSING: run_all.BASE resolved to {ra.BASE}")

FAST_ENV = {
    "RUN_ALL_PREFLIGHT": "0", "RUN_ALL_ASSUME_NET": "1",
    "RUN_ALL_RETRY_SLEEP": "0", "RUN_ALL_STALL_SLEEPS": "0,0,0,0",
    "RUN_ALL_STALL_MIN": "0", "RUN_ALL_PARTIAL_SLEEP": "0",
    "RUN_ALL_HEARTBEAT_MIN": "600", "RUN_ALL_TERM_GRACE": "15",
    # disk-independent: never prune .prev, never SIGSTOP a build step
    "RUN_ALL_PRUNE_BELOW_GB": "0", "RUN_ALL_DISK_PAUSE_GB": "0",
    "RUN_ALL_CONC": str(CAP),
}
# The reports: stubbed too, so they show up in the trace instead of failing
# noisily.  B10 (an intended difference): legacy runs them inside @summary,
# phase "report", before the summary JSON, host_census twice; the DAG runs
# them as rows after @done -- phase "done", this run's summary already
# written -- with host_census once (--both).
REPORTS = ("coverage_report.py", "slug_channel_report.py", "host_census.py")
REPORTS_RUN = {"legacy": ["report:coverage_report",
                          "report:slug_channel_report", "report:host_census",
                          "report:host_census_subdomain"],
               "dag": ["report:coverage_report", "report:slug_channel_report",
                       "report:host_census_both"]}
REPORT_PHASE = {"legacy": ("report", False), "dag": ("done", True)}
# rotate_family deletes these (getro/lever/yc/greenhouse), backs these up and
# state_refreshes them (tail), and keeps this one (remote: a cursor).
STATES_DELETED = ("getro_fetch_state.json", "getro_pdl_state.json",
                  "lever_fetch_state.json", "yc_fetch_state.json",
                  "greenhouse_fetch_state.json")
STATES_REFRESHED = ("workday_fetch_state.json", "atstail_fetch_state.json")
STATES_KEPT = ("themuse_fetch_state.json",)
SEED_LINES = 10
# The INTENTIONAL differences between the two engines (spec 2026-11-25 B3).
# Both engines are judged against the DAG's dump, so the legacy run is
# measured against the legacy rules for exactly these, and the DAG run is
# checked to honour the new ones (atstail_rest_after_zoho):
#   * zoho_fetch holds 48 egress permits in the DAG; legacy ran it unmetered;
#   * atstail_fetch_rest runs after zoho_fetch in the DAG; legacy did not
#     order them, so that pair is not a legacy closure.
# (B1 deadlines and B2 FETCH_TRIES 6 change nothing here: no stub comes near
# a deadline, and every retry scenario ends on the stall rule at 3 attempts
# under both engines -- the outcome tables are still compared whole.)
ZOHO, REST = "zohorecruit/zoho_fetch", "atstail-rest/atstail_fetch_rest"
LEGACY_UNMETERED = {ZOHO}
LEGACY_UNORDERED = {(ZOHO, REST)}
# B5: the DAG rotates and row-checks contract_norm/wttj.jsonl; legacy never
# rotated it (its stub appends onto the seed: 10 + 10 lines, no .prev).
# The DAG's in-process rowcheck_wttj row is one outcome legacy never had;
# B11's tenants/ snapshot + restore rows around the miner are two more.
WTTJ_LIVE = "contract_norm/wttj.jsonl"
LEGACY_UNROTATED = {WTTJ_LIVE}
DAG_ONLY_OUTCOMES = {("wttj", "rowcheck_wttj"): ("ok", 1),
                     ("prelude", "tenants_snapshot"): ("ok", 1),
                     ("prelude", "tenants_restore"): ("ok", 1)}
UNROTATED_WANT = {
    "legacy": {"rotated": [], "rowcheck": {},
               "files": {WTTJ_LIVE: (2 * SEED_LINES, None)}},
    "dag": {"rotated": [(WTTJ_LIVE, "contract_norm/wttj.prev.jsonl",
                         "wttj", "wttj")],
            "rowcheck": {WTTJ_LIVE: ("ok", SEED_LINES, SEED_LINES, 0.6)},
            "files": {WTTJ_LIVE: (SEED_LINES, SEED_LINES)}}}

_results = []


def check(name, cond, detail=""):
    _results.append(bool(cond))
    print(("PASS " if cond else "FAIL ") + name
          + ("" if cond or not detail else f"   -- {detail}"), flush=True)


# ---------------------------------------------------------------- fixtures
def _rel(path):
    return os.path.relpath(path, _PLACEHOLDER)


ROTATED = sorted({_rel(live) for fam in ra.FAMILIES
                  for live, _chain in ra.rotate_jsonls(fam)})


def _write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)


def _lines(path, n=SEED_LINES):
    _write(path, "".join(json.dumps({"seed": i}) + "\n" for i in range(n)))


def _count(path):
    try:
        with open(path, "rb") as f:
            return f.read().count(b"\n")
    except OSError:
        return None


def seed_static(base):
    for d in ("logs", "contract_norm", "tenants"):
        os.makedirs(os.path.join(base, d), exist_ok=True)
    for rel in ROTATED:
        _lines(os.path.join(base, rel))
    for rel in STATES_DELETED + STATES_REFRESHED + STATES_KEPT:
        _write(os.path.join(base, rel), json.dumps(
            {"pinpoint:a": "done", "zohorecruit:b": "done",
             "board-x": "done"}))
    _write(os.path.join(base, "bh_all_tokens.txt"), "sw tok\n")
    _write(os.path.join(base, "all_jobs_master.csv"), "company,title\nA,B\n")


def seed_inputs(base, dump):
    """Every needs=/soft_needs= input of the plan, so every row RUNS rather
    than ending missing-input / NOOP.  A CSV gets a header + one row."""
    for r in dump["rows"].values():
        for q in list(r["inputs"]) + list(r["soft_inputs"]):
            if not q.startswith(base + os.sep) or os.path.exists(q):
                continue
            if q.endswith(".csv"):
                _write(q, "slug\nseed\n")
            elif q.endswith(".jsonl"):
                _lines(q)
            elif q.endswith(".json"):
                _write(q, "{}\n")
            else:
                _write(q, "seed seed\n")


SITECUSTOMIZE = r'''# run_all_dag_selftest: log every marker phase run_all writes
import os, sys
_LOG = os.environ.get("RUN_ALL_DAG_PHASE_LOG")
_MARK = os.environ.get("RUN_ALL_DAG_MARKER")
if _LOG and _MARK:
    import json as _json

    def _hook(event, args):
        if event != "os.rename":
            return
        try:
            if os.fspath(args[1]) != _MARK:
                return
            with open(os.fspath(args[0]), encoding="utf-8") as f:
                ph = _json.load(f).get("phase")
            fd = os.open(_LOG, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
            try:
                os.write(fd, (_json.dumps(ph) + "\n").encode())
            finally:
                os.close(fd)
        except Exception:
            pass
    sys.addaudithook(_hook)
'''

STUB = r'''import time
T0 = time.time()
import json, os, random, sys
# generated by run_all_dag_selftest.py: a stand-in for %(script)s
HERE = os.path.dirname(os.path.abspath(__file__))
STEPS = json.loads(%(steps)r)


def _pick():
    c = [s for s in STEPS
         if all(os.environ.get(k) == v for k, v in s["disc"].items())]
    if len({s["name"] for s in c}) > 1:
        c = [s for s in c if s["argv"] == sys.argv[1:]]
    return c[0] if len({s["name"] for s in c}) == 1 else None


def _met(kind, arg, cdir):
    if kind in ("started", "done"):
        return os.path.exists(os.path.join(cdir, arg + "." + kind))
    try:
        with open(os.path.join(HERE, "logs", "run_all.state.json")) as f:
            return json.load(f).get("phase") == arg
    except (OSError, ValueError):
        return False


def _trace(rec):
    fd = os.open(os.path.join(HERE, "trace.jsonl"),
                 os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, (json.dumps(rec) + "\n").encode())
    finally:
        os.close(fd)


def main():
    st = _pick()
    if st is None:
        _trace({"step": "UNMATCHED:%(script)s", "argv": sys.argv[1:],
                "t0": T0, "t1": time.time()})
        sys.exit(97)
    name = st["name"]
    try:
        with open(os.path.join(HERE, "stub_behaviour.json")) as f:
            cfg = json.load(f)
    except (OSError, ValueError):
        cfg = {}
    cdir = os.path.join(HERE, ".stub")
    os.makedirs(cdir, exist_ok=True)
    cp = os.path.join(cdir, name + ".n")
    n = int(open(cp).read()) + 1 if os.path.exists(cp) else 1
    with open(cp, "w") as f:
        f.write(str(n))
    open(os.path.join(cdir, name + ".started"), "a").close()
    try:
        with open(os.path.join(HERE, "logs", "run_all.state.json")) as f:
            mk = json.load(f)
        phase, mrun = mk.get("phase"), mk.get("run_id")
    except (OSError, ValueError):
        phase = mrun = None
    try:
        with open(os.path.join(HERE, "logs", "run_all_summary.json")) as f:
            srun = json.load(f).get("run_id")
    except (OSError, ValueError):
        srun = None
    # summary: THIS run's summary JSON is already written (B10 reports)
    probe = {"fetch_ok": os.path.exists(
        os.path.join(HERE, "contract_norm", "_fetch_ok.json")),
        "summary": srun is not None and srun == mrun}
    env = {k: os.environ.get(k) for k in st["first_env"]}
    beh = cfg.get(name, "ok")
    hold = cfg.get("_hold", {}).get(name)
    if hold:
        # finish only once `cond` holds (60 s at most), then `extra` s:
        # "started:<step>" / "done:<step>" / "phase:<marker phase>"
        cond, extra = hold
        kind, _, arg = cond.partition(":")
        end = time.time() + 60
        while time.time() < end and not _met(kind, arg, cdir):
            time.sleep(0.02)
        time.sleep(extra)
    else:
        nap = cfg.get("_sleep", {}).get(name)
        if nap is None:
            nap = random.Random("%%s:%%s:%%d" %% (cfg.get("_seed", 0), name,
                                                  n)).uniform(0, 0.2)
        time.sleep(nap)
    # partial banks its rows on the first launch only, like a fetcher that
    # then re-tries stragglers: attempts 2+ are identical -> PARTIAL
    k = {"ok": 10, "shrink": 1, "partial": 10 if n == 1 else 0}.get(beh, 0)
    for q in st["out"]:
        with open(q, "a") as f:
            for i in range(k):
                f.write(json.dumps({"stub": name, "n": n, "i": i}) + "\n")
    msg, rc = {
        "ok": ("stub %%s ok" %% name, 0),
        "shrink": ("stub %%s ok (shrunk)" %% name, 0),
        "partial": ("Done. 10 job rows in stub.jsonl; 2 boards failed "
                    "(re-run to retry)", 1),
        "exit1": ("", 1),
        "fail": ("RuntimeError: stub failure in %%s" %% name, 2),
    }[beh]
    if msg:
        print(msg, flush=True)
    _trace({"step": name, "t0": T0, "t1": time.time(), "phase": phase,
            "attempt": n, "behaviour": beh, "env": env, "probe": probe,
            "pid": os.getpid()})
    open(os.path.join(cdir, name + ".done"), "a").close()
    sys.exit(rc)


main()
'''


def write_stubs(base, dump):
    """One stub per script in the plan (+ the @summary reports)."""
    run_id = dump["subst"]["run_id"]
    by_script = {}
    for rid in sorted(dump["rows"]):
        r = dump["rows"][rid]
        if r["argv"]:
            by_script.setdefault(r["argv"][0], []).append(r)
    for script, rows in by_script.items():
        keys = sorted({k for r in rows for k in r["env"]})
        disc = [k for k in keys
                if len({r["env"].get(k) for r in rows}) > 1
                and run_id not in {r["env"].get(k) for r in rows}]
        if len({r["name"] for r in rows}) == 1:
            disc = []
        steps = [{"name": r["name"], "argv": list(r["argv"][1:]),
                  "disc": {k: r["env"].get(k) for k in disc},
                  "out": list(r["out"]), "first_env": sorted(r["first_env"])}
                 for r in rows]
        _stub(base, script, steps)
    master = os.path.join(base, "all_jobs_master.csv")
    rep = {"coverage_report.py": [("report:coverage_report", [])],
           "slug_channel_report.py": [("report:slug_channel_report", [])],
           "host_census.py": [
               ("report:host_census", [master, "--top", "40"]),
               ("report:host_census_subdomain",
                [master, "--subdomain", "--top", "40", "--min", "50"]),
               ("report:host_census_both",
                [master, "--both", "--top", "40", "--sub-min", "50"])]}
    for script in REPORTS:
        _stub(base, script, [{"name": n, "argv": a, "disc": {}, "out": [],
                              "first_env": []} for n, a in rep[script]])


def _stub(base, script, steps):
    _write(os.path.join(base, script),
           STUB % {"script": script, "steps": json.dumps(steps)})


# ---------------------------------------------------------------- runs
def env_for(root, base, home, extra=None):
    env = {"PATH": SCRUB_PATH, "HOME": home, "RUN_ALL_BASE": base,
           "TMPDIR": root, "PYTHONDONTWRITEBYTECODE": "1",
           "PYTHONPATH": os.path.join(root, "site"),
           "RUN_ALL_DAG_PHASE_LOG": os.path.join(base, "phases.jsonl"),
           "RUN_ALL_DAG_MARKER": os.path.join(base, "logs",
                                              "run_all.state.json")}
    env.update(FAST_ENV)
    env.update(extra or {})
    return env


def dump_plan(base, env, argv):
    """The DAG table for this base (never under RUN_ALL_ENGINE=legacy: that
    would exec the legacy file, which has no --dump-plan)."""
    env = {k: v for k, v in env.items() if k != "RUN_ALL_ENGINE"}
    r = subprocess.run([sys.executable, "-B", RUN_ALL, "--dump-plan", *argv],
                       env=env, cwd=base, capture_output=True, text=True,
                       timeout=120)
    if r.returncode != 0:
        raise RuntimeError(f"--dump-plan {argv} rc={r.returncode}: "
                           f"{r.stderr[-500:]}")
    return json.loads(r.stdout)


class Run:
    """One engine's run of a scenario, and everything it left behind."""

    def __init__(self, engine, base, proc, dump, secs):
        self.engine, self.base, self.dump, self.secs = engine, base, dump, secs
        self.rc, self.out = proc.returncode, proc.stdout + proc.stderr
        self.trace = _jsonl(os.path.join(base, "trace.jsonl"))
        self.phases = _jsonl(os.path.join(base, "phases.jsonl"))
        self.marker = _json(os.path.join(base, "logs", "run_all.state.json"))
        self.summary = _json(os.path.join(base, "logs",
                                          "run_all_summary.json"))
        self.rows = dump["rows"]
        self.spans, self.reports, self.unmatched = _map_trace(self)

    def span(self, rid):
        es = self.spans[rid]
        return min(e["t0"] for e in es), max(e["t1"] for e in es)

    def outcomes(self):
        return {(r["tag"], r["step"]): (r["outcome"], r["attempts"])
                for r in (self.summary or {}).get("steps", [])}

    def rel(self, path):
        return os.path.relpath(path, self.base)


def _jsonl(path):
    out = []
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    out.append(json.loads(line))
    except OSError:
        pass
    return out


def _json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def _map_trace(run):
    """trace lines -> row ids.  A step name two rows share (a build sheet:
    its refresh-chain copy and the tail's) resolves by the phase it ran in."""
    names = {}
    for rid, r in run.rows.items():
        if r["argv"]:
            names.setdefault(r["name"], []).append(rid)
    spans, reports, unmatched = {}, [], []
    for e in sorted(run.trace, key=lambda e: e["t0"]):
        if e["step"].startswith("report:"):
            reports.append(e)
            continue
        ids = names.get(e["step"], [])
        if len(ids) > 1:
            ids = [i for i in ids if (run.rows[i]["cls"] == "build")
                   == (e.get("phase") == "build")]
        if len(ids) != 1:
            unmatched.append(e)
            continue
        spans.setdefault(ids[0], []).append(e)
    return spans, reports, unmatched


def _prepare(tag, engine, argv, env, behaviour, holds, mutate):
    root = tempfile.mkdtemp(prefix=f"{tag}_{engine}_", dir=ROOT)
    base, home = os.path.join(root, "base"), os.path.join(root, "home")
    for d in (base, home, os.path.join(root, "site")):
        os.makedirs(d)
    _write(os.path.join(root, "site", "sitecustomize.py"), SITECUSTOMIZE)
    e = env_for(root, base, home, env)
    seed_static(base)
    seed_inputs(base, dump_plan(base, e, argv))
    dump = dump_plan(base, e, argv)
    write_stubs(base, dump)
    cfg = dict(behaviour or {})
    cfg["_seed"] = 1125
    cfg["_hold"] = dict(holds(dump) if callable(holds) else holds or {})
    _write(os.path.join(base, "stub_behaviour.json"), json.dumps(cfg))
    if mutate:
        mutate(base)
    return base, e, dump


def scenario(tag, argv, env=None, behaviour=None, holds=None,
             engines=("legacy", "dag"), code=None, mutate=None):
    """Prepare one identical base per engine, run the engines side by side,
    return {engine: Run}.  `holds` may be a callable(dump) -> dict.
    `code` (DAG only) runs `python -c code REPO *argv` instead of run_all.py,
    for in-process fault injection."""
    runs, errs = {}, []

    def one(engine):
        try:
            e = dict(env or {})
            if engine == "legacy":
                e["RUN_ALL_ENGINE"] = "legacy"
            base, full_env, dump = _prepare(tag, engine, argv, e, behaviour,
                                            holds, mutate)
            cmd = ([sys.executable, "-B", "-c", code, REPO, *argv]
                   if code is not None and engine == "dag"
                   else [sys.executable, "-B", RUN_ALL, *argv])
            t = time.time()
            proc = subprocess.run(cmd, env=full_env, cwd=base,
                                  capture_output=True, text=True,
                                  timeout=300)
            runs[engine] = Run(engine, base, proc, dump, time.time() - t)
        except Exception as ex:  # noqa: BLE001 — reported as a FAIL below
            errs.append(f"{engine}: {type(ex).__name__}: {ex}")

    ths = [threading.Thread(target=one, args=(en,)) for en in engines]
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    check(f"[{tag}] scenario ran under {'+'.join(engines)}",
          not errs and len(runs) == len(engines), "; ".join(errs))
    return runs


def tail(run, n=600):
    return run.out[-n:].replace("\n", " | ")


# ---------------------------------------------------------------- analysis
def closure_violations(run):
    """Every [a, b] of the dump's closure_after (b may start only after a is
    terminal) where both ran as stubs: a's last t1 <= b's first t0.  For the
    legacy engine the LEGACY_UNORDERED pairs are not closures (B3)."""
    bad, n = [], 0
    skip = LEGACY_UNORDERED if run.engine == "legacy" else set()
    for a, b in run.dump["closure_after"]:
        if (a, b) in skip:
            continue
        if a in run.spans and b in run.spans:
            n += 1
            if run.span(a)[1] > run.span(b)[0]:
                bad.append(f"{a} -> {b} ({run.span(a)[1] - run.span(b)[0]:.3f}s"
                           f" overlap)")
    return n, bad


def egress_w(run, rid):
    """The permits a row held under THIS run's engine (B3: legacy zoho 0)."""
    if run.engine == "legacy" and rid in LEGACY_UNMETERED:
        return 0
    return run.rows[rid]["resources"].get("egress", 0)


def max_egress(run, cap):
    ev = []
    for rid in run.spans:
        w = egress_w(run, rid)
        if w:
            t0, t1 = run.span(rid)
            ev += [(t0, 1, min(w, cap)), (t1, 0, -min(w, cap))]
    cur = top = 0
    for _t, _k, w in sorted(ev):
        cur += w
        top = max(top, cur)
    return top


def overlapping_pairs(run):
    sp = sorted((run.span(r), r) for r in run.spans)
    n = 0
    for i, ((a0, a1), _a) in enumerate(sp):
        for (b0, _b1), _b in sp[i + 1:]:
            if b0 >= a1:
                break
            n += 1
    return n


def expected_traced(run):
    """Argv rows that must have RUN when every chain succeeds: all of them,
    less each tail build sheet its refresh-chain copy built (skip_if
    built:<name>)."""
    sheets = {r["name"] for r in run.rows.values() if r["cls"] == "sheet"}
    return {rid for rid, r in run.rows.items() if r["argv"]
            and not (r["cls"] == "build" and r["name"] in sheets)}


def failed_lines(run):
    """Every `FAILED steps: {...}` line, parsed.  Compared as dicts: the key
    order is the order the chains failed in, a timing race in either
    engine."""
    import ast
    return [ast.literal_eval(ln.split("FAILED steps: ", 1)[1])
            for ln in run.out.splitlines() if "FAILED steps: " in ln]


def dedupe(seq):
    out = []
    for x in seq:
        if not out or out[-1] != x:
            out.append(x)
    return out


def norm_marker(run):
    m = run.marker or {}
    st = {}
    for rel in STATES_DELETED + STATES_REFRESHED + STATES_KEPT:
        q = os.path.join(run.base, rel)
        st[rel] = (_json(q) if os.path.isfile(q) else
                   ("<dir>" if os.path.isdir(q) else None))
        st[rel + ".prev.json"] = os.path.exists(q + ".prev.json")
    rot = sorted((run.rel(x[0]), run.rel(x[1]), x[2], x[3])
                 for x in m.get("rotated") or [])
    files = {r: (_count(os.path.join(run.base, r)),
                 _count(os.path.join(run.base, r[:-6] + ".prev.jsonl")))
             for r in ROTATED}
    return {"phase": m.get("phase"), "rotated": rot,
            "state_backups": sorted((run.rel(a), run.rel(b)) for a, b in
                                    m.get("state_backups") or []),
            "pruned": m.get("pruned") or [],
            "rowcheck": {run.rel(k): (v.get("verdict"), v.get("prev_rows"),
                                      v.get("live_rows"), v.get("floor"))
                         for k, v in (m.get("rowcheck") or {}).items()},
            "states": st, "files": files}


def diff_dict(a, b):
    keys = sorted(set(a) | set(b), key=str)
    return [f"{k}: legacy={a.get(k)!r} dag={b.get(k)!r}" for k in keys
            if a.get(k) != b.get(k)]


def split_unrotated(nm):
    """norm_marker() less the LEGACY_UNROTATED files (B5) -> (rest, own):
    `rest` is compared legacy == DAG, `own` against UNROTATED_WANT."""
    def keep(k):
        return k not in LEGACY_UNROTATED
    own = {"rotated": [x for x in nm["rotated"] if not keep(x[0])],
           "rowcheck": {k: v for k, v in nm["rowcheck"].items()
                        if not keep(k)},
           "files": {k: v for k, v in nm["files"].items() if not keep(k)}}
    rest = dict(nm, rotated=[x for x in nm["rotated"] if keep(x[0])],
                rowcheck={k: v for k, v in nm["rowcheck"].items() if keep(k)},
                files={k: v for k, v in nm["files"].items() if keep(k)})
    return rest, own


def outcomes_vs_legacy(lg, dg):
    """(legacy outcomes, DAG outcomes less DAG_ONLY_OUTCOMES, whether the DAG
    recorded exactly DAG_ONLY_OUTCOMES for those rows)."""
    od = dg.outcomes()
    only = {k: od.pop(k, None) for k in DAG_ONLY_OUTCOMES}
    lo = lg.outcomes()
    lo.pop(("phenom", "rowcheck_phenom"), None)   # task 15: row dropped
    return lo, od, only == DAG_ONLY_OUTCOMES


# ================================================================ scenarios
def contested(dump):
    """The non-tenant egress chains (the remote family: 32 permits) hold
    until the prelude is done + 0.8 s, so workday (64) becomes READY while
    only 38 of 70 permits are free -- the 2026-10-10 race, where oracle (24)
    and icims (20) fit and workday does not.  The getro sheet finishes only
    after ats_fetch has STARTED (ats must not queue behind it), and alt-disc
    only once the marker reads "build" (it must run past the barrier)."""
    h = {r["name"]: ["done:ats_mine_tenants", 0.8]
         for rid, r in dump["rows"].items()
         if r["resources"].get("egress") and r["chain"]
         not in ra.TENANT_WAITERS}
    h.update({"getro_build_sheet": ["started:ats_fetch", 0.2],
              "alt_discover_boards": ["phase:build", 0.0]})
    return h


def t_main():
    runs = scenario("main", ["--discover"],
                    behaviour={"yc_fetch_jobs": "shrink",
                               "rippling_fetch_jobs": "partial"},
                    holds=contested)
    if len(runs) != 2:
        return
    lg, dg = runs["legacy"], runs["dag"]
    for r in (lg, dg):
        check(f"[main] {r.engine} exit 0, every stub matched a row",
              r.rc == 0 and not r.unmatched and r.summary,
              f"rc={r.rc} unmatched={r.unmatched[:2]} {tail(r)}")
    # ---- closures
    for name, r in (("closures_hold_dag", dg), ("closures_hold_legacy", lg)):
        n, bad = closure_violations(r)
        want = expected_traced(r)
        got = set(r.spans)
        check(f"{name} ({n} ordered pairs checked, {len(got)} rows ran in "
              f"{r.secs:.1f}s)", n > 1000 and not bad and got == want,
              f"bad={bad[:4]} missing={sorted(want - got)[:6]} "
              f"extra={sorted(got - want)[:6]}")
    check("[main] the same rows ran under both engines",
          set(lg.spans) == set(dg.spans),
          f"{sorted(set(lg.spans) ^ set(dg.spans))[:6]}")
    check("some_concurrency_observed",
          overlapping_pairs(dg) > 50 and overlapping_pairs(lg) > 50,
          f"dag={overlapping_pairs(dg)} legacy={overlapping_pairs(lg)}")
    # ---- egress
    tops = {r.engine: max_egress(r, CAP) for r in (lg, dg)}
    check(f"egress_under_cap (peak {tops} of RUN_ALL_CONC={CAP})",
          all(64 <= v <= CAP for v in tops.values()), f"{tops}")
    wd = "workday/workday_fetch"
    for r in (lg, dg):
        # 9 weighted tenant chains under legacy; 10 in the DAG, where zoho
        # is metered at 48 (B3)
        weighted = sorted(rid for rid, x in r.rows.items()
                          if x["chain"] in ra.TENANT_WAITERS and rid != wd
                          and egress_w(r, rid))
        w0 = r.span(wd)[0]
        early = [rid for rid in weighted if r.span(rid)[0] < w0]
        waited = w0 - r.span("prelude/ats_mine_tenants")[1]
        check(f"workday_admitted_first ({r.engine}: workday waited "
              f"{waited:.2f}s for permits; {len(weighted)} weighted tenant "
              f"chains after it)", not early and waited > 0.5
              and len(weighted) == {"legacy": 9, "dag": 10}[r.engine],
              f"early={early} waited={waited:.2f} n={len(weighted)}")
    check(f"atstail_rest_after_zoho ([main] dag: zoho ended "
          f"{dg.span(REST)[0] - dg.span(ZOHO)[1]:.2f}s before atstail-rest "
          f"started)", dg.span(ZOHO)[1] <= dg.span(REST)[0],
          f"zoho={dg.span(ZOHO)} rest={dg.span(REST)}")
    # ---- rotation
    nl, nd = norm_marker(lg), norm_marker(dg)
    want_rot = sorted(
        (_rel(live), _rel(live)[:-6] + ".prev.jsonl", chain, fam)
        for fam in dg.dump["rotated_families"]
        for live, chain in ra.rotate_jsonls(fam))
    ok_states = all(nd["states"][s] is None for s in STATES_DELETED) \
        and all(nd["states"][s + ".prev.json"] for s in STATES_REFRESHED) \
        and nd["states"]["themuse_fetch_state.json"] is not None
    (rl, own_l), (rd, own_d) = split_unrotated(nl), split_unrotated(nd)
    check(f"rotation_marker_matches ({len(nd['rotated'])} pairs, "
          f"{len(nd['state_backups'])} state backups; marker, .prev files and "
          f"state files identical but for B5's wttj pair, rotated and "
          f"row-checked in the DAG only)",
          rl == rd and nd["rotated"] == want_rot and ok_states
          and own_l == UNROTATED_WANT["legacy"]
          and own_d == UNROTATED_WANT["dag"]
          and nd["phase"] == "done",
          f"diff={diff_dict(rl, rd)[:3]} rot_ok={nd['rotated'] == want_rot} "
          f"states_ok={ok_states} wttj legacy={own_l} dag={own_d}")
    # ---- shrink
    yc = "yc_all_jobs.jsonl"
    for r in (lg, dg):
        v = (r.marker or {}).get("rowcheck", {}).get(
            os.path.join(r.base, yc), {})
        kept = v.get("partial_kept") or ""
        check(f"shrink_falls_back_to_prev ({r.engine}: 1 row vs "
              f"{SEED_LINES} -> FALLBACK, partial in logs/shrunk)",
              v.get("verdict") == "fallback"
              and _count(os.path.join(r.base, yc)) == SEED_LINES
              and not os.path.exists(os.path.join(r.base,
                                                  "yc_all_jobs.prev.jsonl"))
              and kept.startswith(os.path.join(r.base, "logs", "shrunk"))
              and _count(kept) == 1
              and "ROWCHECK FALLBACK yc_all_jobs.jsonl" in r.out,
              f"{v} {_count(os.path.join(r.base, yc))}")
    # ---- the fetch-ok ledger lands between refresh and build
    for r in (lg, dg):
        bh = r.spans.get("build/bh_build_combined", [{}])[0]
        pre = [rid for rid in r.spans if r.rows[rid]["cls"] != "build"
               and any(e["probe"]["fetch_ok"] for e in r.spans[rid])]
        post = [rid for rid in r.spans if r.rows[rid]["cls"] == "build"
                and not all(e["probe"]["fetch_ok"] for e in r.spans[rid])]
        check(f"fetch_ok_before_bh_build ({r.engine})",
              bh.get("probe", {}).get("fetch_ok") is True and not pre
              and not post, f"bh={bh.get('probe')} pre={pre[:3]} "
              f"post={post[:3]}")
    # ---- the getro sheet runs inside its refresh chain
    for r in (lg, dg):
        o = r.outcomes()
        sh = r.span("getro-sheet/getro_build_sheet")
        ats = r.span("ats/ats_fetch")
        mine = r.span("getro/contract_mine_getro")
        check(f"getro_sheet_in_refresh_chain ({r.engine}: built in "
              f"getro-sheet during refresh, skipped in build, ats not held "
              f"behind it)",
              o.get(("getro-sheet", "getro_build_sheet"), ("",))[0] == "ok"
              and o.get(("build", "getro_build_sheet"), ("",))[0]
              == "skipped"
              and r.spans["getro-sheet/getro_build_sheet"][0]["phase"]
              == "refresh"
              and sh[0] >= mine[1] and ats[0] >= mine[1] and ats[0] < sh[1],
              f"{o.get(('getro-sheet', 'getro_build_sheet'))} "
              f"{o.get(('build', 'getro_build_sheet'))} sheet={sh} ats={ats}")
    # ---- background discovery: past the barrier, joined before the summary
    for r in (lg, dg):
        bg = sorted(rid for rid, x in r.rows.items() if x["background"])
        alt = r.span("alt-disc/alt_discover_boards")
        refresh0 = min(r.span(rid)[0] for rid in r.spans
                       if r.rows[rid]["cls"] == "refresh")
        rep0 = min((e["t0"] for e in r.reports), default=0)
        late = [rid for rid in bg if rid in r.spans
                and r.span(rid)[1] > rep0]
        check(f"background_joined_before_summary ({r.engine}: "
              f"{len(bg)} background chains; alt-disc ran "
              f"{alt[1] - refresh0:.1f}s into the refresh)",
              # 4: vendor-dir is opt-in (VENDOR_DIR=1) since 2026-12-20
              len(bg) == 4 and all(b in r.spans for b in bg)
              and refresh0 < alt[1] and rep0 > 0 and not late
              and [e["step"] for e in r.reports] == REPORTS_RUN[r.engine]
              and "[disc] background discovery joined" in r.out,
              f"bg={bg} late={late} "
              f"reports={[e['step'] for e in r.reports]} "
              f"refresh0={refresh0} alt={alt}")
    for r in (lg, dg):
        ph, summ = REPORT_PHASE[r.engine]
        got = sorted({(e["phase"], e["probe"]["summary"]) for e in r.reports})
        check(f"reports_after_summary ({r.engine}: reports ran in phase "
              f"{ph!r}, this run's summary {'already' if summ else 'not yet'}"
              f" written -- B10 moved them after @done)",
              got == [(ph, summ)], f"{got}")
    # ---- outcomes (the partial and the fallback included)
    ol, od, only_ok = outcomes_vs_legacy(lg, dg)
    check("[main] outcomes match legacy (every (tag, step): outcome, "
          "attempts; rippling partial at 3 attempts; + the DAG-only "
          "rowcheck_wttj, tenants_snapshot, tenants_restore, ok)",
          ol == od and only_ok and od.get(("rippling", "rippling_fetch_jobs"))
          == ("partial", 3), f"{diff_dict(ol, od)[:4]} only_ok={only_ok}")
    # ---- phases
    want = ["discovery", "rotating", "refresh", "build", "report", "done"]
    seen = {r.engine: dedupe(r.phases) for r in (lg, dg)}
    stub_ph = {r.engine: {rid: sorted({e["phase"] for e in es})
                          for rid, es in r.spans.items()} for r in (lg, dg)}
    by_cls = {"discovery": ["discovery"], "refresh": ["refresh"],
              "sheet": ["refresh"], "build": ["build"]}
    wrong = [rid for rid, ph in stub_ph["dag"].items()
             if ph != by_cls[dg.rows[rid]["cls"]]]
    check(f"phase_sequence ({' -> '.join(want)}; every stub ran in its "
          f"class's phase; reports in 'report' (legacy) / 'done' (DAG, B10))",
          seen["legacy"] == want and seen["dag"] == want
          and stub_ph["legacy"] == stub_ph["dag"] and not wrong
          and all({e["phase"] for e in r.reports}
                  == {REPORT_PHASE[r.engine][0]} for r in (lg, dg)),
          f"seen={seen} wrong={wrong[:4]}")


def t_fail():
    beh = {"lever_fetch_jobs": "fail",          # fail-fast chain; sheet skipped
           "zoho_fetch": "fail",                # first_env on attempt 1 only
           "themuse_fetch": "exit1",            # ok_rc (0, 1): tolerated
           "bh_fetch": "exit1",                 # ok_rc (0,): stalls -> failed
           "ashby_discover_boards": "fail",     # foreground discovery
           "slug_guess": "fail",                # background discovery
           "discover_standing": "fail",         # standing (fail-soft)
           "stale_boards": "fail",              # serial, before rotation
           "norm_dedupe": "fail",               # build tail is fail-soft
           "dover_build_sheet": "fail"}         # fails in its chain + tail
    runs = scenario("fail", ["--discover"], behaviour=beh)
    if len(runs) != 2:
        return
    lg, dg = runs["legacy"], runs["dag"]
    sl, sd = lg.summary or {}, dg.summary or {}
    ol, od, only_ok = outcomes_vs_legacy(lg, dg)
    fl, fd = failed_lines(lg), failed_lines(dg)
    check(f"failed_and_exit_code_match_legacy (exit {lg.rc}/{dg.rc}; "
          f"failed={sorted(sd.get('failed', {}))}; discovery_failed="
          f"{sorted(sd.get('discovery_failed', {}))})",
          lg.rc == dg.rc == 1
          and sl.get("failed") == sd.get("failed")
          and sl.get("discovery_failed") == sd.get("discovery_failed")
          and ol == od and only_ok and fl == fd == [sd.get("failed")]
          and {"lever", "zohorecruit", "bullhorn", "build", "dover-sheet"}
          == set(sd.get("failed", {}))
          and {"ashby-disc", "slug-guess", "standing", "stale-boards"}
          <= set(sd.get("discovery_failed", {}))
          and od.get(("themuse", "themuse_fetch"), ("",))[0] == "tolerated"
          and sd["failed"]["build"] == "norm_dedupe,dover_build_sheet",
          f"failed {sl.get('failed')} vs {sd.get('failed')}; disc "
          f"{sl.get('discovery_failed')} vs {sd.get('discovery_failed')}; "
          f"outcomes {diff_dict(ol, od)[:4]}; lines {fl} {fd}")
    for r in (lg, dg):
        o = r.outcomes()
        es = r.spans.get("build/lever_build_sheet", [])
        check(f"sheet_skipped_when_chain_failed ({r.engine}: lever failed -> "
              f"no lever-sheet; the tail builds it from the restored .prev)",
              "lever-sheet/lever_build_sheet" not in r.spans
              and ("lever-sheet", "lever_build_sheet") not in o
              and o.get(("build", "lever_build_sheet"), ("",))[0] == "ok"
              and [e["phase"] for e in es] == ["build"]
              and (r.marker or {}).get("rowcheck", {}).get(
                  os.path.join(r.base, "lever_all_jobs.jsonl"), {}).get(
                      "verdict") == "fallback",
              f"{o.get(('build', 'lever_build_sheet'))} "
              f"{[e['phase'] for e in es]}")
    for r in (lg, dg):
        es = r.spans.get("zohorecruit/zoho_fetch", [])
        got = [e["env"].get("ATSTAIL_REFRESH") for e in es]
        check(f"first_env_attempt1_only ({r.engine}: ATSTAIL_REFRESH per "
              f"attempt {got})", got == ["zohorecruit", None, None], f"{got}")
    check("atstail_rest_after_zoho ([fail] dag: zoho FAILED, atstail-rest "
          "still ran, after it -- an `after` dep, not `needs`)",
          REST in dg.spans and dg.span(ZOHO)[1] <= dg.span(REST)[0]
          and od.get(("atstail-rest", "atstail_fetch_rest"), ("",))[0]
          == "ok", f"{od.get(('atstail-rest', 'atstail_fetch_rest'))}")
    for name, r in (("[fail] closures_hold_dag", dg),
                    ("[fail] closures_hold_legacy", lg)):
        n, bad = closure_violations(r)
        check(f"{name} under failures ({n} pairs)", n > 500 and not bad,
              f"{bad[:4]}")


def t_resume():
    runs = scenario("resume", ["--resume"])
    if len(runs) != 2:
        return
    for r in runs.values():
        es = r.spans.get("zohorecruit/zoho_fetch", [])
        got = [e["env"].get("ATSTAIL_REFRESH") for e in es]
        check(f"first_env_skipped_on_resume ({r.engine}: {got}; nothing "
              f"rotated)", r.rc == 0 and got == [None]
              and not (r.marker or {}).get("rotated")
              and dedupe(r.phases) == ["discovery", "refresh", "build",
                                       "report", "done"],
              f"rc={r.rc} {got} {dedupe(r.phases)} {tail(r)}")


def _state_dir(base):
    """getro_fetch_state.json as a DIRECTORY: rotate_family's os.remove of
    it raises mid-rotation, after getro_all_jobs.jsonl was moved."""
    q = os.path.join(base, "getro_fetch_state.json")
    os.remove(q)
    os.makedirs(q)


def t_rotation_error():
    runs = scenario("roterr", [], mutate=_state_dir)
    if len(runs) != 2:
        return
    lg, dg = runs["legacy"], runs["dag"]
    nl, nd = norm_marker(lg), norm_marker(dg)
    ran = {r.engine: sorted({r.rows[rid]["cls"] for rid in r.spans})
           for r in (lg, dg)}
    check(f"rotation_error_aborts (exit {lg.rc}/{dg.rc}; marker left at "
          f"phase {nd['phase']} with {len(nd['rotated'])} rotated pair; no "
          f"refresh or build row started)",
          lg.rc == dg.rc == 1 and nl == nd and nd["phase"] == "rotating"
          and [x[0] for x in nd["rotated"]] == ["getro_all_jobs.jsonl"]
          and ran["legacy"] == ran["dag"] == []
          and dedupe(lg.phases) == dedupe(dg.phases)
          == ["discovery", "rotating"]
          and "ABORTED at run_all/@rotate" in dg.out
          and "Traceback" in lg.out,
          f"rc={lg.rc}/{dg.rc} diff={diff_dict(nl, nd)[:3]} ran={ran} "
          f"{dedupe(lg.phases)} {dedupe(dg.phases)} {tail(dg, 300)}")


def t_starvation():
    cap = 8
    runs = scenario("starve", [], env={"RUN_ALL_CONC": str(cap)})
    if len(runs) != 2:
        return
    for r in runs.values():
        eg = sorted(rid for rid, x in r.rows.items()
                    if "egress" in x["resources"])
        wd = r.span("workday/workday_fetch")[0]
        early = [rid for rid in eg if rid in r.spans
                 and r.rows[rid]["chain"] in ra.TENANT_WAITERS
                 and rid != "workday/workday_fetch"
                 and egress_w(r, rid)
                 and r.span(rid)[0] < wd]
        n, bad = closure_violations(r)
        top = max_egress(r, cap)
        check(f"pool_starvation_no_deadlock ({r.engine}: RUN_ALL_CONC={cap}, "
              f"workday 64 clamped; {len(eg)} egress rows finished in "
              f"{r.secs:.1f}s, peak {top})",
              r.rc == 0 and all(rid in r.spans for rid in eg)
              and top <= cap and not early and not bad,
              f"rc={r.rc} missing={[x for x in eg if x not in r.spans][:4]} "
              f"top={top} early={early} bad={bad[:2]} {tail(r)}")


INJECT = r'''
import os, sys
repo = sys.argv[1]
sys.path.insert(0, repo)
sys.argv = [os.path.join(repo, "run_all.py")] + sys.argv[2:]
import jb_dag
import run_all as ra
_to_step = ra.StepRow.to_step


def to_step(self):
    if self.id == "careerjet/careerjet_fetch":
        raise RuntimeError("injected to_step failure")
    return _to_step(self)


_acquire = jb_dag.Pools.acquire


def acquire(self, row, stop):
    if row.id == "themuse/themuse_fetch":
        raise RuntimeError("injected acquire failure")
    return _acquire(self, row, stop)


ra.StepRow.to_step = to_step
jb_dag.Pools.acquire = acquire
ra.main()
'''


def t_unstarted():
    runs = scenario("unstarted", ["--only", "remote"], engines=("dag",),
                    code=INJECT)
    if not runs:
        return
    r = runs["dag"]
    f = (r.summary or {}).get("failed", {})
    check("unstarted_row_failure_recorded (to_step raised / pool acquire "
          "raised: exit 1, _failed names both chains)",
          r.rc == 1 and f.get("careerjet") == "careerjet:RuntimeError"
          and f.get("themuse") == "themuse_fetch"
          and "careerjet/careerjet_fetch" not in r.spans
          and "themuse/themuse_fetch" not in r.spans
          and "FAILED steps:" in r.out,
          f"rc={r.rc} failed={f} {tail(r)}")


def t_zoho_order():
    """B3 at runtime, where it can be seen: with permits to spare
    (RUN_ALL_CONC=200, so zoho 48 + atstail-rest 48 both fit) and zoho held
    1.5 s, the DAG starts atstail-rest only after zoho ended -- and legacy,
    which never ordered them, starts it while zoho is still running, which is
    what proves this fixture would catch a lost edge."""
    hold = {"zoho_fetch": ["done:ats_mine_tenants", 1.5]}
    runs = scenario("zohoorder", ["--only", "zohorecruit,tail"],
                    env={"RUN_ALL_CONC": "200"}, holds=hold)
    if len(runs) != 2:
        return
    lg, dg = runs["legacy"], runs["dag"]
    gap = {r.engine: r.span(REST)[0] - r.span(ZOHO)[1] for r in (lg, dg)}
    check(f"atstail_rest_after_zoho discriminates (cap 200, zoho held 1.5 s: "
          f"rest starts {gap['dag']:+.2f}s after zoho ends under the DAG, "
          f"{gap['legacy']:+.2f}s under legacy)",
          lg.rc == dg.rc == 0 and gap["dag"] >= 0 and gap["legacy"] < -0.5,
          f"rc={lg.rc}/{dg.rc} gap={gap} {tail(dg, 300)}")


MUTATE_PRIORITY = r'''
import os, sys
repo = sys.argv[1]
sys.path.insert(0, repo)
sys.argv = [os.path.join(repo, "run_all.py")] + sys.argv[2:]
import run_all as ra
ra.WORKDAY_PRIORITY = 0
ra.main()
'''


def t_priority_mutation():
    """The workday race is real in this fixture: with workday's priority
    dropped to 0, a lighter tenant chain is admitted ahead of it."""
    runs = scenario("noprio", [], engines=("dag",), code=MUTATE_PRIORITY,
                    holds=contested)
    if not runs:
        return
    r = runs["dag"]
    wd = r.span("workday/workday_fetch")[0]
    early = sorted(rid for rid, x in r.rows.items()
                   if x["chain"] in ra.TENANT_WAITERS and rid in r.spans
                   and x["resources"].get("egress") and r.span(rid)[0] < wd)
    check(f"workday_admitted_first discriminates (priority 0 mutation: "
          f"{len(early)} tenant chain(s) admitted ahead of workday)",
          r.rc == 0 and early, f"rc={r.rc} {tail(r)}")


def main():
    t0 = time.time()
    order = (t_main, t_fail, t_resume, t_rotation_error, t_starvation,
             t_unstarted, t_priority_mutation, t_zoho_order)
    # `python3 run_all_dag_selftest.py main fail` runs only those scenarios.
    want = sys.argv[1:]
    pending = [fn for fn in order if not want or fn.__name__[2:] in want]
    if not pending:
        raise SystemExit(f"no scenario named {want}; choose from "
                         f"{[fn.__name__[2:] for fn in order]}")
    # Two scenarios at a time (each runs its two engines side by side).
    lock = threading.Lock()

    def worker():
        while True:
            with lock:
                if not pending:
                    return
                fn = pending.pop(0)
            try:
                fn()
            except Exception as e:  # noqa: BLE001
                import traceback
                traceback.print_exc()
                check(f"{fn.__name__} raised {type(e).__name__}", False,
                      str(e))
    ths = [threading.Thread(target=worker) for _ in range(2)]
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    n_fail = _results.count(False)
    if n_fail:
        print(f"\nkept {ROOT} (bases, trace.jsonl, logs) for inspection")
    else:
        shutil.rmtree(ROOT, ignore_errors=True)
    print(f"\n{len(_results) - n_fail}/{len(_results)} checks passed "
          f"({time.time() - t0:.0f}s)")
    sys.exit(1 if n_fail else 0)


if __name__ == "__main__":
    main()
