#!/usr/bin/env python3
"""
run_all_selftest.py — offline proof that run_all's supervisor and safety rails
do what their comments say.

    python3 run_all_selftest.py      # no network, nothing outside a temp dir

Run it after touching run_all.py.  Every check runs run_all against FAKE step
scripts in a temp directory (RUN_ALL_BASE), so it can never move a real
.prev.jsonl, touch the real marker, or talk to a job board.  It refuses to run
at all if BASE would resolve to the repo.

WHY IT EXISTS.  The rails added on 2026-09-15 guard failures that are rare,
expensive and impossible to reproduce on demand in a real run: a board that
fails forever (rippling, that morning), a wifi drop, a run killed after
rotation, a fetch that collapses, a disk that fills under bh_build_combined.
Each one was learned the hard way once.  A rail that has never fired is a
rail nobody knows works -- so this makes each of them fire, on purpose, in
seconds.  Section 10 holds the regressions the 2026-09-15 code review found
in the first version (a resume killed in discovery, a Ctrl-C in preflight,
a --build-only re-entry, a slow shutdown in the build tail).
"""
import fcntl
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time

REPO = os.path.dirname(os.path.abspath(__file__))
TMP = tempfile.mkdtemp(prefix="run_all_selftest_")
os.environ["RUN_ALL_BASE"] = TMP
os.environ["RUN_ALL_ASSUME_NET"] = "1"
for d in ("logs", "contract_norm"):
    os.makedirs(os.path.join(TMP, d), exist_ok=True)
sys.path.insert(0, REPO)
import run_all as ra  # noqa: E402

if os.path.realpath(ra.BASE) == os.path.realpath(REPO) \
        or not os.path.realpath(ra.BASE).startswith(os.path.realpath(TMP)):
    raise SystemExit("REFUSING: run_all.BASE resolved to %s, not the temp dir"
                     % ra.BASE)

# fast clocks for the stall rule
ra.RETRY_SLEEP = 0
ra.PARTIAL_SLEEP = 0
ra.STALL_SLEEPS = (0, 0, 0, 0)
ra.STALL_MIN = 0
ra.NET_POLL_S = 0.05
ra.say = lambda msg: None          # keep the output to PASS/FAIL lines
LOGS = os.path.join(TMP, "logs")
MARKER = os.path.join(LOGS, "run_all.state.json")
RA = [sys.executable, os.path.join(REPO, "run_all.py")]
ENV = dict(os.environ, RUN_ALL_PREFLIGHT="0", RUN_ALL_TERM_GRACE="15",
           RUN_ALL_RETRY_SLEEP="0", RUN_ALL_STALL_SLEEPS="0,0,0,0",
           RUN_ALL_STALL_MIN="0", RUN_ALL_HEARTBEAT_MIN="60")

_results = []


def check(name, cond, detail=""):
    _results.append(bool(cond))
    print(("PASS " if cond else "FAIL ") + name
          + ("" if cond or not detail else f"   -- {detail}"), flush=True)


def script(name, body):
    with open(os.path.join(TMP, name), "w", encoding="utf-8") as f:
        f.write("import os, sys, time\n" + body)
    return name


def counter(name):
    """A per-script attempt counter kept in a file (attempts are processes)."""
    return (f"_c = os.path.join(os.path.dirname(os.path.abspath(__file__)), "
            f"'{name}.count')\n"
            "n = int(open(_c).read()) + 1 if os.path.exists(_c) else 1\n"
            "open(_c, 'w').write(str(n))\n")


def last_record(step):
    return [r for r in ra._records if r["step"] == step][-1]


def lines(path, n):
    with open(path, "w", encoding="utf-8") as f:
        for i in range(n):
            f.write(json.dumps({"i": i}) + "\n")


def pair(name, prev_n, live_n):
    live = os.path.join(TMP, "contract_norm", name + ".jsonl")
    prev = os.path.join(TMP, "contract_norm", name + ".prev.jsonl")
    lines(prev, prev_n)
    if live_n is not None:
        lines(live, live_n)
    elif os.path.exists(live):
        os.remove(live)
    return live, prev


def put_marker(d):
    json.dump(d, open(MARKER, "w"))


def marker():
    return json.load(open(MARKER))


def run(args, **kw):
    return subprocess.run(RA + args, env=kw.pop("env", ENV), cwd=TMP,
                          capture_output=True, text=True,
                          timeout=kw.pop("timeout", 120), **kw)


def stat(pid):
    return subprocess.run(["ps", "-o", "stat=", "-p", str(pid)],
                          capture_output=True, text=True).stdout.strip()


# ---------------------------------------------------------------- 1. regexes
match = lambda s: bool(re.match(ra.PARTIAL_BOARDS, s))  # noqa: E731
check("1a PARTIAL_BOARDS matches every board-fetcher partial line",
      all(map(match, [
          "Done. 0 job rows in /x/rippling_all_jobs.jsonl; 1 boards failed "
          "(re-run to retry)",
          "Done. 212696 job rows in /x/greenhouse_all_jobs.jsonl; 5 boards "
          "failed",
          "5 boards failed — re-run to retry",
          "3 tenants failed — re-run to retry"])))
check("1b PARTIAL_BOARDS rejects success, disk guards and crashes",
      not any(map(match, [
          "Done. 100 job rows in x.jsonl; 0 boards failed",
          "only 3.2 GB free — refusing to start",
          "RuntimeError: boom",
          "Traceback (most recent call last):"])))
s1 = ra._signature("ConnectionError: <object at 0x10a3f2d90> after 12.5s at "
                   "2026-09-15T14:58:16")
s2 = ra._signature("ConnectionError: <object at 0x7f0012ab> after 3s at "
                   "2026-09-15T15:02:01")
check("1c signature normalises addresses, durations and timestamps", s1 == s2,
      f"{s1!r} != {s2!r}")
check("1d signature keeps counts (5 -> 3 boards failed is progress)",
      ra._signature("5 boards failed") != ra._signature("3 boards failed"))

# ---------------------------------------------------------------- 2. stalls
S = ra.Step
ok = ra.run_step(S("rip", [script("rip.py",
                  "print('Done. 0 job rows in x.jsonl; 1 boards failed "
                  "(re-run to retry)'); sys.exit(1)\n")],
                  partial_ok=ra.PARTIAL_BOARDS), "t", False)
r = last_record("rip")
check("2a identical partial exit-1 -> PARTIAL after 3 attempts, not 40",
      ok and r["outcome"] == "partial" and r["attempts"] == 3, r)

ok = ra.run_step(S("gh", [script("gh.py", counter("gh") +
                 "print('Done. %d job rows in x.jsonl; %d boards failed' "
                 "% (100 * n, 6 - n)); sys.exit(1)\n")],
                 tries=3, partial_ok=ra.PARTIAL_BOARDS), "t", False)
r = last_record("gh")
check("2b varying partial counts at tries=3 -> PARTIAL at exhaustion "
      "(greenhouse/ashby must not regress to FAILED)",
      ok and r["outcome"] == "partial" and r["attempts"] == 3, r)

ok = ra.run_step(S("ghcrash", [script("ghcrash.py", counter("ghcrash") +
                 "if n == 1:\n"
                 "    print('Done. 9 job rows in x.jsonl; 2 boards failed')\n"
                 "    sys.exit(1)\n"
                 "raise RuntimeError('boom %d' % n)\n")],
                 tries=3, partial_ok=ra.PARTIAL_BOARDS), "t", False)
r = last_record("ghcrash")
check("2c a crash AFTER an attempt banked its data is still PARTIAL",
      ok and r["outcome"] == "partial", r)

ok = ra.run_step(S("crash", [script("crash.py",
                 "raise RuntimeError('conn failed %r after %.1fs' "
                 "% (object(), time.time() % 10))\n")], tries=8),
                 "t", False)
r = last_record("crash")
check("2d identical traceback (different 0x address) -> STALLED at 3, "
      "not 8", not ok and r["outcome"] == "stalled" and r["attempts"] == 3, r)

ra.STALL_MIN = 10       # minutes: the streak below is only seconds old
ok = ra.run_step(S("young", [script("young.py",
                 "raise RuntimeError('api.getro.com 503')\n")], tries=5),
                 "t", False)
ra.STALL_MIN = 0
r = last_record("young")
check("2e an identical streak YOUNGER than STALL_MIN keeps retrying (the "
      "getro_fetch_pdl outage case)", not ok and r["outcome"] == "failed"
      and r["attempts"] == 5, r)

out = os.path.join(TMP, "grow.jsonl")
ok = ra.run_step(S("grow", [script("grow.py", counter("grow") +
                 f"open({out!r}, 'a').write('x\\n')\n"
                 "print('same last line'); sys.exit(0 if n >= 5 else 1)\n")],
                 out=(out,)), "t", False)
r = last_record("grow")
check("2f identical line but growing output -> keeps retrying to success",
      ok and r["outcome"] == "ok" and r["attempts"] == 5, r)

ok = ra.run_step(S("tol", [script("tol.py", "sys.exit(1)\n")],
                 ok_rc=(0, 1)), "t", False)
check("2g ok_rc still tolerates", ok and last_record("tol")["outcome"]
      == "tolerated")

ok = ra.run_step(S("sig", [script("sig.py",
                 "import signal; os.kill(os.getpid(), signal.SIGTERM)\n")]),
                 "t", False)
r = last_record("sig")
check("2h death by signal is never retried", not ok and r["attempts"] == 1
      and r["outcome"] == "killed", r)

tmpout = os.path.join(TMP, "half.csv.tmp")
open(tmpout, "w").write("half written")
ra.run_step(S("killed_builder", [script("kb.py",
            "import signal; os.kill(os.getpid(), signal.SIGTERM)\n")],
            cleanup=(tmpout,)), "t", False)
check("2i a KILLED builder's .tmp is removed (Step.cleanup)",
      not os.path.exists(tmpout))

ra.STALL_SLEEPS = (5, 5, 5, 5)
t = time.time()
ra.run_step(S("lastnap", [script("ln.py", "sys.exit(1)\n")], tries=2),
            "t", False)
ra.STALL_SLEEPS = (0, 0, 0, 0)
check("2j no nap after the LAST attempt (a tries=2 tail step costs no "
      "stall sleep)", time.time() - t < 3, f"{time.time() - t:.1f}s")

check("2k FETCH_TRIES is 6 (B2: the most any step needed in 34 runs was 4; "
      "a stall still ends at STALL_REPEATS=3)",
      ra.FETCH_TRIES == 6 and S("x", ["x.py"]).tries == 6, ra.FETCH_TRIES)

# ---------------------------------------------------------------- 3. network
_net = [False, True]
real_net = ra._net_up
ra._net_up = lambda timeout=5: _net.pop(0) if _net else True
ok = ra.run_step(S("net", [script("net.py", counter("net") +
                 "sys.exit(0 if n >= 2 else 1)\n")], tries=1), "t", False)
check("3a a failure while the network is DOWN is held, not charged "
      "(tries=1 still succeeds)", ok and last_record("net")["attempts"] == 1,
      last_record("net"))
seen = os.path.join(TMP, "fenet.txt")
_net[:] = [False, True]
ra.run_step(S("fenet", [script("fenet.py", counter("fenet") +
            f"open({seen!r}, 'a').write(os.environ.get('FIRST', '-') + ',')\n"
            "sys.exit(0 if n >= 2 else 1)\n")], first_env={"FIRST": "1"}),
            "t", False)
ra._net_up = real_net
check("3b ... and the held re-run does NOT re-apply first_env (zoho would "
      "re-drop its rows)", open(seen).read() == "1,-,", open(seen).read())

# ---------------------------------------------------------------- 4. first_env
seen = os.path.join(TMP, "first.txt")
ra.run_step(S("fe", [script("fe.py", counter("fe") +
            f"open({seen!r}, 'a').write(os.environ.get('FIRST', '-') + ',')\n"
            "sys.exit(0 if n >= 3 else 1)\n")], env={"KEEP": "1"},
            first_env={"FIRST": "1"}), "t", False)
check("4a first_env applies on attempt 1 only",
      open(seen).read() == "1,-,-,", open(seen).read())
os.remove(seen)
os.remove(os.path.join(TMP, "fe.count"))
ra._run["resume"] = True
ra.run_step(S("fe", ["fe.py"], first_env={"FIRST": "1"}), "t", False)
ra._run["resume"] = False
check("4b ... and never under --resume", open(seen).read() == "-,-,-,",
      open(seen).read())

# ---------------------------------------------------------------- 5. rowcheck
ra._run["run_id"] = "RUNTEST"
ra._state.clear()
ra._state["rotated"] = []
for nm, pn, ln, chain, fam in (("shrunk", 100, 30, "c1", "boards"),
                               ("fine", 100, 90, "c2", "boards"),
                               ("getroish", 1000, 587, "c3", "getro"),
                               ("gone", 50, None, "c4", "rippling"),
                               ("aborted", 100, 80, "c5", "lever")):
    lv, pv = pair(nm, pn, ln)
    ra._state["rotated"].append([lv, pv, chain, fam, ra._ino(pv)])
for c in ("c1", "c2", "c3", "c4"):
    ra._rowcheck_fn(c)()
ra._chain_ok.update({"c1": True, "c2": True, "c3": True, "c4": True,
                     "c5": False})
ra._rowcheck_sweep()
v = {os.path.basename(k).split(".")[0]: x for k, x in ra._rowcheck.items()}
norm = os.path.join(TMP, "contract_norm")
check("5a 30/100 -> fallback: live now holds the .prev generation",
      v["shrunk"]["verdict"] == "fallback"
      and ra._count_lines(os.path.join(norm, "shrunk.jsonl")) == 100
      and not os.path.exists(os.path.join(norm, "shrunk.prev.jsonl")), v)
kept = os.path.join(ra.SHRUNK_DIR, "shrunk.jsonl.RUNTEST")
check("5b the partial is kept OUTSIDE every *.jsonl glob",
      ra._count_lines(kept) == 30 and not kept.endswith(".jsonl")
      and os.path.dirname(kept) != norm)
check("5c 90/100 -> ok, untouched", v["fine"]["verdict"] == "ok"
      and ra._count_lines(os.path.join(norm, "fine.jsonl")) == 90)
check("5d getro at 0.587 (no PDL half) -> fallback under its 0.9 floor",
      v["getroish"]["verdict"] == "fallback", v["getroish"])
check("5e live missing after its fetch -> .prev restored",
      v["gone"]["verdict"] == "fallback"
      and ra._count_lines(os.path.join(norm, "gone.jsonl")) == 50)
check("5f a chain that aborted is judged on the strict 0.9 floor (80/100)",
      v["aborted"]["verdict"] == "fallback" and v["aborted"]["floor"] == 0.9,
      v["aborted"])
lv, pv = pair("swapped", 100, 10)
ra._state["rotated"].append([lv, pv, "c6", "yc", 1])   # an inode that is not pv's
ra._chain_ok["c6"] = True
ra._rowcheck_sweep()
check("5g a .prev that is NOT the file this run rotated is never fallen back "
      "to", ra._rowcheck[lv]["verdict"] == "prev-mismatch"
      and ra._count_lines(lv) == 10 and os.path.exists(pv))

# ---------------------------------------------------------------- 6. prune
lv, pv = pair("prunable", 100, 100)
lv2, pv2 = pair("chainfailed", 100, 100)
ra._state["rotated"] += [[lv, pv, "p1", "yc", ra._ino(pv)],
                         [lv2, pv2, "p2", "dover", ra._ino(pv2)]]
ra._chain_ok.update({"p1": True, "p2": False})
ra._rowcheck_sweep()
ra._state["pruned"] = []
ra._prune_prev("selftest")
pruned = [tuple(x) for x in ra._state.get("pruned", [])]
check("6a prune deletes the .prev of an ok pair whose chain finished",
      not os.path.exists(pv) and (lv, pv) in pruned)
fine = (os.path.join(norm, "fine.jsonl"), os.path.join(norm, "fine.prev.jsonl"))
check("6b ... and ONLY ok pairs whose chain finished (prunable + 5c's fine): "
      "never a failed chain, a fallback, or a prev-mismatch",
      os.path.exists(pv2) and set(pruned) == {(lv, pv), fine}
      and os.path.exists(os.path.join(norm, "swapped.prev.jsonl")),
      [os.path.basename(a) for a, _ in pruned])

# ---------------------------------------------------------------- 7. disk guard
free = [20.0]
real_free = ra._free_gb
ra._free_gb = lambda path=None: free[0]
ra.DISK_POLL_S = 0.05
ra._run["phase"] = "build"
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
ra._active[child.pid] = ("build", "bh_fake", child, ["bh_fake.py"],
                         time.time())
stop = threading.Event()
guard = threading.Thread(target=ra._disk_guard, args=(stop,), daemon=True)
guard.start()
free[0] = 1.0
time.sleep(0.6)
check("7a free < 5 GB -> the build child is SIGSTOP'd", stat(child.pid)
      .startswith("T"), stat(child.pid))
free[0] = 20.0
time.sleep(0.6)
st = stat(child.pid)
check("7b free back > 8 GB -> SIGCONT (alive and running again)",
      child.poll() is None and st and not st.startswith("T"), st)
ra.DISK_KILL_MIN = 0.005
free[0] = 1.0
deadline = time.time() + 5
while child.poll() is None and time.time() < deadline:
    time.sleep(0.1)
check("7c still low after DISK_KILL_MIN -> the paused step is terminated",
      child.poll() is not None, child.poll())
stop.set()
ra._active.pop(child.pid, None)
ra._free_gb = real_free

# ---------------------------------------------------------------- 8. summary
with open(ra.HISTORY_FILE, "w", encoding="utf-8") as f:
    for _ in range(3):
        f.write(json.dumps({"steps": [{"step": "wd", "outcome": "ok",
                                       "secs": 600}]}) + "\n")
med = ra._history_medians()
ra._records.append({"tag": "w", "step": "wd", "outcome": "ok", "attempts": 1,
                    "secs": 16, "rc": 0, "last": "dedupe: 648692 in -> out"})
ra._summary(time.time() - 60, time.time() - 50, time.time() - 30, {}, {},
            med)
summ = json.load(open(ra.SUMMARY_FILE))
check("8a summary written; a 16s step with a 600s median is flagged FAST "
      "(the WD_DEDUPE no-op shape)", any("wd 16s" in x for x in summ["fast"]),
      summ.get("fast"))
check("8b history appended", sum(1 for _ in open(ra.HISTORY_FILE)) == 4)

# ---------------------------------------------------------------- 9. wiring
# The wiring is jb_dag's table since 2026-11-25 (run_all.plan_rows).  These
# assert on the table plan_rows() builds and on the engine's pool, which is
# what replaced gated()/admit_event; run_all_dag_selftest.py runs the whole
# night on stubs under both engines and checks the same rules at runtime.
import jb_dag  # noqa: E402


def plan(*argv):
    """{row id: Row} and the validated Graph for `run_all.py <argv>`."""
    rows = ra.plan_rows(*ra._parse_args(list(argv)))
    return {r.id: r for r in rows}, jb_dag.build(rows, warn=lambda m: None)


open(os.path.join(TMP, "getro_all_jobs.jsonl"), "w").write("{}\n")
open(os.path.join(TMP, "getro_job_boards.csv"), "w").write("slug\nx\n")
rows, g = plan()
sheet, last = "getro-sheet/getro_build_sheet", "getro/contract_mine_getro"
check("9a the getro sheet needs its chain's last row, and ats waits on the "
      "chain, NOT the sheet — ats is not held behind getro's 300s sheet",
      [d.ref for d in g.preds(sheet)] == [last]
      and g.preds(sheet)[0].kind == "needs"
      and last in [d.ref for d in g.preds("ats/ats_fetch")]
      and g.concurrent("ats/ats_fetch", sheet), [str(d) for d in
                                                 g.preds("ats/ats_fetch")])
ra._built.clear()
script("getro_build_sheet.py", "sys.exit(0)\n")
ok1 = ra.run_step(rows[sheet].to_step(), "getro-sheet", False)
ok2 = ra.run_step(rows["build/getro_build_sheet"].to_step(), "build", False)
check("9b ... the chain marks it built, and the tail's copy skips itself",
      ok1 and ok2 and last_record("getro_build_sheet")["outcome"] == "skipped"
      and rows[sheet].marks_built
      and not rows["build/getro_build_sheet"].marks_built)
rows_p, _ = plan("--discover", "--only", "portals")
r = run(["--dry-run", "--discover", "--only", "portals"], timeout=60)
check("9c phenom-disc not planned -> the phenom chain has no edge to it (it "
      "does not wait forever)",
      not any(x.startswith("phenom-disc/") for x in rows_p)
      and rows_p["phenom/phenom_fetch"].after == ("run_all/@rotate",)
      and r.returncode == 0, r.stdout[-300:])
rows_t, g_t = plan("--discover", "--only", "portals,tail")
pd, bar = "phenom-disc/phenom_discover_boards", "run_all/@disc_barrier"
r = run(["--dry-run", "--discover", "--only", "portals,tail"], timeout=60)
check("9d phenom-disc planned -> it runs past the discovery barrier (only "
      "phenom and standing wait for it)",
      rows_t[pd].background and g_t.concurrent(pd, bar)
      and g_t.reach(pd, "phenom/phenom_fetch")
      and g_t.reach(pd, "standing/discover_standing")
      and r.returncode == 0 and re.search(r"past the barrier \(.*phenom-disc",
                                          r.stdout), r.stdout[-300:])
# Workday-first admission (2026-10-10: it lost the permit race and sat 37 min).
wd, orc = rows["workday/workday_fetch"], rows["oracle/oracle_fetch"]
others = [rows[x] for x in rows if x.split("/")[0] in ra.TENANT_WAITERS
          and x != wd.id]
# The prelude's last row is tenants_restore since B11 (after the miner): the
# tenant chains wait on it, so they never read a tenants/ being restored.
PRELUDE_LAST = "prelude/tenants_restore"
check("9e workday holds egress priority and the 11 other tenant chains queue "
      "behind its ADMISSION (priority 0, ready from the same prelude row -- "
      "tenants_restore, after ats_mine_tenants), not behind its 73 min",
      wd.priority == ra.WORKDAY_PRIORITY > 0
      and wd.resources == {"egress": 64} and len(others) == 11
      and all(o.priority == 0 and "egress" in o.resources
              and PRELUDE_LAST in o.after for o in others)
      and PRELUDE_LAST in wd.after
      and g.reach("prelude/ats_mine_tenants", PRELUDE_LAST),
      [(o.id, o.priority, o.resources) for o in others][:3])
_cap = int(os.environ.get("RUN_ALL_CONC") or 160)
pools = jb_dag.Pools({"egress": _cap})
stop = threading.Event()
hog = jb_dag.Row(chain="hog", name="hog", cls="refresh",
                 resources={"egress": _cap - 52})
pools.acquire(hog, stop)            # 52 free: oracle (24) fits, workday not
pools.register([wd, orc])
got = []
ths = [threading.Thread(target=lambda r=r: pools.acquire(r, stop)
                        and got.append(r.id)) for r in (wd, orc)]
for th in ths:
    th.start()
time.sleep(0.4)
check("9f oracle's prelude is done and its 24 permits are free, but it is "
      "NOT admitted while workday waits (no backfill past a priority waiter)",
      got == [], got)
pools.release(hog)
for th in ths:
    th.join(5)
check("9g ... and is admitted the moment workday HOLDS its permits (while "
      "workday still runs)",
      sorted(got) == sorted([wd.id, orc.id])
      and pools.admitted[-2:] == [wd.id, orc.id]
      and pools._held.get(wd.id) == {"egress": 64}, (got, pools.admitted))
stop.set()

# The egress cap the run builds its Pools with (B4): 160 by default,
# RUN_ALL_CONC when set.  Spied on the real _run_dag over a one-row table.
_caps, _RealPools = [], jb_dag.Pools


class _SpyPools(_RealPools):
    def __init__(self, caps):
        _caps.append(dict(caps))
        super().__init__(caps)


jb_dag.Pools = _SpyPools
_saved_conc = os.environ.pop("RUN_ALL_CONC", None)
try:
    _g1 = jb_dag.build([ra._internal("cap_probe", (), lambda: None)],
                       warn=lambda m: None)
    _r1 = ra._run_dag(_g1)
    os.environ["RUN_ALL_CONC"] = "70"
    _g2 = jb_dag.build([ra._internal("cap_probe", (), lambda: None)],
                       warn=lambda m: None)
    _r2 = ra._run_dag(_g2)
finally:
    jb_dag.Pools = _RealPools
    os.environ.pop("RUN_ALL_CONC", None)
    if _saved_conc is not None:
        os.environ["RUN_ALL_CONC"] = _saved_conc
check("9h conc_default_160: the run's egress pool cap is 160 by default "
      "(was 112), RUN_ALL_CONC still overrides it",
      _caps == [{"egress": 160}, {"egress": 70}]
      and list(_r1.values()) == ["ok"] and list(_r2.values()) == ["ok"],
      (_caps, _r1, _r2))

# ---------------------------------------------------------------- 10. main()
for f in os.listdir(LOGS):
    if os.path.isfile(os.path.join(LOGS, f)):
        os.remove(os.path.join(LOGS, f))
flushed = os.path.join(TMP, "flushed.txt")
pidfile = os.path.join(TMP, "child.pid")
open(os.path.join(TMP, "lever_job_boards.csv"), "w").write("slug\nx\n")
lines(os.path.join(TMP, "lever_all_jobs.jsonl"), 40)   # the "good" generation
script("lever_fetch_jobs.py",
       "import signal\n"
       f"open({pidfile!r}, 'w').write(str(os.getpid()))\n"
       "def _t(*a):\n"
       f"    open({flushed!r}, 'w').write('flushed'); sys.exit(0)\n"
       "signal.signal(signal.SIGTERM, _t)\n"
       "open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "
       "'lever_all_jobs.jsonl'), 'a').write('{}\\n')\n"
       "time.sleep(120)\n")


def start_and_kill(args, pid_path, stop_child=False, env=ENV):
    """Run run_all until its child writes pid_path, then SIGTERM it."""
    if os.path.exists(pid_path):
        os.remove(pid_path)
    proc = subprocess.Popen(RA + args, env=env, cwd=TMP,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True)
    deadline = time.time() + 30
    while not os.path.exists(pid_path) and time.time() < deadline:
        time.sleep(0.05)
    time.sleep(0.2)
    if stop_child and os.path.exists(pid_path):
        os.kill(int(open(pid_path).read()), signal.SIGSTOP)
    t0 = time.time()
    proc.send_signal(signal.SIGTERM)
    try:
        rc = proc.wait(timeout=60)
    except subprocess.TimeoutExpired:
        proc.kill()
        rc = "timeout"
    return rc, time.time() - t0


rc, _ = start_and_kill(["--only", "lever"], pidfile, stop_child=True)
m = marker()
check("10a SIGTERM -> run_all exits 143", rc == 143, rc)
check("10b ... after a SIGSTOP'd child got TERM+CONT and flushed",
      os.path.exists(flushed))
check("10c ... and the marker records the interruption and the rotated pair",
      m.get("phase") == "interrupted" and m.get("interrupted_phase")
      == "refresh" and len(m.get("rotated") or []) == 1, m.get("phase"))
run_id = m.get("run_id")
interrupted = dict(m)

r = run(["--only", "lever"])
check("10d a BARE run after that interruption is REFUSED (exit 3)",
      r.returncode == 3 and "REFUSED" in r.stdout, r.returncode)

script("orph.py", "time.sleep(60)\n")
sleeper = subprocess.Popen([sys.executable, os.path.join(TMP, "orph.py")],
                           cwd=TMP)
put_marker(dict(interrupted, children=[{"pid": sleeper.pid, "step": "orph",
                                        "argv": ["orph.py"]}]))
r = run(["--resume", "--only", "lever"])
check("10e ... and refused while an orphaned child of it is still alive",
      r.returncode == 3 and "still running" in r.stdout, r.stdout[-300:])
sleeper.kill()
sleeper.wait()

lk = open(os.path.join(LOGS, "run_all.lock"), "a+")
fcntl.flock(lk.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
put_marker(interrupted)
r_real = run(["--resume", "--only", "lever"])
r_dry = run(["--dry-run", "--only", "lever"])
fcntl.flock(lk.fileno(), fcntl.LOCK_UN)
lk.close()
check("10f a second run_all is refused while the lock is held ...",
      r_real.returncode == 3 and "holds logs/run_all.lock" in r_real.stdout,
      r_real.stdout[-300:])
check("10g ... while --dry-run ignores the lock and leaves the marker alone",
      r_dry.returncode == 0 and marker().get("run_id") == run_id)

script("lever_fetch_jobs.py", "print('Done. 1 job rows in x; 0 boards "
       "failed'); sys.exit(0)\n")
put_marker(interrupted)
r = run(["--resume", "--only", "lever"])
m = marker()
check("10h --resume reuses the interrupted run's id and carries its pairs",
      m.get("run_id") == run_id and m.get("resumed_from") == run_id
      and len(m.get("rotated") or []) == 1 and m.get("phase") == "done",
      (m.get("run_id"), run_id, m.get("phase")))
check("10i ... and its fetch_started_utc is the ORIGINAL run's (the next "
      "--since must not skip that day)",
      m.get("fetch_started_utc") == interrupted.get("fetch_started_utc"))

# --rollback: an interrupted marker with one pruned pair
lv, pv = pair("rb_a", 70, 10)
lv2, pv2 = pair("rb_b", 70, 10)
put_marker({"phase": "interrupted", "interrupted_phase": "refresh",
            "run_id": "RB", "pid": 1, "children": [],
            "rotated": [[lv, pv, "x", "x", ra._ino(pv)],
                        [lv2, pv2, "y", "y", ra._ino(pv2)]],
            "pruned": [[lv2, pv2]]})
r = run(["--rollback"])
check("10j --rollback restores the .prev generation and skips pruned pairs",
      r.returncode == 0 and ra._count_lines(lv) == 70
      and not os.path.exists(pv) and ra._count_lines(lv2) == 10
      and marker().get("phase") == "rolled_back",
      (r.returncode, r.stdout[-300:]))
lv, pv = pair("rb_c", 70, 10)
put_marker({"phase": "interrupted", "interrupted_phase": "refresh",
            "run_id": "RB3", "pid": 1, "children": [],
            "rotated": [[lv, pv, "x", "x", 1]]})       # not pv's inode
r = run(["--rollback"])
check("10k --rollback never moves a .prev that is not the file it rotated",
      r.returncode == 0 and ra._count_lines(lv) == 10 and os.path.exists(pv))
put_marker({"phase": "interrupted", "interrupted_phase": "build",
            "run_id": "RB2", "pid": 1, "children": [], "rotated": []})
r = run(["--rollback"])
check("10l --rollback of a run that died in its BUILD tail needs --force",
      r.returncode == 3 and "--force" in r.stdout, r.returncode)

# ---- the regressions the 2026-09-15 code review found
lv, pv = pair("resumed", 100, 20)
put_marker({"phase": "interrupted", "interrupted_phase": "discovery",
            "run_id": "RZ", "pid": 1, "children": [],
            "rotated": [[lv, pv, "lever", "lever", ra._ino(pv)]]})
r = run(["--only", "lever"])
check("10m a RESUMED run killed in discovery (phase says 'discovery', "
      "pairs say rotated) -> bare run REFUSED",
      r.returncode == 3 and "REFUSED" in r.stdout
      and ra._count_lines(pv) == 100, r.stdout[-300:])
put_marker(dict(marker(), phase="discovery", interrupted_phase=None))
r = run(["--only", "lever"])
check("10n ... also when it was SIGKILLed (phase 'discovery', no "
      "'interrupted')", r.returncode == 3, r.returncode)

fake_bin = os.path.join(TMP, "fakebin")
os.makedirs(fake_bin, exist_ok=True)
with open(os.path.join(fake_bin, "pmset"), "w") as f:
    f.write(f"#!/bin/sh\ntouch {os.path.join(TMP, 'pmset.started')}\n"
            "sleep 20\necho \"Now drawing from 'AC Power'\"\n")
os.chmod(os.path.join(fake_bin, "pmset"), 0o755)
put_marker({"phase": "done", "run_id": "KEEPME", "pid": 1, "children": []})
env_pf = dict(ENV, PATH=fake_bin + os.pathsep + os.environ["PATH"])
env_pf.pop("RUN_ALL_PREFLIGHT")
rc, _ = start_and_kill(["--only", "lever"], os.path.join(TMP, "pmset.started"),
                       env=env_pf)
check("10o a signal during PREFLIGHT leaves the previous marker untouched",
      marker().get("run_id") == "KEEPME" and marker().get("phase") == "done",
      (rc, marker().get("run_id"), marker().get("phase")))

lv, pv = pair("partialfam", 100, 85)
put_marker({"phase": "interrupted", "interrupted_phase": "refresh",
            "run_id": "RBO", "pid": 1, "children": [],
            "fetch_started_utc": "2026-09-01T06:00:00+00:00",
            "rotated": [[lv, pv, "lever", "lever", ra._ino(pv)]]})
if os.path.exists(os.path.join(TMP, "norm_dedupe.py")):
    os.remove(os.path.join(TMP, "norm_dedupe.py"))
r = run(["--build-only"])
m = marker()
check("10p --build-only after a death in refresh carries the pairs and "
      "checks them on the strict floor (85/100 -> fallback)",
      len(m.get("rotated") or []) == 1 and ra._count_lines(lv) == 100
      and (m.get("rowcheck") or {}).get(lv, {}).get("verdict") == "fallback",
      (m.get("rowcheck"), r.stdout[-300:]))
check("10q ... and records the ORIGINAL fetch date, not the rebuild's",
      m.get("fetch_started_utc") == "2026-09-01T06:00:00+00:00",
      m.get("fetch_started_utc"))

bpid = os.path.join(TMP, "build.pid")
script("norm_dedupe.py",
       "import signal\n"
       f"open({bpid!r}, 'w').write(str(os.getpid()))\n"
       "signal.signal(signal.SIGTERM, lambda *a: sys.exit(0))\n"
       "time.sleep(120)\n")
put_marker({"phase": "done", "run_id": "X", "pid": 1, "children": []})
rc, took = start_and_kill(["--build-only"], bpid)
m = marker()
check("10r a signal during the BUILD tail stops in seconds, not TERM_GRACE "
      "(15s here)", rc == 143 and took < 6, (rc, f"{took:.1f}s"))
check("10s ... records phase build, and lists no already-dead child",
      m.get("interrupted_phase") == "build" and not m.get("children"),
      (m.get("interrupted_phase"), m.get("children")))

# ---------------------------------------------------- 11. audit 2026-11-10 flags
# themuse 11-09: 352/352 queries 403, "0 rows written", exit 0, recorded ok.
# manatal 11-09: {'live': 51, 'err': 540}, recorded tolerated.  Neither
# reached the status file.  These prove the two new flags fire on exactly
# those shapes and stay quiet on a healthy step and on a tiny one.
_recs = [
    {"step": "themuse_fetch", "outcome": "ok", "secs": 5409.6,
     "last": "themuse_fetch done: 0 rows written this run (0 queries, 0 hits, "
             "0 ats urls, 0 dead, 352 failed queries)"},
    {"step": "ukg_fetch", "outcome": "ok", "secs": 74.0,
     "last": "DONE ukg: {'live': 435, 'empty': 20, 'dead': 0, 'rows': 25142}"},
    {"step": "tiny_fetch", "outcome": "ok", "secs": 2.0,
     "last": "DONE tiny: 0 rows"},
    {"step": "dayforce_fetch", "outcome": "tolerated", "secs": 3600.0,
     "last": "DONE dayforce: {'live': 2361, 'empty': 114, 'dead': 5, "
             "'transient': 0, 'rows': 102730}"},
    {"step": "manatal_fetch", "outcome": "tolerated", "secs": 1254.0,
     "last": "DONE manatal: {'live': 51, 'dead': 0, 'blocked': 0, "
             "'err': 540, 'empty': 1, 'rows': 3826}"},
]
_med = {"themuse_fetch": 4500, "ukg_fetch": 80, "tiny_fetch": 3,
        "dayforce_fetch": 3600, "manatal_fetch": 1400}
_z = ra._zero_steps(_recs, _med)
check("11a ZERO flags a long step that succeeded with '0 rows written'",
      len(_z) == 1 and _z[0].startswith("themuse_fetch"), _z)
_e = ra._err_rate_steps(_recs)
check("11b ERR-RATE flags manatal's 540 err vs 51 live, nothing else",
      len(_e) == 1 and _e[0].startswith("manatal_fetch"), _e)
ra._owned_norm.clear()
with ra._records_lock:
    pass


class _S:
    name = "owned_fetch"
    out = (os.path.join(ra.NORM, "owned.jsonl"),)


ra._record("t", _S(), "ok", 1, time.time())
check("11c a step's out= under contract_norm is recorded as OWNED (the "
      "only files the FROZEN line may name)",
      "owned.jsonl" in ra._owned_norm, sorted(ra._owned_norm))

# ------------------------------------------- 12. whole-step deadlines (B1)
# Step.deadline bounds the WHOLE step, across attempts; the per-attempt
# hard_timeout (Row.attempt_timeout) is unchanged.  The clock leaves out the
# network hold and the time the disk guard held the child SIGSTOPped.
# 12a-12e use 1-2 s deadlines, so the 300 s no-relaunch margin is off for
# them; 12i tests it at its real value.
ra.RETRY_SLEEP, ra.STALL_SLEEPS, ra.STALL_MIN = 0, (0, 0, 0, 0), 0
_relaunch_min = getattr(ra, "DEADLINE_RELAUNCH_MIN_S", None)
ra.DEADLINE_RELAUNCH_MIN_S = 0
t = time.time()
ok = ra.run_step(S("dl_span", [script("dl_span.py", counter("dl_span") +
                 "time.sleep(0.4); print('attempt %d' % n); sys.exit(1)\n")],
                 tries=40, deadline=1.0), "t", False)
el, r = time.time() - t, last_record("dl_span")
check("12a deadline_spans_attempts: 0.4 s attempts, no hard_timeout, a 1 s "
      "deadline -> the run ends at the deadline as a TIMEOUT failure, not "
      "after 40 attempts",
      not ok and r["outcome"] == "timeout" and 2 <= r["attempts"] <= 4
      and 0.9 <= el < 2.5, f"{el:.2f}s {r}")

ra.RETRY_SLEEP, ra.STALL_SLEEPS = 30, (30, 30, 30, 30)
t = time.time()
ok = ra.run_step(S("dl_nap", [script("dl_nap.py", "sys.exit(1)\n")],
                 tries=40, deadline=1.0), "t", False)
el, r = time.time() - t, last_record("dl_nap")
ra.RETRY_SLEEP, ra.STALL_SLEEPS = 0, (0, 0, 0, 0)
check("12b deadline_cuts_retry_nap: a 30 s retry nap is cut to the 1 s "
      "left", not ok and r["outcome"] == "timeout" and r["attempts"] == 1
      and el < 2.5, f"{el:.2f}s {r}")

_down_until = [time.time()]
ra._net_up = lambda timeout=5: time.time() >= _down_until[0]
_down_until[0] = time.time() + 2.5
t = time.time()
ok = ra.run_step(S("dl_net", [script("dl_net.py", counter("dl_net") +
                 "time.sleep(0.3); sys.exit(0 if n >= 2 else 1)\n")],
                 tries=1, deadline=1.5), "t", False)
el, r = time.time() - t, last_record("dl_net")
ra._net_up = real_net
check("12c deadline_excludes_net_hold: a 2.5 s network hold inside a 1.5 s "
      "deadline is not charged (the re-run succeeds)",
      ok and r["outcome"] == "ok" and r["attempts"] == 1 and el > 2.4,
      f"{el:.2f}s {r}")

free = [20.0]
ra._free_gb = lambda path=None: free[0]
_real_prune, _real_kill_min = ra._prune_prev, ra.DISK_KILL_MIN
ra._prune_prev = lambda why: None
ra.DISK_KILL_MIN, ra.DISK_POLL_S = 30, 0.05
ra._run["phase"] = "build"
stop = threading.Event()
guard = threading.Thread(target=ra._disk_guard, args=(stop,), daemon=True)
guard.start()


def _squeeze():
    time.sleep(0.3)
    free[0] = 1.0           # the guard SIGSTOPs the running build child
    time.sleep(1.5)
    free[0] = 20.0          # ... and SIGCONTs it 1.5 s later


threading.Thread(target=_squeeze, daemon=True).start()
t = time.time()
ok = ra.run_step(S("dl_disk", [script("dl_disk.py",
                 "for _ in range(20):\n    time.sleep(0.05)\n")],
                 tries=1, deadline=1.5), "build", False)
el, r = time.time() - t, last_record("dl_disk")
stop.set()
guard.join(2)
ra._free_gb, ra._prune_prev = real_free, _real_prune
ra.DISK_KILL_MIN = _real_kill_min
check("12d deadline_excludes_disk_pause: ~1 s of work SIGSTOPped for 1.5 s "
      "inside a 1.5 s deadline finishes ok (paused time is not charged)",
      ok and r["outcome"] == "ok" and el > 2.2 and not ra._paused,
      f"{el:.2f}s {r} paused={ra._paused}")

bank = os.path.join(TMP, "dl_bank.jsonl")
ok = ra.run_step(S("dl_bank", [script("dl_bank.py", counter("dl_bank") +
                 f"open({bank!r}, 'a').write('x\\n')\n"
                 "time.sleep(0.4); print('attempt %d' % n); sys.exit(1)\n")],
                 tries=40, deadline=1.0, out=(bank,)), "t", False)
r1 = last_record("dl_bank")
ok2 = ra.run_step(S("dl_part", [script("dl_part.py", counter("dl_part") +
                  "time.sleep(0.4)\n"
                  "print('Done. %d job rows in x.jsonl; %d boards failed' "
                  "% (10 * n, 50 - n)); sys.exit(1)\n")],
                  tries=40, deadline=1.0, partial_ok=ra.PARTIAL_BOARDS),
                  "t", False)
r2 = last_record("dl_part")
check("12e deadline_after_bank_is_partial: the deadline after an attempt "
      "WROTE its out= (or ended on its partial_ok line) is PARTIAL success",
      ok and r1["outcome"] == "partial" and r1["wrote"] is True
      and ok2 and r2["outcome"] == "partial", (r1, r2))

t = time.time()
ok = ra.run_step(S("dl_hard", [script("dl_hard.py", "time.sleep(5)\n")],
                 hard_timeout=0.5, deadline=30), "t", False)
el, r = time.time() - t, last_record("dl_hard")
check("12f the per-attempt hard_timeout still ends the step (terminal, not "
      "retried) when a longer deadline is set",
      not ok and r["outcome"] == "timeout" and r["attempts"] == 1 and el < 3,
      f"{el:.2f}s {r}")

# ---- review fixes (2026-11-25 fix round 1)
# 12h: a deadline that ties the per-attempt ceiling must not turn a
# hand-set hard_timeout kill (terminal FAILED timeout) into PARTIAL success.
tie_out = os.path.join(TMP, "dl_tie.jsonl")
_tie_body = (f"open({tie_out!r}, 'a').write('x\\n')\n"
             "time.sleep(5)\n")
ok_a = ra.run_step(S("dl_tie", [script("dl_tie.py", _tie_body)],
                   out=(tie_out,), hard_timeout=1, deadline=1), "t", False)
ra_a = last_record("dl_tie")
ok_b = ra.run_step(S("dl_tie2", [script("dl_tie2.py", _tie_body)],
                   out=(tie_out,), hard_timeout=1, deadline=1.3), "t", False)
ra_b = last_record("dl_tie2")
_tie = getattr(ra, "DEADLINE_TIE_S", None)
ra.DEADLINE_TIE_S = 0.1     # not a tie any more: the deadline binds
ok_c = ra.run_step(S("dl_tie3", [script("dl_tie3.py", _tie_body)],
                   out=(tie_out,), hard_timeout=3, deadline=1), "t", False)
ra_c = last_record("dl_tie3")
if _tie is not None:
    ra.DEADLINE_TIE_S = _tie
check("12h deadline_tie_keeps_timeout: deadline == attempt ceiling (or "
      "within the tie tolerance) -> the hard_timeout's own outcome, a "
      "terminal timeout, even with rows written; outside the tolerance the "
      "deadline binds (PARTIAL)",
      not ok_a and ra_a["outcome"] == "timeout" and ra_a["attempts"] == 1
      and not ok_b and ra_b["outcome"] == "timeout"
      and ok_c and ra_c["outcome"] == "partial", (ra_a, ra_b, ra_c))

# 12i: never relaunch with under DEADLINE_RELAUNCH_MIN_S (300 s) left.
ra.DEADLINE_RELAUNCH_MIN_S = 300 if _relaunch_min is None else _relaunch_min
ra.RETRY_SLEEP = 30         # a nap that would end with no time to relaunch
t = time.time()
ok = ra.run_step(S("dl_short", [script("dl_short.py", counter("dl_short") +
                 "print('attempt %d' % n); sys.exit(1)\n")],
                 tries=40, deadline=200), "t", False)
el, r_short = time.time() - t, last_record("dl_short")
ra.RETRY_SLEEP = 0
ok2 = ra.run_step(S("dl_room", [script("dl_room.py", counter("dl_room") +
                  "sys.exit(0 if n >= 2 else 1)\n")],
                  tries=40, deadline=1000), "t", False)
r_room = last_record("dl_room")
# ... and after a network hold (the uncharged re-run path, which skips the
# retry nap): the same margin applies at the top of the next attempt
_down_until[0] = time.time() + 0.3
ra._net_up = lambda timeout=5: time.time() >= _down_until[0]
ok3 = ra.run_step(S("dl_held", [script("dl_held.py", counter("dl_held") +
                  "print('attempt %d' % n); sys.exit(0 if n >= 2 else 1)\n")],
                  tries=40, deadline=200), "t", False)
ra._net_up = real_net
r_held = last_record("dl_held")
check("12i no_relaunch_under_300s: attempt 1 failed with 200 s of its "
      "deadline left -> no relaunch and no 30 s retry nap first, ended by "
      "the deadline path at once (after a network hold too); with 1000 s "
      "left it relaunches as before",
      not ok and r_short["outcome"] == "timeout"
      and r_short["attempts"] == 1 and el < 5
      and not ok3 and r_held["outcome"] == "timeout"
      and r_held["attempts"] == 1
      and ok2 and r_room["outcome"] == "ok" and r_room["attempts"] == 2,
      f"{el:.1f}s {r_short} {r_held} {r_room}")
ra.DEADLINE_RELAUNCH_MIN_S = 0

# 12j: a relaunch whose pre hook truncates out= wipes what attempt 1
# banked, so it no longer counts (boards_fetch: pre=truncate(boards_all)).
pre_out = os.path.join(TMP, "dl_pre.jsonl")
_pre_body = (counter("dl_pre") + "if n == 1:\n"
             f"    open({pre_out!r}, 'a').write('x\\n')\n"
             "    print('attempt 1'); sys.exit(1)\n"
             "time.sleep(5)\n")
ok = ra.run_step(S("dl_pre", [script("dl_pre.py", _pre_body)], tries=40,
                 deadline=1.5, out=(pre_out,), pre=ra.truncate(pre_out)),
                 "t", False)
r_pre = last_record("dl_pre")
pre_out2 = os.path.join(TMP, "dl_pre2.jsonl")
ok2 = ra.run_step(S("dl_pre2", [script("dl_pre2.py", counter("dl_pre2") +
                  "if n == 1:\n"
                  f"    open({pre_out2!r}, 'a').write('x\\n')\n"
                  "    print('Done. 5 job rows in x.jsonl; 1 boards failed')\n"
                  "    sys.exit(1)\n"
                  "raise RuntimeError('boom')\n")], tries=2,
                  partial_ok=ra.PARTIAL_BOARDS, out=(pre_out2,),
                  pre=ra.truncate(pre_out2)), "t", False)
r_pre2 = last_record("dl_pre2")
check("12j pre_truncate_resets_banked: attempt 1's rows wiped by the "
      "relaunch's truncate pre hook are not 'banked' -- the deadline then "
      "ends it as a timeout, and tries exhaustion as a failure (not PARTIAL)",
      not ok and r_pre["outcome"] == "timeout"
      and not ok2 and r_pre2["outcome"] == "failed", (r_pre, r_pre2))

# 12k: a chain cut short by its deadline (PARTIAL) is not a clean chain:
# its rotated generation is row-checked on the strict 0.9 floor, in-chain
# and in the sweep, and the tracker does not mark it ok.
_cut = getattr(ra, "_deadline_cut", None)
for _c in ("dlc1", "dlc3"):
    _o = os.path.join(TMP, _c + "_out.jsonl")
    ra.run_step(S(_c + "_fetch", [script(_c + ".py",
                f"open({_o!r}, 'a').write('x\\n')\ntime.sleep(5)\n")],
                out=(_o,), deadline=0.5), _c, False)
_cut_ok = (last_record("dlc1_fetch")["outcome"] == "partial"
           and _cut is not None and {"dlc1", "dlc3"} <= _cut)
_pairs = {}
for _c in ("dlc1", "dlc2", "dlc3"):
    lv, pv = pair("cut_" + _c, 100, 70)          # 70%: ok lenient, not strict
    ra._state["rotated"].append([lv, pv, _c, "yc", ra._ino(pv)])
    _pairs[_c] = lv
ra._rowcheck_fn("dlc1")()
ra._rowcheck_fn("dlc2")()
ra._chain_ok["dlc3"] = True
ra._rowcheck_sweep()
_v = {c: (ra._rowcheck[lv]["verdict"], ra._rowcheck[lv]["floor"])
      for c, lv in _pairs.items()}
_g4 = jb_dag.build([ra.StepRow(chain="dlc4", name="f", cls="refresh",
                               argv=["f.py"], deadline=900)],
                   warn=lambda m: None)
_tr = ra._ChainTracker(_g4)
if _cut is not None:
    _cut.add("dlc4")
_row4 = _g4.rows["dlc4/f"]
_tr.on_event("start", _row4, "")
_tr.on_event("end", _row4, "ok")
check("12k deadline_partial_uses_strict_floor: a deadline-PARTIAL chain's "
      "70/100 generation falls back under the 0.9 floor (in-chain check and "
      "sweep) where a clean chain's passes at 0.6; the tracker does not mark "
      "it ok",
      _cut_ok and _v["dlc1"] == ("fallback", 0.9)
      and _v["dlc2"] == ("ok", 0.6) and _v["dlc3"] == ("fallback", 0.9)
      and ra._chain_ok.get("dlc4") is False, (_cut_ok, _v,
                                              ra._chain_ok.get("dlc4")))

_tbl = os.path.join(TMP, "deadlines_test.json")
# Every planned argv row needs an entry now (final review 2026-11-25): a
# table that lacks one REFUSES the plan.  So the test table lists them all
# (from the committed table's plan), at 900 s unless named here.
_all_argv = [x.id for x in plan()[0].values() if x.argv is not None]
_tvals = dict({k: 900 for k in _all_argv},
              **{"getro/getro_check_live": 1234,
                 "personio/personio_fetch_jobs": 600,
                 "yc/yc_fetch_jobs": 600})
json.dump(_tvals, open(_tbl, "w"))
os.environ["RUN_ALL_DEADLINES"] = _tbl
rows_d, _g = plan()
os.environ.pop("RUN_ALL_DEADLINES")
_argv_rows = [x for x in rows_d.values() if x.argv is not None]
check("12g plan_rows: every argv row gets a deadline -- the table's value; "
      "never below the row's budget+grace (personio 600 -> 7200; yc 600 -> "
      "140+30 min = 10200) nor its attempt_timeout (atstail-rest 900 -> "
      "7200; the getro fetches 900 -> their 50/page ceilings 7200 / 5400); "
      "in-process rows none; to_step() carries it",
      rows_d["getro/getro_check_live"].deadline == 1234
      and rows_d["getro/getro_fetch_jobs"].deadline == 7200
      and rows_d["getro/getro_fetch_pdl"].deadline == 5400
      and rows_d["personio/personio_fetch_jobs"].deadline == 7200
      and rows_d["yc/yc_fetch_jobs"].deadline == 10200
      and rows_d["lever/lever_fetch_jobs"].deadline == 900
      and all(x.deadline for x in _argv_rows)
      and all(x.deadline is None for x in rows_d.values()
              if x.argv is None)
      and rows_d["getro/getro_check_live"].to_step().deadline == 1234
      # ... nor below its per-attempt ceiling: atstail-rest has a 7200 s
      # attempt_timeout (ruling 2026-11-25)
      and rows_d["atstail-rest/atstail_fetch_rest"].attempt_timeout == 7200
      and rows_d["atstail-rest/atstail_fetch_rest"].deadline == 7200
      and all(x.deadline >= x.attempt_timeout for x in _argv_rows
              if x.attempt_timeout),
      [(x.id, x.deadline) for x in _argv_rows if not x.deadline][:4])


def _plan_refused(table):
    """The PlanError plan_rows raises over `table` (written to a temp file),
    or None when it plans."""
    json.dump(table, open(_tbl, "w"))
    os.environ["RUN_ALL_DEADLINES"] = _tbl
    try:
        plan()
    except jb_dag.PlanError as e:
        return e
    finally:
        os.environ.pop("RUN_ALL_DEADLINES")
    return None


_short = {k: v for k, v in _tvals.items() if k != "lever/lever_fetch_jobs"}
_e_missing, _e_empty = _plan_refused(_short), _plan_refused({})
check("12g2 a deadline table missing ANY planned argv row, or empty ({}), "
      "REFUSES the plan (PlanError -> ENGINE FALLBACK) and names the row -- "
      "no silent 3600 s default",
      _e_missing is not None and "lever/lever_fetch_jobs" in str(_e_missing)
      and _e_empty is not None and "deadline table" in str(_e_empty)
      and _plan_refused(_tvals) is None,
      (str(_e_missing)[:300], str(_e_empty)[:300]))

# ------------------------------------------- 13. Task 7 (spec B5-B9)
NORM_T = os.path.join(TMP, "contract_norm")
# B5: wttj is rotated, row-checked, retried on its own partial lines, and
# its budget reaches the child.
rows_w, g_w = plan()
wf, wr = rows_w.get("wttj/wttj_fetch"), rows_w.get("wttj/rowcheck_wttj")
wlive = os.path.join(NORM_T, "wttj.jsonl")
wprev = os.path.join(NORM_T, "wttj.prev.jsonl")
ra._state.clear()
ra._state["rotated"] = []
lines(wlive, 100)
ra.rotate_family("wttj", False)
_moved = (not os.path.exists(wlive) and ra._count_lines(wprev) == 100
          and [x[:4] for x in ra._state["rotated"]]
          == [[wlive, wprev, "wttj", "wttj"]])
lines(wlive, 20)                        # a short generation
_wok = wr is not None and ra.run_step(wr.to_step(), "wttj", False)
_wv = ra._rowcheck.get(wlive, {})
_preds = [(d.ref, d.kind) for d in g_w.preds(wr.id)] if wr else []
check("13a wttj_rotated_and_rowchecked: rotate_jsonls names "
      "contract_norm/wttj.jsonl, rotation moves it to wttj.prev.jsonl and "
      "records the pair, and rowcheck_wttj (needs wttj_fetch) falls back on "
      "a 20/100 generation; wttj_fetch has no --truncate / ok_rc (0, 1) but "
      "pre=truncate and a partial_ok on its own short-corpus lines",
      ra.rotate_jsonls("wttj") == [(wlive, "wttj")] and _moved and _wok
      and _wv.get("verdict") == "fallback" and ra._count_lines(wlive) == 100
      and _preds == [("wttj/wttj_fetch", "needs")]
      and wf.argv == ["wttj_fetch.py"] and wf.ok_rc == (0,)
      and getattr(wf.pre, "_plan_tag", "") == f"truncate({wlive})"
      and re.match(wf.partial_ok, "! stopped on WTTJ_BUDGET_MIN -- corpus "
                                  "is PARTIAL")
      and re.match(wf.partial_ok, "! coverage below 99.5% -- see the slice "
                                  "report above")
      and not re.match(wf.partial_ok, "Traceback (most recent call last):")
      and not re.match(wf.partial_ok, "  [wttj 15s, 560 requests]"),
      (_moved, _wv, _preds, wf and (wf.argv, wf.ok_rc, wf.partial_ok)))
_wenv = os.path.join(TMP, "wttj_env.txt")
script("wttj_fetch.py",
       f"open({_wenv!r}, 'a').write(os.environ.get('WTTJ_BUDGET_MIN', '-')"
       " + ',')\n"
       f"open({wlive!r}, 'a').write('{{}}\\n' * 5)\n"
       "print('  ! stopped on WTTJ_BUDGET_MIN -- corpus is PARTIAL')\n"
       "sys.exit(1)\n")
_wok = ra.run_step(wf.to_step(), "wttj", False)
_wrec = last_record("wttj_fetch")
os.environ["WTTJ_BUDGET_MIN"] = "12"
_w12 = plan()[0]["wttj/wttj_fetch"]
os.environ.pop("WTTJ_BUDGET_MIN")
check("13b wttj_budget_env_passed: WTTJ_BUDGET_MIN=30 is in the child's env "
      "(it was only used for the ceiling), the ceiling is budget + grace, an "
      "operator's WTTJ_BUDGET_MIN moves both; a budget stop ships attempt 1 "
      "as PARTIAL -- not relaunched from an empty file (tries=1, fix round "
      "1) -- with its 5 rows kept",
      wf.env == {"WTTJ_BUDGET_MIN": "30"} and wf.attempt_timeout == 3600
      and wf.tries == 1
      and _w12.env == {"WTTJ_BUDGET_MIN": "12"}
      and _w12.attempt_timeout == (12 + 30) * 60
      and open(_wenv).read() == "30,"
      and _wok and _wrec["outcome"] == "partial" and _wrec["attempts"] == 1
      and ra._count_lines(wlive) == 5,
      (wf.env, wf.attempt_timeout, _w12.env, open(_wenv).read(), _wrec,
       ra._count_lines(wlive)))


SHEET_FAMS = ("getro", "lever", "greenhouse", "ashby", "rippling", "personio",
              "yc", "dover", "notion")


def quiet_build():
    """Instant ok stubs for the build tail (10r left a 120 s norm_dedupe)
    and every input it needs, so a subprocess run's tail costs a second and
    a clean run exits 0."""
    for nm_ in ("norm_dedupe.py", "build_sources.py", "bh_build_combined.py",
                "normalize_mined.py") + tuple(f"{f}_build_sheet.py"
                                              for f in SHEET_FAMS):
        script(nm_, "sys.exit(0)\n")
    for f in SHEET_FAMS:
        q = os.path.join(TMP, f"{f}_all_jobs.jsonl")
        if not os.path.exists(q):
            lines(q, 10)
    script("all_jobs_build.py",
           "open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "
           "'all_jobs_master.csv'), 'w').write('company,title\\nA,B\\n')\n")
    for nm_ in ("contract_from_getro.jsonl", "contract_from_lever.jsonl"):
        lines(os.path.join(TMP, nm_), 1)


def summary_json():
    try:
        return json.load(open(ra.SUMMARY_FILE))
    except (OSError, ValueError):
        return {}


def outcome(summ, tag, step):
    return next((r["outcome"] for r in summ.get("steps", [])
                 if r["tag"] == tag and r["step"] == step), None)


# B6: --build-only schedules normalize_mined (it was gated off).
rows_bo, g_bo = plan("--build-only")
_nm = rows_bo.get("build/normalize_mined")
quiet_build()
_nm_ran = os.path.join(TMP, "nm_ran.txt")
script("normalize_mined.py", f"open({_nm_ran!r}, 'w').write('ran')\n")
put_marker({"phase": "done", "run_id": "B6", "pid": 1, "children": []})
r = run(["--build-only"])
_summ = summary_json()
check("13c build_only_runs_normalize_mined: --build-only plans "
      "normalize_mined as the build tail's first row (after @refresh_end, "
      "norm_dedupe after it, its inputs and getro/lever truncate kept) and "
      "a --build-only run executes it",
      _nm is not None
      and [(d.ref, d.kind) for d in g_bo.preds(_nm.id)]
      == [("run_all/@refresh_end", "after")]
      and ("build/normalize_mined", "after")
      in [(d.ref, d.kind) for d in g_bo.preds("build/norm_dedupe")]
      and _nm.inputs == (os.path.join(TMP, "contract_from_getro.jsonl"),
                         os.path.join(TMP, "contract_from_lever.jsonl"))
      and getattr(_nm.pre, "_plan_tag", "").startswith("truncate(")
      and os.path.exists(_nm_ran)
      and outcome(_summ, "build", "normalize_mined") == "ok",
      (_nm and [str(d) for d in g_bo.preds(_nm.id)],
       os.path.exists(_nm_ran), outcome(_summ, "build", "normalize_mined"),
       r.stdout[-300:]))

# B7: --resume carries the interrupted run's FALLBACK verdicts.  lever's
# generation fell back (live = the restored .prev, no .prev left): the
# resume must not re-fetch lever onto it.  yc's verdict was ok: not carried,
# yc resumes and is checked again.
_b7 = os.path.join(TMP, "b7_ran.txt")
if os.path.exists(_b7):
    os.remove(_b7)
lv_l = os.path.join(TMP, "lever_all_jobs.jsonl")
pv_l = os.path.join(TMP, "lever_all_jobs.prev.jsonl")
lv_y = os.path.join(TMP, "yc_all_jobs.jsonl")
pv_y = os.path.join(TMP, "yc_all_jobs.prev.jsonl")
lines(lv_l, 100)
if os.path.exists(pv_l):
    os.remove(pv_l)
lines(pv_y, 10)
lines(lv_y, 8)
open(os.path.join(TMP, "yc_candidates.csv"), "w").write("slug\nx\n")
for _fam, _lv in (("lever", lv_l), ("yc", lv_y)):
    script(f"{_fam}_fetch_jobs.py",
           f"open({_b7!r}, 'a').write('{_fam},')\n"
           f"open({_lv!r}, 'a').write('{{}}\\n')\n"
           "print('Done. 1 job rows in x; 0 boards failed')\n")
script("contract_mine_lever.py", f"open({_b7!r}, 'a').write('mine,')\n")
quiet_build()
put_marker({"phase": "interrupted", "interrupted_phase": "refresh",
            "run_id": "RFB", "pid": 1, "children": [],
            "fetch_started_utc": "2026-11-20T06:00:00+00:00",
            "rotated": [[lv_l, pv_l, "lever", "lever", 12345],
                        [lv_y, pv_y, "yc", "yc", ra._ino(pv_y)]],
            "rowcheck": {
                lv_l: {"family": "lever", "chain": "lever", "prev": pv_l,
                       "floor": 0.6, "prev_rows": 100, "live_rows": 20,
                       "verdict": "fallback"},
                lv_y: {"family": "yc", "chain": "yc", "prev": pv_y,
                       "floor": 0.6, "prev_rows": 10, "live_rows": 8,
                       "verdict": "ok"}}})
r = run(["--resume", "--only", "lever,yc"])
m, _summ = marker(), summary_json()
_rc = m.get("rowcheck") or {}
check("13d resume_carries_fallback_verdict: the FALLBACK verdict is carried "
      "(marker + summary), the lever fetch is not re-run onto the restored "
      "generation and says why; the miner after its row check re-derives "
      "from it and its sheet builds; yc's ok verdict is not carried -- yc "
      "resumes and is re-checked",
      os.path.exists(_b7)
      and sorted(open(_b7).read().strip(",").split(",")) == ["mine", "yc"]
      and ra._count_lines(lv_l) == 100
      and _rc.get(lv_l, {}).get("verdict") == "fallback"
      and _rc.get(lv_y, {}).get("live_rows") == 9
      and (_summ.get("rowcheck") or {}).get(lv_l, {}).get("verdict")
      == "fallback"
      and outcome(_summ, "lever", "lever_fetch_jobs") == "skipped"
      and outcome(_summ, "lever", "rowcheck_lever") == "ok"
      and outcome(_summ, "lever", "contract_mine_lever") == "ok"
      and outcome(_summ, "lever-sheet", "lever_build_sheet") == "ok"
      and outcome(_summ, "yc", "yc_fetch_jobs") == "ok"
      and re.search(r"RESUME SKIP lever_fetch_jobs: ROWCHECK FALLBACK "
                    r"\(carried\) lever_all_jobs\.jsonl fell back", r.stdout)
      and m.get("phase") == "done",
      (open(_b7).read() if os.path.exists(_b7) else None,
       ra._count_lines(lv_l), {k: v.get("verdict") for k, v in _rc.items()},
       outcome(_summ, "lever", "lever_fetch_jobs"), r.stdout[-400:]))

# B8: a row check that RAISES in the sweep falls back to the .prev (the
# fallback mechanics _check_pair uses) instead of building from the file as
# is -- but never onto a .prev that is not the file this run rotated.
ra._state.clear()
ra._state["rotated"] = []
lv_s, pv_s = pair("sweeperr", 100, 30)
lv_m, pv_m = pair("sweeperr_mm", 100, 30)
ra._state["rotated"] += [[lv_s, pv_s, "se1", "yc", ra._ino(pv_s)],
                         [lv_m, pv_m, "se2", "yc", 1]]   # 1: not pv_m's inode
ra._chain_ok.update({"se1": False, "se2": False})
_real_count = ra._count_lines


def _boom(path):
    if path in (lv_s, lv_m):
        raise PermissionError(13, "injected", path)
    return _real_count(path)


ra._count_lines = _boom
try:
    ra._rowcheck_sweep()
finally:
    ra._count_lines = _real_count
_vs, _vm = ra._rowcheck.get(lv_s, {}), ra._rowcheck.get(lv_m, {})
check("13e sweep_exception_restores_prev: a row check that raises in the "
      "sweep falls back to the .prev (verdict fallback, the error recorded, "
      "the partial kept in logs/shrunk) instead of building from the file "
      "as is; a .prev that is not the rotated file is still never used",
      _vs.get("verdict") == "fallback"
      and "PermissionError" in (_vs.get("error") or "")
      and _real_count(lv_s) == 100 and not os.path.exists(pv_s)
      and _real_count(_vs.get("partial_kept") or "/nonexistent") == 30
      and _vm.get("verdict") == "prev-mismatch"
      and _real_count(lv_m) == 30 and os.path.exists(pv_m)
      and (marker().get("rowcheck") or {}).get(lv_s, {}).get("verdict")
      == "fallback", (_vs, _vm))

# B9: yc's sheet fails inside its refresh chain (both LOCAL_TRIES attempts)
# and the build tail's copy rebuilds it: the run is clean.
quiet_build()
lines(lv_y, 10)
for q in (pv_y, os.path.join(TMP, "yc_build_sheet.count")):
    if os.path.exists(q):
        os.remove(q)
script("yc_fetch_jobs.py", f"open({lv_y!r}, 'a').write('{{}}\\n' * 10)\n"
       "print('Done. 10 job rows in x; 0 boards failed')\n")
script("yc_build_sheet.py", counter("yc_build_sheet")
       + "print('sheet attempt %d' % n); sys.exit(1 if n <= 2 else 0)\n")
put_marker({"phase": "done", "run_id": "B9", "pid": 1, "children": []})
r = run(["--only", "yc"])
_summ = summary_json()
check("13f sheet_failure_cleared_by_tail_rebuild: a refresh-time yc-sheet "
      "failure is cleared when the build tail's rebuild of the same sheet "
      "succeeds (summary failed {}, exit 0, and the run says so)",
      outcome(_summ, "yc-sheet", "yc_build_sheet") == "failed"
      and outcome(_summ, "build", "yc_build_sheet") == "ok"
      and _summ.get("failed") == {} and r.returncode == 0
      and "clearing the refresh-time yc-sheet failure" in r.stdout,
      (r.returncode, _summ.get("failed"),
       outcome(_summ, "yc-sheet", "yc_build_sheet"),
       outcome(_summ, "build", "yc_build_sheet"), r.stdout[-400:]))

# ------------------------------------------- 14. Task 8 (spec B10-B13)
# B10: host_census --both = the apex report and the --subdomain report in
# ONE pass over the master, same text, same order.  On a copy of the script
# in its own dir (its BASE: no careers_resolve_state.json but our fixture).
HC = os.path.join(TMP, "hc")
os.makedirs(HC, exist_ok=True)
for _f in ("host_census.py", "careers_common.py"):
    shutil.copy(os.path.join(REPO, _f), HC)
json.dump({"careers.acme.com": {"verdict": "vendor", "family": "workday",
                                "tenant": "acme"}},
          open(os.path.join(HC, "careers_resolve_state.json"), "w"))


def _hc_master(path):
    import csv as _csv
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = _csv.writer(f)
        w.writerow(["company", "title", "apply_url", "job_url", "source"])
        for i in range(2000):
            k = i % 20
            if i < 400:     # path tenants on an unpiped apex
                row = [f"co{k}", "t", f"https://jobs.pathats.com/ten{k}/job/"
                       f"{i}", "", "boards"]
            elif i < 750:   # host tenants
                row = [f"hco{k}", "t", f"https://t{k}.hostats.io/careers/{i}",
                       "", "getro"]
            elif i < 1050:  # piped
                row = [f"g{k}", "t", f"https://boards.greenhouse.io/g{k}/jobs/"
                       f"{i}", "", "greenhouse"]
            elif i < 1350:  # company careers subdomains (+ a port)
                h = ("careers.acme.com", "jobs.bigco.com",
                     "careers.smallco.co.uk:8443")[i % 3]
                row = [h.split(".")[1], "t", f"https://{h}/job/{i}", "",
                       "getro"]
            elif i < 1500:  # job_url fallback
                row = [f"o{k}", "t", "", f"https://apply.other.org/x/{i}",
                       "lever"]
            elif i < 1600:  # no url at all
                row = ["none", "t", "", "", "x"]
            elif i < 1700:  # urlparse raises
                row = ["bad", "t", "http://[::1", "", "x"]
            else:           # one employer, a slug per posting
                row = ["eiffage", "t", f"https://www.eiffage.com/offre/s-{i}",
                       "", "boards"]
            w.writerow(row)


HC_M = os.path.join(TMP, "hc_master.csv")
_hc_master(HC_M)
HC_A, HC_S = os.path.join(TMP, "hc_apex.csv"), os.path.join(TMP, "hc_sub.csv")
_hcpy = [sys.executable, os.path.join(HC, "host_census.py")]


def _hc(*a, src=HC_M):
    return subprocess.run(_hcpy + [src, *a], capture_output=True, text=True,
                          timeout=60, cwd=TMP)


_r1 = _hc("--top", "40", "--out", HC_A)
_r2 = _hc("--subdomain", "--top", "40", "--min", "50", "--out", HC_S)
_two = (_r1.stdout + _r2.stdout, open(HC_A).read(), open(HC_S).read())
for q in (HC_A, HC_S):
    os.remove(q)
_rb = _hc("--both", "--top", "40", "--sub-min", "50", "--out", HC_A,
          "--sub-out", HC_S)
_one = (_rb.stdout, open(HC_A).read() if os.path.exists(HC_A) else None,
        open(HC_S).read() if os.path.exists(HC_S) else None)
# ONE pass, proven: a FIFO master can be read exactly once.
_fifo = os.path.join(TMP, "hc_master.fifo")
os.mkfifo(_fifo)


def _feed():
    with open(_fifo, "w", encoding="utf-8") as f:
        f.write(open(HC_M, encoding="utf-8").read())


threading.Thread(target=_feed, daemon=True).start()
try:
    _rf = _hc("--both", "--top", "40", "--sub-min", "50", "--out", HC_A,
              "--sub-out", HC_S, src=_fifo)
    _fifo_out = _rf.stdout.replace(_fifo, HC_M)
except subprocess.TimeoutExpired:
    _fifo_out = "TIMEOUT (read the master twice?)"
check("14a host_census_both_equals_two_passes: --both on a 2k-row fixture "
      "master prints the apex report then the --subdomain report, byte for "
      "byte the two separate runs' text, writes the same two CSVs, and reads "
      "the master ONCE (a FIFO master works)",
      _r1.returncode == _r2.returncode == _rb.returncode == 0
      and _one == _two and "ranked by BOARDS" in _two[0]
      and "ranked by EMPLOYERS" in _two[0] and "pathats.com" in _two[0]
      and "careers.acme.com" in _two[0] and _two[2].count("\n") >= 3
      and _fifo_out == _one[0],
      (_rb.returncode, _rb.stderr[-300:], _one[0][:200] == _two[0][:200],
       _fifo_out[:120]))

# B10: the reports run AFTER the summary and phase=done, as supervised
# internal rows; _verify_keys' result is written back into the summary.
REPORT_ROWS = ("run_all/@report_coverage", "run_all/@report_slug_channel",
               "run_all/@report_host_census", "run_all/@verify_keys")
_rlog = os.path.join(TMP, "reports.log")
# Each report stub logs [script, marker phase, "THIS run's summary is
# already written" (its run_id is the marker's), argv].
_probe = ("import json\n"
          "_h = os.path.dirname(os.path.abspath(__file__))\n"
          "def _j(n):\n"
          "    try:\n"
          "        return json.load(open(os.path.join(_h, 'logs', n)))\n"
          "    except Exception:\n"
          "        return {}\n"
          "_mk = _j('run_all.state.json')\n"
          "_ph = _mk.get('phase')\n"
          "_sm = bool(_mk.get('run_id')) and _j('run_all_summary.json')"
          ".get('run_id') == _mk.get('run_id')\n"
          f"open({_rlog!r}, 'a').write(json.dumps([os.path.basename("
          "__file__), _ph, _sm, sys.argv[1:]]) + '\\n')\n")


def report_stubs():
    for nm_ in ("coverage_report.py", "slug_channel_report.py",
                "host_census.py"):
        script(nm_, _probe)
    script("extract_baseline_keys.py", _probe
           + "print('master rows 3\\nblank job_key 0\\nkeys written 3\\n"
             "distinct keys 3\\nself-check OK')\n")


def yc_night():
    """A clean `--only yc` night on the quiet stubs (yc rotates)."""
    quiet_build()
    lines(lv_y, 10)
    for q in (pv_y, os.path.join(TMP, "yc_build_sheet.count")):
        if os.path.exists(q):
            os.remove(q)
    script("yc_fetch_jobs.py", f"open({lv_y!r}, 'a').write('{{}}\\n' * 10)\n"
           "print('Done. 10 job rows in x; 0 boards failed')\n")
    put_marker({"phase": "done", "run_id": "B10", "pid": 1, "children": []})


rows_r, g_r = plan("--only", "yc")
_rpos = [g_r.reach("run_all/@done", x) for x in REPORT_ROWS if x in rows_r]
yc_night()
report_stubs()
if os.path.exists(_rlog):
    os.remove(_rlog)
r = run(["--only", "yc"])
_seen = [json.loads(x) for x in open(_rlog)] if os.path.exists(_rlog) else []
_summ = summary_json()
_out = r.stdout
check("14b reports_after_done: coverage_report, slug_channel_report, "
      "host_census --both and the key check are internal rows after @done; "
      "each ran with the marker at phase done and the summary already "
      "written, and the keys are written back into the summary",
      len(_rpos) == 4 and all(_rpos)
      and all(x in rows_r and rows_r[x].cls == "internal"
              for x in REPORT_ROWS)
      and [s[0] for s in _seen] == ["coverage_report.py",
                                    "slug_channel_report.py",
                                    "host_census.py",
                                    "extract_baseline_keys.py"]
      and all(s[1] == "done" and s[2] for s in _seen)
      and "--both" in _seen[2][3] and "--sub-min" in _seen[2][3]
      and _summ.get("keys") == {"rows": 3, "blank": 0, "dup": 0,
                                "self_check": True}
      and r.returncode == 0 and marker().get("phase") == "done"
      and 0 <= _out.find("==== run summary ====")
      < _out.find("[report] coverage_report") < _out.find("KEYS: 3"),
      (_rpos, _seen, _summ.get("keys"), r.returncode, _out[-500:]))

# A SIGTERM while a report runs: the child gets TERM, run_all exits 143, and
# the marker stays at `done` -- the night is finished, and "interrupted"
# with rotated pairs would make the next bare run REFUSE (_past_rotation).
_rpid = os.path.join(TMP, "report.pid")
_rflushed = os.path.join(TMP, "report_flushed.txt")
for q in (_rflushed,):
    if os.path.exists(q):
        os.remove(q)
yc_night()
report_stubs()
script("coverage_report.py",
       "import signal\n"
       f"open({_rpid!r}, 'w').write(str(os.getpid()))\n"
       "def _t(*a):\n"
       f"    open({_rflushed!r}, 'w').write('flushed'); sys.exit(0)\n"
       "signal.signal(signal.SIGTERM, _t)\n"
       "time.sleep(120)\n")
rc, _took = start_and_kill(["--only", "yc"], _rpid)
m = marker()
_m_ok = (m.get("phase") == "done" and m.get("interrupted_phase") is None
         and len(m.get("rotated") or []) == 1
         and m.get("reports_interrupted_utc") and not m.get("children"))
_pr = ra._past_rotation(m)
report_stubs()
r = run(["--only", "yc"])
check("14c sigterm_during_reports_keeps_done: SIGTERM during the reports "
      "TERMs the report child (tracked in _active), exits 143 and leaves the "
      "marker at phase done (rotated pairs and all), so the next bare run "
      "is not refused",
      rc == 143 and os.path.exists(_rflushed) and _m_ok and not _pr
      and r.returncode == 0 and "REFUSED" not in r.stdout,
      (rc, f"{_took:.1f}s", os.path.exists(_rflushed), m.get("phase"),
       m.get("interrupted_phase"), m.get("children"), _pr, r.returncode,
       r.stdout[-300:]))

# B11: ats_mine_tenants writes tenants/<fam>.csv via tmp + os.replace.  On a
# temp --out-dir / --master: a crash in the middle of writing a family's
# file leaves the old file whole (and no .tmp); a clean run replaces it (a
# new inode -- never truncated in place under a reader).
import ats_mine_tenants as amt  # noqa: E402
AMT = os.path.join(TMP, "amt")
_amt_t = os.path.join(AMT, "tenants")
os.makedirs(_amt_t, exist_ok=True)
_amt_m = os.path.join(AMT, "master.csv")
with open(_amt_m, "w", encoding="utf-8") as f:
    f.write("company,title,apply_url,job_url\n")
    for i in range(30):
        f.write(f"Acme,t,https://acme.icims.com/jobs/{i}/x,\n")
_icims = os.path.join(_amt_t, "icims.csv")
_old = "tenant,n_rows,example_url,src\nold,5,https://old.icims.com/x,corpus\n"
open(_icims, "w").write(_old)
_ino0 = ra._ino(_icims)
_amt_argv = ["--master", _amt_m, "--out-dir", _amt_t, "--seed-dir",
             os.path.join(AMT, "noseed"), "--only", "icims"]
_real_extra = amt._extra_cols


def _crash(*a):
    raise RuntimeError("injected mid-write")


import contextlib  # noqa: E402
import io  # noqa: E402
amt._extra_cols = _crash
_crashed = False
try:
    with contextlib.redirect_stdout(io.StringIO()):
        amt.main(_amt_argv)
except RuntimeError:
    _crashed = True
finally:
    amt._extra_cols = _real_extra
_after_crash = open(_icims).read()
_tmp_left = [x for x in os.listdir(_amt_t) if x.endswith(".tmp")]
with contextlib.redirect_stdout(io.StringIO()):
    amt.main(_amt_argv)
_new = open(_icims).read()
check("14d tenants_write_atomic: a crash while ats_mine_tenants writes "
      "tenants/icims.csv leaves the old file whole and no .tmp; a clean run "
      "replaces it with a new inode (tmp + os.replace)",
      _crashed and _after_crash == _old and not _tmp_left
      and "acme" in _new and _new != _old and ra._ino(_icims) != _ino0
      and not [x for x in os.listdir(_amt_t) if x.endswith(".tmp")],
      (_crashed, _after_crash[:80], _tmp_left, _new[:120]))

# B11: the miner's tenants/ lists are snapshotted before the prelude and
# restored when its miner fails -- before any tenant fetcher (zoho here)
# reads them.  ONLY the miner's lists (ats_mine_tenants.output_files):
# phenom-disc rewrites tenants/phenom.csv from a background chain, in the
# miner's window, and a failed miner must not revert it (fix round 1).
TEN = os.path.join(TMP, "tenants")
os.makedirs(TEN, exist_ok=True)
_t_icims, _t_zoho = (os.path.join(TEN, "icims.csv"),
                     os.path.join(TEN, "zohorecruit.csv"))
_t_new = os.path.join(TEN, "gem.csv")              # the miner's, new tonight
_t_phenom = os.path.join(TEN, "phenom.csv")        # phenom-disc's
_t_foreign = os.path.join(TEN, "foreign_new.csv")  # another channel's, new
_A = "tenant,n_rows,example_url,src\nold,5,https://old.icims.com/x,corpus\n"
_Z = "tenant,n_rows,example_url,src\nz1,1,https://z1.zohorecruit.com,corpus\n"
_P0, _P1 = "host\nold.phenom\n", "host\nproved-mid-window.phenom\n"
_saw = os.path.join(TMP, "zoho_saw.txt")


def _prelude_night(miner_ok):
    yc_night()
    report_stubs()
    open(_t_icims, "w").write(_A)
    open(_t_zoho, "w").write(_Z)
    open(_t_phenom, "w").write(_P0)
    for q in (_t_new, _t_foreign, _saw):
        if os.path.exists(q):
            os.remove(q)
    # the stub "miner" also plays phenom-disc writing DURING its window
    script("ats_mine_tenants.py",
           f"open({_t_phenom!r}, 'w').write({_P1!r})\n"
           f"open({_t_foreign!r}, 'w').write('x\\n')\n"
           f"open({_t_icims!r}, 'w').write('mined icims\\n')\n"
           + ("" if miner_ok else
              f"open({_t_new!r}, 'w').write('half\\n')\n"
              f"open({_t_zoho!r}, 'w').write('')\n"
              "raise RuntimeError('miner crashed')\n"))
    script("atstail_fetch.py",
           f"open({_saw!r}, 'w').write(open({_t_icims!r}).read() + '|' "
           f"+ open({_t_zoho!r}).read())\n"
           "print('Done. 1 job rows in x; 0 boards failed')\n")


_prelude_night(miner_ok=False)
r = run(["--only", "zohorecruit"])
_summ = summary_json()
_restored = (open(_t_icims).read() == _A and open(_t_zoho).read() == _Z
             and not os.path.exists(_t_new)
             and os.path.exists(_saw) and open(_saw).read() == _A + "|" + _Z)
_foreign_kept = (open(_t_phenom).read() == _P1
                 and os.path.exists(_t_foreign))
_snapdir = os.path.join(LOGS, "tenants_snapshot")
_snap_ls = sorted(os.listdir(_snapdir)) if os.path.isdir(_snapdir) else None
_prelude_night(miner_ok=True)
r2 = run(["--only", "zohorecruit"])
check("14e prelude_failure_restores_tenants: the miner failing after "
      "rewriting icims.csv, emptying zohorecruit.csv and starting gem.csv "
      "-> its lists are put back from the pre-prelude snapshot (holding "
      "only its own lists) before zoho reads them (and the failure still "
      "counts); a miner that succeeds keeps its output",
      _restored and (_summ.get("failed") or {}).get("prelude")
      == "ats_mine_tenants"
      and outcome(_summ, "prelude", "tenants_snapshot") == "ok"
      and outcome(_summ, "prelude", "tenants_restore") == "ok"
      and "restored its tenants/ lists from the pre-prelude snapshot"
      in r.stdout
      and _snap_ls == ["icims.csv", "zohorecruit.csv"]
      and r2.returncode == 0 and open(_t_icims).read() == "mined icims\n"
      and open(_saw).read() == "mined icims\n|" + _Z
      and "restored its tenants/" not in r2.stdout,
      (_restored, _summ.get("failed"), _snap_ls, r.stdout[-400:],
       r2.returncode, open(_t_icims).read()[:40]))
check("14i tenants_restore_spares_foreign_files: a tenants/ file the miner "
      "does not write (phenom.csv, rewritten by phenom-disc mid-window; a "
      "new foreign_new.csv) survives a miner failure untouched -- and the "
      "miner's own output list names every file a real run writes, never "
      "phenom.csv",
      _foreign_kept and "phenom.csv" not in amt.output_files()
      and {"icims.csv", "zohorecruit.csv", "gem.csv", "workday.csv",
           "wttj.csv"} <= set(amt.output_files())
      and set(os.listdir(_amt_t)) <= set(amt.output_files()),
      (_foreign_kept, open(_t_phenom).read(), sorted(os.listdir(_amt_t))))

# Fix round 1: a key check that times out says it did not run (no "KEYS:
# None master rows" verdict), and a report child is never written into the
# marker's children (the next run's guard must not wait on a report).
_said = []
ra.say = _said.append
_vk_t = ra.VERIFY_KEYS_TIMEOUT
ra.VERIFY_KEYS_TIMEOUT = 0.5
script("extract_baseline_keys.py", "time.sleep(30)\n")
try:
    _t = time.time()
    _keys = ra._verify_keys()
    _vk_el = time.time() - _t
finally:
    ra.VERIFY_KEYS_TIMEOUT = _vk_t
    ra.say = lambda msg: None
_kl = [x for x in _said if x.startswith("KEYS:")]
check("14j verify_keys_timeout_did_not_run: a key check killed at its "
      "timeout returns None and prints \"KEYS: verification did not run\", "
      "never \"KEYS: None master rows ...\"",
      _keys is None and len(_kl) == 1
      and _kl[0].startswith("KEYS: verification did not run")
      and "None master rows" not in " ".join(_said) and _vk_el < 10
      and not any(v[0] == "report" for v in ra._active.values()),
      (_keys, _said, f"{_vk_el:.1f}s"))
_fake = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
ra._active[_fake.pid] = ("report", "coverage_report", _fake,
                         ["coverage_report.py"], time.time())
_step_child = subprocess.Popen([sys.executable, "-c",
                                "import time; time.sleep(30)"])
ra._active[_step_child.pid] = ("yc", "yc_fetch_jobs", _step_child,
                               ["yc_fetch_jobs.py"], time.time())
try:
    ra._state_write()
    _kids = marker().get("children") or []
finally:
    for _pr in (_fake, _step_child):
        ra._active.pop(_pr.pid, None)
        _pr.kill()
        _pr.wait()
check("14k report_children_not_in_marker: _state_write leaves report "
      "children (tag \"report\") out of the marker's children, and still "
      "lists a step's",
      [k["step"] for k in _kids] == ["yc_fetch_jobs"], _kids)

# B11: NOOP outcomes (soft_needs absent: "no tenants yet") are named in the
# summary -- a `noop:` line with the reason and a `noop` key -- instead of
# only counted in the outcomes line.
_said = []
ra.say = _said.append
try:
    _ok_noop = ra.run_step(S("nobody_fetch", ["nobody_fetch.py"],
                             soft_needs=(os.path.join(TEN, "nobody.csv"),)),
                           "nobody", False)
    ra._summary(time.time() - 60, time.time() - 50, time.time() - 30, {}, {},
                {})
finally:
    ra.say = lambda msg: None
_summ = summary_json()
_noop_lines = [x for x in _said if x.startswith("  noop: ")]
check("14f noop_printed: a NOOP step is named in the summary -- one `noop:` "
      "line with its reason, and the summary JSON's `noop` list",
      _ok_noop and "nobody_fetch" in (_summ.get("noop") or [])
      and len(_noop_lines) == 1
      and "nobody_fetch (no nobody.csv yet)" in _noop_lines[0],
      (_summ.get("noop"), _noop_lines))

# B12: the background slug sweep greps getro_all_jobs.prev.jsonl while the
# live file is absent or smaller (rotated away, being refetched).
import slug_discover_boards as sdb  # noqa: E402
SDB = os.path.join(TMP, "sdb")
os.makedirs(SDB, exist_ok=True)
_g_live = os.path.join(SDB, "getro_all_jobs.jsonl")
_g_prev = os.path.join(SDB, "getro_all_jobs.prev.jsonl")
_saved = (sdb.GETRO_JSONL, getattr(sdb, "GETRO_PREV", None))
sdb.GETRO_JSONL = _g_live
sdb.GETRO_PREV = _g_prev
_pick = []
try:
    with open(_g_prev, "w") as f:
        for i in range(50):
            f.write('{"url": "https://acme%d.breezy.hr/p/%d"}\n' % (i % 5, i))
    _pick.append(sdb.getro_dump())                  # live absent
    open(_g_live, "w").write('{"url": "https://new1.breezy.hr/p/1"}\n')
    _pick.append(sdb.getro_dump())                  # live smaller
    _got = set()
    with contextlib.redirect_stdout(io.StringIO()):
        sdb.grep_add(sdb.getro_dump, "breezy", lambda s, t: _got.add(s),
                     "getro-jsonl")
    shutil.copy(_g_prev, _g_live)
    open(_g_live, "a").write('{"url": "https://new2.breezy.hr/p/2"}\n')
    _pick.append(sdb.getro_dump())                  # live complete (>= prev)
    os.remove(_g_prev)
    _pick.append(sdb.getro_dump())                  # no .prev at all
finally:
    sdb.GETRO_JSONL = _saved[0]
    if _saved[1] is not None:
        sdb.GETRO_PREV = _saved[1]
check("14g slug_sweep_reads_prev_after_rotation: the sweep greps "
      "getro_all_jobs.prev.jsonl while the live dump is absent or smaller "
      "than it (rotated, still being refetched), the live one once it is "
      "complete or there is no .prev",
      _pick == [_g_prev, _g_prev, _g_live, _g_live]
      and _got == {f"acme{i}" for i in range(5)},
      (_pick, sorted(_got)))

# B13: the summary records, per master, whether THIS run rebuilt it (mtime
# newer than the run's start) -- the per-family freshness the night gate
# checks (Task 13) instead of looking at all_jobs + portals only.
_MASTERS = ("getro_jobs_master.csv", "lever_jobs_master.csv",
            "greenhouse_jobs_master.csv", "ashby_jobs_master.csv",
            "rippling_jobs_master.csv", "personio_jobs_master.csv",
            "yc_jobs_master.csv", "dover_jobs_master.csv",
            "notion_jobs_master.csv", "portals_combined_master.csv",
            "all_jobs_master.csv")
_t0 = time.time()
_fresh = {"yc_jobs_master.csv", "all_jobs_master.csv",
          "portals_combined_master.csv"}
for _n in _MASTERS:
    q = os.path.join(TMP, _n)
    if _n == "notion_jobs_master.csv":
        if os.path.exists(q):
            os.remove(q)                    # never built: False, not absent
        continue
    open(q, "w").write("company,title\n")
    if _n not in _fresh:
        os.utime(q, (_t0 - 3600, _t0 - 3600))   # an earlier run's
ra._summary(_t0, _t0, _t0, {}, {}, {})
_mr = summary_json().get("master_rebuilt")
check("14h master_rebuilt_recorded: the summary carries master_rebuilt "
      "{master csv: rebuilt this run} for all 11 masters (an older or a "
      "missing master is False)",
      _mr == {n: n in _fresh for n in _MASTERS}
      and tuple(ra.MASTERS) == _MASTERS, _mr)

# ------------------------------------------- 15. Task 14 (spec D, 9b)
# Generation ledger (logs/generations.json), STALE-GEN, the per-board
# carry-aware row check, honest personio pending message.  personio
# FALLBACK'd 7 nights running on the 11-16 generation with rc 0; its carry
# (carry_unreached) made the whole-file row check blind -- 1 settled board
# still reads ~100%.
import datetime as _dt  # noqa: E402
import contract_common as cc  # noqa: E402

G15 = os.path.join(TMP, "g15")
os.makedirs(G15, exist_ok=True)
_GEN_REAL = ra.GENERATIONS_FILE
ra.GENERATIONS_FILE = os.path.join(G15, "generations.json")  # in-process
ra._run["run_id"] = "RUN15"
# The fixtures are 10-row boards: the thin-sample floor (default 200 .prev
# rows under the settled boards, fix round 1) is lowered so 15a-15j judge
# per board; 15k-15m run on the default.
_THIN_DEFAULT = getattr(ra, "SETTLED_MIN_PREV_ROWS", None)
ra.SETTLED_MIN_PREV_ROWS = 5
ENV15 = dict(ENV, RUN_ALL_SETTLED_MIN_PREV_ROWS="5")
_TODAY = _dt.date.today()
BOARDS10 = {f"b{i}": 10 for i in range(10)}


def p_rows(path, boards, carried=(), seen_on="2026-11-16"):
    """Personio-shaped rows: {slug: n}; slugs in `carried` are written the
    way carry_unreached writes them (carried + their old seen_on)."""
    with open(path, "w", encoding="utf-8") as f:
        for slug, n in boards.items():
            for i in range(n):
                rec = {"slug": slug, "job": {"id": f"{slug}-{i}"}}
                if slug in carried:
                    rec["seen_on"] = seen_on
                    rec["carried"] = True
                f.write(json.dumps(rec) + "\n")


def gpair(tag, live_boards, carried=(), sidecar=None, run_id="RUN15",
          prev_boards=BOARDS10, prev_age_days=0):
    d = os.path.join(G15, tag)
    os.makedirs(d, exist_ok=True)
    live = os.path.join(d, "personio_all_jobs.jsonl")
    prev = os.path.join(d, "personio_all_jobs.prev.jsonl")
    p_rows(prev, prev_boards)
    if prev_age_days:
        ts = time.time() - prev_age_days * 86400
        os.utime(prev, (ts, ts))
    p_rows(live, live_boards, carried, seen_on=str(_TODAY - _dt.timedelta(
        days=30)))
    sc = os.path.join(d, "personio_settled.json")
    if sidecar is not None:
        json.dump({"run_id": run_id, "boards": sidecar}, open(sc, "w"))
    elif os.path.exists(sc):
        os.remove(sc)
    ra._rowcheck.pop(live, None)
    return live, prev


def gcheck(live, prev):
    said = []
    ra.say = said.append
    try:
        v = ra._check_pair(live, prev, "personio", "personio", strict=False,
                           ino=ra._ino(prev))
    finally:
        ra.say = lambda msg: None
    return v, said


def gen_disk():
    try:
        return json.load(open(ra.GENERATIONS_FILE))
    except (OSError, ValueError):
        return None


_CARRY8 = {f"b{i}" for i in range(2, 10)}
ra._gen_reset()
lv, pv = gpair("partial", dict(BOARDS10, b0=9), carried=_CARRY8,
               sidecar={"b0": 9, "b1": 10})
_v, _said = gcheck(lv, pv)
_line = next((x for x in _said if x.startswith("[rowcheck] personio_all")),
             "")
check("15a settled_partial_ok: a run that settled 2 of 10 boards (19 fresh "
      "rows vs those boards' 20 in .prev) and carried the other 8 passes on "
      "the SETTLED boards -- verdict ok, the line says fresh=19 carried=80 "
      "and the carried rows' age",
      _v.get("verdict") == "ok" and _v.get("basis") == "settled"
      and _v.get("settled_boards") == 2 and _v.get("settled_fresh") == 19
      and _v.get("settled_prev") == 20 and _v.get("fresh") == 19
      and _v.get("carried") == 80 and "fresh=19 carried=80" in _line
      and "30d" in _line and ra._count_lines(lv) == 99,
      (_v, _said))

ra._gen_reset()
lv, pv = gpair("collapse", dict(BOARDS10, b0=1, b1=0), carried=_CARRY8,
               sidecar={"b0": 1, "b1": 0})
_v, _said = gcheck(lv, pv)
_fb = next((x for x in _said if x.startswith("ROWCHECK FALLBACK personio")),
           "")
check("15b settled_collapse_falls_back: the 2 settled boards collapsed "
      "(1 fresh row vs their 20) while the carry holds the whole file at "
      "81% -- the per-board check FALLBACKs (the whole-file check would "
      "have passed) and the line carries fresh=1 carried=80",
      _v.get("verdict") == "fallback" and _v.get("basis") == "settled"
      and ra._count_lines(lv) == 100 and not os.path.exists(pv)
      and "fresh=1 carried=80" in _fb and "settled" in _fb,
      (_v, _said))

ra._gen_reset()
lv, pv = gpair("nocarry", {}, sidecar={})
_v, _said = gcheck(lv, pv)
check("15b2 settled_without_carry_falls_back: a sidecar that settled 0 "
      "boards over an EMPTY live file (the carry never happened) is not "
      "vacuously ok -- the whole file still has to clear the floor (carry "
      "can only inflate it, never hide a loss)",
      _v.get("verdict") == "fallback" and ra._count_lines(lv) == 100,
      (_v, _said))

ra._gen_reset()
lv, pv = gpair("nosidecar", {f"b{i}": 10 for i in range(5)})
_v1, _ = gcheck(lv, pv)
lv2, pv2 = gpair("stalesidecar", dict(BOARDS10, b0=0),
                 carried=_CARRY8 | {"b1"}, sidecar={"b0": 0},
                 run_id="SOME_OTHER_RUN")
_v2, _said = gcheck(lv2, pv2)
_line = next((x for x in _said if x.startswith("[rowcheck] personio_all")),
             "")
check("15c no_sidecar_whole_file_check: without a sidecar 50/100 falls back "
      "on the whole file; a sidecar from ANOTHER run is ignored (whole file "
      "90/100 ok where its per-board 0/10 would have fallen back), and its "
      "carried rows are still counted: fresh=0 carried=90",
      _v1.get("verdict") == "fallback" and _v1.get("basis") == "file"
      and _v2.get("verdict") == "ok" and _v2.get("basis") == "file"
      and _v2.get("carried") == 90 and _v2.get("fresh") == 0
      and "fresh=0 carried=90" in _line,
      (_v1, _v2, _said))

# fallback_count_persists: three "runs" (the in-memory generations are
# forgotten between them, so each re-reads logs/generations.json).
if os.path.exists(ra.GENERATIONS_FILE):
    os.remove(ra.GENERATIONS_FILE)
_seen = []
for _night, (_live_b, _side) in enumerate([
        (dict(BOARDS10, b0=0), {"b0": 0}),         # collapse
        (dict(BOARDS10, b0=0), {"b0": 0}),         # collapse
        (dict(BOARDS10), {"b0": 10, "b1": 10})]):  # healthy
    ra._gen_reset()
    lv, pv = gpair("persist", _live_b, carried=_CARRY8 | {"b1"}
                   if _night < 2 else _CARRY8, sidecar=_side)
    gcheck(lv, pv)
    _e = (gen_disk() or {}).get("personio_all_jobs.jsonl") or {}
    _seen.append((_e.get("fallbacks"), _e.get("last_fresh_ok"),
                  _e.get("data_date"), _e.get("fresh"), _e.get("carried")))
check("15d fallback_count_persists: logs/generations.json counts "
      "consecutive FALLBACKs across runs (1, 2) and a passing check resets "
      "it to 0 with last_fresh_ok = data_date = today and the night's "
      "fresh/carried rows",
      [s[0] for s in _seen] == [1, 2, 0]
      and _seen[2][1] == _seen[2][2] == _TODAY.isoformat()
      and _seen[2][3:] == (20, 80), _seen)

# first_night_no_false_stale: no generations.json yet; the restored
# generation really is 20 days old.  Night 1 seeds (no STALE-GEN, nothing
# in _failed); night 2 escalates on the truthful seed.
if os.path.exists(ra.GENERATIONS_FILE):
    os.remove(ra.GENERATIONS_FILE)
_fn = []
for _night in (1, 2):
    ra._gen_reset()
    for k in [k for k in ra._failed if k.startswith("stale_gen:")]:
        ra._failed.pop(k)
    lv, pv = gpair("firstnight", dict(BOARDS10, b0=0), carried=_CARRY8 |
                   {"b1"}, sidecar={"b0": 0}, prev_age_days=20)
    _said = []
    ra.say = _said.append
    try:
        ra._check_pair(lv, pv, "personio", "personio", strict=False,
                       ino=ra._ino(pv))
        _sg = list(ra._stale_gen_check())
    finally:
        ra.say = lambda msg: None
    _fn.append((_sg, ra._failed.get("stale_gen:personio_all_jobs.jsonl"),
                any("STALE-GEN" in x for x in _said),
                any(x.startswith("[generations]") for x in _said),
                ((gen_disk() or {}).get("personio_all_jobs.jsonl") or {})))
ra._failed.pop("stale_gen:personio_all_jobs.jsonl", None)
_d20 = (_TODAY - _dt.timedelta(days=20)).isoformat()
check("15j first_night_no_false_stale: with no generations.json the first "
      "run seeds every entry (fallbacks 1, last_fresh_ok = the restored "
      "generation's own date, 20 days back) and escalates nothing -- no "
      "STALE-GEN token, nothing in _failed, a [generations] line instead; "
      "the next run escalates on that seed",
      _fn[0][0] == [] and _fn[0][1] is None and not _fn[0][2] and _fn[0][3]
      and _fn[0][4].get("fallbacks") == 1
      and _fn[0][4].get("last_fresh_ok") == _d20
      and _fn[0][4].get("data_date") == _d20
      and _fn[1][0] == ["personio_all_jobs.jsonl: no fresh data for 20 "
                        "days"]
      and _fn[1][1] == "no fresh data for 20 days",
      _fn)

# stale_gen_age_5_days: 0 boards settled (all carried) is a passing check
# but no fresh data: at 5 days since the last fresh ok it escalates, at 4
# it does not; carried rows 30 days old never escalate on their own.
_age = []
for _days in (4, 5, 1):
    _d = (_TODAY - _dt.timedelta(days=_days)).isoformat()
    json.dump({"personio_all_jobs.jsonl": {
        "data_date": _d, "fallbacks": 0, "last_fresh_ok": _d, "fresh": 5,
        "carried": 95}}, open(ra.GENERATIONS_FILE, "w"))
    ra._gen_reset()
    ra._failed.pop("stale_gen:personio_all_jobs.jsonl", None)
    lv, pv = gpair("age", dict(BOARDS10), carried=set(BOARDS10), sidecar={})
    _v, _said = gcheck(lv, pv)
    _said2 = []
    ra.say = _said2.append
    try:
        _sg = list(ra._stale_gen_check())
    finally:
        ra.say = lambda msg: None
    _age.append((_days, _v.get("verdict"), _sg,
                 ra._failed.get("stale_gen:personio_all_jobs.jsonl"),
                 ((gen_disk() or {}).get("personio_all_jobs.jsonl") or {})
                 .get("last_fresh_ok") == _d))
ra._failed.pop("stale_gen:personio_all_jobs.jsonl", None)
check("15f stale_gen_age_5_days: a passing check that settled 0 boards "
      "keeps last_fresh_ok; 5 days since it -> STALE-GEN 'no fresh data for "
      "5 days' + _failed; 4 days -> nothing; 30-day-old carried rows with a "
      "fresh ok yesterday -> nothing (carried age never escalates)",
      _age[0][1:4] == ("ok", [], None)
      and _age[1][1:4] == ("ok", ["personio_all_jobs.jsonl: no fresh data "
                                  "for 5 days"], "no fresh data for 5 days")
      and _age[2][1:4] == ("ok", [], None)
      and all(a[4] for a in _age), _age)

# restored_recorded_in_fetch_ok (in-process half): the rotated family
# JSONLs reach the fetch-ok ledger -- a declared out= in BASE is a record
# out, a FALLBACK is "restored", and a rotated file no step declares
# (rippling_tenant_all_jobs.jsonl) takes its chain's fetch status.
_pq = os.path.join(TMP, "personio_all_jobs.jsonl")
script("p15_noop.py", "print('ok')\n")
ra.run_step(S("p15_fetch", ["p15_noop.py"], out=(_pq,)), "personio", False)
_outs = last_record("p15_fetch")["outs"]
_recs = [{"tag": "personio", "step": "personio_fetch_jobs", "outcome": "ok",
          "outs": ["personio_all_jobs.jsonl"], "last": ""},
         {"tag": "yc", "step": "yc_fetch_jobs", "outcome": "ok",
          "outs": ["yc_all_jobs.jsonl"], "last": ""},
         {"tag": "rippling", "step": "rippling_fetch_jobs",
          "outcome": "partial", "outs": ["rippling_all_jobs.jsonl"],
          "last": ""},
         {"tag": "rippling", "step": "rippling_tenant_fetch",
          "outcome": "ok", "outs": [], "last": ""},
         {"tag": "rippling", "step": "rowcheck_rippling", "outcome": "ok",
          "outs": [], "last": ""}]
_rc15 = {os.path.join(TMP, "personio_all_jobs.jsonl"):
         {"verdict": "fallback", "chain": "personio"},
         os.path.join(TMP, "yc_all_jobs.jsonl"):
         {"verdict": "ok", "chain": "yc"},
         os.path.join(TMP, "rippling_all_jobs.jsonl"):
         {"verdict": "ok", "chain": "rippling"},
         os.path.join(TMP, "rippling_tenant_all_jobs.jsonl"):
         {"verdict": "ok", "chain": "rippling"}}
_res15 = ra._fetch_results(_recs, [], [], _rc15)
check("15g restored_recorded_in_fetch_ok: a rotated family's out= in BASE "
      "is a ledgered record out; personio FALLBACK -> restored, yc ok, "
      "rippling partial -> ok, rippling_tenant (no out=) -> its chain's "
      "status",
      _outs == ["personio_all_jobs.jsonl"]
      and _res15.get("personio_all_jobs.jsonl") == "restored"
      and _res15.get("yc_all_jobs.jsonl") == "ok"
      and _res15.get("rippling_all_jobs.jsonl") == "ok"
      and _res15.get("rippling_tenant_all_jobs.jsonl") == "ok",
      (_outs, _res15))

# retire_ignores_rotated_families: the ledger now also keys the rotated
# family JSONLs (in BASE, not contract_norm); retired_files must keep
# retiring only contract_norm sources.
_rd = os.path.join(TMP, "retire15")
os.makedirs(_rd, exist_ok=True)
_rot_base = sorted({os.path.basename(q) for f in ra.FAMILIES
                    for q, _c in ra.rotate_jsonls(f)
                    if os.path.dirname(q) == TMP})
_led = {n: {"last_ok": "2026-10-01", "last_status": "restored",
            "at": "2026-11-24"} for n in _rot_base}
_led["themuse.jsonl"] = {"last_ok": "2026-10-01", "last_status": "frozen",
                         "at": "2026-11-24"}
json.dump(_led, open(os.path.join(_rd, cc.FETCH_OK_NAME), "w"))
open(os.path.join(_rd, "themuse.jsonl"), "w").write("{}\n")
open(os.path.join(_rd, "careerjet.jsonl"), "w").write("{}\n")
_ret = cc.retired_files(_rd, today=_dt.date(2026, 11, 25))
check("15i retire_ignores_rotated_families: a ledger entry for every rotated "
      "BASE family JSONL (restored since 10-01) is never retired -- only the "
      "contract_norm source (themuse) is; norm_files is unchanged",
      _ret == {"themuse.jsonl": "2026-10-01"}
      and {"personio_all_jobs.jsonl", "getro_all_jobs.jsonl",
           "rippling_tenant_all_jobs.jsonl"} <= set(_rot_base)
      and [os.path.basename(x) for x in cc.norm_files(_rd)]
      == ["careerjet.jsonl"], (_ret, _rot_base))

# personio_pending_message_honest: a budget stop says the next run
# restarts from a new queue (run_all's rotation deletes the state), never
# "N still pending for the next run"; the sidecar names the boards this run
# settled, with the run id run_all handed it.
import personio_fetch_jobs as P  # noqa: E402
import random  # noqa: E402
_pd = os.path.join(TMP, "p15")
os.makedirs(_pd, exist_ok=True)
open(os.path.join(_pd, "cands.csv"), "w").write(
    "slug\nfast-a\nfast-b\n" + "".join(f"slow-{i}\n" for i in range(6)))
p_rows(os.path.join(_pd, "prev.jsonl"),
       {"fast-a": 2, "slow-0": 3, "slow-5": 1})


def _p_fetch(slug):
    if slug.startswith("slow"):
        time.sleep(0.6)
    return "live", "de", [{"id": slug + "-1", "name": "Job"}]


_psave = {k: getattr(P, k) for k in (
    "BASE", "CAND_CSV", "OUT_JSONL", "PREV_JSONL", "STATE_JSON",
    "LEDGER_JSON", "BOARDS_CSV", "SETTLED_JSON", "BUDGET_MIN", "WORKERS",
    "MIN_FREE_GB", "fetch_board") if hasattr(P, k)}
_shuffle = random.shuffle
_pout = io.StringIO()
_prc = None
try:
    P.BASE = _pd
    P.CAND_CSV = os.path.join(_pd, "cands.csv")
    P.OUT_JSONL = os.path.join(_pd, "out.jsonl")
    P.PREV_JSONL = os.path.join(_pd, "prev.jsonl")
    P.STATE_JSON = os.path.join(_pd, "state.json")
    P.LEDGER_JSON = os.path.join(_pd, "ledger.json")
    P.BOARDS_CSV = os.path.join(_pd, "boards.csv")
    P.SETTLED_JSON = os.path.join(_pd, "personio_settled.json")
    P.BUDGET_MIN, P.WORKERS, P.MIN_FREE_GB = 0.25 / 60, 4, 0
    P.fetch_board = _p_fetch
    # Refuse if any path main() could write still names the repo: there the
    # personio_* files are the live ones (symlinks in a worktree).
    _p_left = [k for k, val in vars(P).items()
               if k.isupper() and isinstance(val, str) and os.path.isabs(val)
               and os.path.realpath(val).startswith(
                   os.path.realpath(REPO) + os.sep)]
    if _p_left:
        raise SystemExit("REFUSING: personio paths still in the repo: %s"
                         % _p_left)
    random.shuffle = lambda x: None
    os.environ["RUN_ALL_RUN_ID"] = "RUNP15"
    with contextlib.redirect_stdout(_pout):
        try:
            P.main()
        except SystemExit as e:
            _prc = e.code
finally:
    random.shuffle = _shuffle
    os.environ.pop("RUN_ALL_RUN_ID", None)
    for k, val in _psave.items():
        setattr(P, k, val)
_ptxt = _pout.getvalue()
try:
    _pside = json.load(open(os.path.join(_pd, "personio_settled.json")))
except (OSError, ValueError):
    _pside = None
_pcarry = [json.loads(x) for x in open(os.path.join(_pd, "out.jsonl"))
           if '"carried": true' in x] if os.path.exists(
               os.path.join(_pd, "out.jsonl")) else []
check("15h personio_pending_message_honest: a budget stop prints BUDGET "
      "REACHED and 'next run restarts from a new queue', never 'still "
      "pending'; personio_settled.json = {run_id: RUN_ALL_RUN_ID, boards: "
      "{settled board: fresh rows}}; unsettled boards' rows carried",
      _prc == 0 and "BUDGET REACHED" in _ptxt
      and "next run restarts from a new queue" in _ptxt
      and "still pending" not in _ptxt
      and _pside == {"run_id": "RUNP15", "boards": {"fast-a": 1,
                                                    "fast-b": 1}}
      and sorted(r["slug"] for r in _pcarry)
      == ["slow-0", "slow-0", "slow-0", "slow-5"],
      (_prc, _ptxt[-500:], _pside, [r["slug"] for r in _pcarry]))

# stale_gen_escalates_at_3 (end to end): three `--only personio` nights
# whose fetch settles b0 dead and CARRIES every other board -- the whole
# file reads 90%, only the per-board check (sidecar written with the run id
# run_all exports) sees the collapse.  Night 1 is the first night of
# logs/generations.json.  Night 3 escalates: exit 1, STALE-GEN, summary.
# Night 4 settles every board: ok, the count resets, exit 0.
ra.GENERATIONS_FILE = _GEN_REAL
for q in (_GEN_REAL, os.path.join(TMP, "personio_settled.json")):
    if os.path.exists(q):
        os.remove(q)
p_rows(os.path.join(TMP, "personio_all_jobs.jsonl"), BOARDS10)
open(os.path.join(TMP, "personio_candidates.csv"), "w").write("slug\nb0\n")
_mode = os.path.join(TMP, "p15_mode.txt")
script("personio_fetch_jobs.py", "import json\n"
       "B = os.path.dirname(os.path.abspath(__file__))\n"
       "live = os.path.join(B, 'personio_all_jobs.jsonl')\n"
       "prev = os.path.join(B, 'personio_all_jobs.prev.jsonl')\n"
       "mode = open(os.path.join(B, 'p15_mode.txt')).read().strip()\n"
       "settled = {}\n"
       "with open(live, 'a') as out:\n"
       "    for line in open(prev):\n"
       "        r = json.loads(line)\n"
       "        if mode == 'collapse' and r['slug'] == 'b0':\n"
       "            settled['b0'] = 0\n"
       "            continue\n"
       "        if mode == 'healthy':\n"
       "            settled[r['slug']] = settled.get(r['slug'], 0) + 1\n"
       "        else:\n"
       "            r['carried'] = True\n"
       "        out.write(json.dumps(r) + '\\n')\n"
       "json.dump({'run_id': os.environ.get('RUN_ALL_RUN_ID'), "
       "'boards': settled}, open(os.path.join(B, 'personio_settled.json'), "
       "'w'))\n"
       "print('Done. 90 job rows in x; 0 boards failed')\n")
quiet_build()
report_stubs()          # 14j left a 30 s extract_baseline_keys stub
_nights = []
for _n, _m in enumerate(("collapse", "collapse", "collapse", "healthy"), 1):
    open(_mode, "w").write(_m)
    put_marker({"phase": "done", "run_id": f"N15_{_n}", "pid": 1,
                "children": []})
    r = run(["--only", "personio"], env=ENV15)
    _summ = summary_json()
    try:
        _gen = json.load(open(_GEN_REAL)).get("personio_all_jobs.jsonl")
    except (OSError, ValueError):
        _gen = None
    try:
        _fok = json.load(open(os.path.join(TMP, "contract_norm",
                                           "_fetch_ok.json"))).get(
            "personio_all_jobs.jsonl")
    except (OSError, ValueError):
        _fok = None
    _nights.append({
        "rc": r.returncode, "stale_line": [x for x in r.stdout.splitlines()
                                           if "STALE-GEN" in x],
        "stale_gen": _summ.get("stale_gen"),
        "failed": _summ.get("failed"),
        "verdict": ((_summ.get("rowcheck") or {}).get(
            os.path.join(TMP, "personio_all_jobs.jsonl")) or {}).get(
                "verdict"),
        "gen": _gen, "fok": _fok, "rows": ra._count_lines(
            os.path.join(TMP, "personio_all_jobs.jsonl")),
        "tail": r.stdout[-600:]})
_k = "stale_gen:personio_all_jobs.jsonl"
check("15e stale_gen_escalates_at_3: three carried-collapse nights FALLBACK "
      "on the per-board check (whole file 90%); nights 1-2 exit 0 without "
      "STALE-GEN, night 3 exits 1 with 'STALE-GEN personio_all_jobs.jsonl: "
      "3 consecutive fallbacks', summary stale_gen + failed; a healthy "
      "night 4 resets the count and exits 0",
      [x["verdict"] for x in _nights] == ["fallback"] * 3 + ["ok"]
      and [x["rc"] for x in _nights] == [0, 0, 1, 0]
      and [(x["gen"] or {}).get("fallbacks") for x in _nights]
      == [1, 2, 3, 0]
      and _nights[0]["stale_line"] == [] and _nights[1]["stale_line"] == []
      and any(re.search(r"^\[[\d:]+\]   STALE-GEN personio_all_jobs\.jsonl: "
                        r"3 consecutive fallbacks$", x)
              for x in _nights[2]["stale_line"])
      and _nights[2]["stale_gen"]
      == ["personio_all_jobs.jsonl: 3 consecutive fallbacks"]
      and _k in (_nights[2]["failed"] or {})
      and _nights[3]["stale_gen"] == [] and _nights[3]["stale_line"] == []
      and _nights[3]["rows"] == 100,
      [{k: v for k, v in x.items() if k != "tail"} for x in _nights]
      + [_nights[2]["tail"]])
check("15g2 restored_recorded_in_fetch_ok (end to end): after a FALLBACK "
      "night the ledger holds personio_all_jobs.jsonl last_status "
      "'restored' (last_ok kept); after the healthy night 'ok' with "
      "last_ok today",
      (_nights[0]["fok"] or {}).get("last_status") == "restored"
      and (_nights[0]["fok"] or {}).get("last_ok") is None
      and (_nights[3]["fok"] or {}).get("last_status") == "ok"
      and (_nights[3]["fok"] or {}).get("last_ok") == _TODAY.isoformat(),
      [x["fok"] for x in _nights])

# ------------------------------------------- 15. fix round 1
# I1: a thin settled sample (< SETTLED_MIN_PREV_ROWS .prev rows under the
# settled boards) is judged on the whole-file floor only, never falls back
# on its per-board ratio, leaves `fallbacks` alone and does not credit
# last_fresh_ok -- so thin nights escalate on age (a true "blocked" alarm).
ra.GENERATIONS_FILE = os.path.join(G15, "generations.json")
ra.SETTLED_MIN_PREV_ROWS = _THIN_DEFAULT
_real_today = ra._today
_d1 = (_TODAY - _dt.timedelta(days=1)).isoformat()


def seed_gen(entry):
    json.dump({"personio_all_jobs.jsonl": entry},
              open(ra.GENERATIONS_FILE, "w"))
    ra._gen_reset()


seed_gen({"data_date": _d1, "fallbacks": 2, "last_fresh_ok": _d1,
          "fresh": 5, "carried": 95})
lv, pv = gpair("thin", dict(BOARDS10, b0=0), carried=_CARRY8 | {"b1"},
               sidecar={"b0": 0})
_v1, _said1 = gcheck(lv, pv)
_e1 = (gen_disk() or {}).get("personio_all_jobs.jsonl") or {}
seed_gen({"data_date": _d1, "fallbacks": 0, "last_fresh_ok": _d1,
          "fresh": 5, "carried": 95})
lv2, pv2 = gpair("thin0", dict(BOARDS10, x1=0), carried=set(BOARDS10),
                 sidecar={"x1": 0, "x2": 0})
_v2, _ = gcheck(lv2, pv2)
_e2 = (gen_disk() or {}).get("personio_all_jobs.jsonl") or {}
check("15k settled_thin_no_fallback: 1 settled board that closed every job "
      "(0 fresh vs its 10 .prev rows, under the 200-row floor) is judged on "
      "the whole file (90/100 ok) -- no FALLBACK, basis settled-thin, "
      "fallbacks left at 2, last_fresh_ok not credited; 2 settled boards "
      "with no .prev rows at all are thin too (ok, no credit)",
      _THIN_DEFAULT == 200
      and _v1.get("verdict") == "ok" and _v1.get("basis") == "settled-thin"
      and ra._count_lines(lv) == 90 and os.path.exists(pv)
      and _e1.get("fallbacks") == 2 and _e1.get("last_fresh_ok") == _d1
      and _e1.get("data_date") == _d1
      and any("thin" in x for x in _said1)
      and _v2.get("verdict") == "ok" and _v2.get("basis") == "settled-thin"
      and _e2.get("last_fresh_ok") == _d1 and _e2.get("fallbacks") == 0,
      (_v1, _e1, _said1, _v2, _e2))

_thin = []
seed_gen({"data_date": _TODAY.isoformat(), "fallbacks": 0,
          "last_fresh_ok": _TODAY.isoformat(), "fresh": 50, "carried": 50})
try:
    for _k in range(1, 6):
        ra._today = (lambda k=_k: _TODAY + _dt.timedelta(days=k))
        ra._gen_reset()
        ra._failed.pop("stale_gen:personio_all_jobs.jsonl", None)
        lv, pv = gpair("thinnights", dict(BOARDS10, b0=0),
                       carried=_CARRY8 | {"b1"}, sidecar={"b0": 0})
        _v, _ = gcheck(lv, pv)
        ra.say = lambda msg: None
        _thin.append((_k, _v.get("verdict"), list(ra._stale_gen_check())))
finally:
    ra._today = _real_today
ra._failed.pop("stale_gen:personio_all_jobs.jsonl", None)
check("15l thin_nights_escalate_on_age: five thin nights in a row (1 board "
      "settled each, everything else carried) never fall back and never "
      "credit fresh data -- nights 1-4 quiet, night 5 STALE-GEN 'no fresh "
      "data for 5 days'",
      [t[1] for t in _thin] == ["ok"] * 5
      and all(t[2] == [] for t in _thin[:4])
      and _thin[4][2] == ["personio_all_jobs.jsonl: no fresh data for 5 "
                          "days"], _thin)

# M2: a whole-file pass with fresh=0 (every row carried, the sidecar
# another run's) is not fresh data either.
seed_gen({"data_date": _d1, "fallbacks": 0, "last_fresh_ok": _d1,
          "fresh": 5, "carried": 95})
lv, pv = gpair("fresh0", dict(BOARDS10), carried=set(BOARDS10),
               sidecar={"b0": 10}, run_id="SOME_OTHER_RUN")
_v, _ = gcheck(lv, pv)
_e = (gen_disk() or {}).get("personio_all_jobs.jsonl") or {}
check("15m whole_file_fresh0_no_credit: a whole-file pass whose rows are "
      "all carried (fresh=0) leaves last_fresh_ok and data_date where they "
      "were",
      _v.get("verdict") == "ok" and _v.get("basis") == "file"
      and _v.get("fresh") == 0 and _e.get("last_fresh_ok") == _d1
      and _e.get("data_date") == _d1, (_v, _e))

# I2: a derived file (getro.jsonl, lever.jsonl, ats_all_*) none of whose
# producers ran this run is not judged: an `--only personio` night 6 days
# after the last full run must not STALE-GEN getro.jsonl, and a
# --build-only re-entry must not count the interrupted run's FALLBACK twice.
ra.GENERATIONS_FILE = _GEN_REAL
_d6 = (_TODAY - _dt.timedelta(days=6)).isoformat()
_td = _TODAY.isoformat()
for _nm in ("getro.jsonl", "ats_all_ashby.jsonl"):
    lines(os.path.join(NORM_T, _nm), 3)
json.dump({
    "getro.jsonl": {"data_date": _d6, "fallbacks": 0, "last_fresh_ok": _d6,
                    "fresh": None, "carried": None},
    "ats_all_ashby.jsonl": {"data_date": _d6, "fallbacks": 0,
                            "last_fresh_ok": _d6, "fresh": None,
                            "carried": None},
    "personio_all_jobs.jsonl": {"data_date": _td, "fallbacks": 0,
                                "last_fresh_ok": _td, "fresh": 100,
                                "carried": 0}}, open(_GEN_REAL, "w"))
open(_mode, "w").write("healthy")
put_marker({"phase": "done", "run_id": "N15_only", "pid": 1, "children": []})
r = run(["--only", "personio"], env=ENV15)
_summ = summary_json()
_g = json.load(open(_GEN_REAL))
check("15n derived_without_producer_not_judged: an --only personio night "
      "6 days after the last full run leaves getro.jsonl / ats_all_ashby "
      "(no producer ran) out of the generation ledger's judgement -- no "
      "STALE-GEN, exit 0, their entries untouched",
      r.returncode == 0 and "STALE-GEN" not in r.stdout
      and _summ.get("stale_gen") == []
      and _g.get("getro.jsonl", {}).get("last_fresh_ok") == _d6
      and _g.get("ats_all_ashby.jsonl", {}).get("last_fresh_ok") == _d6,
      (r.returncode, _summ.get("stale_gen"), _summ.get("failed"),
       {k: _g.get(k) for k in ("getro.jsonl", "ats_all_ashby.jsonl")},
       [x for x in r.stdout.splitlines() if "STALE" in x]))

_lg = os.path.join(TMP, "getro_all_jobs.jsonl")
_pg = os.path.join(TMP, "getro_all_jobs.prev.jsonl")
lines(_lg, 10)
if os.path.exists(_pg):
    os.remove(_pg)
quiet_build()
json.dump({
    "getro.jsonl": {"data_date": _d1, "fallbacks": 1, "last_fresh_ok": _d1,
                    "fresh": None, "carried": None},
    "getro_all_jobs.jsonl": {"data_date": _d1, "fallbacks": 1,
                             "last_fresh_ok": _d1, "fresh": 2,
                             "carried": 0}}, open(_GEN_REAL, "w"))
put_marker({"phase": "interrupted", "interrupted_phase": "build",
            "run_id": "RBO15", "pid": 1, "children": [],
            "fetch_started_utc": "2026-11-24T06:00:00+00:00",
            "rotated": [[_lg, _pg, "getro", "getro", 12345]],
            "rowcheck": {_lg: {"family": "getro", "chain": "getro",
                               "prev": _pg, "floor": 0.9,
                               "prev_rows": 10, "live_rows": 2,
                               "verdict": "fallback"}}})
r = run(["--build-only"], env=ENV15)
_g = json.load(open(_GEN_REAL))
check("15o build_only_reentry_no_double_count: a --build-only re-entry "
      "carrying the interrupted run's getro FALLBACK counts it neither for "
      "getro_all_jobs.jsonl (verdict carried) nor for the derived "
      "getro.jsonl (no producer ran) -- both stay at 1",
      _g.get("getro.jsonl", {}).get("fallbacks") == 1
      and _g.get("getro_all_jobs.jsonl", {}).get("fallbacks") == 1,
      (r.returncode, {k: _g.get(k) for k in ("getro.jsonl",
                                              "getro_all_jobs.jsonl")},
       r.stdout[-400:]))

# ------------------------------------------- 16. Task 15 (spec D, flags)
# SLOW (3x the median of the step's last 10 runs that WROTE), capped
# de-noise, FROZEN_OK, no phenom rowcheck row.
_say16 = []
_say_real = ra.say
ra.say = _say16.append


def _hist16(rows):
    with open(ra.HISTORY_FILE, "w", encoding="utf-8") as f:
        for i, steps in enumerate(rows):
            f.write(json.dumps({"run_id": f"H{i}", "steps": steps}) + "\n")


def _rec16(step, secs, last="", wrote=True, outcome="ok"):
    return {"tag": "t", "step": step, "outcome": outcome, "attempts": 1,
            "secs": secs, "rc": 0, "last": last, "wrote": wrote,
            "bytes_delta": 0, "outs": []}


def _sum16(recs, g0=None, g1=None, owned=()):
    del _say16[:]
    with ra._records_lock:
        ra._records[:] = recs
        ra._owned_norm.clear()
        ra._owned_norm.update(owned)
    t = time.time()
    ra._summary(t, t, t, g0 or {}, g1 or {}, {})
    return summary_json(), "\n".join(_say16)


_hist16([[_rec16("yc_fetch", 427)] for _ in range(6)])
_j, _o = _sum16([_rec16("yc_fetch", 8500)])
check("16a slow_flags_20x_step: yc_fetch 8500s vs a 427s wrote-median "
      "prints `SLOW yc_fetch: 8500s vs median 427s` and lands in "
      "summary slow; the run is not failed",
      "SLOW yc_fetch: 8500s vs median 427s" in _o
      and _j.get("slow") == ["yc_fetch: 8500s vs median 427s"], (_o, _j.get("slow")))
_j, _o = _sum16([_rec16("yc_fetch", 900)])
check("16b slow_under_3x_quiet: 900s vs 427s (2.1x) is not SLOW",
      "SLOW" not in _o and _j.get("slow") == [], _o)

# 8 broken nights (8,500s, wrote nothing) must not become the baseline.
_hist16([[_rec16("yc_fetch", 427)] for _ in range(3)]
        + [[_rec16("yc_fetch", 8500, wrote=False)] for _ in range(8)])
_j, _o = _sum16([_rec16("yc_fetch", 8500)])
check("16c slow_ignores_broken_history: eight 8,500s runs that wrote "
      "nothing do not make 8,500s normal -- still SLOW vs 427s",
      "SLOW yc_fetch: 8500s vs median 427s" in _o, _o)
_hist16([[_rec16("yc_fetch", 427)] for _ in range(2)])
_j, _o = _sum16([_rec16("yc_fetch", 8500)])
check("16d slow_needs_history: two wrote-runs are too few to judge",
      "SLOW" not in _o, _o)

_hist16([])
_CAP = lambda n: _rec16("icims_fetch", 50, f"{n} tenants unreached and "
                        "still pending - re-run")
_sum16([_CAP(5)])                       # night 1 -> previous summary
_j, _o = _sum16([_CAP(3)])
check("16e capped_silent_when_pending_shrinks: 5 -> 3 pending prints no "
      "`capped:` line, but summary capped keeps it and capped_progressing "
      "lists it",
      "capped:" not in _o and len(_j["capped"]) == 1
      and len(_j["capped_progressing"]) == 1, (_o, _j["capped"]))
_j, _o = _sum16([_CAP(3)])
check("16f capped_prints_when_stuck: 3 -> 3 prints it",
      "capped: icims_fetch" in _o and _j["capped_progressing"] == [], _o)
_j, _o = _sum16([_CAP(4)])
check("16g capped_prints_when_pending_grows: 3 -> 4 prints it",
      "capped: icims_fetch" in _o, _o)
_W = lambda n: _rec16("workable_dir_fetch", 50, "INCOMPLETE: walk still "
                      f"pending at page {n}, resumes next run")
_sum16([_W(2000)])
_j, _o = _sum16([_W(2014)])
check("16h capped_page_advance_is_progress: workable_dir page 2000 -> "
      "2014 is quiet; 2014 -> 2014 prints",
      "capped:" not in _o
      and "capped:" in _sum16([_W(2014)])[1], _o)
_H = lambda n: _rec16("boards_fetch", 50, "DONE boards_fetch \u2014 INCOMPLETE: himalayas walk "
                      f"paused at {n}/6000 (83%) [budget of 60 min spent], 900 rows carried, resumes next run")
_sum16([_H(3000)])
_j, _o = _sum16([_H(5200)])
check("16h2 himalayas_pause_advance_is_progress: paused at 3000/6000 -> 5200/6000 is quiet; "
      "5200 -> 5200 prints",
      "capped:" not in _o and len(_j["capped_progressing"]) == 1
      and "capped:" in _sum16([_H(5200)])[1], _o)
os.remove(ra.SUMMARY_FILE)
_j, _o = _sum16([_CAP(3)])
check("16i capped_prints_without_previous: no previous summary -> printed",
      "capped: icims_fetch" in _o, _o)

_j, _o = _sum16([], {"smallremote.jsonl": 5, "themuse.jsonl": 5,
                     "successfactors.jsonl": 5},
                {"smallremote.jsonl": 5, "themuse.jsonl": 5,
                 "successfactors.jsonl": 5},
                owned={"smallremote.jsonl", "themuse.jsonl",
                       "successfactors.jsonl"})
check("16j frozen_ok_not_flagged: smallremote/successfactors are off the "
      "FROZEN line (kept in summary frozen_ok); themuse still flagged",
      "FROZEN" in _o and "themuse.jsonl" in _o and "smallremote" not in _o
      and _j["frozen_ok"] == ["smallremote.jsonl", "successfactors.jsonl"]
      and _j["frozen_norm_files"] == ["themuse.jsonl"], (_o, _j["frozen_ok"]))

_pl = subprocess.run(RA + ["--dry-run", "--discover"], env=ENV,
                     capture_output=True, text=True)
check("16k no_phenom_rowcheck: the plan has no rowcheck_phenom row but "
      "still runs phenom_fetch",
      "rowcheck_phenom" not in _pl.stdout + _pl.stderr
      and "phenom_fetch" in _pl.stdout + _pl.stderr,
      (_pl.returncode, (_pl.stdout + _pl.stderr)[-300:]))
ra.say = _say_real
ra.say = lambda msg: None

# ------------------------------------------- 17. Task 17 (spec E, yc)
# yc_fetch_jobs now stops at YC_BUDGET_MIN and CARRIES the boards it did not
# reach from yc_all_jobs.prev.jsonl, writing yc_settled.json stamped with
# RUN_ALL_RUN_ID -- so run_all must hand the child both, and rowcheck_yc must
# judge the settled boards per board (the carry holds the whole file near
# 100%).  Two `--only yc` nights on a stub fetcher that settles b0/b1 and
# carries b2-b9: healthy, then b0/b1 collapse to 0 rows (the whole file
# still reads 80%).
_yenv = os.path.join(TMP, "yc17_env.json")
_ymode = os.path.join(TMP, "yc17_mode.txt")
for q in (pv_y, os.path.join(TMP, "yc_settled.json")):
    if os.path.exists(q):
        os.remove(q)
p_rows(lv_y, BOARDS10)
open(os.path.join(TMP, "yc_candidates.csv"), "w").write("slug\nb0\nb1\n")
script("yc_fetch_jobs.py", "import json\n"
       "B = os.path.dirname(os.path.abspath(__file__))\n"
       "live = os.path.join(B, 'yc_all_jobs.jsonl')\n"
       "prev = os.path.join(B, 'yc_all_jobs.prev.jsonl')\n"
       "mode = open(os.path.join(B, 'yc17_mode.txt')).read().strip()\n"
       "json.dump({k: os.environ.get(k) for k in ('YC_BUDGET_MIN', "
       "'RUN_ALL_RUN_ID')}, open(os.path.join(B, 'yc17_env.json'), 'w'))\n"
       "settled = {'b0': 0, 'b1': 0}\n"
       "with open(live, 'a') as out:\n"
       "    for line in open(prev):\n"
       "        r = json.loads(line)\n"
       "        if r['slug'] in settled:\n"
       "            if mode == 'collapse':\n"
       "                continue\n"
       "            r.pop('carried', None)\n"
       "            settled[r['slug']] += 1\n"
       "        else:\n"
       "            r['carried'] = True\n"
       "        out.write(json.dumps(r) + '\\n')\n"
       "json.dump({'run_id': os.environ.get('RUN_ALL_RUN_ID'), "
       "'boards': settled}, open(os.path.join(B, 'yc_settled.json'), 'w'))\n"
       "print('Done. %d job rows in x; 0 boards failed; r429=3' "
       "% sum(settled.values()))\n")
quiet_build()
report_stubs()
_y17 = []
for _n, _m in enumerate(("healthy", "collapse"), 1):
    open(_ymode, "w").write(_m)
    put_marker({"phase": "done", "run_id": f"Y17_{_n}", "pid": 1,
                "children": []})
    r = run(["--only", "yc"], env=ENV15)
    _summ = summary_json()
    try:
        _env = json.load(open(_yenv))
    except (OSError, ValueError):
        _env = None
    _y17.append({"rc": r.returncode, "run_id": _summ.get("run_id"),
                 "env": _env, "v": (_summ.get("rowcheck") or {}).get(lv_y)
                 or {},
                 "rc_line": [x for x in r.stdout.splitlines()
                             if "yc_all_jobs.jsonl:" in x
                             and "ROWCHECK" in x.upper()],
                 "rows": ra._count_lines(lv_y), "tail": r.stdout[-500:]})
_h, _c = _y17
check("17a yc_env_and_settled_basis: run_all hands yc_fetch_jobs "
      "YC_BUDGET_MIN=140 and its own RUN_ALL_RUN_ID; rowcheck_yc reads "
      "yc_settled.json and judges the 2 settled boards (20 fresh vs 20) on "
      "the SETTLED basis, carried=80 on the line",
      _h["env"] == {"YC_BUDGET_MIN": "140", "RUN_ALL_RUN_ID": _h["run_id"]}
      and _h["run_id"] and _h["rc"] == 0
      and _h["v"].get("verdict") == "ok"
      and _h["v"].get("basis") == "settled"
      and _h["v"].get("settled_boards") == 2
      and _h["v"].get("carried") == 80
      and any("on the 2 boards settled this run" in x
              and "fresh=20 carried=80" in x for x in _h["rc_line"]),
      {k: v for k, v in _h.items() if k != "tail"})
check("17b yc_settled_collapse_falls_back: b0/b1 settled with 0 rows while "
      "the carry holds the file at 80% (a whole-file check would pass) -- "
      "rowcheck_yc FALLBACKs per board and the build gets the .prev's 100 "
      "rows",
      _c["v"].get("verdict") == "fallback"
      and _c["v"].get("basis") == "settled" and _c["rows"] == 100
      and _c["v"].get("live_rows") == 80
      and any(x.startswith("[") and "ROWCHECK FALLBACK yc_all_jobs.jsonl"
              in x for x in _c["rc_line"]),
      {k: v for k, v in _c.items() if k != "tail"})

# The yc "Done." line ends "; r429=<n>", which differs from attempt to
# attempt: _signature must normalise it, or retries that only re-fail the
# same boards never form an identical streak and the stall rule never fires.
_l1 = ("Done. 0 job rows in x.jsonl; 1 boards failed (re-run to retry); "
       "r429=7")
_l2 = ("Done. 0 job rows in x.jsonl; 1 boards failed (re-run to retry); "
       "r429=12")
check("17c signature_normalises_r429: two lines differing only in r429=<n> "
      "are identical; the failed count still is not",
      ra._signature(_l1) == ra._signature(_l2)
      and ra._signature(_l1) != ra._signature(_l2.replace("1 boards",
                                                          "2 boards")),
      (ra._signature(_l1), ra._signature(_l2)))
ok = ra.run_step(S("r429", [script("r429.py", counter("r429") +
                 "print('Done. 0 job rows in x.jsonl; 1 boards failed "
                 "(re-run to retry); r429=%d' % (5 * n)); sys.exit(1)\n")],
                 partial_ok=ra.PARTIAL_BOARDS), "t", False)
r = last_record("r429")
check("17d r429_does_not_defeat_the_stall_rule: a straggler re-failing with "
      "a different r429 each attempt -> PARTIAL after 3 identical attempts, "
      "not all 6",
      ok and r["outcome"] == "partial" and r["attempts"] == 3, r)

# ------------------------- 18. 2026-12-20 STALE-GEN acks, retired de-noise
# A known wall or vendor outage (jobgether's Cloudflare challenge, iCIMS's
# platform 504s) failed every night through STALE-GEN, which trains
# everyone to skim past FAILED.  stale_gen_ack.json acknowledges a file
# until a date: WARN, not FAIL; past the date it fails as before.  And a
# source retired_files() already leaves out of every build (themuse) no
# longer prints SILENT/FROZEN every night.
_say18 = []
ra.say = _say18.append
_ack18 = os.path.join(TMP, "ack18.json")
os.environ["RUN_ALL_STALE_ACK"] = _ack18


def _stale18(ack, days=6, name="icims.jsonl"):
    """One touched generation entry `days` without fresh data, the ack
    file holding `ack` (a dict, a raw string, or None = no file); ->
    (escalated, acknowledged, _failed entry, said)."""
    if ack is None:
        if os.path.exists(_ack18):
            os.remove(_ack18)
    else:
        with open(_ack18, "w", encoding="utf-8") as f:
            f.write(ack if isinstance(ack, str) else json.dumps(ack))
    ra._gen_reset()
    ra._failed.pop(f"stale_gen:{name}", None)
    d = (_TODAY - _dt.timedelta(days=days)).isoformat()
    g = ra._gen_state()
    g["data"][name] = {"data_date": d, "fallbacks": 0, "last_fresh_ok": d,
                       "fresh": None, "carried": None}
    g["touched"].add(name)
    del _say18[:]
    esc = list(ra._stale_gen_check())
    return (esc, list(ra._stale_gen_ack), ra._failed.pop(
        f"stale_gen:{name}", None), "\n".join(_say18))


_iso = lambda n: (_TODAY + _dt.timedelta(days=n)).isoformat()  # noqa: E731
_why = "iCIMS platform 504 outage"
_e, _a, _f, _s = _stale18({"icims.jsonl": {"until": _iso(3), "reason": _why}})
check("18a stale_gen_ack_warns: an acknowledged stale file is not escalated "
      "(no _failed entry, not in the STALE-GEN list) and is listed as "
      "acknowledged with its reason and date",
      _e == [] and _f is None and len(_a) == 1
      and _a[0].startswith("icims.jsonl: no fresh data for 6 days")
      and _iso(3) in _a[0] and _why in _a[0], (_e, _a, _f, _s))
_e, _a, _f, _s = _stale18({"icims.jsonl": {"until": _iso(0), "reason": _why}})
check("18b stale_gen_ack_until_is_inclusive: until = today still holds",
      _e == [] and _f is None and len(_a) == 1, (_e, _a, _f))
_e, _a, _f, _s = _stale18({"icims.jsonl": {"until": _iso(-1),
                                           "reason": _why}})
check("18c stale_gen_ack_expires: until = yesterday -> STALE-GEN + _failed "
      "as before, and a [generations] line says the acknowledgement expired",
      _e == ["icims.jsonl: no fresh data for 6 days"]
      and _f == "no fresh data for 6 days" and _a == []
      and "expired" in _s and _iso(-1) in _s, (_e, _a, _f, _s))
_e, _a, _f, _s = _stale18("{not json")
check("18d stale_gen_ack_unreadable_fails_safe: a malformed ack file "
      "acknowledges nothing (escalates) and says so",
      _e == ["icims.jsonl: no fresh data for 6 days"] and _f
      and "WARN" in _s and "unreadable" in _s, (_e, _s))
_e, _a, _f, _s = _stale18({"icims.jsonl": {"until": "soon", "reason": _why},
                           "_comment": "ignored"})
check("18e stale_gen_ack_bad_entry_ignored: an entry without an ISO "
      "`until` acknowledges nothing (escalates, WARN); `_` keys are comments",
      _e == ["icims.jsonl: no fresh data for 6 days"] and _f
      and "icims.jsonl" in _s and "ignored" in _s and "_comment" not in _s,
      (_e, _s))
_e, _a, _f, _s = _stale18({"icims.jsonl": {"until": _iso(3)}})
check("18f stale_gen_ack_needs_reason: an entry with no reason is ignored",
      _e == ["icims.jsonl: no fresh data for 6 days"] and "ignored" in _s,
      (_e, _s))
_e, _a, _f, _s = _stale18({"jobgether.jsonl": {"until": _iso(3),
                                               "reason": "wall"}})
check("18g stale_gen_ack_names_one_file: another file's ack does not cover "
      "icims; no ack file at all escalates as before",
      _e == ["icims.jsonl: no fresh data for 6 days"] and _a == []
      and _stale18(None)[0] == ["icims.jsonl: no fresh data for 6 days"],
      (_e, _a))
_e, _a, _f, _s = _stale18({"icims.jsonl": {"until": _iso(3),
                                           "reason": _why}}, days=2)
check("18h stale_gen_ack_quiet_when_fresh: an ack for a fresh file prints "
      "and lists nothing", _e == [] and _a == [] and _s == "", (_e, _a, _s))

# The summary: WARN line + summary stale_gen_ack; the run's STALE-GEN list
# stays empty, so nightly's note and feed_retire's suspects see a pass.
def _sum18(*a, **k):
    """_sum16 (it reads what ra.say collects into _say16)."""
    ra.say = _say16.append
    try:
        return _sum16(*a, **k)
    finally:
        ra.say = _say18.append


_stale18({"icims.jsonl": {"until": _iso(3), "reason": _why}})
_j, _o = _sum18([])
check("18i summary_prints_ack_as_warn: `STALE-GEN WARN (acknowledged ...)` "
      "line, summary stale_gen [] and stale_gen_ack [icims]",
      "STALE-GEN WARN" in _o and "icims.jsonl" in _o
      and _j.get("stale_gen") == [] and len(_j.get("stale_gen_ack")) == 1,
      (_o, _j.get("stale_gen"), _j.get("stale_gen_ack")))
ra._gen_reset()

with open(os.path.join(REPO, "stale_gen_ack.json"), encoding="utf-8") as _f18:
    _seed = json.load(_f18)
check("18j stale_gen_ack_seeds: the committed file acknowledges icims "
      "until 2026-12-31 and jobgether until its retirement (12-25), each "
      "with a reason",
      _seed.get("icims.jsonl", {}).get("until") == "2026-12-31"
      and _seed.get("jobgether.jsonl", {}).get("until") == "2026-12-25"
      and all(str(_seed[k].get("reason") or "").strip()
              for k in ("icims.jsonl", "jobgether.jsonl")), _seed)

# Retired de-noise.  themuse: frozen in the fetch-ok ledger, last good
# 11-06 -> retired.  Its step ran (tolerated), wrote nothing, its file did
# not grow: SILENT and FROZEN both used to name it every night.
_n18 = os.path.join(TMP, "contract_norm")
with open(os.path.join(_n18, cc.FETCH_OK_NAME), "w", encoding="utf-8") as _f18:
    json.dump({"themuse.jsonl": {"last_ok": "2026-11-06",
                                 "last_status": "frozen", "at": "x"}}, _f18)
for _nm in ("themuse.jsonl", "ukg.jsonl"):
    open(os.path.join(_n18, _nm), "w").write("{}\n")


def _rec18(step, out):
    r = _rec16(step, 10, "0 rows", wrote=False, outcome="tolerated")
    r["outs"] = [out]
    return r


_j, _o = _sum18([_rec18("themuse_fetch", "themuse.jsonl"),
                 _rec18("ukg_fetch", "ukg.jsonl")],
                {"themuse.jsonl": 5, "ukg.jsonl": 5},
                {"themuse.jsonl": 5, "ukg.jsonl": 5},
                owned={"themuse.jsonl", "ukg.jsonl"})
_frozen_line = [x for x in _o.splitlines()
                if x.lstrip().startswith("FROZEN")]
check("18k retired_not_silent_or_frozen: no SILENT or FROZEN line names "
      "retired themuse; ukg (not retired) still gets both; the summary JSON "
      "keeps both lists whole (the fetch-ok ledger keeps it retired)",
      not any("themuse" in x for x in _o.splitlines()
              if x.lstrip().startswith(("SILENT", "FROZEN")))
      and any(x.lstrip().startswith("SILENT") and "ukg_fetch" in x
              for x in _o.splitlines())
      and _frozen_line and "ukg.jsonl" in _frozen_line[0]
      and any(s.startswith("themuse_fetch") for s in _j["silent_steps"])
      and "themuse.jsonl" in _j["frozen_norm_files"],
      (_o, _j["silent_steps"], _j["frozen_norm_files"]))
# The tokens the nightly wrapper lifts out of this log into its status file.
import re as _re18  # noqa: E402
STATUS_TOKENS = ("REFUSED", "KEYS:", "ROWCHECK", "STALLED", "FAST", "capped:", "SILENT",
                 "ZERO", "ERR-RATE", "FROZEN", "GUARD", "FAILED steps",
                 "posted-date cutoff", "run_all finished", "SLOW", "STALE-GEN",
                 "DEADLINE", "ENGINE FALLBACK", "RESUME SKIP")
STATUS_RE = _re18.compile("|".join(_re18.escape(t) for t in STATUS_TOKENS))
_ret18 = [x for x in _o.splitlines() if "retired" in x
          and "themuse.jsonl" in x and "2026-11-06" in x]
check("18l retired_named_once: one `retired` line names themuse and its "
      "last good date instead, with no status token (it stays out of the "
      "chain status file)",
      len(_ret18) == 1 and not STATUS_RE.search(_ret18[0]), _o)
for _nm in (cc.FETCH_OK_NAME, "themuse.jsonl", "ukg.jsonl"):
    os.remove(os.path.join(_n18, _nm))
os.environ.pop("RUN_ALL_STALE_ACK", None)
ra.say = lambda msg: None

# ------------------------- 19. 2026-12-20 the slug sweep runs once a week
# slug_discover_boards greps the master + getro jsonl (~50 min, ~7 GB of
# reads) for a residual of 0 new boards; alt_discover's sidecar already
# feeds ats_fetch.  It is planned when the last run that finished it ok is
# 7+ days old (half a day of slack), never by weekday.
_h19 = ra.HISTORY_FILE
_hist_keep = open(_h19).read() if os.path.exists(_h19) else None


def _hist19(entries):
    """entries: [(days ago, outcome)] -> one history line each."""
    with open(_h19, "w", encoding="utf-8") as f:
        for i, (ago, outcome) in enumerate(entries):
            st = _dt.datetime.now(_dt.timezone.utc) - _dt.timedelta(days=ago)
            f.write(json.dumps({
                "run_id": f"S{i}", "started_utc": st.isoformat(
                    timespec="seconds"),
                "steps": [{"tag": "slugs", "step": "slug_discover_boards",
                           "outcome": outcome, "secs": 2400.0}]}) + "\n")


def _slugs19(*argv, env=None):
    keep = {k: os.environ.get(k) for k in ("SLUG_SWEEP_EVERY_DAYS",
                                            "CDX_ENABLE")}
    os.environ.update(env or {})
    try:
        return "slugs/slug_discover_boards" in plan("--discover", *argv)[0]
    finally:
        for k, v in keep.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


_said19 = []
ra.say = _said19.append
if os.path.exists(_h19):
    os.remove(_h19)
_r19 = {"no history": _slugs19()}
_hist19([(2, "ok")])
_r19["ok 2 d ago"] = _slugs19()
_r19["... SLUG_SWEEP_EVERY_DAYS=0"] = _slugs19(
    env={"SLUG_SWEEP_EVERY_DAYS": "0"})
_r19["... CDX_ENABLE=1"] = _slugs19(env={"CDX_ENABLE": "1"})
_r19["... --only slugs"] = _slugs19("--only", "slugs")
_hist19([(8, "ok"), (2, "timeout"), (1, "failed")])
_r19["ok 8 d ago, failed since"] = _slugs19()
_hist19([(6.7, "ok")])
_r19["ok 6.7 d ago (inside the slack)"] = _slugs19()
_hist19([(6.0, "partial")])
_r19["partial 6 d ago"] = _slugs19()
ra.say = lambda msg: None
check("19a slug_sweep_weekly: planned with no history, 7+ days (6.5 with "
      "the slack) after its last ok/partial run, or when forced "
      "(SLUG_SWEEP_EVERY_DAYS=0, CDX_ENABLE=1, --only slugs); not when it "
      "finished ok 2 or 6 days ago -- and a skip says so",
      _r19 == {"no history": True, "ok 2 d ago": False,
               "... SLUG_SWEEP_EVERY_DAYS=0": True,
               "... CDX_ENABLE=1": True, "... --only slugs": True,
               "ok 8 d ago, failed since": True,
               "ok 6.7 d ago (inside the slack)": True,
               "partial 6 d ago": False}
      and any("slug_discover_boards" in x and "weekly" in x
              for x in _said19), (_r19, _said19))
if _hist_keep is None:
    os.remove(_h19)
else:
    open(_h19, "w").write(_hist_keep)

# ------------------------------- 20. 2026-12-20 join.com out of atstail
# Every join tenant has failed "no __NEXT_DATA__ on page 1" since the site's
# page format changed (73-144 TOLERATED failures a night, coverage 1.4%),
# for 5 main rows ever.  Neither fetched nor re-queued any more.
_rest20 = plan()[0]["atstail-rest/atstail_fetch_rest"]
_only20 = _rest20.env.get("ATSTAIL_ONLY", "").split(",")
_scope20 = [x for v in ra._refresh_scopes().values() for x in v]
check("20a join_dropped: atstail-rest's ATSTAIL_ONLY and the atstail state "
      "refresh scope no longer name join; the other ten families stay",
      "join" not in _only20 and "join:" not in _scope20
      and len(_only20) == 10 and len(_scope20) == 10
      and {"pinpoint", "paylocity", "wttj"} <= set(_only20),
      (_only20, _scope20))

# ---------------------------------------------------------------- done
shutil.rmtree(TMP, ignore_errors=True)
n_fail = _results.count(False)
print(f"\n{len(_results) - n_fail}/{len(_results)} checks passed")
sys.exit(1 if n_fail else 0)
