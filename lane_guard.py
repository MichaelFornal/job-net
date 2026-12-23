#!/usr/bin/env python3
"""lane_guard.py — refuse to overwrite a triage lane with a smaller build.

Every lane builder truncates its own column before it writes:

    UPDATE jobs SET level_score = 0, level_why = ''

and every one of them guards that truncate with

    if not scored:
        sys.exit("no rows scored — refusing to blank the lane")

which catches a TOTAL failure and nothing else.  The failure that actually
happens is partial: a query that timed out halfway, a harvest artifact that
went stale, an upstream gate that tightened by accident.  The builder scores
40 rows instead of 4,000, the guard sees a non-empty list, waves it through,
and the lane is 99% gone with a cheerful summary line above it.  Nothing in
the UI distinguishes "this lane is small" from "this lane was destroyed at
02:41" -- the whole reason it took an audit to find any of this.

So compare against what the lane held BEFORE this run and refuse a collapse.
A lane that grows, holds steady, or shrinks a little writes normally; only a
cliff stops the build, and the message says how to override it deliberately.

    import lane_guard
    lane_guard.check(con, "level", len(scored), "level_score > 0")

Set TRIAGE_LANE_FLOOR=0 to disable (a deliberate narrowing), or e.g. 0.9 to
tighten.  The default 0.5 is loose on purpose: it exists to catch a collapse,
not to police normal churn, and a guard that cries wolf gets exported to /dev/
null within a week.
"""
import os
import sys

DEFAULT_FLOOR = 0.5


def floor():
    try:
        return float(os.environ.get("TRIAGE_LANE_FLOOR", DEFAULT_FLOOR))
    except ValueError:
        return DEFAULT_FLOOR


# Lanes whose score columns triage_load's main upsert BLANKS (a load rewrites
# the row, the builder re-scores it afterwards).  By the time the nightly
# builder's guard runs, `SELECT COUNT(*) WHERE <where>` therefore reads ~0 and
# a collapsed rebuild passes.  triage_load.snapshot_lane_counts() records these
# counts BEFORE the upsert into lane_snapshot_counts(lane, run_id, n, at), and
# check() compares against max(that snapshot for this run, the current count).
# The predicates are the builders' own guard literals.
SNAPSHOT_WHERE = {
    "lanes":       "feed = 'main' AND live = 1 AND lane_tags <> ''",
    "sfl":         "geo_score > 0 AND live = 1",
    "aistartup":   "startup_score > 0 AND live = 1",
    "aiagency":    "desk_score > 0 AND live = 1",
    "local":       "local_score > 0 AND live = 1",
    "level":       "level_score > 0 AND live = 1",
    "legalai":     "legalai_score > 0 AND live = 1",
    "fundfinance": "ff_score > 0 AND live = 1",
    "autoeng":     "auto_score > 0 AND live = 1",
    "aianalyst":   "da_score > 0 AND live = 1",
    "ailab":       "lab_score > 0 AND live = 1",
    "fastapply":   "fast_score > 0 AND live = 1",
    "npo":         "npo_score > 0 AND live = 1",
    "projects":    "proj_score > 0 AND live = 1",
    "lowcomp":     "lowcomp_score > 0 AND live = 1",
    "fit":         "fit_score > 0 AND live = 1",
    "maai":        "maai_score > 0 AND live = 1",
}
SNAP_DDL = ("CREATE TABLE IF NOT EXISTS lane_snapshot_counts "
            "(lane TEXT PRIMARY KEY, run_id TEXT, n INTEGER, at TEXT)")
HAND_SNAPSHOT_MAX_AGE = 24 * 3600     # a hand run's snapshot goes stale


def run_id():
    return os.environ.get("JB_RUN_ID") or "hand"


def snapshot(con):
    """Record each SNAPSHOT_WHERE lane's live count for this run.  Called by
    triage_load BEFORE the main upsert.  Returns {lane: n}."""
    import time as _t
    con.execute(SNAP_DDL)
    out, at = {}, _t.strftime("%Y-%m-%d %H:%M:%S", _t.gmtime())
    for lane, where in SNAPSHOT_WHERE.items():
        try:
            n = con.execute(
                f"SELECT COUNT(*) FROM jobs WHERE {where}").fetchone()[0]
        except Exception:
            continue
        out[lane] = n
        con.execute("INSERT OR REPLACE INTO lane_snapshot_counts VALUES (?,?,?,?)",
                    (lane, run_id(), n, at))
    con.commit()
    return out


def _snapshot_n(con, lane):
    import time as _t
    try:
        r = con.execute("SELECT run_id, n, at FROM lane_snapshot_counts "
                        "WHERE lane = ?", (lane,)).fetchone()
    except Exception:
        return 0
    if not r or r[0] != run_id():
        return 0
    if r[0] == "hand":
        import calendar
        try:
            age = _t.time() - calendar.timegm(
                _t.strptime(r[2], "%Y-%m-%d %H:%M:%S"))
        except ValueError:
            return 0
        if age > HAND_SNAPSHOT_MAX_AGE:
            return 0
    return r[1] or 0


def check(con, lane, n_scored, where, exit=True):
    """Guard a lane truncate.  Returns (ok, message).

    `where` is an in-repo SQL literal naming the lane's column
    ("level_score > 0"), never anything read from data.
    """
    if not n_scored:
        msg = f"no rows scored — refusing to blank the {lane} lane"
        if exit:
            sys.exit(msg)
        return False, msg

    try:
        prev = con.execute(
            f"SELECT COUNT(*) FROM jobs WHERE {where}").fetchone()[0]
    except Exception:                        # pragma: no cover
        return True, ""                      # never block a write on the guard

    prev = max(prev, _snapshot_n(con, lane))
    f = floor()
    if f > 0 and prev and n_scored < prev * f:
        msg = (f"REFUSING TO WRITE the {lane} lane: {n_scored:,} rows scored "
               f"vs {prev:,} already in it ({100 * n_scored // prev}%).\n"
               f"  The truncate would drop {prev - n_scored:,} rows and the UI "
               f"would not show that anything happened.\n"
               f"  Check the builder's inputs first. To write it anyway:\n"
               f"    TRIAGE_LANE_FLOOR=0 python3 {os.path.basename(sys.argv[0])}")
        if exit:
            sys.exit(msg)
        return False, msg
    return True, ""


def selftest():
    import sqlite3
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE jobs (level_score REAL DEFAULT 0)")
    con.executemany("INSERT INTO jobs VALUES (?)", [(1.0,)] * 100)

    ok, _ = check(con, "level", 90, "level_score > 0", exit=False)
    assert ok, "a 10% shrink must pass"
    ok, msg = check(con, "level", 10, "level_score > 0", exit=False)
    assert not ok and "REFUSING" in msg, "a 90% collapse must be refused"
    ok, msg = check(con, "level", 0, "level_score > 0", exit=False)
    assert not ok and "no rows scored" in msg, "empty must still be refused"
    ok, _ = check(con, "level", 500, "level_score > 0", exit=False)
    assert ok, "growth must pass"

    os.environ["TRIAGE_LANE_FLOOR"] = "0"
    ok, _ = check(con, "level", 1, "level_score > 0", exit=False)
    assert ok, "TRIAGE_LANE_FLOOR=0 must disable the floor"
    del os.environ["TRIAGE_LANE_FLOOR"]

    # An empty lane (first ever build) has no baseline to shrink from.
    con.execute("DELETE FROM jobs")
    ok, _ = check(con, "level", 3, "level_score > 0", exit=False)
    assert ok, "a first build must not be blocked"
    print("lane_guard selftest: ok")


if __name__ == "__main__":
    sys.exit(selftest())
