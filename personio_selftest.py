#!/usr/bin/env python3
"""personio_selftest.py -- offline proof for the 2026-11-24 personio fixes.

  python3 personio_selftest.py

NO NETWORK.  Since 11-17 Personio's CloudFront blocks an IP after ~700
requests a window (.de and .com together); the 12 rps fetch tripped it, each
429 paused every worker 30s and widened the interval for good, and the run
settled ~1,000 of 8,923 boards per 20-min budget -- so run_all's row check
rebuilt from the 11-15 generation every night.  Fixes, measured first:
  * pace at 2 rps (budget 90 min); a 429 widens once per block and decays;
  * .de only -- .com is a mirror (152 of 160 .com tenants live on .de, 0
    .com-only boards in the 11-15 full sweep) that ate ~30% of the limit;
  * a run that does not settle every board CARRIES the unreached boards' rows
    from the rotated .prev (with their old seen_on), instead of handing
    run_all a partial generation its row check throws away whole.
"""
import contextlib
import csv
import importlib
import io
import json
import os
import sys
import tempfile

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)

FAILED = []


def check(label, got, want):
    if got == want:
        print("  ok   %s" % label)
    else:
        print("  FAIL %s\n       got  %r\n       want %r" % (label, got, want))
        FAILED.append(label)


def _load(env_hosts=None):
    old = os.environ.pop("PERSONIO_HOSTS", None)
    if env_hosts is not None:
        os.environ["PERSONIO_HOSTS"] = env_hosts
    try:
        import personio_fetch_jobs as P
        return importlib.reload(P)
    finally:
        os.environ.pop("PERSONIO_HOSTS", None)
        if old is not None:
            os.environ["PERSONIO_HOSTS"] = old


def test_default_hosts_de_only():
    print("hosts: .de only by default")
    check("default HOSTS", _load().HOSTS, ("de",))
    check("PERSONIO_HOSTS=de,com restores .com",
          _load("de,com").HOSTS, ("de", "com"))
    check("blank entries ignored", _load(" de , ,com ").HOSTS, ("de", "com"))


def test_pace_under_the_ip_limit():
    print("pace: under the ~700-requests-per-window CloudFront limit")
    P = _load()
    check("default rps at or under 2", P.RPS <= 2.0, True)
    check("a few workers, not 16", P.WORKERS <= 4, True)


def test_slow_down_widens_once_per_block_and_decays():
    print("pace: a 429 block widens once, clean answers win it back")
    P = _load()
    base = P._interval[0]
    t = [1000.0]
    orig = P.time.time
    P.time.time = lambda: t[0]
    try:
        P.slow_down()
        check("pause outlasts a block (>= 60s)",
              P._pause_until[0] - t[0] >= 60, True)
        widened = P._interval[0]
        check("widened", widened > base, True)
        for _ in range(3):              # the other workers' 429s, same block
            P.slow_down()
        check("same block widens only once", P._interval[0], widened)
        check("every 429 counted", P._counts["r429"], 4)
        t[0] += 10_000                  # block over
        for _ in range(P.REWARD_EVERY - 1):
            P.reward()
        check("not yet rewarded", P._interval[0], widened)
        P.reward()
        check("rewarded back to base", round(P._interval[0], 9),
              round(base, 9))
        for _ in range(P.REWARD_EVERY * 3):
            P.reward()
        check("never below base", round(P._interval[0], 9), round(base, 9))
        for _ in range(50):             # fifty separate blocks
            t[0] += 1_000
            P.slow_down()
        check("interval capped", P._interval[0] <= P.MAX_INTERVAL, True)
    finally:
        P.time.time = orig


class _Resp:
    def __init__(self, url, status):
        self.url, self.status_code, self.history = url, status, []
        self.headers = {"content-type": "text/html"}


def test_dead_on_de_never_touches_com():
    print("hosts: a .de 404 is dead without a .com request")
    P = _load()
    asked = []

    def fake_get(self, url, timeout=None):
        asked.append(url)
        return _Resp(url, 404)
    import requests
    orig_get, orig_thr = requests.Session.get, P.throttle
    requests.Session.get, P.throttle = fake_get, (lambda: None)
    P._state = {}
    try:
        got = P.fetch_board("gone-gmbh")
    finally:
        requests.Session.get, P.throttle = orig_get, orig_thr
    check("verdict", got, ("dead", "", []))
    check("only .de asked",
          asked, ["https://gone-gmbh.jobs.personio.de/search.json"])


def _rec(slug, jid, **kw):
    d = {"slug": slug, "tld": "de",
         "board_url": "https://%s.jobs.personio.de" % slug,
         "job": {"id": jid, "name": "Job %s" % jid}}
    d.update(kw)
    return d


def test_carry_never_duplicates():
    print("carry: a board already in the output is never carried again")
    P = _load()
    d = tempfile.mkdtemp()
    out_p = os.path.join(d, "personio_all_jobs.jsonl")
    check("missing output -> no slugs", P.slugs_in(out_p), set())
    with open(out_p, "w", encoding="utf-8") as f:
        f.write(json.dumps(_rec("resumed-co", 1)) + "\nnot json\n{}\n")
    check("slugs_in reads the output", P.slugs_in(out_p), {"resumed-co"})
    prev = os.path.join(d, "personio_all_jobs.prev.jsonl")
    with open(prev, "w", encoding="utf-8") as f:
        f.write(json.dumps(_rec("resumed-co", 1)) + "\n")
        f.write(json.dumps(_rec("other-co", 2)) + "\n")
    out = io.StringIO()
    # standalone resume / run_all retry: neither board is in this run's
    # state, but resumed-co already has rows in the output
    got = P.carry_unreached(prev, out, {}, P.slugs_in(out_p))
    check("only the board with no rows yet", got, (1, 1))
    check("which board", json.loads(out.getvalue())["slug"], "other-co")


def test_carry_unreached():
    print("carry: unreached and failed boards keep last generation's rows")
    P = _load()
    d = tempfile.mkdtemp()
    prev = os.path.join(d, "personio_all_jobs.prev.jsonl")
    with open(prev, "w", encoding="utf-8") as f:
        for r in (_rec("live-co", 1), _rec("dead-co", 2), _rec("empty-co", 3),
                  _rec("failed-co", 4), _rec("unreached-co", 5),
                  _rec("unreached-co", 6),
                  _rec("old-co", 7, seen_on="2026-11-01")):
            f.write(json.dumps(r) + "\n")
        f.write("not json\n")
    # 2026-11-15 12:00 local, the prev generation's fetch day
    import time as _t
    ts = _t.mktime((2026, 11, 15, 12, 0, 0, 0, 0, -1))
    os.utime(prev, (ts, ts))
    state = {"live-co": {"status": "live"}, "dead-co": {"status": "dead"},
             "empty-co": {"status": "empty"},
             "failed-co": {"status": "failed", "error": "x"}}
    out = io.StringIO()
    rows, boards = P.carry_unreached(prev, out, state)
    got = [json.loads(l) for l in out.getvalue().splitlines()]
    check("counts (rows, boards)", (rows, boards), (4, 3))
    check("carried slugs", [g["slug"] for g in got],
          ["failed-co", "unreached-co", "unreached-co", "old-co"])
    check("seen_on = prev file's date",
          [g["seen_on"] for g in got[:3]], ["2026-11-15"] * 3)
    check("an older seen_on is kept, never refreshed",
          got[3]["seen_on"], "2026-11-01")
    check("rows marked carried", all(g.get("carried") for g in got), True)
    check("job payload untouched", got[1]["job"], {"id": 5, "name": "Job 5"})
    check("missing prev -> nothing",
          P.carry_unreached(os.path.join(d, "nope.jsonl"), io.StringIO(),
                            state), (0, 0))


_P_PATHS = {"CAND_CSV": "personio_candidates.csv",
            "OUT_JSONL": "personio_all_jobs.jsonl",
            "PREV_JSONL": "personio_all_jobs.prev.jsonl",
            "STATE_JSON": "personio_fetch_state.json",
            "LEDGER_JSON": "personio_posted_ledger.json",
            "BOARDS_CSV": "personio_job_boards.csv",
            "SETTLED_JSON": "personio_settled.json"}


def _wire(P, d, fetch):
    """Every path of a (re)loaded module into temp dir `d`, the fake fetch
    in; refuses if any absolute path still names the repo (the real data
    files live there)."""
    P.BASE = d
    for k, n in _P_PATHS.items():
        setattr(P, k, os.path.join(d, n))
    P.BUDGET_MIN, P.WORKERS, P.MIN_FREE_GB = 0, 1, 0
    P.fetch_board = fetch
    for k, v in vars(P).items():
        if k.isupper() and isinstance(v, str) and os.path.isabs(v) and (
                os.path.realpath(v) == os.path.realpath(BASE)
                or os.path.realpath(v).startswith(
                    os.path.realpath(BASE) + os.sep)):
            raise SystemExit("REFUSING: personio_fetch_jobs.%s still points "
                             "at the repo (%s)" % (k, v))
    return P


def _run_main(P):
    out = io.StringIO()
    old = os.environ.pop("RUN_ALL_RUN_ID", None)
    try:
        with contextlib.redirect_stdout(out):
            try:
                P.main()
            except SystemExit as e:
                return e.code, out.getvalue()
    finally:
        if old is not None:
            os.environ["RUN_ALL_RUN_ID"] = old
    return None, out.getvalue()


def test_retry_drops_carried():
    print("carry: a run_all retry never keeps a board's carried rows beside "
          "its fresh ones")
    P = _load()
    d = tempfile.mkdtemp()
    check("drop_carried on a missing file is a no-op",
          hasattr(P, "drop_carried")
          and P.drop_carried(os.path.join(d, "missing.jsonl")) == 0, True)
    with open(os.path.join(d, "personio_candidates.csv"), "w") as f:
        f.write("slug\nok-co\nflaky-co\nfar-co\n")
    with open(os.path.join(d, "personio_all_jobs.prev.jsonl"), "w") as f:
        for slug in ("ok-co", "flaky-co", "far-co"):
            for i in (1, 2):
                f.write(json.dumps(_rec(slug, "%s-old-%d" % (slug, i)))
                        + "\n")
    mode = {"flaky": "fail"}
    asked = []

    def fetch(slug):
        asked.append(slug)
        if slug == "flaky-co" and mode["flaky"] == "fail":
            raise RuntimeError("flaky-co failed: HTTP 500")
        n = 3 if slug == "flaky-co" else 1
        return "live", "de", [{"id": "%s-%d" % (slug, i), "name": "Job"}
                              for i in range(n)]

    def rows():
        with open(os.path.join(d, "personio_all_jobs.jsonl")) as f:
            return sorted((json.loads(x)["slug"],
                           bool(json.loads(x).get("carried"))) for x in f)

    # attempt 1: flaky-co fails -> exit 1 (run_all retries), its rows carry
    rc1, _ = _run_main(_wire(_load(), d, fetch))
    check("attempt 1: exit 1, flaky-co carried",
          (rc1, rows()), (1, [("far-co", False), ("flaky-co", True),
                              ("flaky-co", True), ("ok-co", False)]))
    # attempt 2 (a new process over the same state and output)
    mode["flaky"] = "ok"
    n1 = len(asked)
    rc2, out2 = _run_main(_wire(_load(), d, fetch))
    check("attempt 2 fetched only the failed board", asked[n1:],
          ["flaky-co"])
    check("attempt 2: flaky-co's 3 fresh rows and NO carried copy",
          (rc2, rows()), (0, [("far-co", False), ("flaky-co", False),
                              ("flaky-co", False), ("flaky-co", False),
                              ("ok-co", False)]))
    check("the drop is said", "dropped 2 rows an earlier attempt carried"
          in out2, True)


def test_throttle_spaces_after_idle_and_pause():
    print("throttle: after an idle spell or a pause, grants stay an interval "
          "apart")
    P = _load()
    t = [5000.0]
    orig_time, orig_sleep = P.time.time, P.time.sleep

    def fake_sleep(s):
        t[0] += max(0.0, float(s))
    P.time.time, P.time.sleep = (lambda: t[0]), fake_sleep
    try:
        iv = P._interval[0]

        def grants(n):
            out = []
            for _ in range(n):
                P.throttle()
                out.append(t[0])
            return out
        g = grants(3)                   # _next_t far in the past: idle
        check("idle: first grant at once, then one interval apart",
              [round(b - a, 9) for a, b in zip(g, g[1:])],
              [round(iv, 9)] * 2)
        t[0] += 500                     # idle again
        g = grants(2)
        check("after an idle spell: two grants never fire together",
              round(g[1] - g[0], 9), round(iv, 9))
        P.slow_down()                   # a 429 block
        t429, iv2 = t[0], P._interval[0]
        g = grants(3)
        check("after a pause: first grant at its end, then the widened "
              "interval",
              (g[0] >= t429 + P.PAUSE_S,
               [round(b - a, 9) for a, b in zip(g, g[1:])]),
              (True, [round(iv2, 9)] * 2))
    finally:
        P.time.time, P.time.sleep = orig_time, orig_sleep


class Killed(BaseException):
    """A kill stand-in: no `except Exception` catches it, so it unwinds
    main() before its final carry pass."""


def test_killed_retry_keeps_carried():
    print("carry: a retry killed before its final carry pass keeps attempt "
          "1's carried rows; a later attempt settles without duplicates")
    import random
    import threading
    import time as _t
    P = _load()
    d = tempfile.mkdtemp()
    with open(os.path.join(d, "personio_candidates.csv"), "w") as f:
        f.write("slug\nok-co\nflaky1\nflaky2\nfar-co\n")
    with open(os.path.join(d, "personio_all_jobs.prev.jsonl"), "w") as f:
        for slug in ("ok-co", "flaky1", "flaky2", "far-co"):
            for i in (1, 2):
                f.write(json.dumps(_rec(slug, "%s-old-%d" % (slug, i)))
                        + "\n")
    mode = {"flaky1": "fail", "flaky2": "fail"}
    mods = []

    def fetch(slug):
        m = mode.get(slug, "ok")
        if m == "fail":
            raise RuntimeError("%s failed: HTTP 500" % slug)
        if m == "kill":
            # die only once the earlier board's rows are written
            end = _t.time() + 5
            while _t.time() < end and (mods[-1]._state.get("flaky1") or {}) \
                    .get("status") != "live":
                _t.sleep(0.01)
            raise Killed("fake kill")
        n = 3 if slug == "flaky1" else 1
        return "live", "de", [{"id": "%s-%d" % (slug, i), "name": "Job"}
                              for i in range(n)]

    def rows():
        with open(os.path.join(d, "personio_all_jobs.jsonl")) as f:
            return sorted((json.loads(x)["slug"],
                           bool(json.loads(x).get("carried"))) for x in f)

    def attempt():
        mods.append(_wire(_load(), d, fetch))
        return _run_main(mods[-1])
    orig_shuffle = random.shuffle
    random.shuffle = lambda x: None     # CSV order: flaky1 before flaky2
    try:
        rc1, _ = attempt()
        check("attempt 1: exit 1, flaky1 + flaky2 carried",
              (rc1, [r for r in rows() if r[1]]),
              (1, [("flaky1", True)] * 2 + [("flaky2", True)] * 2))
        mode.update(flaky1="ok", flaky2="kill")
        killed = False
        try:
            attempt()
        except Killed:
            killed = True
        got = rows()
        check("attempt 2 was killed mid-fetch", killed, True)
        check("the killed attempt left attempt 1's carried rows in place "
              "(flaky2 still has its 2)",
              [r for r in got if r == ("flaky2", True)], [("flaky2", True)] * 2)
        check("... plus its own fresh rows (flaky1's 3)",
              sum(1 for r in got if r == ("flaky1", False)), 3)
        mode.update(flaky2="ok")
        rc3, out3 = attempt()
        check("attempt 3: exit 0, every board fresh once, nothing carried",
              (rc3, rows()),
              (0, sorted([("ok-co", False), ("far-co", False),
                          ("flaky1", False), ("flaky1", False),
                          ("flaky1", False), ("flaky2", False)])))
        check("the drop is said",
              "dropped 4 rows an earlier attempt carried" in out3, True)
    finally:
        random.shuffle = orig_shuffle


def test_build_sheet_seen_on():
    print("build sheet: seen_on column")
    import personio_build_sheet as B
    check("seen_on is a column", "seen_on" in B.COLUMNS, True)
    r = B.norm(_rec("acme", 9, seen_on="2026-11-01"), {})
    check("carried row keeps its date", r[B.IDX["seen_on"]], "2026-11-01")
    r = B.norm(_rec("acme", 9), {})
    check("fresh row is blank (file date fills it)",
          r[B.IDX["seen_on"]], "")


def test_master_loader_reads_seen_on():
    print("all_jobs_build: load_personio reads seen_on")
    import all_jobs_build as A
    import personio_build_sheet as B
    p = os.path.join(tempfile.mkdtemp(), "personio_jobs_master.csv")
    with open(p, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(B.COLUMNS)
        for seen in ("2026-11-01", ""):
            row = [""] * len(B.COLUMNS)
            row[B.IDX["title"]] = "Engineer"
            row[B.IDX["company"]] = "Acme"
            row[B.IDX["seen_on"]] = seen
            w.writerow(row)
    got = [r[A.IDX["seen_on"]] for r in A.load_personio(p)]
    check("explicit seen_on read; blank left for the file date",
          got, ["2026-11-01", ""])


def main():
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
    print()
    if FAILED:
        print("FAILED %d check(s): %s" % (len(FAILED), ", ".join(FAILED)))
        sys.exit(1)
    print("all checks passed")


if __name__ == "__main__":
    main()
