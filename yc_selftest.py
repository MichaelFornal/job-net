#!/usr/bin/env python3
"""yc_selftest.py -- offline proof for the 2026-11-25 yc_fetch_jobs fixes
(spec 2026-11-25 s5.E, Task 17).

  python3 yc_selftest.py

NO NETWORK, NO REAL DATA.  Every request goes to a fake session
(yc_fetch_jobs.new_session) on a fake clock, every path points into a temp
dir, and requests.Session.get is replaced by a tripwire for the whole run.

Since ~11-15 YC throttles us: the fetch went from ~427 s to ~8,500 s because
a 429 paused every worker 20 s and `min(_interval * 1.5, 0.5)` could never
slow below 2 rps, so it burst -> 429 -> pause in a loop, and r429 was
counted but never printed.  Fixes, the personio pattern:
  * a 429 block widens the interval ONCE (PAUSE_S 75, MAX_INTERVAL 8 s) and
    REWARD_EVERY clean answers (200/404) win a step back;
  * the "Done." line says r429=<n> (the last line, except after a budget
    stop, which ends on BUDGET REACHED);
  * a durable yc_board_ledger.json {slug: last fetched, UTC} that run_all
    never rotates orders the queue never-fetched first, then oldest;
  * YC_BUDGET_MIN (default 45) stops SUBMITTING; in-flight boards drain and
    are written; the boards it never reached carry their rows from
    yc_all_jobs.prev.jsonl (seen_on kept);
  * yc_settled.json {run_id, boards: {slug: fresh rows}} lets run_all's row
    check judge the settled boards per board (the carry blinds a
    whole-file count).
"""
import calendar
import contextlib
import html
import importlib
import io
import json
import os
import re
import sys
import tempfile
import threading
import time

REPO = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, REPO)
TMP = tempfile.mkdtemp(prefix="yc_selftest_")
RA_BASE = os.path.join(TMP, "ra_base")
os.makedirs(os.path.join(RA_BASE, "logs"), exist_ok=True)
os.makedirs(os.path.join(RA_BASE, "contract_norm"), exist_ok=True)

import requests  # noqa: E402


def _tripwire(self, *a, **kw):
    raise AssertionError("yc_selftest: a real network request was attempted")


requests.Session.get = _tripwire

FAILED = []


def check(label, got, want):
    if got == want:
        print("  ok   %s" % label)
    else:
        print("  FAIL %s\n       got  %r\n       want %r" % (label, got, want))
        FAILED.append(label)


def need(Y, *names):
    """RED-friendly: a missing interface is one FAIL, not a crash (and the
    old code never runs against the fake transport)."""
    miss = [n for n in names if not hasattr(Y, n)]
    if miss:
        check("interface present: %s" % ", ".join(miss), False, True)
    return not miss


# ---------------------------------------------------------------- fakes
class Clock:
    """A fake time.time/time.sleep pair: sleep advances the clock."""

    def __init__(self, t=1_000_000.0):
        self.t = t
        self.lock = threading.Lock()

    def now(self):
        with self.lock:
            return self.t

    def sleep(self, s):
        with self.lock:
            self.t += max(0.0, float(s))


class Killed(BaseException):
    """A SIGTERM/SIGKILL stand-in: no `except Exception` catches it, so it
    unwinds main() before its final carry pass, as a kill would."""


class _Resp:
    def __init__(self, status, text=""):
        self.status_code, self.text = status, text


def page(slug, njobs):
    props = {"jobPostings": [{"id": "%s-%d" % (slug, i),
                              "title": "Engineer %d" % i,
                              "createdAt": "5 days",
                              "companyLogoUrl": "https://s3/x"}
                             for i in range(njobs)],
             "company": {"id": 1, "slug": slug, "name": slug.title(),
                         "secret": "dropped"}}
    return ('<html><div id="app" data-page="%s"></div></html>'
            % html.escape(json.dumps({"props": props}), quote=True))


class Transport:
    """What the fake sessions answer.  script: {slug: [answer, ...]}, one
    answer per request to that slug (the last repeats); an answer is an
    HTTP status (200 serves `jobs[slug]` postings, default 1), "exc" (a
    ConnectionError) or "nodata" (a 200 page without jobPostings).
    latency: fake seconds each request takes."""

    def __init__(self, clock, script=None, jobs=None, latency=0.0):
        self.clock, self.script = clock, script or {}
        self.jobs, self.latency = jobs or {}, latency
        self.log = []
        self.lock = threading.Lock()

    def get(self, url, timeout=None):
        slug = url.split("/companies/")[1].split("/")[0]
        with self.lock:
            n = sum(1 for s in self.log if s == slug)
            self.log.append(slug)
        if self.latency:
            self.clock.sleep(self.latency)
        seq = self.script.get(slug) or [200]
        ans = seq[min(n, len(seq) - 1)]
        if ans == "exc":
            raise requests.ConnectionError("fake")
        if ans == "kill":                   # the process dies mid-fetch
            raise Killed("fake kill")
        if ans == "nodata":                 # a 200 without jobPostings
            return _Resp(200, '<div data-page="%s"></div>' % html.escape(
                json.dumps({"props": {"x": 1}}), quote=True))
        if ans == 200:
            return _Resp(200, page(slug, self.jobs.get(slug, 1)))
        return _Resp(ans, "")


class Session:
    def __init__(self, transport):
        self.transport, self.headers = transport, {}

    def get(self, url, timeout=None):
        return self.transport.get(url, timeout)

    def close(self):
        pass


# ---------------------------------------------------------------- harness
def load():
    import yc_fetch_jobs
    return importlib.reload(yc_fetch_jobs)


PATHS = {"CAND_CSV": "yc_candidates.csv", "OUT_JSONL": "yc_all_jobs.jsonl",
         "PREV_JSONL": "yc_all_jobs.prev.jsonl",
         "STATE_JSON": "yc_fetch_state.json",
         "LEDGER_JSON": "yc_posted_ledger.json",
         "BOARDS_CSV": "yc_job_boards.csv",
         "BOARD_LEDGER_JSON": "yc_board_ledger.json",
         "SETTLED_JSON": "yc_settled.json"}


def wire(Y, d, clock, tr, budget_min=0, workers=1):
    """Point every path of a (re)loaded module into temp dir `d` and wire
    the fake clock and session in.  Refuses if any path still names the
    repo -- the real yc_* data files live there (symlinks in a worktree)."""
    Y.BASE = d
    for k, n in PATHS.items():
        setattr(Y, k, os.path.join(d, n))
    Y.MIN_FREE_GB = 0
    Y.WORKERS = workers
    Y.BUDGET_MIN = budget_min
    for k, v in vars(Y).items():
        if k.isupper() and isinstance(v, str) and os.path.isabs(v) and (
                os.path.realpath(v) == os.path.realpath(REPO)
                or os.path.realpath(v).startswith(
                    os.path.realpath(REPO) + os.sep)):
            raise SystemExit("REFUSING: yc_fetch_jobs.%s still points at "
                             "the repo (%s)" % (k, v))
    Y._clock, Y._sleep = clock.now, clock.sleep
    Y.new_session = lambda: Session(tr)
    return Y


def setup(d, slugs, prev=None, ledger=None, budget_min=0, workers=1,
          script=None, jobs=None, latency=0.0):
    """A reloaded module wired into temp dir `d` (see wire), with its
    candidates, .prev and board ledger written.  prev: {slug: rows} (or a
    list of records) -> yc_all_jobs.prev.jsonl.  -> (Y, clock, transport)."""
    os.makedirs(d, exist_ok=True)
    clock = Clock()
    tr = Transport(clock, script, jobs, latency)
    Y = wire(load(), d, clock, tr, budget_min, workers)
    with open(Y.CAND_CSV, "w", encoding="utf-8") as f:
        f.write("slug,company\n" + "".join("%s,%s\n" % (s, s.title())
                                           for s in slugs))
    if prev is not None:
        recs = prev if isinstance(prev, list) else [
            yc_rec(s, i) for s, n in prev.items() for i in range(n)]
        with open(Y.PREV_JSONL, "w", encoding="utf-8") as f:
            for r in recs:
                f.write(json.dumps(r) + "\n")
    if ledger is not None:
        json.dump(ledger, open(Y.BOARD_LEDGER_JSON, "w"))
    return Y, clock, tr


def run_main(Y, run_id=None):
    """-> (exit code, stdout)."""
    out = io.StringIO()
    old = os.environ.pop("RUN_ALL_RUN_ID", None)
    if run_id:
        os.environ["RUN_ALL_RUN_ID"] = run_id
    rc = None
    try:
        with contextlib.redirect_stdout(out):
            try:
                Y.main()
            except SystemExit as e:
                rc = e.code
    finally:
        os.environ.pop("RUN_ALL_RUN_ID", None)
        if old is not None:
            os.environ["RUN_ALL_RUN_ID"] = old
    return rc, out.getvalue()


def yc_rec(slug, i, **kw):
    d = {"slug": slug, "company": slug.title(),
         "board_url": "https://www.ycombinator.com/companies/%s/jobs" % slug,
         "yc": {"slug": slug}, "job": {"id": "%s-old-%d" % (slug, i)}}
    d.update(kw)
    return d


def rows(path):
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        return [json.loads(x) for x in f if x.strip()]


def last_line(text):
    return [x for x in text.splitlines() if x.strip()][-1]


# ---------------------------------------------------------------- tests
def test_limiter_widens_once_per_block():
    print("limiter: a 429 block pauses PAUSE_S and widens once")
    Y = load()
    if not need(Y, "slow_down", "reward", "PAUSE_S", "MAX_INTERVAL",
                "REWARD_EVERY", "BASE_INTERVAL", "_clock"):
        return
    check("PAUSE_S", Y.PAUSE_S, 75)
    check("MAX_INTERVAL", Y.MAX_INTERVAL, 8.0)
    check("REWARD_EVERY", Y.REWARD_EVERY, 100)
    check("BASE_INTERVAL = 1/RPS", Y.BASE_INTERVAL, 1.0 / Y.RPS)
    clock = Clock()
    Y._clock = clock.now
    base = Y._interval[0]
    check("starts at BASE_INTERVAL", base, Y.BASE_INTERVAL)
    Y.slow_down()
    check("pause = PAUSE_S", Y._pause_until[0] - clock.now(), 75)
    widened = Y._interval[0]
    check("widened 1.5x", round(widened, 9), round(base * 1.5, 9))
    for _ in range(7):                  # the other workers' 429s, same block
        Y.slow_down()
    check("same block widens only once", Y._interval[0], widened)
    check("same block does not extend the pause",
          Y._pause_until[0] - clock.now(), 75)
    check("every 429 counted", Y._counts["r429"], 8)
    for _ in range(40):                 # forty separate blocks
        clock.sleep(1_000)
        Y.slow_down()
    check("interval capped at MAX_INTERVAL (8 s; the old cap was 0.5)",
          Y._interval[0], Y.MAX_INTERVAL)
    # fetch_board routes statuses: 429/403/418 -> slow_down.
    Y = load()
    clock = Clock()
    tr = Transport(clock, script={"acme": [429, 403, 418, 200]})
    Y._clock, Y._sleep = clock.now, clock.sleep
    Y.new_session = lambda: Session(tr)
    got = Y.fetch_board("acme")
    check("429/403/418 then 200 -> live", got[0], "live")
    check("r429 counts all three", Y._counts["r429"], 3)
    check("three requests waited out three pauses (fake clock)",
          clock.now() - 1_000_000.0 >= 3 * 75, True)


def test_throttle_spaces_after_idle_and_pause():
    print("throttle: after an idle spell or a pause, grants stay an interval apart")
    Y = load()
    if not need(Y, "throttle", "_clock", "_sleep", "slow_down"):
        return
    clock = Clock()
    Y._clock, Y._sleep = clock.now, clock.sleep
    iv = Y._interval[0]

    def grants(n):
        out = []
        for _ in range(n):
            Y.throttle()
            out.append(clock.now())
        return out
    g = grants(3)                       # _next_t is far in the past: idle
    check("idle: first grant at once, then one interval apart",
          [round(b - a, 9) for a, b in zip(g, g[1:])], [round(iv, 9)] * 2)
    clock.sleep(500)                    # idle again
    g = grants(2)
    check("after an idle spell: two grants never fire together",
          round(g[1] - g[0], 9), round(iv, 9))
    Y.slow_down()                       # a 429 block: PAUSE_S pause, widened
    t429 = clock.now()
    iv2 = Y._interval[0]
    g = grants(3)
    check("after a pause: first grant at its end, then the widened interval",
          (g[0] >= t429 + Y.PAUSE_S,
           [round(b - a, 9) for a, b in zip(g, g[1:])]),
          (True, [round(iv2, 9)] * 2))


def test_limiter_decays():
    print("limiter: REWARD_EVERY clean answers win one step back")
    Y = load()
    if not need(Y, "slow_down", "reward", "_clock"):
        return
    clock = Clock()
    Y._clock = clock.now
    base = Y._interval[0]
    for _ in range(3):                  # three blocks
        clock.sleep(1_000)
        Y.slow_down()
    w3 = Y._interval[0]
    check("three blocks -> 1.5^3", round(w3, 9), round(base * 1.5 ** 3, 9))
    for _ in range(Y.REWARD_EVERY - 1):
        Y.reward()
    check("not yet rewarded at REWARD_EVERY-1", Y._interval[0], w3)
    Y.reward()
    check("one step back", round(Y._interval[0], 9),
          round(base * 1.5 ** 2, 9))
    for _ in range(Y.REWARD_EVERY - 1):
        Y.reward()
    Y.slow_down()                       # still inside the last block
    for _ in range(Y.REWARD_EVERY - 1):
        Y.reward()
    check("a 429 resets the clean count", round(Y._interval[0], 9),
          round(base * 1.5 ** 2, 9))
    for _ in range(Y.REWARD_EVERY * 20):
        Y.reward()
    check("decays back to BASE_INTERVAL, never below",
          round(Y._interval[0], 9), round(base, 9))
    # fetch_board: 200 and 404 are clean answers; a 500 is neither.
    Y = load()
    clock = Clock()
    tr = Transport(clock, script={"gone": [404], "live": [200],
                                  "flaky": [500, 200]})
    Y._clock, Y._sleep = clock.now, clock.sleep
    Y.new_session = lambda: Session(tr)
    check("404 -> dead", Y.fetch_board("gone")[0], "dead")
    check("404 rewarded", Y._clean[0], 1)
    Y.fetch_board("live")
    check("200 rewarded", Y._clean[0], 2)
    Y.fetch_board("flaky")
    check("a 500 is not a clean answer (only the retry's 200 counts)",
          Y._clean[0], 3)


def test_queue_oldest_first():
    print("queue: never-fetched first, then oldest last_fetched")
    Y = load()
    if not need(Y, "queue_order", "BOARD_LEDGER_JSON"):
        return
    cands = [{"slug": s} for s in ("a", "b", "c", "d", "e")]
    led = {"a": "2026-11-24T03:00:00Z", "c": "2026-11-20T03:00:00Z",
           "e": "2026-11-24T02:00:00Z", "x": "2026-11-01T00:00:00Z"}
    check("order", [c["slug"] for c in Y.queue_order(cands, led)],
          ["b", "d", "c", "e", "a"])
    check("a malformed ledger value sorts as never fetched",
          [c["slug"] for c in Y.queue_order(cands[:2], {"a": 7, "b": "z"})],
          ["a", "b"])
    check("the ledger file is yc_board_ledger.json beside the fetcher",
          os.path.basename(Y.BOARD_LEDGER_JSON), "yc_board_ledger.json")
    # end to end: the request order follows the ledger, settled boards are
    # stamped (UTC ISO), failed/nodata boards are not.
    d = os.path.join(TMP, "queue")
    Y, clock, tr = setup(d, ["a", "b", "c", "d", "e"], ledger=dict(led),
                         script={"d": ["exc"]})
    rc, out = run_main(Y)
    check("request order (d retried in place)",
          [s for i, s in enumerate(tr.log) if s not in tr.log[:i]],
          ["b", "d", "c", "e", "a"])
    newled = json.load(open(Y.BOARD_LEDGER_JSON))

    def epoch(v):
        return calendar.timegm(time.strptime(v, "%Y-%m-%dT%H:%M:%SZ"))
    check("settled boards stamped with this run's UTC time (fake clock)",
          sorted(k for k, v in newled.items() if k != "x"
                 and 1_000_000 <= epoch(v) <= clock.now()),
          ["a", "b", "c", "e"])
    check("a failed board keeps its place at the front (not stamped)",
          "d" in newled, False)
    check("a board no longer listed keeps its entry", newled.get("x"),
          "2026-11-01T00:00:00Z")
    check("ISO UTC shape", bool(re.match(
        r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$", newled["a"])), True)


def test_budget_stops_submitting():
    print("budget: stops SUBMITTING at YC_BUDGET_MIN, drains in-flight")
    Y = load()
    if not need(Y, "run_queue", "BUDGET_MIN"):
        return
    os.environ.pop("YC_BUDGET_MIN", None)
    check("default YC_BUDGET_MIN is 45", load().BUDGET_MIN, 45)
    os.environ["YC_BUDGET_MIN"] = "7"
    try:
        check("YC_BUDGET_MIN read from the env", load().BUDGET_MIN, 7)
    finally:
        os.environ.pop("YC_BUDGET_MIN", None)
    # run_queue on a fake clock: each fetch takes 10 s; deadline at +25 s.
    Y = load()
    clock = Clock()
    Y._clock = clock.now
    started, got = [], []

    def fetch(slug):
        started.append(slug)
        clock.sleep(10)
        return slug

    t0 = clock.now()
    todo = [{"slug": "q%d" % i} for i in range(8)]
    n, stopped = Y.run_queue(todo, fetch, 1, t0 + 25,
                             lambda c, fut: got.append(fut.result()))
    check("one worker: submitted until the deadline, then stopped",
          (n, stopped, started), (3, True, ["q0", "q1", "q2"]))
    check("every submitted board's result was handled", got,
          ["q0", "q1", "q2"])
    clock = Clock()
    Y._clock = clock.now
    gate, all_in, lk = threading.Event(), threading.Event(), threading.Lock()
    started2, got2 = [], []

    def fetch2(slug):
        with lk:
            started2.append(slug)
            if len(started2) == 4:
                all_in.set()
        if slug == "q0":            # once all four are in flight, run past
            all_in.wait(5)          # the deadline while q1..q3 still run
            clock.sleep(30)
        else:
            gate.wait(5)
        return slug

    def handle(c, fut):
        got2.append(fut.result())
        gate.set()

    n, stopped = Y.run_queue(todo, fetch2, 4, clock.now() + 25, handle)
    check("four workers: 4 in flight at the deadline, all four drained and "
          "handled, nothing else submitted",
          (n, stopped, sorted(started2), sorted(got2)),
          (4, True, ["q0", "q1", "q2", "q3"], ["q0", "q1", "q2", "q3"]))
    n, stopped = Y.run_queue(todo[:2], fetch, 2, None, lambda c, f: None)
    check("no deadline: everything, not stopped", (n, stopped), (2, False))
    # main(): 2 of 6 boards reached on the budget -> BUDGET REACHED, exit 0,
    # the 4 unreached were never requested and carry.
    d = os.path.join(TMP, "budget")
    slugs = ["b%d" % i for i in range(6)]
    Y, clock, tr = setup(d, slugs, prev={s: 2 for s in slugs},
                         budget_min=15 / 60.0, latency=10)
    rc, out = run_main(Y)
    check("exit 0 on a budget stop", rc, 0)
    check("only the first two boards were requested", tr.log, ["b0", "b1"])
    check("BUDGET REACHED said, naming the next run's queue",
          "BUDGET REACHED" in out and "yc_board_ledger.json" in out
          and "still pending" not in out, True)
    lines = [x for x in out.splitlines() if x.strip()]
    check("BUDGET REACHED is the LAST line, the Done. line right before it",
          (lines[-1].startswith("BUDGET REACHED"), lines[-2].startswith("Done. ")),
          (True, True))
    ra = import_run_all()
    check("run_all's summary flags it `capped` (CAPPED_RE on the last line)",
          bool(re.search(getattr(ra, "CAPPED_RE", "^$"), lines[-1], re.I)), True)
    got = rows(Y.OUT_JSONL)
    check("fresh rows for b0/b1, carried rows for b2-b5",
          (sorted(r["slug"] for r in got if not r.get("carried")),
           sorted(r["slug"] for r in got if r.get("carried"))),
          (["b0", "b1"], ["b%d" % i for i in range(2, 6) for _ in (0, 1)]))
    # A budget stop with a failed board: still exit 0, BUDGET REACHED last;
    # the Done. line before it keeps the PARTIAL_BOARDS shape.
    d = os.path.join(TMP, "budget_fail")
    Y, clock, tr = setup(d, ["f0", "b1", "b2", "b3"],
                         prev={s: 1 for s in ("f0", "b1", "b2", "b3")},
                         budget_min=30 / 60.0, latency=10,
                         script={"f0": [500]})
    rc, out = run_main(Y)
    lines = [x for x in out.splitlines() if x.strip()]
    check("budget stop + a failed board: exit 0, BUDGET REACHED last",
          (rc, lines[-1].startswith("BUDGET REACHED")), (0, True))
    check("... the Done. line before it still matches PARTIAL_BOARDS",
          bool(re.match(ra.PARTIAL_BOARDS, lines[-2])), True)
    # A board whose retries run past the budget stops retrying (the drain
    # is bounded) and is carried.
    d = os.path.join(TMP, "budget_retry")
    Y, clock, tr = setup(d, ["slow"], prev={"slow": 3},
                         budget_min=1 / 60.0, script={"slow": ["exc"]},
                         latency=2)
    rc, out = run_main(Y)
    check("retries stop once past the budget (fewer than TRIES requests)",
          0 < len(tr.log) < Y.TRIES, True)
    check("...and the board's rows carry",
          [r["slug"] for r in rows(Y.OUT_JSONL) if r.get("carried")],
          ["slow"] * 3)


def test_carry_unreached_rows():
    print("carry: unsettled boards keep last generation's rows")
    Y = load()
    if not need(Y, "carry_unreached", "slugs_in", "drop_carried",
                "PREV_JSONL"):
        return
    check("PREV_JSONL is the rotated yc_all_jobs.prev.jsonl",
          os.path.basename(Y.PREV_JSONL), "yc_all_jobs.prev.jsonl")
    d = os.path.join(TMP, "carry")
    os.makedirs(d, exist_ok=True)
    prev = os.path.join(d, "yc_all_jobs.prev.jsonl")
    with open(prev, "w", encoding="utf-8") as f:
        for r in (yc_rec("live-co", 1), yc_rec("dead-co", 2),
                  yc_rec("nodata-co", 3), yc_rec("failed-co", 4),
                  yc_rec("unreached-co", 5), yc_rec("unreached-co", 6),
                  yc_rec("old-co", 7, seen_on="2026-11-01"),
                  yc_rec("resumed-co", 8)):
            f.write(json.dumps(r) + "\n")
        f.write("not json\n")
    ts = time.mktime((2026, 11, 21, 12, 0, 0, 0, 0, -1))
    os.utime(prev, (ts, ts))
    state = {"live-co": {"status": "live"}, "dead-co": {"status": "dead"},
             "nodata-co": {"status": "nodata"},
             "failed-co": {"status": "failed", "error": "x"}}
    out = io.StringIO()
    got_n = Y.carry_unreached(prev, out, state, {"resumed-co"})
    got = [json.loads(x) for x in out.getvalue().splitlines()]
    check("counts (rows, boards)", got_n, (5, 4))
    check("carried: nodata, failed, unreached; never live/dead/already-in",
          [g["slug"] for g in got],
          ["nodata-co", "failed-co", "unreached-co", "unreached-co",
           "old-co"])
    check("seen_on = the .prev file's date",
          [g["seen_on"] for g in got[:4]], ["2026-11-21"] * 4)
    check("an older seen_on is kept, never refreshed", got[4]["seen_on"],
          "2026-11-01")
    check("rows marked carried", all(g.get("carried") is True for g in got),
          True)
    check("yc row shape untouched", {k: got[2][k] for k in
                                     ("company", "board_url", "yc", "job")},
          {k: yc_rec("unreached-co", 5)[k] for k in
           ("company", "board_url", "yc", "job")})
    check("missing prev -> nothing",
          Y.carry_unreached(os.path.join(d, "nope"), io.StringIO(), state),
          (0, 0))
    # A run_all RETRY (attempt 2 over attempt 1's output): the carried rows
    # of a board attempt 2 now fetches must not survive next to its fresh
    # rows -- the final carry pass (drop_carried) strips them.
    d = os.path.join(TMP, "retry")
    Y, clock, tr = setup(d, ["ok", "flaky", "far"],
                         prev={"ok": 2, "flaky": 2, "far": 2},
                         script={"flaky": ["exc"]}, jobs={"ok": 1})
    rc1, out1 = run_main(Y, "RUNR")
    a1 = rows(Y.OUT_JSONL)
    check("attempt 1: flaky failed -> exit 1, its rows carried",
          (rc1, sorted(r["slug"] for r in a1 if r.get("carried"))),
          (1, ["flaky", "flaky"]))
    st = json.load(open(Y.STATE_JSON))
    tr.script = {"flaky": [200]}
    tr.jobs = {"flaky": 3}
    n1 = len(tr.log)
    Y2 = wire(load(), d, clock, tr)     # a new process: fresh module state
    rc2, out2 = run_main(Y2, "RUNR")
    a2 = rows(Y2.OUT_JSONL)
    check("attempt 2 fetched only the failed board", tr.log[n1:], ["flaky"])
    check("attempt 2: flaky has its 3 fresh rows and NO carried copy",
          sorted((r["slug"], bool(r.get("carried"))) for r in a2),
          sorted([("ok", False), ("far", False), ("flaky", False),
                  ("flaky", False), ("flaky", False)]))
    check("state from attempt 1 was resumed", sorted(st), ["far", "flaky",
                                                          "ok"])
    check("drop_carried on a missing file is a no-op",
          Y2.drop_carried(os.path.join(d, "missing.jsonl")), 0)


def test_killed_retry_keeps_carried():
    print("carry: a retry killed before its final carry pass keeps attempt "
          "1's carried rows; a later attempt settles without duplicates")
    Y = load()
    if not need(Y, "carry_unreached", "drop_carried"):
        return
    d = os.path.join(TMP, "killed_retry")
    # attempt 1: flaky1 + flaky2 fail -> exit 1, both carried (2 rows each)
    Y, clock, tr = setup(d, ["ok", "flaky1", "flaky2", "far"],
                         prev={"ok": 2, "flaky1": 2, "flaky2": 2, "far": 2},
                         script={"flaky1": ["exc"], "flaky2": ["exc"]})
    rc1, _ = run_main(Y, "RUNK")
    a1 = rows(Y.OUT_JSONL)
    check("attempt 1: exit 1, flaky1 + flaky2 carried",
          (rc1, sorted(r["slug"] for r in a1 if r.get("carried"))),
          (1, ["flaky1", "flaky1", "flaky2", "flaky2"]))
    # attempt 2: flaky1 settles (3 fresh rows), then the process is killed
    # while fetching flaky2 -- before its final carry pass.
    tr.script = {"flaky1": [200], "flaky2": ["kill"]}
    tr.jobs = {"flaky1": 3}
    Y2 = wire(load(), d, clock, tr)
    killed = False
    try:
        run_main(Y2, "RUNK")
    except Killed:
        killed = True
    a2 = rows(Y2.OUT_JSONL)
    check("attempt 2 was killed mid-fetch", killed, True)
    check("the killed attempt left attempt 1's carried rows in place "
          "(flaky2 still has its 2)",
          sorted(r["slug"] for r in a2 if r.get("carried") and r["slug"] == "flaky2"),
          ["flaky2", "flaky2"])
    check("... plus its own fresh rows (flaky1's 3)",
          sum(1 for r in a2 if r["slug"] == "flaky1" and not r.get("carried")), 3)
    # attempt 3 completes: flaky2 settles.  flaky1 (settled by the killed
    # attempt 2) must lose attempt 1's carried copy too -- no duplicates.
    tr.script = {"flaky2": [200]}
    tr.jobs = {"flaky2": 1}
    Y3 = wire(load(), d, clock, tr)
    rc3, out3 = run_main(Y3, "RUNK")
    a3 = rows(Y3.OUT_JSONL)
    check("attempt 3: exit 0, every board fresh once, nothing carried",
          (rc3, sorted((r["slug"], bool(r.get("carried"))) for r in a3)),
          (0, sorted([("ok", False), ("far", False), ("flaky1", False),
                      ("flaky1", False), ("flaky1", False), ("flaky2", False)])))
    check("the drop is said", "dropped 4 rows an earlier attempt carried" in out3,
          True)


def test_r429_printed():
    print("r429: the final Done. line carries r429=<n>")
    Y = load()
    if not need(Y, "new_session", "_clock", "_sleep", "SETTLED_JSON"):
        return
    d = os.path.join(TMP, "r429")
    Y, clock, tr = setup(d, ["a", "b"], script={"a": [429, 429, 200]})
    rc, out = run_main(Y)
    ln = last_line(out)
    check("exit 0", rc, 0)
    check("final line", ln.startswith("Done. 2 job rows in ")
          and ln.endswith("; 0 boards failed; r429=2"), True)
    ra = import_run_all()
    check("a clean line is not PARTIAL",
          bool(re.match(ra.PARTIAL_BOARDS, ln)), False)
    d = os.path.join(TMP, "r429_fail")
    Y, clock, tr = setup(d, ["a", "b"], script={"a": [429], "b": [200]})
    rc, out = run_main(Y)
    ln = last_line(out)
    check("all tries 429 -> failed, exit 1", rc, 1)
    check("final line keeps the PARTIAL shape, r429 appended",
          ln.endswith("; 1 boards failed (re-run to retry); r429=%d"
                      % Y.TRIES), True)
    check("run_all's PARTIAL_BOARDS still matches it",
          bool(re.match(ra.PARTIAL_BOARDS, ln)), True)


def test_settled_sidecar_written():
    print("sidecar: yc_settled.json {run_id, boards: {settled: fresh rows}}")
    Y = load()
    if not need(Y, "SETTLED_JSON"):
        return
    check("sidecar name (run_all reads <family>_settled.json, family yc)",
          os.path.basename(Y.SETTLED_JSON), "yc_settled.json")
    # 5 fake seconds a request, a 50 s budget: live2, live0, gone, odd
    # (nodata) answer; flaky fails until its retries pass the budget; far1
    # and far2 are never reached.
    d = os.path.join(TMP, "sidecar")
    Y, clock, tr = setup(d, ["live2", "live0", "gone", "odd", "flaky",
                             "far1", "far2"],
                         prev={"live2": 1, "far1": 1}, budget_min=50 / 60.0,
                         script={"gone": [404], "odd": ["nodata"],
                                 "flaky": ["exc"]},
                         jobs={"live2": 2, "live0": 0}, latency=5)
    Y.NODATA_TRIP = 1.0     # 1 nodata of 3 200s would trip the schema guard
    rc, out = run_main(Y, "RUN17")
    check("reached live2..flaky, never far1/far2",
          sorted(set(tr.log)), ["flaky", "gone", "live0", "live2", "odd"])
    side = json.load(open(Y.SETTLED_JSON))
    check("run id + settled boards only (live/dead; not nodata, failed, "
          "unreached)", side,
          {"run_id": "RUN17", "boards": {"live2": 2, "live0": 0, "gone": 0}})
    check("atomic write: no .tmp left beside it",
          [n for n in os.listdir(d) if n.endswith(".tmp")], [])
    check("fresh/carried line printed",
          "fresh=2 carried=1: 3 boards settled this run (yc_settled.json)"
          in out, True)
    Y, clock, tr = setup(os.path.join(TMP, "sidecar_noid"), ["a"])
    run_main(Y)
    check("standalone run: run_id null",
          json.load(open(Y.SETTLED_JSON)), {"run_id": None,
                                            "boards": {"a": 1}})


def test_seen_on_reaches_the_master_loader():
    print("seen_on: a carried row's date survives yc_build_sheet and "
          "all_jobs_build.load_yc")
    import yc_build_sheet as B
    B = importlib.reload(B)
    check("seen_on is a yc_build_sheet column", "seen_on" in B.COLUMNS, True)
    if "seen_on" not in B.COLUMNS:
        return
    r = B.norm(yc_rec("acme", 1, seen_on="2026-11-01", carried=True,
                      job={"id": 9, "title": "Engineer"}), {}, {})
    check("norm: a carried row keeps its seen_on", r[B.IDX["seen_on"]],
          "2026-11-01")
    r = B.norm(yc_rec("acme", 1, job={"id": 9, "title": "Engineer"}), {}, {})
    check("norm: a fresh row is blank (all_jobs_build stamps the file date)",
          r[B.IDX["seen_on"]], "")
    # End to end on temp files: the fetcher settles new-co and carries
    # old-co (own seen_on) and far-co (none: the .prev's date) -> the sheet
    # -> the master loader.
    d = os.path.join(TMP, "seen_on")
    prev = [yc_rec("old-co", 0, seen_on="2026-11-01",
                   job={"id": 101, "title": "Old Role"}),
            yc_rec("far-co", 0, job={"id": 102, "title": "Far Role"})]
    Y, clock, tr = setup(d, ["new-co"], prev=prev)
    ts = time.mktime((2026, 11, 21, 12, 0, 0, 0, 0, -1))
    os.utime(Y.PREV_JSONL, (ts, ts))
    run_main(Y)
    B.IN_JSONL, B.LEDGER_JSON = Y.OUT_JSONL, Y.LEDGER_JSON
    B.COMPANIES_JSON = os.path.join(d, "no_companies.json")
    B.OUT_CSV = os.path.join(d, "yc_jobs_master.csv")
    B.OUT_XLSX = os.path.join(d, "YC_All_Jobs.xlsx")
    for k in ("IN_JSONL", "LEDGER_JSON", "COMPANIES_JSON", "OUT_CSV",
              "OUT_XLSX"):
        if not os.path.realpath(getattr(B, k)).startswith(
                os.path.realpath(TMP)):
            raise SystemExit("REFUSING: yc_build_sheet.%s is not in the "
                             "temp dir" % k)
    with contextlib.redirect_stdout(io.StringIO()):
        B.main()
    import all_jobs_build as A
    got = {r[A.IDX["title"]]: r[A.IDX["seen_on"]]
           for r in A.load_yc(B.OUT_CSV)}
    check("load_yc: carried rows keep their seen_on, the fresh one is "
          "blank for the file date",
          got, {"Engineer 0": "", "Old Role": "2026-11-01",
                "Far Role": "2026-11-21"})


_RA = []


def import_run_all():
    """run_all with BASE on a temp dir (refuses otherwise)."""
    if _RA:
        return _RA[0]
    os.environ["RUN_ALL_BASE"] = RA_BASE
    import run_all as ra
    if os.path.realpath(ra.BASE) != os.path.realpath(RA_BASE):
        raise SystemExit("REFUSING: run_all.BASE is %s" % ra.BASE)
    _RA.append(ra)
    return ra


def test_rowcheck_uses_settled_sidecar():
    print("run_all: rowcheck_yc judges the settled boards per board")
    Y = load()
    if not need(Y, "SETTLED_JSON", "PREV_JSONL", "run_queue"):
        return
    ra = import_run_all()
    said = []
    ra.say = said.append
    ra._run["run_id"] = "RUNYC"
    ra.SETTLED_MIN_PREV_ROWS = 5        # 10-row boards
    slugs = ["b%d" % i for i in range(10)]
    verdicts = []
    for tag, jobs in (("ok", {"b0": 9, "b1": 10}),
                      ("collapse", {"b0": 1, "b1": 0})):
        d = os.path.join(RA_BASE, tag)
        Y, clock, tr = setup(d, slugs, prev={s: 10 for s in slugs},
                             budget_min=15 / 60.0, jobs=jobs, latency=10)
        rc, out = run_main(Y, "RUNYC")
        live, prev = Y.OUT_JSONL, Y.PREV_JSONL
        ra._rowcheck.pop(live, None)
        del said[:]
        v = ra._check_pair(live, prev, "yc", "yc", strict=False,
                           ino=ra._ino(prev))
        verdicts.append((tag, v, list(said)))
    (_, ok, ok_said), (_, col, col_said) = verdicts
    check("2 of 10 boards settled (19 fresh vs 20), 8 carried: ok on the "
          "SETTLED basis",
          (ok.get("verdict"), ok.get("basis"), ok.get("settled_boards"),
           ok.get("settled_fresh"), ok.get("settled_prev"), ok.get("fresh"),
           ok.get("carried")),
          ("ok", "settled", 2, 19, 20, 19, 80))
    check("the rowcheck line names the settled boards",
          any("on the 2 boards settled this run" in x
              and "fresh=19 carried=80" in x for x in ok_said), True)
    check("the 2 settled boards collapse (1 vs 20) while the carry holds "
          "the file at 81%: FALLBACK per board",
          (col.get("verdict"), col.get("basis"), col.get("live_rows")),
          ("fallback", "settled", 81))
    # rotation: run_all deletes yc_fetch_state.json, never the ledger.
    for n in ("yc_fetch_state.json", "yc_board_ledger.json",
              "yc_all_jobs.jsonl"):
        open(os.path.join(RA_BASE, n), "w").write("{}\n")
    del said[:]
    ra.rotate_family("yc", True)
    check("rotation deletes the state, not yc_board_ledger.json",
          (any("delete yc_fetch_state.json" in x for x in said),
           any("yc_board_ledger" in x for x in said)), (True, False))
    ra.say = lambda msg: None


def main():
    try:
        for name, fn in sorted(globals().items()):
            if name.startswith("test_") and callable(fn):
                fn()
    finally:
        import shutil
        shutil.rmtree(TMP, ignore_errors=True)
    print()
    if FAILED:
        print("FAILED %d check(s): %s" % (len(FAILED), ", ".join(FAILED)))
        sys.exit(1)
    print("all checks passed")


if __name__ == "__main__":
    main()
