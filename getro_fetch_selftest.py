#!/usr/bin/env python3
"""getro_fetch_selftest.py — the Getro client and both fetchers, offline.

  python3 getro_fetch_selftest.py

api.getro.com caps hits_per_page at 50 (HTTP 422 above it, since 2026-12-10)
and allows 600 requests a minute per IP (HTTP 429 "You exceeded the request
limit of 600rpm.").  These checks pin the client's limiter, its 429 cooldown and
retry rules, and the fetchers' paging, against a scripted transport and a fake
clock: no network, no real waiting, and the fetchers write into a temp
GETRO_DATA_DIR, never the repo's getro_all_jobs.jsonl.
"""

import os
import sys

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)

FAILS = []


def check(name, got, want):
    if got != want:
        FAILS.append(f"{name}: got {got!r}, want {want!r}")


class FakeClock:
    """clock() / sleep(s) pair: sleep advances time instead of waiting."""

    def __init__(self):
        self.t = 0.0
        self.sleeps = []

    def now(self):
        return self.t

    def sleep(self, s):
        self.sleeps.append(s)
        self.t += max(0.0, s)


class Script:
    """A transport that replays (status, text) replies and records calls."""

    def __init__(self, replies):
        self.replies = list(replies)
        self.calls = []

    def __call__(self, url, body, timeout):
        self.calls.append((url, body))
        return self.replies.pop(0)


def raises(fn, exc):
    try:
        fn()
    except exc:
        return True
    except Exception as e:                                   # noqa: BLE001
        return f"{type(e).__name__}: {e}"
    return False


# ------------------------------------------------------------ getro_api
import getro_api as GA                                          # noqa: E402

check("HPP is the API ceiling", GA.HPP, 50)

# The limiter hands out slots 1/rate apart.
c = FakeClock()
lim = GA.Limiter(10, clock=c.now, sleep=c.sleep)
for _ in range(5):
    lim.acquire()
check("limiter spacing (5 at 10/s)", round(c.t, 9), 0.4)

# penalize: the next slot moves out by the cooldown, the rate drops 10%,
# never below 3/s.
c = FakeClock()
lim = GA.Limiter(9, clock=c.now, sleep=c.sleep)
lim.penalize(15)
lim.acquire()
check("penalize cooldown", c.t >= 15, True)
check("penalize rate 9 -> 8.1", round(lim.rate, 9), 8.1)
for _ in range(30):
    lim.penalize(0)
check("penalize rate floor", lim.rate, 3.0)

# A 429 for a request SENT before the current penalty began is the same
# burst (4 workers have up to 4 requests in flight): it must not stack a
# second cooldown or cut the rate again.
c = FakeClock()
lim = GA.Limiter(9, clock=c.now, sleep=c.sleep)
c.t = 100.0
check("penalize applies", lim.penalize(15, sent_at=99.9), True)
check("in-flight 429 ignored", lim.penalize(30, sent_at=99.95), False)
check("in-flight 429 keeps rate", round(lim.rate, 9), 8.1)
lim.acquire()
check("in-flight 429 keeps cooldown", round(c.t, 9), 115.0)
check("post-cooldown 429 applies", lim.penalize(30, sent_at=115.0), True)

# A worker already asleep on a slot it reserved BEFORE a penalty must not send
# inside the cooldown (Review Focus 3): another worker's 429 lands while this
# one waits, so it re-reserves past the cooldown.  Otherwise its send draws a
# 429 that reads as a new burst and stacks a second penalty.
c = FakeClock()
_fired = []


def _sleep_then_429(s):
    c.sleep(s)
    if not _fired:
        _fired.append(1)
        lim.penalize(15, sent_at=c.now())     # another worker's 429, mid-wait


lim = GA.Limiter(10, clock=c.now, sleep=_sleep_then_429)
lim.acquire()                                  # slot 0.0, no wait
lim.acquire()                                  # slot 0.1; the 429 lands at 0.1
check("reserved slot waits out a later cooldown", c.t >= 15.1 - 1e-9, True)


def client(replies, **kw):
    c = FakeClock()
    s = Script(replies)
    kw.setdefault("rate", 9)
    return GA.Client(transport=s, clock=c.now, sleep=c.sleep, **kw), s, c


BODY = {"hits_per_page": 50, "page": 0}

# 429s pause and retry without spending a try: four 429s then a 200 with
# tries=4 still succeeds, after cooldowns of 15, 30, 60, 60 s.
cl, s, c = client([(429, "")] * 4 + [(200, '{"results": {}}')], tries=4)
check("429 then ok", cl.post(781, "search/jobs", BODY), {"results": {}})
check("429 counted", cl.stats["r429"], 4)
check("429 cooldowns waited", c.t >= 15 + 30 + 60 + 60, True)
check("429 slows the shared limiter", cl.limiter.rate < 9, True)
check("url", s.calls[0][0],
      "https://api.getro.com/api/v2/collections/781/search/jobs")

# 422 is a wrong request: no retry.
cl, s, c = client([(422, '{"error":["x"]}')])
check("422 raises at once",
      raises(lambda: cl.post(781, "search/jobs", BODY), GA.GetroError), True)
check("422 one call", len(s.calls), 1)

# Other failures: 4 tries, backing off 5 / 15 / 45 s.
cl, s, c = client([(500, "")] * 4)
check("500 exhausts tries",
      raises(lambda: cl.post(781, "search/jobs", BODY), GA.GetroError), True)
check("500 four calls", len(s.calls), 4)
check("500 backoffs", [x for x in c.sleeps if x >= 1], [5, 15, 45])

# A transport exception (status 0) is retried like a 5xx.
cl, s, c = client([(0, "ConnectionError: x"), (200, "{}")])
check("transport error retried", cl.post(781, "search/jobs", BODY), {})
check("transport error counted", cl.stats["retries"], 1)

# The page-size guard fires before any request.
cl, s, c = client([])
check("hpp guard", raises(lambda: cl.post(
    781, "search/jobs", {"hits_per_page": 100, "page": 0}), ValueError), True)
check("hpp guard no call", len(s.calls), 0)

# 429s are capped per request.
cl, s, c = client([(429, "")] * 11, max_429=10)
check("429 cap",
      raises(lambda: cl.post(781, "search/jobs", BODY), GA.GetroError), True)

line = cl.stats_line()
check("stats_line names r429", "r429=11" in line, True)

# ------------------------------------------------------ getro_fetch_jobs
import contextlib                                               # noqa: E402
import csv                                                      # noqa: E402
import io                                                       # noqa: E402
import json                                                     # noqa: E402
import tempfile                                                 # noqa: E402
import threading                                                # noqa: E402
import time                                                     # noqa: E402

DATA = tempfile.mkdtemp(prefix="getro_selftest_")
os.environ["GETRO_DATA_DIR"] = DATA       # before the fetchers are imported
import getro_fetch_jobs as GJ                                   # noqa: E402

# Never write into the repo: an import that ignores GETRO_DATA_DIR would aim
# write_boards()/reset() at the real getro_job_boards.csv and JSONL.
if {os.path.dirname(p) for p in (GJ.BOARDS_CSV, GJ.OUT_JSONL,
                                 GJ.STATE_JSON)} != {DATA}:
    sys.exit("FAIL — getro_fetch_jobs ignores GETRO_DATA_DIR; refusing to "
             "write test files over its real paths")


class FakeGetro:
    """search/jobs per collection id: {cid: (jobs, reported count)}."""

    def __init__(self, boards, fail=()):
        self.boards = boards
        self.fail = set(fail)
        self.calls = []
        self.lock = threading.Lock()

    def __call__(self, url, body, timeout):
        cid = int(url.split("/collections/")[1].split("/")[0])
        with self.lock:
            self.calls.append((cid, dict(body)))
        if cid in self.fail:
            return 500, ""
        jobs, count = self.boards[cid]
        hpp, page = body["hits_per_page"], body["page"]
        return 200, json.dumps({"results": {
            "jobs": jobs[page * hpp:(page + 1) * hpp], "count": count}})


def jobs_for(cid, n):
    return [{"id": f"{cid}-{i}", "title": "t", "location_details": {"x": 1}}
            for i in range(n)]


def write_boards(rows):
    with open(GJ.BOARDS_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["name", "board_url", "status",
                                          "collection_id", "api_jobs"])
        w.writeheader()
        for name, cid, status, api in rows:
            w.writerow({"name": name, "board_url": f"https://b{cid}",
                        "status": status, "collection_id": cid,
                        "api_jobs": api})


def reset():
    for p in (GJ.OUT_JSONL, GJ.STATE_JSON):
        if os.path.exists(p):
            os.remove(p)


def run_jobs(fake, workers):
    c = FakeClock()
    cl = GA.Client(transport=fake, clock=c.now, sleep=c.sleep, rate=9)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        GJ.main(client=cl, workers=workers)
    return out.getvalue().strip().splitlines()


def jsonl_rows():
    with open(GJ.OUT_JSONL, encoding="utf-8") as f:
        return [json.loads(line) for line in f]


SMALL = list(range(20, 36))                    # E..T: 16 boards, 3 jobs each
BOARDS = ([("A", 10, "live", "120"), ("B", 11, "live", ""),
           ("C", 12, "live", "5"), ("D", 13, "dead", "9")]
          + [(chr(ord("E") + i), cid, "live", "3")
             for i, cid in enumerate(SMALL)])
SERVED = {10: (jobs_for(10, 120), 120), 11: (jobs_for(11, 49), 49),
          13: (jobs_for(13, 9), 9)}
SERVED.update({cid: (jobs_for(cid, 3), 3) for cid in SMALL})
WANT_IDS = ({j["id"] for j in SERVED[10][0]} | {j["id"] for j in SERVED[11][0]}
            | {j["id"] for cid in SMALL for j in SERVED[cid][0]})

write_boards(BOARDS)
reset()
fake = FakeGetro(SERVED, fail={12})
lines = run_jobs(fake, workers=3)
rows = jsonl_rows()
ids = [r["job"]["id"] for r in rows]
check("every row once: count", len(ids), 217)
check("every row once: ids", set(ids) == WANT_IDS and len(set(ids)) == 217,
      True)
check("location_details dropped",
      any("location_details" in r["job"] for r in rows), False)
state = json.load(open(GJ.STATE_JSON, encoding="utf-8"))
check("state A", (state["10"]["status"], state["10"]["fetched"]), ("done", 120))
check("state B (blank api_jobs)", (state["11"]["status"],
                                   state["11"]["fetched"]), ("done", 49))
check("state C failed", state["12"]["status"], "failed")
check("dead board skipped", "13" in state, False)
check("hpp 50", {b["hits_per_page"] for _, b in fake.calls}, {50})
check("final line", lines[-1], "1 boards failed (re-run to retry): C")
check("stats line printed", any(ln.startswith("getro_api: ") for ln in lines),
      True)

# Resume: boards already done are not fetched again.
fake2 = FakeGetro(SERVED, fail={12})
run_jobs(fake2, workers=3)
check("resume skips done boards", {cid for cid, _ in fake2.calls}, {12})

# Largest board first (by api_jobs), so it doesn't land at the end.
reset()
fake3 = FakeGetro(SERVED, fail={12})
run_jobs(fake3, workers=1)
check("largest first", fake3.calls[0][0], 10)

# Finished boards are released once written: a full run is ~1.58M rows
# (~6.8 GB parsed), so holding every board's rows until main() returns is not
# an option.  Track each board's result with a weakref and, whenever a board
# starts, count the results of boards finished well before it that are still
# alive.
import weakref                                                  # noqa: E402


class WL(list):
    """A list a weakref can point at."""


_alive = []
_orig_fetch_board = GJ.fetch_board


def _tracked_fetch_board(client, cid):
    jobs, count = _orig_fetch_board(client, cid)
    wl = WL(jobs)
    _alive.append(weakref.ref(wl))
    return wl, count


class SlowFake(FakeGetro):
    max_alive = 0

    def __call__(self, url, body, timeout):
        time.sleep(0.01)                       # real: a page is a network trip
        if body["page"] == 0:
            old = sum(1 for r in _alive[:-3] if r() is not None)
            self.max_alive = max(self.max_alive, old)
        return super().__call__(url, body, timeout)


reset()
write_boards([(f"R{cid}", cid, "live", "3") for cid in SMALL])
GJ.fetch_board = _tracked_fetch_board
try:
    slow = SlowFake(SERVED)
    run_jobs(slow, workers=1)
finally:
    GJ.fetch_board = _orig_fetch_board
check("finished boards released", slow.max_alive, 0)
write_boards(BOARDS)

# A board whose count drops mid-fetch ends with what it got.
reset()
write_boards([("A", 10, "live", "120")])
fake4 = FakeGetro({10: (jobs_for(10, 70), 120)})
lines = run_jobs(fake4, workers=2)
state = json.load(open(GJ.STATE_JSON, encoding="utf-8"))
check("count drop: done", (state["10"]["status"], state["10"]["fetched"]),
      ("done", 70))
check("count drop: pages", [b["page"] for _, b in fake4.calls], [0, 1, 2])
check("count drop: final line", lines[-1].startswith("Done. 70 job rows in "),
      True)

# ------------------------------------------------------- getro_fetch_pdl
import shutil                                                   # noqa: E402

import getro_fetch_pdl as GP                                    # noqa: E402

if {os.path.dirname(p) for p in (GP.OUT_JSONL, GP.STATE_JSON,
                                 GP.PDL_STATE)} != {DATA}:
    sys.exit("FAIL — getro_fetch_pdl ignores GETRO_DATA_DIR; refusing to "
             "write test files over its real paths")


class FakePDL:
    """search/jobs filtered by organization.id; org o owns 37 jobs.
    serve_only < count imitates jobs delisted mid-batch."""

    def __init__(self, orgs, per_org=37, serve_only=None, fail_page=None,
                 latency=0.0):
        self.fail_page = fail_page
        self.latency = latency
        self.jobs = [{"id": f"{o}-{i}", "organization": {"id": o}}
                     for o in orgs for i in range(per_org)]
        self.serve_only = serve_only
        self.calls = []
        self.lock = threading.Lock()

    def __call__(self, url, body, timeout):
        with self.lock:
            self.calls.append(dict(body))
        ids = set((body.get("filters") or {}).get("organization.id") or [])
        js = [j for j in self.jobs if not ids or j["organization"]["id"] in ids]
        count = len(js)
        if self.serve_only is not None:
            js = js[:self.serve_only]
        hpp, page = body["hits_per_page"], body["page"]
        if self.latency:
            time.sleep(self.latency)       # real: a page is a network trip
        if hpp > 1 and page == self.fail_page:
            return 422, '{"error":["bad page"]}'
        return 200, json.dumps({"results": {
            "jobs": js[page * hpp:(page + 1) * hpp], "count": count}})


def run_batch(fake, ids, workers):
    if os.path.exists(GP.OUT_JSONL):
        os.remove(GP.OUT_JSONL)
    c = FakeClock()
    GP.CLIENT = GA.Client(transport=fake, clock=c.now, sleep=c.sleep, rate=9)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        got = GP.fetch_batch(ids, workers=workers)
    with open(GP.OUT_JSONL, encoding="utf-8") as f:
        return got, [json.loads(line) for line in f]


ORGS = list(range(1, 9))                       # 8 orgs x 37 = 296 jobs
fake = FakePDL(ORGS)
got, rows = run_batch(fake, ORGS, workers=3)
check("batch every row once: return", got, (296, 296))
check("batch every row once: rows",
      (len(rows), len({r["job"]["id"] for r in rows})), (296, 296))
check("batch board_id", {r["board_id"] for r in rows}, {12896})
check("batch count body hpp", fake.calls[0]["hits_per_page"], 1)
pages = sorted(b["page"] for b in fake.calls if b["hits_per_page"] == 50)
check("batch pages once each", pages, [0, 1, 2, 3, 4, 5])
check("batch hpp", {b["hits_per_page"] for b in fake.calls}, {1, 50})

fake = FakePDL(ORGS, serve_only=260)
got, rows = run_batch(fake, ORGS, workers=3)
check("batch count drop", got, (260, 296))
check("batch count drop rows", len({r["job"]["id"] for r in rows}), 260)

# A batch's finished pages are released once written (a batch runs to 150k+
# rows): same weakref probe as the boards above, per page.
_palive = []
_orig_post = GP.post


def _tracked_post(path, body):
    d = _orig_post(path, body)
    if body.get("hits_per_page") == GA.HPP:
        wl = WL(d["results"]["jobs"])
        d["results"]["jobs"] = wl
        _palive.append(weakref.ref(wl))
    return d


class SlowPDL(FakePDL):
    max_alive = 0

    def __call__(self, url, body, timeout):
        if body["hits_per_page"] == GA.HPP:
            old = sum(1 for r in _palive[:-3] if r() is not None)
            self.max_alive = max(self.max_alive, old)
        return super().__call__(url, body, timeout)


_pages = list(range(1, 28))                    # 999 jobs, 20 pages
GP.post = _tracked_post
try:
    slowp = SlowPDL(_pages, latency=0.01)
    run_batch(slowp, _pages, workers=1)
finally:
    GP.post = _orig_post
check("finished pages released", slowp.max_alive, 0)

# A page that fails for good stops the batch: the queued pages are cancelled,
# not fetched and thrown away (a batch is up to ~3,000 pages).
big = list(range(1, 28))                       # 27 x 37 = 999 jobs, 20 pages
fake = FakePDL(big, fail_page=1, latency=0.02)
c = FakeClock()
GP.CLIENT = GA.Client(transport=fake, clock=c.now, sleep=c.sleep, rate=9)
check("batch page failure raises",
      raises(lambda: GP.fetch_batch(big, workers=1), GA.GetroError), True)
check("batch page failure cancels the rest",
      len([b for b in fake.calls if b["hits_per_page"] == 50]) <= 3, True)

shutil.rmtree(DATA, ignore_errors=True)

# ---------------------------------------------------------------- report
if FAILS:
    print(f"FAIL — {len(FAILS)} check(s)")
    for f in FAILS:
        print("  " + f)
    sys.exit(1)
print("getro_fetch_selftest: all checks pass")
