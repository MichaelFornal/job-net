#!/usr/bin/env python3
"""
yc_fetch_jobs.py — pull Work at a Startup postings from the public YC company
pages.  Fetch doubles as the probe.

  GET https://www.ycombinator.com/companies/{slug}/jobs
      Accept: text/html          <-- LOAD-BEARING

`Accept: application/json` returns HTTP 404 {"message":"Not found"} on the
exact same URL.  With text/html the page carries the complete job list inline
in an Inertia.js data-page attribute; no login (props.signedIn is false).

WHY NO SEPARATE PROBE STAGE (following ashby_fetch_jobs.py): the page that
answers "is this board alive" is the same 114-240 KB page that carries the
jobs, so probing separately would download ~170 MB twice for no new
information.

Statuses:
  live    props.jobPostings present (possibly empty)
  dead    404 — normal for a slug that is not a WaaS company
  nodata  200, page parsed, but no props.jobPostings.  Distinct from live/dead
          on purpose: it is the signature of an Inertia schema change, and it
          is re-tried next run.  If it exceeds NODATA_TRIP of the 200s the run
          fails loudly rather than quietly writing zero jobs everywhere.

POSTED DATES — the subtle part.  `createdAt` is a Rails
`time_ago_in_words` string ("5 days", "about 2 months", "over 1 year"), i.e.
relative to fetch time, not a date.  Converting it on every run would make the
same posting drift a month older each month; all_jobs_build.merge() keeps the
EARLIEST posted, so rows would march backwards until they fell off the
POSTED_SINCE cutoff and vanished while still live.  So the computed date is
frozen in yc_posted_ledger.json the first time a posting id is seen and reused
verbatim forever after.

THROTTLING, QUEUE, BUDGET, CARRY (2026-11-25, spec s5.E).  Since ~11-15 YC
rate-limits us: the fetch went from ~427 s to ~8,500 s (logs/run_all_history)
because a 429 paused every worker 20 s and `min(_interval * 1.5, 0.5)` could
never slow below 2 rps, so it burst -> 429 -> pause in a loop -- and the 429s
were counted but never printed.  Now, as personio_fetch_jobs does:
  * a 429 block pauses PAUSE_S and widens the interval ONCE (slow_down),
    up to MAX_INTERVAL; REWARD_EVERY clean answers (200/404) narrow it one
    step, never below 1/RPS (reward).  The "Done." line ends r429=<n>.
  * yc_board_ledger.json {slug: last fetched, UTC ISO} is DURABLE: run_all
    rotates (deletes) yc_fetch_state.json each run, never this, so the queue
    runs never-fetched boards first, then the oldest-fetched.
  * YC_BUDGET_MIN (default 45) stops SUBMITTING boards; the ones in flight
    drain and are written.  Boards the run did not settle (never reached,
    failed, nodata) CARRY their rows from yc_all_jobs.prev.jsonl with their
    seen_on (carry_unreached), and yc_settled.json tells run_all's row check
    which boards this run settled, so it can judge those per board.
The data barely moves (42 new / 42 gone of 6,424 rows over three days), so a
budget-bounded oldest-first pass that refreshes part of the list each night
loses little, and the ledger guarantees every board's turn comes round.
"""
import csv
import html
import json
import os
import re
import shutil
import sys
import threading
import time
import concurrent.futures as cf
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser

import requests

BASE = os.path.dirname(os.path.abspath(__file__))
SMOKE = int(os.environ.get("SMOKE") or 0)
PFX = "smoke_" if SMOKE else ""

CAND_CSV = os.path.join(BASE, PFX + "yc_candidates.csv")
OUT_JSONL = os.path.join(BASE, PFX + "yc_all_jobs.jsonl")
# run_all's rotation moves OUT_JSONL here right before this step runs.
PREV_JSONL = os.path.join(BASE, PFX + "yc_all_jobs.prev.jsonl")
STATE_JSON = os.path.join(BASE, PFX + "yc_fetch_state.json")
LEDGER_JSON = os.path.join(BASE, PFX + "yc_posted_ledger.json")
BOARDS_CSV = os.path.join(BASE, PFX + "yc_job_boards.csv")
# {slug: last fetched, "YYYY-MM-DDTHH:MM:SSZ"} for every board that answered
# live or dead.  Durable: NOT in run_all's rotation (which deletes
# STATE_JSON every run), so it is what orders the queue oldest-first.
BOARD_LEDGER_JSON = os.path.join(BASE, PFX + "yc_board_ledger.json")
# {"run_id": RUN_ALL_RUN_ID, "boards": {slug: fresh rows}} for every board
# this run SETTLED (live/dead), written at the end of main().  run_all's row
# check reads <family>_settled.json (family "yc") and, when the run id is
# its own, judges those boards' fresh rows against the SAME boards' rows in
# the .prev: the carry keeps the whole file near 100% however few boards
# were reached, so a whole-file count is blind here.
SETTLED_JSON = os.path.join(BASE, PFX + "yc_settled.json")

URL = "https://www.ycombinator.com/companies/%s/jobs"
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
      "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36")

WORKERS = 8
RPS = 4.0
TIMEOUT = 90
TRIES = 6
MIN_FREE_GB = 5
NODATA_TRIP = 0.20
# Multi-KB prose and a signed S3 URL that changes every fetch; nothing
# downstream reads them and they would bloat the JSONL.
STRIP_JOB = ("companyLogoUrl", "hiringManager", "skills", "minSchoolYear",
             "askUs", "isIncomplete", "companyOneLiner")
KEEP_COMPANY = ("id", "slug", "name", "batch_name", "one_liner", "website",
                "team_size", "location", "country", "tags")

# Wall-clock budget in minutes: stop SUBMITTING boards after it (in-flight
# ones drain and are written; a board still retrying gives up).  45 against
# a measured 427 s unthrottled pass and ~8,500 s throttled; run_all's yc row
# states the same number (YC_ENV) and ceilings the step at budget + grace.
# 0 disables the limit.
BUDGET_MIN = float(os.environ.get("YC_BUDGET_MIN") or 45)

# A 429 (or 403/418) pauses every worker PAUSE_S and widens the interval once
# per block, up to MAX_INTERVAL; REWARD_EVERY clean answers narrow it one
# step, never below BASE_INTERVAL.  The old code paused 20 s and capped the
# widening at 0.5 s (2 rps) -- it could never slow down far enough, so it
# re-tripped the limit all night (see the ratchet-throttle note in
# notion_common._reward for why the widening must also decay).
PAUSE_S = 75
MAX_INTERVAL = 8.0
REWARD_EVERY = 100
BASE_INTERVAL = 1.0 / RPS

TODAY = datetime.now(timezone.utc)
TODAY_S = TODAY.strftime("%Y-%m-%d")

# Indirection for yc_selftest.py (a fake clock and transport); nothing else
# replaces them.
_clock = time.time
_sleep = time.sleep

_lock = threading.Lock()
_rate_lock = threading.Lock()
_next_t = [0.0]
_interval = [BASE_INTERVAL]
_pause_until = [0.0]
_clean = [0]
_deadline = [None]          # _clock() time the budget ends; None = no budget
_counts = {"live": 0, "dead": 0, "nodata": 0, "failed": 0, "r429": 0}
_state = {}
_ledger = {}
_boards = {}                # BOARD_LEDGER_JSON
SETTLED = ("live", "dead")

DATA_PAGE_RE = re.compile(r'data-page="(.*?)"', re.S)
# Rails distance_of_time_in_words output.
AGO_RE = re.compile(r"^(?:(about|over|almost|less than)\s+)?"
                    r"(a|an|\d+)\s+"
                    r"(second|minute|hour|day|week|month|year)s?$")


def ago_days(text):
    """Rails relative phrase -> whole days, or None.

    Bucket midpoints, because Rails already rounded: 'about 1 month' covers
    30-45 days, 'about 2 months' covers 45-60, and so on.
    """
    if not text:
        return None
    t = str(text).strip().lower()
    m = AGO_RE.match(t)
    if not m:
        return None
    qual, num, unit = m.group(1), m.group(2), m.group(3)
    n = 1 if num in ("a", "an") else int(num)
    if unit in ("second", "minute", "hour"):
        return 0
    if unit == "day":
        return n
    if unit == "week":
        return n * 7
    if unit == "month":
        if qual == "about":
            return 37 if n == 1 else 52 if n == 2 else int(round(n * 30.44))
        return int(round(n * 30.44))
    # years
    if n == 1:
        if qual == "over":
            return 548
        if qual == "almost":
            return 305
        return 410                      # "about 1 year" / "1 year"
    if qual == "almost":
        return n * 365 - 60
    if qual == "over":
        return n * 365 + 180
    return n * 365


def posted_from(created_raw):
    d = ago_days(created_raw)
    if d is None:
        return "", "first_seen"
    return (TODAY - timedelta(days=d)).strftime("%Y-%m-%d"), "relative"


class _PageAttr(HTMLParser):
    def __init__(self):
        HTMLParser.__init__(self, convert_charrefs=True)
        self.raw = []

    def handle_starttag(self, tag, attrs):
        for k, v in attrs:
            if k == "data-page" and v:
                self.raw.append(v)


def extract_props(text):
    """-> the Inertia props dict, or None.

    Regex is safe here and the invariant is checkable: Inertia serialises the
    payload into an HTML attribute, so every quote inside the JSON is &quot;
    and a non-greedy match cannot terminate early.  Every data-page attribute
    is tried rather than assuming the first one is the Inertia root.
    """
    for m in DATA_PAGE_RE.finditer(text):
        try:
            d = json.loads(html.unescape(m.group(1)))
        except ValueError:
            continue
        if isinstance(d, dict) and isinstance(d.get("props"), dict):
            return d["props"]
    p = _PageAttr()                      # lenient fallback
    try:
        p.feed(text)
    except Exception:                    # noqa: BLE001 — malformed markup
        return None
    for raw in p.raw:
        try:
            d = json.loads(raw)
        except ValueError:
            continue
        if isinstance(d, dict) and isinstance(d.get("props"), dict):
            return d["props"]
    return None


def throttle():
    while True:
        with _rate_lock:
            now = _clock()
            if now < _pause_until[0]:
                wait = _pause_until[0] - now
            else:
                wait = _next_t[0] - now
                if wait <= 0:
                    # From the LATER of the slot and now: after an idle spell
                    # or a pause the slot is in the past, and `max(slot +
                    # interval, now)` handed the next request a slot of `now`
                    # too -- two requests fired together.
                    _next_t[0] = max(_next_t[0], now) + _interval[0]
                    return
        _sleep(min(wait, 5) if wait > 0 else 0)


def slow_down():
    """A 429/403/418.  Every one is counted; only the first of a block (no
    pause active) starts a PAUSE_S pause and widens the interval -- the
    other workers' 429s from the same block must not compound it."""
    with _rate_lock:
        _counts["r429"] += 1
        _clean[0] = 0
        now = _clock()
        if now < _pause_until[0]:
            return          # another worker's 429 from the same block
        _pause_until[0] = now + PAUSE_S
        _interval[0] = min(_interval[0] * 1.5, MAX_INTERVAL)


def reward():
    """One clean answer (200/404).  Every REWARD_EVERY of them wins back one
    widening step."""
    with _rate_lock:
        _clean[0] += 1
        if _clean[0] >= REWARD_EVERY:
            _clean[0] = 0
            _interval[0] = max(BASE_INTERVAL, _interval[0] / 1.5)


def past_budget():
    return _deadline[0] is not None and _clock() > _deadline[0]


def utc_iso(t=None):
    return datetime.fromtimestamp(_clock() if t is None else t,
                                  timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def queue_order(cands, ledger):
    """Never-fetched boards first (in candidate order), then the oldest
    last-fetched.  A malformed ledger value counts as never fetched."""
    def key(c):
        v = ledger.get(c["slug"])
        return v if isinstance(v, str) else ""
    return sorted(cands, key=key)


def run_queue(todo, fetch, workers, deadline, on_result):
    """Submit boards in queue order, at most `workers` in flight, and stop
    SUBMITTING once `deadline` (a _clock() time; None = none) has passed.
    Boards already in flight drain and go to on_result(cand, future) like
    any other -- nothing submitted is thrown away.  Called on this thread
    only.  -> (submitted, stopped_early: some boards were never
    submitted)."""
    it = iter(todo)
    inflight = {}
    submitted, stopped = 0, False
    with cf.ThreadPoolExecutor(max_workers=workers) as ex:
        def fill():
            nonlocal submitted, stopped
            while not stopped and len(inflight) < workers:
                c = next(it, None)
                if c is None:
                    return
                if deadline is not None and _clock() > deadline:
                    stopped = True
                    return
                inflight[ex.submit(fetch, c["slug"])] = c
                submitted += 1
        fill()
        while inflight:
            done, _ = cf.wait(list(inflight),
                              return_when=cf.FIRST_COMPLETED)
            for fut in done:
                on_result(inflight.pop(fut), fut)
            fill()
    return submitted, stopped


def slugs_in(path):
    """Every board slug that already has a row in the JSONL at `path`."""
    have = set()
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                if isinstance(rec, dict) and rec.get("slug"):
                    have.add(rec["slug"])
    return have


def _records(path):
    """(raw line, dict record or None) for every line of the JSONL."""
    with open(path, encoding="utf-8") as f:
        for line in f:
            try:
                rec = json.loads(line)
            except ValueError:
                rec = None
            yield line, (rec if isinstance(rec, dict) else None)


def drop_carried(path, settled=()):
    """The first half of the FINAL carry pass (run_all retries the step when
    a board failed; a standalone re-run resumes).  Strip the rows an earlier
    attempt CARRIED for every board that is now settled (`settled`: the
    state's live/dead boards, whichever attempt settled them) or has fresh
    rows in the file -- they are replaced by this run's word; left in place,
    such a board would hold its fresh rows AND last generation's.  Carried
    rows of boards still unsettled STAY, and carry_unreached skips those
    boards (they have rows).

    Final-review fix 2026-11-25: this used to run at the START of main(),
    so a retry killed before its own carry left the file without attempt
    1's carried rows.  Now the file is always "last complete attempt + new
    fresh rows".  Atomic.  -> rows dropped."""
    if not os.path.exists(path):
        return 0
    replaced = set(settled)
    for _, rec in _records(path):
        if rec and rec.get("slug") and rec.get("carried") is not True:
            replaced.add(rec["slug"])
    tmp, dropped = path + ".tmp", 0
    with open(tmp, "w", encoding="utf-8") as g:
        for line, rec in _records(path):
            if rec and rec.get("carried") is True \
                    and rec.get("slug") in replaced:
                dropped += 1
                continue
            g.write(line)
    if dropped:
        os.replace(tmp, path)
    else:
        os.remove(tmp)
    return dropped


def carry_unreached(prev_path, out, state, have=frozenset()):
    """Board-scoped carry (personio_fetch_jobs.carry_unreached, yc rows:
    same "slug" board key).  Copy into `out` every row of the previous
    generation whose board this run did NOT settle -- never reached before
    the budget, failed, or nodata (a 200 without jobPostings says nothing
    about the board's jobs) -- and that has no row in the output yet
    (`have`).  Settled boards are this run's word: live replaces the old
    rows, dead drops them.

    A carried row keeps the seen_on it already had, else the .prev file's
    date -- never today -- so a board nobody re-lists still ages out.
    -> (rows, boards)."""
    if not os.path.exists(prev_path):
        return 0, 0
    prev_seen = datetime.fromtimestamp(
        os.path.getmtime(prev_path)).strftime("%Y-%m-%d")
    rows, boards = 0, set()
    with open(prev_path, encoding="utf-8") as f:
        for line in f:
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            slug = rec.get("slug") if isinstance(rec, dict) else None
            if not slug or slug in have \
                    or (state.get(slug) or {}).get("status") in SETTLED:
                continue
            rec["seen_on"] = rec.get("seen_on") or prev_seen
            rec["carried"] = True
            out.write(json.dumps(rec, ensure_ascii=False) + "\n")
            rows += 1
            boards.add(slug)
    return rows, len(boards)


def load_json(path, default):
    if os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except (OSError, json.JSONDecodeError):
            return default
    return default


def save_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f)
    os.replace(tmp, path)


def new_session():
    return requests.Session()


def fetch_board(slug):
    s = new_session()
    s.headers.update({"User-Agent": UA, "Accept": "text/html"})
    last = ""
    try:
        for attempt in range(TRIES):
            throttle()
            try:
                r = s.get(URL % slug, timeout=TIMEOUT)
                if r.status_code == 404:
                    reward()
                    return "dead", [], {}
                if r.status_code in (429, 418, 403):
                    slow_down()
                    last = "HTTP %d" % r.status_code
                elif r.status_code == 200:
                    reward()
                    props = extract_props(r.text)
                    if props is None or "jobPostings" not in props:
                        return "nodata", [], {}
                    jobs = props.get("jobPostings") or []
                    comp = props.get("company") or {}
                    comp = {k: comp.get(k) for k in KEEP_COMPANY
                            if k in comp}
                    out = []
                    for j in jobs:
                        if isinstance(j, dict):
                            out.append({k: v for k, v in j.items()
                                        if k not in STRIP_JOB})
                    return "live", out, comp
                else:
                    last = "HTTP %d" % r.status_code
            except requests.RequestException as e:
                last = type(e).__name__
            if past_budget():
                # Bounds the drain: a board still retrying when the budget
                # ends gives up now (and carries) instead of sitting out
                # more pauses.
                raise RuntimeError("%s gave up at the budget after %d "
                                   "tries: %s" % (slug, attempt + 1, last))
            _sleep(2 * (attempt + 1))
    finally:
        s.close()
    raise RuntimeError("%s failed after %d tries: %s" % (slug, TRIES, last))


def main():
    if not os.path.exists(CAND_CSV):
        raise SystemExit("missing %s — run yc_discover_boards.py" % CAND_CSV)
    free_gb = shutil.disk_usage(BASE).free / 1e9
    if free_gb < MIN_FREE_GB:
        raise SystemExit("only %.1f GB free — refusing to start" % free_gb)

    global _state, _ledger, _boards
    _state = load_json(STATE_JSON, {})
    _ledger = load_json(LEDGER_JSON, {})
    _boards = load_json(BOARD_LEDGER_JSON, {})
    if not isinstance(_boards, dict):
        _boards = {}

    with open(CAND_CSV, newline="", encoding="utf-8") as f:
        cands = list(csv.DictReader(f))
    todo = [c for c in cands
            if (_state.get(c["slug"]) or {}).get("status") not in SETTLED]
    already = len(cands) - len(todo)
    todo = queue_order(todo, _boards)
    if SMOKE and len(todo) > SMOKE:
        step = max(1, len(todo) // SMOKE)
        todo = todo[::step][:SMOKE]
        print("SMOKE MODE: %d of %d unsettled boards, artifacts prefixed '%s'"
              % (len(todo), len(cands) - already, PFX), flush=True)
    never = sum(1 for c in todo if not isinstance(_boards.get(c["slug"]),
                                                  str))
    oldest = next((_boards[c["slug"]] for c in todo
                   if isinstance(_boards.get(c["slug"]), str)), None)
    print("%d candidates, %d settled, %d to fetch (oldest first: %d never "
          "fetched%s)" % (len(cands), already, len(todo), never,
                          ", then from %s" % oldest if oldest else ""),
          flush=True)

    total = ndone = 0
    t0 = _clock()
    _deadline[0] = t0 + BUDGET_MIN * 60 if BUDGET_MIN > 0 else None
    out = open(OUT_JSONL, "a", encoding="utf-8")

    def handle(c, fut):
        """One finished board (run_queue calls it on this thread)."""
        nonlocal total, ndone
        slug = c["slug"]
        try:
            status, jobs, comp = fut.result()
        except Exception as e:              # noqa: BLE001
            with _lock:
                _state[slug] = {"status": "failed", "error": str(e)[:120]}
                _counts["failed"] += 1
                ndone += 1
                save_json(STATE_JSON, _state)
            return
        with _lock:
            _counts[status] += 1
            for j in jobs:
                jid = str(j.get("id") or "")
                if jid and jid not in _ledger:
                    posted, prec = posted_from(j.get("createdAt"))
                    _ledger[jid] = {
                        "posted": posted or TODAY_S,
                        "precision": prec,
                        "created_raw": j.get("createdAt") or "",
                        "first_seen": TODAY_S,
                    }
                out.write(json.dumps({
                    "slug": slug,
                    "company": c.get("company") or slug,
                    "board_url": URL % slug,
                    "yc": comp,
                    "job": j,
                }, ensure_ascii=False) + "\n")
            out.flush()
            total += len(jobs)
            _state[slug] = {"status": status, "fetched": len(jobs),
                            "fetched_at": TODAY_S}
            if status in SETTLED:
                _boards[slug] = utc_iso()
            ndone += 1
            save_json(STATE_JSON, _state)
            if ndone % 200 == 0:
                save_json(LEDGER_JSON, _ledger)
                save_json(BOARD_LEDGER_JSON, _boards)
                el = _clock() - t0
                eta = el / ndone * (len(todo) - ndone) / 60
                print("  %d/%d boards | %d jobs | r429 %d | interval %.2fs "
                      "| eta %.0fm" % (ndone, len(todo), total,
                                       _counts["r429"], _interval[0], eta),
                      flush=True)

    with out:
        _, stopped_early = run_queue(todo, fetch_board, WORKERS,
                                     _deadline[0], handle)
    # The FINAL carry pass, after the pool has drained.  A kill before it
    # leaves the file as the last complete attempt wrote it plus this
    # attempt's fresh rows (drop_carried).  1) settled boards lose any rows
    # an earlier attempt carried; 2) a board never submitted, failed or
    # nodata is not settled, so it carries -- unless it already has rows.
    dropped = drop_carried(OUT_JSONL, {s for s, v in _state.items()
                                       if v.get("status") in SETTLED})
    if dropped:
        print("  dropped %d rows an earlier attempt carried (their boards "
              "are settled now)" % dropped, flush=True)
    with open(OUT_JSONL, "a", encoding="utf-8") as out:
        c_rows, c_boards = carry_unreached(PREV_JSONL, out, _state,
                                           slugs_in(OUT_JSONL))
    if c_rows:
        print("  carried %d rows from %d boards this run did not settle "
              "(previous generation, seen_on kept)" % (c_rows, c_boards),
              flush=True)
    save_json(LEDGER_JSON, _ledger)
    save_json(BOARD_LEDGER_JSON, _boards)
    # The state is this run's: run_all's rotation deletes it, and a
    # supervised retry or --resume keeps the same run id.
    settled = {s: int(v.get("fetched") or 0) for s, v in _state.items()
               if v.get("status") in SETTLED}
    save_json(SETTLED_JSON, {"run_id": os.environ.get("RUN_ALL_RUN_ID"),
                             "boards": settled})

    with open(BOARDS_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["slug", "board_url", "n_jobs", "status"])
        for s, v in sorted(_state.items()):
            if v.get("status") == "live":
                w.writerow([s, URL % s, v.get("fetched", 0), v["status"]])

    print("\nlive %d  dead %d  nodata %d  failed %d  jobs %d"
          % (_counts["live"], _counts["dead"], _counts["nodata"],
             _counts["failed"], total), flush=True)
    print("  fresh=%d carried=%d: %d boards settled this run (%s)"
          % (sum(settled.values()), c_rows, len(settled),
             os.path.basename(SETTLED_JSON)), flush=True)
    # run_all records the LAST line.  A full pass ends on this one: its
    # PARTIAL_BOARDS regex matches the "Done. N job rows in X; K boards
    # failed" head (r429 is appended).  A budget stop ends on BUDGET REACHED
    # below (as personio does), which run_all's summary flags `capped`; it
    # exits 0, so PARTIAL_BOARDS is never asked of it.
    print("Done. %d job rows in %s; %d boards failed%s; r429=%d"
          % (total, OUT_JSONL, _counts["failed"],
             " (re-run to retry)" if _counts["failed"] else "",
             _counts["r429"]), flush=True)
    if stopped_early:
        # Not "pending for the next run" in the state's sense: run_all's
        # rotation deletes the state.  The board ledger is what puts the
        # boards this run missed at the head of the next run's queue.
        print("BUDGET REACHED after %gmin: %d/%d boards reached; the other "
              "%d were not (their last-generation rows, if any, are "
              "carried) -- the next run starts with them (oldest-first "
              "queue, %s).  Raise or remove with YC_BUDGET_MIN=<n> "
              "(0 = no limit)."
              % (BUDGET_MIN, ndone, len(todo), len(todo) - ndone,
                 os.path.basename(BOARD_LEDGER_JSON)), flush=True)

    seen200 = _counts["live"] + _counts["nodata"]
    if seen200 and _counts["nodata"] / seen200 > NODATA_TRIP:
        raise SystemExit(
            "YC payload schema changed — %d of %d HTTP 200 responses had no "
            "props.jobPostings" % (_counts["nodata"], seen200))
    if stopped_early:
        # Exit 0 so run_all's supervisor proceeds to the row check rather
        # than relaunching into the same budget.
        raise SystemExit(0)
    raise SystemExit(1 if _counts["failed"] else 0)


if __name__ == "__main__":
    sys.exit(main())
