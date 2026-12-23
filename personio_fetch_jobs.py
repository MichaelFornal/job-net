#!/usr/bin/env python3
"""
personio_fetch_jobs.py — pull every posting from the Personio tenant boards in
personio_candidates.csv.  Fetch doubles as the probe.

  GET https://{slug}.jobs.personio.de/search.json   -> JSON array, whole board
  (.com mirrors the same tenants and is rate-limited; off by default, see
  HOSTS.  Boards a run does not settle carry their last rows, see
  carry_unreached.)

WHY THERE IS NO SEPARATE PROBE STAGE (a deliberate deviation from the
greenhouse/lever four-script shape, following the ashby_fetch_jobs.py
precedent): search.json IS the only public endpoint, so a probe would be a
byte-identical request.  That matters more here than anywhere else in the repo
because Personio rate-limits aggressively — a 20-slug sample returned 11x HTTP
429 against 9x 200.  Probing separately would double the load on the one host
that is already refusing more than half of what we send it.

Payload shape (sampled 567 postings across 8 tenants, 2026-07-27):
  id, name, employment_type, seniority, keywords, description, office,
  offices[], schedule, category, department, subcompany
Note what is absent: any posting date.  As with Rippling, undated rows survive
all_jobs_build.py's cutoff forever, so first-seen dates are frozen in
personio_posted_ledger.json.

Everything is German ("Festanstellung", "Berufserfahren", "Voll- oder
Teilzeit"), which is why personio_build_sheet.py maps the vocabulary and
defaults country to DE — see the note there.

`description` can be multi-KB HTML and nothing downstream reads it, so it is
stripped before the row is written (this volume is 6k+ boards on a disk that
is 93% full).
"""
import csv
import json
import os
import shutil
import sys
import threading
import time
import concurrent.futures as cf
from datetime import datetime, timezone
from urllib.parse import urlparse

import requests

BASE = os.path.dirname(os.path.abspath(__file__))
SMOKE = int(os.environ.get("SMOKE") or 0)
PFX = "smoke_" if SMOKE else ""

CAND_CSV = os.path.join(BASE, PFX + "personio_candidates.csv")
OUT_JSONL = os.path.join(BASE, PFX + "personio_all_jobs.jsonl")
# run_all's rotation moves OUT_JSONL here right before this step runs.
PREV_JSONL = os.path.join(BASE, PFX + "personio_all_jobs.prev.jsonl")
STATE_JSON = os.path.join(BASE, PFX + "personio_fetch_state.json")
LEDGER_JSON = os.path.join(BASE, PFX + "personio_posted_ledger.json")
BOARDS_CSV = os.path.join(BASE, PFX + "personio_job_boards.csv")
# {"run_id": RUN_ALL_RUN_ID, "boards": {slug: fresh rows}} for every board
# this run SETTLED (live/empty/dead), written at the end of main().  run_all's
# row check judges those boards' fresh rows against the SAME boards' rows in
# the .prev when the run id is its own: carry_unreached keeps the whole file
# near 100% however few boards settled, so a whole-file count is blind here.
SETTLED_JSON = os.path.join(BASE, PFX + "personio_settled.json")

# .de ONLY by default since 2026-11-24.  .com is a MIRROR, not a second tenant
# pool: it serves the same board for a .de tenant, 152 of the 160
# *.jobs.personio.com tenants anywhere in the master were live on .de, and the
# 11-15 full sweep -- which tried .com for every slug that 404'd on .de --
# found 0 boards live only on .com.  Since 11-17 both hosts sit behind one
# per-IP request limit (see RPS below), and the ~3k dead slugs' .com retries
# were spending ~30% of it on nothing.  PERSONIO_HOSTS=de,com puts .com back.
HOSTS = tuple(h.strip() for h in
              (os.environ.get("PERSONIO_HOSTS") or "de").split(",")
              if h.strip())
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
      "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36")

# The original note here read "measured 55% HTTP 429 at an unthrottled
# 20-request burst".  Re-measured 2026-07-28 with the redirect check in
# fetch_board(): 78 requests, 24 concurrent, no throttle at all, 30.8 rps ->
# 54x HTTP 200 and 24x HTTP 429, and EVERY ONE of the 429s came from a dead
# tenant redirected to personio.com's marketing site.  Zero live tenants
# refused.  The old figure was measuring dead slugs, not Personio throttling
# us, and it cost the fetcher a 15x slowdown for nothing.  Kept well under the
# measured ceiling anyway; override with PERSONIO_WORKERS / PERSONIO_RPS.
#
# 12 rps -> 2 rps, 2026-11-24: that was true until 11-16.  Since 11-17
# Personio's CloudFront answers 429 ("Error from cloudfront", empty body) once
# one IP has sent ~700 requests inside its window, .de and .com counted
# together.  Measured: a steady 3 rps tripped it at request 706 (235s); the
# 12 rps fetch at ~800.  A block then outlasts minutes, not 30s.  slug_guess
# probes *.jobs.personio.de from the same IP at up to ~2.9 rps during
# discovery, overlapping this step's first ~25 min, so the two share it.
# 2 rps x ~9k boards is ~75 min -- inside the refresh phase's shadow (boards/
# yc/manatal run ~140 min), with PERSONIO_ENV's budget in run_all to match.
WORKERS = int(os.environ.get("PERSONIO_WORKERS") or 4)
RPS = float(os.environ.get("PERSONIO_RPS") or 2.0)
TIMEOUT = 45
TRIES = 6
# Wall-clock budget, added 2026-07-28.  The comment above sized this for the
# ~6,000 boards the old candidate list held; the Wayback slug sweep raised it
# to 8,197, and the overwhelming majority of those are retired tenants whose
# subdomain no longer resolves.  A dead slug is not cheap here: it costs 2
# hosts x TRIES retries with escalating sleeps, so the measured pace was 42
# boards in 3 hours — ~34h for the full list, sitting directly in front of
# run_all's build tail.  Boards not reached stay ABSENT from the state file
# and are retried by the next run.  0 disables the limit.  15 -> 90 with the
# 2 rps pace (2026-11-24); run_all's PERSONIO_ENV states the same number.
BUDGET_MIN = int(os.environ.get("PERSONIO_BUDGET_MIN") or 90)
MIN_FREE_GB = 5
STRIP = ("description", "keywords")

TODAY = datetime.now(timezone.utc).strftime("%Y-%m-%d")

# A 429 pauses every worker PAUSE_S (a block lasts minutes; the old 30s just
# re-tripped it) and widens the interval once per block, up to MAX_INTERVAL.
# REWARD_EVERY clean answers narrow it again, never below 1/RPS -- the old
# widening never decayed, so ~6 early 429s pinned the whole run at 1 rps
# (see the ratchet-throttle note in notion_common._reward).
PAUSE_S = 90
MAX_INTERVAL = 2.0
REWARD_EVERY = 200
BASE_INTERVAL = 1.0 / RPS

_lock = threading.Lock()
_rate_lock = threading.Lock()
_next_t = [0.0]
_interval = [BASE_INTERVAL]
_pause_until = [0.0]
_clean = [0]
_counts = {"live": 0, "empty": 0, "dead": 0, "failed": 0, "r429": 0}
_state = {}
_ledger = {}


def throttle():
    while True:
        with _rate_lock:
            now = time.time()
            if now < _pause_until[0]:
                wait = _pause_until[0] - now
            else:
                wait = _next_t[0] - now
                if wait <= 0:
                    # From the LATER of the slot and now (as yc_fetch_jobs):
                    # after an idle spell or a pause the slot is in the past,
                    # and `max(slot + interval, now)` handed the next request
                    # a slot of `now` too -- two requests fired together.
                    _next_t[0] = max(_next_t[0], now) + _interval[0]
                    return
        time.sleep(min(wait, 5) if wait > 0 else 0)


def slow_down():
    with _rate_lock:
        _counts["r429"] += 1
        _clean[0] = 0
        now = time.time()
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


SETTLED = ("live", "empty", "dead")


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
    """The first half of the FINAL carry pass, added 2026-11-25 (as
    yc_fetch_jobs).  A board that failed exits 1, so run_all retries the
    step over the same state and output.  Strip the rows an earlier attempt
    CARRIED for every board that is now settled (`settled`: the state's
    live/empty/dead boards, whichever attempt settled them) or has fresh
    rows in the file -- left in place, such a board would hold its fresh
    rows AND last generation's.  Carried rows of boards still unsettled
    STAY, and carry_unreached skips those boards (they have rows).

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
    """Board-scoped carry, added 2026-11-24.  Copy into `out` every row of
    the previous generation whose board this run did NOT settle (never
    reached before the budget, or failed) and that has no row in the output
    yet (`have`).  Settled boards are this run's word: live/empty replace
    the old rows, dead drops them.  `have` is what keeps a run_all retry
    after a crash, or a standalone resume over an un-rotated file, from
    writing a board's rows twice.

    Without it a partial run was all-or-nothing: below run_all's 60% row
    floor the whole family fell back to .prev (frozen from 11-15 to 11-24),
    above it the unreached boards' rows simply vanished (10-19: a third of
    the boards).

    A carried row keeps the seen_on it already had, else the .prev file's
    date -- never today -- so all_jobs_build's window still ages out a board
    nobody has re-listed.  -> (rows, boards)."""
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


def fetch_board(slug):
    """-> (status, tld, jobs).  Tries .de then .com; the first host that
    answers 200 wins and is remembered in the state so later runs skip the
    other one."""
    s = requests.Session()
    s.headers.update({"User-Agent": UA, "Accept": "application/json"})
    known = (_state.get(slug) or {}).get("tld")
    order = (known,) if known else HOSTS
    last = ""
    try:
        for tld in order:
            host = "%s.jobs.personio.%s" % (slug, tld)
            url = "https://%s/search.json" % host
            for attempt in range(TRIES):
                throttle()
                try:
                    r = s.get(url, timeout=TIMEOUT)
                    # A RETIRED tenant does not 404.  *.jobs.personio.{de,com}
                    # is a wildcard DNS record, so the name always resolves and
                    # the edge answers 307 -> https://personio.com — the
                    # marketing site, which rate-limits bots and returns 429.
                    # Read naively that looks exactly like "Personio is
                    # throttling us": the old code called slow_down() (a 30s
                    # GLOBAL pause plus a permanent 1.5x interval penalty) six
                    # times per host, twice per slug, then gave up with
                    # "failed" so the slug was retried forever on later runs.
                    # Measured cost: 45 boards in 13 minutes, i.e. ~68h for the
                    # 8.2k list, nearly all of it self-inflicted.  The
                    # redirect OFF the tenant host is the real death signal, so
                    # it is checked before any status code.
                    if r.history and urlparse(r.url).hostname != host:
                        reward()
                        last = "redirected off tenant host"
                        break                      # try the next tld
                    if r.status_code in (404, 410):
                        reward()
                        last = "404"
                        break                      # try the next tld
                    if r.status_code in (429, 418, 403):
                        slow_down()
                        last = "HTTP %d" % r.status_code
                    elif r.status_code == 200:
                        reward()
                        ctype = (r.headers.get("content-type") or "").lower()
                        if "json" not in ctype:
                            last = "non-json ctype"
                            break
                        try:
                            arr = r.json()
                        except ValueError:
                            last = "bad-json"
                        else:
                            if not isinstance(arr, list):
                                last = "not-a-list"
                                break
                            out = []
                            for j in arr:
                                if not isinstance(j, dict):
                                    continue
                                out.append({k: v for k, v in j.items()
                                            if k not in STRIP})
                            return ("live" if out else "empty"), tld, out
                    else:
                        last = "HTTP %d" % r.status_code
                except requests.RequestException as e:
                    last = type(e).__name__
                time.sleep(2 * (attempt + 1))
    finally:
        s.close()
    if last in ("404", "non-json ctype", "not-a-list",
                "redirected off tenant host"):
        return "dead", "", []
    raise RuntimeError("%s failed: %s" % (slug, last))


def main():
    if not os.path.exists(CAND_CSV):
        raise SystemExit("missing %s — run personio_discover_boards.py"
                         % CAND_CSV)
    free_gb = shutil.disk_usage(BASE).free / 1e9
    if free_gb < MIN_FREE_GB:
        raise SystemExit("only %.1f GB free — refusing to start" % free_gb)

    global _state, _ledger
    _state = load_json(STATE_JSON, {})
    _ledger = load_json(LEDGER_JSON, {})

    with open(CAND_CSV, newline="", encoding="utf-8") as f:
        cands = list(csv.DictReader(f))
    todo = [c for c in cands
            if (_state.get(c["slug"]) or {}).get("status")
            not in ("live", "empty", "dead")]
    already = len(cands) - len(todo)
    # Shuffled, not CSV (alphabetical) order, 2026-11-10: when the budget
    # falls short, the boards it misses should differ run to run instead of
    # always being the "ve..."-"z..." tail.  SMOKE keeps its deterministic
    # stride below.
    if not SMOKE:
        import random
        random.shuffle(todo)
    if SMOKE and len(todo) > SMOKE:
        step = max(1, len(todo) // SMOKE)
        todo = todo[::step][:SMOKE]
        print("SMOKE MODE: %d of %d unsettled boards, artifacts prefixed '%s'"
              % (len(todo), len(cands) - already, PFX), flush=True)
    print("%d candidates, %d settled, %d to fetch"
          % (len(cands), already, len(todo)), flush=True)

    total = ndone = 0
    t0 = time.time()
    stopped_early = False
    deadline = time.time() + BUDGET_MIN * 60 if BUDGET_MIN else None
    with open(OUT_JSONL, "a", encoding="utf-8") as out:
        with cf.ThreadPoolExecutor(max_workers=WORKERS) as ex:
            futs = {ex.submit(fetch_board, c["slug"]): c for c in todo}
            for fut in cf.as_completed(futs):
                if deadline and time.time() > deadline:
                    stopped_early = True
                    for f in futs:
                        f.cancel()
                    break
                c = futs[fut]
                slug = c["slug"]
                try:
                    status, tld, jobs = fut.result()
                except Exception as e:              # noqa: BLE001
                    with _lock:
                        _state[slug] = {"status": "failed",
                                        "error": str(e)[:120]}
                        _counts["failed"] += 1
                        ndone += 1
                        save_json(STATE_JSON, _state)
                    continue
                with _lock:
                    _counts[status] += 1
                    for j in jobs:
                        jid = str(j.get("id") or "")
                        if jid and jid not in _ledger:
                            _ledger[jid] = {"first_seen": TODAY}
                        out.write(json.dumps({
                            "slug": slug, "tld": tld,
                            "board_url": "https://%s.jobs.personio.%s"
                                         % (slug, tld),
                            "job": j,
                        }, ensure_ascii=False) + "\n")
                    out.flush()
                    total += len(jobs)
                    _state[slug] = {"status": status, "tld": tld,
                                    "fetched": len(jobs), "fetched_at": TODAY}
                    ndone += 1
                    save_json(STATE_JSON, _state)
                    if ndone % 100 == 0:
                        save_json(LEDGER_JSON, _ledger)
                        el = time.time() - t0
                        eta = el / ndone * (len(todo) - ndone) / 60
                        print("  %d/%d | live %d empty %d dead %d fail %d "
                              "| %d jobs | eta %.0fm"
                              % (ndone, len(todo), _counts["live"],
                                 _counts["empty"], _counts["dead"],
                                 _counts["failed"], total, eta), flush=True)
    # The FINAL carry pass, after the pool has drained.  A kill before it
    # leaves the file as the last complete attempt wrote it plus this
    # attempt's fresh rows (drop_carried).  1) settled boards lose any rows
    # an earlier attempt carried; 2) a board whose future was cancelled,
    # failed or finished after the deadline is absent from _state or not
    # settled, so it carries -- unless it already has rows.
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
    # The state is this run's: run_all's rotation deletes it, and a
    # supervised retry or --resume keeps the same run id.
    settled = {s: int(v.get("fetched") or 0) for s, v in _state.items()
               if v.get("status") in SETTLED}
    save_json(SETTLED_JSON, {"run_id": os.environ.get("RUN_ALL_RUN_ID"),
                             "boards": settled})
    print("  fresh=%d carried=%d: %d boards settled this run (%s)"
          % (sum(settled.values()), c_rows, len(settled),
             os.path.basename(SETTLED_JSON)), flush=True)

    boards = [(s, v) for s, v in _state.items()
              if v.get("status") in ("live", "empty")]
    with open(BOARDS_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["slug", "board_url", "n_jobs", "status"])
        for s, v in sorted(boards):
            w.writerow([s, "https://%s.jobs.personio.%s" % (s, v.get("tld")
                                                            or "de"),
                        v.get("fetched", 0), v.get("status")])
    if _counts["r429"]:
        print("  rate-limit backoffs: %d" % _counts["r429"], flush=True)
    print("\nDone. %d job rows in %s; %d boards failed%s"
          % (total, OUT_JSONL, _counts["failed"],
             " (re-run to retry)" if _counts["failed"] else ""), flush=True)
    if stopped_early:
        # Exit 0 so run_all's supervisor proceeds to the build rather than
        # relaunching into the same budget 40 times over.
        #
        # NOT "N still pending for the next run" (2026-11-25): under run_all
        # the next run's rotation deletes the state file, so nothing here is
        # pending -- the next run shuffles a NEW queue of every board, and
        # the boards this one missed keep their carried rows meanwhile.  A
        # standalone re-run (no RUN_ALL_RUN_ID) does resume from the state.
        print("BUDGET REACHED after %dmin: %d/%d boards reached; the other "
              "%d were not (their last-generation rows, if any, are carried)"
              " -- %s.  Raise or remove with PERSONIO_BUDGET_MIN=<n> "
              "(0 = no limit)."
              % (BUDGET_MIN, ndone, len(todo), len(todo) - ndone,
                 "next run restarts from a new queue"
                 if os.environ.get("RUN_ALL_RUN_ID") else
                 "a standalone re-run resumes them from "
                 + os.path.basename(STATE_JSON)), flush=True)
        raise SystemExit(0)
    raise SystemExit(1 if _counts["failed"] else 0)


if __name__ == "__main__":
    sys.exit(main())
