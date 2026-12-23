#!/usr/bin/env python3
"""
paylocity_discover_boards.py — enumerate Paylocity job boards through the
vendor's own legacy integer route.

WHY THIS EXISTS
    Paylocity is the largest un-piped ATS in the corpus and it cannot be
    discovered the way every other family is.  host_census_2026-09-15.csv ranks
    it first among un-piped platforms by board count: 1,440 boards and 16,189
    rows, every one of which arrived through getro -- i.e. we only ever saw a
    Paylocity board that happened to sit on a VC job board.  There is no
    paylocity_candidates.csv and no tenants/paylocity.csv; the family has never
    had an inventory.

    A crawl cannot fix that.  A Paylocity board is keyed by a v4 UUID:

        recruiting.paylocity.com/recruiting/jobs/All/<uuid>/<Company-Name>

    128 bits is not an id space you sweep, and the posting URLs that DO appear
    in the corpus are useless for discovery -- 15,081 of the 16,189 are
    /Recruiting/Jobs/Details/<numeric id> and 1,097 are /Recruiting/Jobs/apply/,
    neither of which carries a tenant.  Exactly ONE row in the whole
    5,693,239-row master uses the tenant-bearing /All/<uuid>/ form.

THE ROUTE
    The vendor kept a legacy route on the customer's small sequential company
    id.  A GET with redirects disabled:

        /recruiting/jobs/List/<int>   302 -> /Recruiting/Jobs/All/<uuid>   (customer)
                                      302 -> /Recruiting/jobs/JobNotFound  (everyone else)

    So the vendor collapses its own 128-bit keyspace into a small integer sweep
    and hands you the primary key.  Measured 2026-09-15/16:

        ids below 7,700   7 of 9 sampled resolved to a board UUID
        ids at or above   0 of 5 sampled -- every one JobNotFound

    The boundary is clean, so the sweep is ~7,700 requests, not 60,000.

TWO GATES, BOTH LOAD-BEARING
    1. The 302-to-UUID is NOT proof of a board.  84 of 158 UUIDs in the
       measured sample bounce to JobNotFound when actually fetched.  Gate on
       the board page's <title>.
    2. The board page renders through React, so it carries no <a> links to
       individual jobs -- but the JOBS THEMSELVES ARE IN IT, as an inline JSON
       blob:  "Jobs":[{"JobId":...,"JobTitle":...,"LocationName":...,
       "IsRemote":...,"PublishedDate":...,"Description":...}].
       I first concluded this needed an XHR endpoint because a regex for
       /Recruiting/Jobs/Details/<id> links found none; that was wrong, and the
       correction matters -- the fetcher is ONE request per board, and
       PublishedDate is a real employer-supplied date, which only ~19% of the
       corpus carries.  Counting jobs still does not belong in the discoverer,
       but the reason is scope, not capability.

    This is the same trap that killed crt.sh (4,081 "new" BambooHR tenants, 24
    probed, ZERO with a board) and GitHub code search (32 new Lever slugs, ONE
    live).  A name is not a board.  Gate on the body, never on the status code.

OUTPUT
    tenants/paylocity.csv        tenant,company,legacy_id,n_rows,example_url,src
    paylocity_candidates.csv     legacy_id,uuid,company,verdict

    src is "paylocity-router", deliberately NOT "corpus": ats_mine_tenants.py
    rewrites every tenants/*.csv it owns on each run and preserves only rows
    whose src != "corpus".  It has no paylocity pattern today, so nothing
    rewrites this file yet -- but the day someone adds one, these rows must
    survive it.

USAGE
    python3 paylocity_discover_boards.py                  # full sweep
    python3 paylocity_discover_boards.py --max-id 500     # a slice
    python3 paylocity_discover_boards.py --refresh        # re-probe known ids
    PAYLOCITY_RPS=2 python3 paylocity_discover_boards.py  # gentler

    State is per-id, so an interrupted sweep resumes where it stopped.
"""
import argparse
import csv
import html as _html
import json
import os
import re
import sys
import threading
import time
from datetime import date, datetime, timezone

import requests

BASE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(BASE, "tenants", "paylocity.csv")
CANDIDATES = os.path.join(BASE, "paylocity_candidates.csv")
STATE = os.path.join(BASE, "paylocity_discovery_state.json")

HOST = "https://recruiting.paylocity.com"
LIST_URL = HOST + "/recruiting/jobs/List/%d"
BOARD_URL = HOST + "/Recruiting/Jobs/All/%s"

# The measured boundary plus headroom.  Every sampled id at or above 7,700 was
# JobNotFound, but the ceiling is a customer count and customer counts grow, so
# the default oversweeps a little rather than silently capping the family.
MAX_ID = int(os.environ.get("PAYLOCITY_MAX_ID") or 9000)
HEADROOM = int(os.environ.get("PAYLOCITY_HEADROOM") or 2000)
FRONTIER_BAND = int(os.environ.get("PAYLOCITY_FRONTIER_BAND") or 500)
FRONTIER_TTL_DAYS = int(os.environ.get("PAYLOCITY_FRONTIER_TTL_DAYS") or 14)
RPS = float(os.environ.get("PAYLOCITY_RPS") or 3.0)
TIMEOUT = int(os.environ.get("PAYLOCITY_TIMEOUT") or 25)
BUDGET_MIN = int(os.environ.get("PAYLOCITY_BUDGET_MIN") or 0)
TODAY = date.today().isoformat()

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")

_UUID = re.compile(r"/Jobs/All/([0-9a-fA-F-]{36})", re.I)
_TITLE = re.compile(r"<title>(.*?)</title>", re.S | re.I)
# Paylocity titles a live board "<Company> - Job Opportunities"; a retired one
# renders "Job Not Found" (with spaces -- matching the no-space route name is a
# bug I made once and it silently passed every dead board).
_SUFFIX = re.compile(r"\s*-\s*Job Opportunities\s*$", re.I)
_DEAD_TITLE = re.compile(r"job\s*not\s*found", re.I)
# A live board with no employer identity.  Keeping these pollutes the roster
# with rows no downstream consumer can attribute to an employer.
_JUNK_NAME = re.compile(r"^(join our team|careers?|job opportunities|"
                        r"employment|apply now)!?$", re.I)

_lock = threading.Lock()
_last = [0.0]


def _throttle():
    with _lock:
        gap = 1.0 / RPS if RPS > 0 else 0
        wait = _last[0] + gap - time.time()
        if wait > 0:
            time.sleep(wait)
        _last[0] = time.time()


def load_state():
    if os.path.exists(STATE):
        try:
            with open(STATE, encoding="utf-8") as f:
                return json.load(f)
        except (json.JSONDecodeError, OSError):
            return {}
    return {}


def save_state(st):
    tmp = STATE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f)
    os.replace(tmp, STATE)


def route(s, i):
    """Follow the legacy id one hop.  Returns a uuid, "none", or None.

    None means "ask again" -- a transport error or a 429.  It is distinct from
    "none", which is the vendor telling us this id has no customer, because
    banking a transient failure as a verdict is how a sweep quietly loses
    boards it never actually asked about.
    """
    _throttle()
    try:
        r = s.get(LIST_URL % i, allow_redirects=False, timeout=TIMEOUT,
                  headers={"User-Agent": UA})
    except requests.RequestException:
        return None
    if r.status_code == 429:
        time.sleep(30)
        return None
    if r.status_code not in (301, 302, 303, 307, 308):
        return None
    loc = r.headers.get("Location") or ""
    m = _UUID.search(loc)
    if m:
        return m.group(1).lower()
    return "none" if "notfound" in loc.replace(" ", "").lower() else None


def board_name(s, uuid):
    """Company name off the board page, or "" when it is not a live board."""
    _throttle()
    try:
        r = s.get(BOARD_URL % uuid, timeout=TIMEOUT,
                  headers={"User-Agent": UA})
    except requests.RequestException:
        return ""
    if r.status_code != 200:
        return ""
    m = _TITLE.search(r.text or "")
    if not m:
        return ""
    # Unescape BEFORE anything else: Paylocity titles carry HTML entities and
    # an un-decoded name ("Gorman&#39;s") will never match its employer in the
    # master, which is the only thing this roster is for.
    title = _html.unescape(re.sub(r"\s+", " ", m.group(1))).strip()
    if _DEAD_TITLE.search(title):
        return ""
    name = _SUFFIX.sub("", title).strip()
    if not name or _JUNK_NAME.match(name):
        return ""
    return name


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-id", type=int, default=MAX_ID)
    ap.add_argument("--refresh", action="store_true",
                    help="re-probe ids already decided")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    st = load_state()
    # THE FRONTIER MOVES, 2026-11-10.  Every id 1..9,000 was decided on 09-16
    # and none was ever asked again, so the sweep had been a 2-second no-op
    # since: "0 live, 0 dead, 0 deferred" on every run.  New customers get
    # NEW ids, i.e. above the highest live one (7,655), where 1,343 ids sat
    # recorded "none" from a single probe.  So: sweep to HEADROOM past the
    # highest live id, and re-ask a "none" in the top band once its verdict
    # is FRONTIER_TTL_DAYS old.  Everything below the band stays decided.
    live = [int(k) for k, v in st.items()
            if isinstance(v, dict) and v.get("v") == "live" and k.isdigit()]
    hi = max(live) if live else 0
    max_id = max(a.max_id, hi + HEADROOM)

    def due(i):
        e = st.get(str(i))
        if a.refresh or not e:
            return True
        if e.get("v") == "none" and i > hi - FRONTIER_BAND:
            try:
                age = (datetime.now(timezone.utc).date()
                       - datetime.strptime(e.get("at") or "", "%Y-%m-%d")
                       .date()).days
            except ValueError:
                return True
            return age >= FRONTIER_TTL_DAYS
        return False

    todo = [i for i in range(1, max_id + 1) if due(i)]
    print("paylocity: sweeping %d of %d ids (highest live %d; frontier band "
          "above %d re-asked after %dd) at %.1f rps"
          % (len(todo), max_id, hi, hi - FRONTIER_BAND, FRONTIER_TTL_DAYS,
             RPS), flush=True)
    if a.dry_run:
        print("  dry run — no requests"); return 0

    s = requests.Session()
    deadline = time.time() + BUDGET_MIN * 60 if BUDGET_MIN else None
    found = miss = err = 0
    try:
        for n, i in enumerate(todo, 1):
            if deadline and time.time() > deadline:
                print("  [BUDGET REACHED — %d ids still pending]"
                      % (len(todo) - n + 1), flush=True)
                break
            uuid = route(s, i)
            if uuid is None:
                err += 1
                continue                      # left undecided, retried next run
            if uuid == "none":
                st[str(i)] = {"v": "none", "at": TODAY}
                miss += 1
            else:
                name = board_name(s, uuid)
                if name:
                    st[str(i)] = {"v": "live", "uuid": uuid, "company": name,
                                  "at": TODAY}
                    found += 1
                else:
                    st[str(i)] = {"v": "retired", "uuid": uuid, "at": TODAY}
                    miss += 1
            if n % 100 == 0:
                save_state(st)
                print("  %d/%d  live=%d none/retired=%d err=%d"
                      % (n, len(todo), found, miss, err), flush=True)
    finally:
        save_state(st)
        write_outputs(st)

    print("DONE paylocity discover: %d live board(s), %d dead, %d deferred"
          % (found, miss, err), flush=True)
    if err:
        print("  INCOMPLETE: %d id(s) undecided (transport/429) — still "
              "pending, re-run" % err, flush=True)
    return 1 if err else 0


def write_outputs(st):
    live = [(int(k), v) for k, v in st.items()
            if isinstance(v, dict) and v.get("v") == "live" and v.get("uuid")]
    live.sort()
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["tenant", "company", "legacy_id", "n_rows",
                    "example_url", "src"])
        for i, v in live:
            # Unescape on the way out as well as on the way in, so entries
            # banked before the decode was added ("Gorman&#39;s") are repaired
            # without a re-probe.  The roster exists to be matched against the
            # master's company column; an escaped name matches nothing.
            w.writerow([v["uuid"], _html.unescape(v.get("company", "")), i, "",
                        BOARD_URL % v["uuid"], "paylocity-router"])
    with open(CANDIDATES, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["legacy_id", "uuid", "company", "verdict"])
        for k, v in sorted(st.items(), key=lambda kv: int(kv[0])):
            if isinstance(v, dict):
                w.writerow([k, v.get("uuid", ""),
                            _html.unescape(v.get("company", "")),
                            v.get("v", "")])
    print("  wrote %s (%d live board(s)) and %s"
          % (os.path.basename(OUT), len(live),
             os.path.basename(CANDIDATES)), flush=True)


if __name__ == "__main__":
    sys.exit(main())
