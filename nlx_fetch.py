#!/usr/bin/env python3
"""nlx_fetch.py -- NLx / DirectEmployers (dejobs.org) jobs, every US state + DC + PR + Remote.

  NLX_BUDGET_MIN=45 python3 nlx_fetch.py [--out contract_norm/nlx.jsonl] [--limit-pages N]
                                         [--skip-employers FILE]

GET prod-search-api.jobsyn.org/api/v1/solr/search?location=<slice>&page=N (header
X-Origin: dejobs.org), 15 jobs a page, newest first.  robots.txt on that host answers
404 (checked 2026-11-18): no rules, so the search route is allowed.  Each slice pages
until a page holds only jobs older than its floor (watermark - 2 days; first run 30
days back; a walk (re)starting at page 1 never reaches further back than today -
FIRST_RUN_DAYS, a live resume keeps the floor it started with), or only guids
already seen.
State {slice: max date_new, "__done__": {slice: completed-at}} lives next to the output
beside "__attempt__" (slice -> last attempt) and "__walk__" (slice -> resume cursor
{next_page, walk_floor, started, last_attempt, max_dn, holes}).

Order: slices holding a resume cursor go FIRST (an interrupted walk finishes before a
new one starts -- least-recently-attempted alone put a cut slice last, its cursor went
stale and the big states never completed), then least-recently-attempted.  Each slice
walks at most NLX_SLICE_PAGES pages a night (default SLICE_PAGES) so one state cannot
eat the night; a cursor not resumed the next night is stale and the walk restarts at
page 1 with the same (clamped) floor.

Rows merge with a 30-day keep window and a ceiling of NLX_MAX_ROWS rows (default
400,000, newest by posted kept).  --skip-employers FILE (default
direct_employer_keys.txt beside this script, used only when it exists; Plan 4 writes
it) holds company_alias.canon_key values, one per line: those employers already have
direct ATS rows, so their NLx copies are neither written nor kept.
Exit 1 when the host refused 3x or more than 5% of the pages walked were skipped
after retries; 0 otherwise (incl. budget stop).
"""
import argparse
import os
import re
import sys
import time
from datetime import date, datetime, timedelta, timezone

import requests

import contract_common as cc
import us_geo

BASE = os.path.dirname(os.path.abspath(__file__))
API = "https://prod-search-api.jobsyn.org/api/v1/solr/search"
HEADERS = {"X-Origin": "dejobs.org"}
SPACING = 0.7
BACKOFF0 = 30
FIRST_RUN_DAYS = 30
KEEP_DAYS = 30
FLUSH_EVERY = 10
SLICE_PAGES = 1500           # pages per slice per night (NLX_SLICE_PAGES)
# The host serves pages 1..1000 of any query and answers 429 from page 1001 on
# (measured 2026-11-19: California page 1000 -> 200, 1001 -> 429, page 1 still
# 200 right after).  A walk that reaches the ceiling has everything the query
# can give -- the newest 15,000 rows -- so it ends complete there.  Before this,
# the 429 read as a refusal: the slice kept its cursor, sorted first every night,
# and the run gave up on it before reaching any later state.
MAX_PAGE = 1000
MAX_ROWS = 400000            # rows kept in the output, newest first (NLX_MAX_ROWS)
SKIP_RATE = 0.05             # skipped pages above this share of pages walked -> rc 1
SKIP_FILE = os.path.join(BASE, "direct_employer_keys.txt")

STATES = ["Alabama", "Alaska", "Arizona", "Arkansas", "California", "Colorado", "Connecticut",
          "Delaware", "Florida", "Georgia", "Hawaii", "Idaho", "Illinois", "Indiana", "Iowa",
          "Kansas", "Kentucky", "Louisiana", "Maine", "Maryland", "Massachusetts", "Michigan",
          "Minnesota", "Mississippi", "Missouri", "Montana", "Nebraska", "Nevada",
          "New Hampshire", "New Jersey", "New Mexico", "New York", "North Carolina",
          "North Dakota", "Ohio", "Oklahoma", "Oregon", "Pennsylvania", "Rhode Island",
          "South Carolina", "South Dakota", "Tennessee", "Texas", "Utah", "Vermont",
          "Virginia", "Washington", "West Virginia", "Wisconsin", "Wyoming",
          "District of Columbia", "Puerto Rico"]
SLICES = STATES + ["Remote"]


class Stop(Exception):
    """Budget spent or host gave up: stop the whole run cleanly."""


_US_CODES = ("USA", "US", "UNITED STATES")
_CITY_ST = re.compile(r"^(.+?),\s*([A-Za-z]{2})\s*$")


def _geo(j):
    loc = j.get("location_exact") or ""
    city = j.get("city_exact") or ""
    state = j.get("state_short_exact") or ""
    cs = (j.get("country_short_exact") or "").strip()
    if cs.upper() in _US_CODES:
        country = "United States"
    else:
        country = cs
    if not state and loc:
        m = _CITY_ST.match(loc)
        if m and m.group(2).upper() in us_geo.STATE_CODES:
            state = m.group(2).upper()
        else:
            sts = us_geo.states_in(loc)
            if len(sts) == 1:
                state = next(iter(sts))
    if not city and state and "," in loc:
        city = loc.split(",")[0].strip()
    if not country and state:
        country = "United States"
    return city, state, country, loc


def parse_page(d):
    rows = []
    for j in (d or {}).get("jobs") or []:
        guid = j.get("guid")
        if not guid:
            continue
        title = j.get("title_exact") or ""
        city, state, country, loc = _geo(j)
        url = "https://rr.jobsyn.org/%s" % guid
        r = cc.row(
            source="nlx", source_type="board", job_id=guid, title=title,
            company=j.get("company_exact") or "",
            city=city, state=state, country=country, location=loc,
            posted=cc.ymd(iso=j.get("date_new")),
            apply_url=url, job_url=url, board="nlx",
            remote=us_geo.has_remote_word(loc) or us_geo.has_remote_word(title))
        r = cc.safe_row(r)
        if r is None:
            continue
        r["_dn"] = j.get("date_new") or ""
        rows.append(r)
    return rows


def order_slices(slices, state):
    """Slices holding a resume cursor first, then least-recently-attempted (never
    attempted first); stable by list order within each."""
    st = state or {}
    att, walk = st.get("__attempt__", {}), st.get("__walk__", {})
    return sorted(slices, key=lambda s: (s not in walk, att.get(s, ""), slices.index(s)))


def walk_slice(slice_, wm, fetch, today=None, limit_pages=None, cursor=None, page_cap=None, max_page=None):
    """Page one slice newest first.  Returns (rows, new_watermark, completed,
    cursor, n_skipped).  cursor is a resume point when the walk was cut short by
    the budget, limit_pages or the nightly page_cap (default SLICE_PAGES; 0 = none),
    else None.  Reaching the host's last servable page (max_page, default
    MAX_PAGE) ends the walk complete.  rows carry raw date_new in "_dn"."""
    max_page = MAX_PAGE if max_page is None else max_page
    today = today or datetime.now(timezone.utc).date().isoformat()
    cap = SLICE_PAGES if page_cap is None else page_cap
    lim = limit_pages if not cap else (cap if limit_pages is None else min(limit_pages, cap))
    cursor = dict(cursor or {})
    try:
        age = (date.fromisoformat(today)
               - date.fromisoformat(cursor.get("last_attempt") or cursor.get("started") or today)).days
    except ValueError:
        age = 99
    stale = bool(cursor) and age > 1
    if stale:                               # a night was missed: restart at page 1, old floor
        cursor = {"walk_floor": cursor.get("walk_floor")}
    first = (date.fromisoformat(today) - timedelta(days=FIRST_RUN_DAYS)).isoformat()
    if cursor.get("walk_floor"):
        floor = cursor["walk_floor"]
    elif wm:
        floor = (datetime.strptime(wm[:10], "%Y-%m-%d").date() - timedelta(days=2)).isoformat()
    else:
        floor = first
    if not cursor.get("next_page"):         # a walk (re)starting at page 1 never reaches further
        floor = max(floor, first)           # back than FIRST_RUN_DAYS; a live resume keeps its floor
    out, seen = [], set()
    max_dn = cursor.get("max_dn") or ""
    started = cursor.get("started") or today
    page = int(cursor.get("next_page") or 1)
    if cursor.get("next_page") and not (limit_pages is not None and limit_pages <= 2):
        page = max(1, page - 2)             # rewind: items above may have been removed
    holes = int(cursor.get("holes") or 0)
    walked = skipped = run_skip = 0
    cut = False
    old = lambda r: bool(r["_dn"]) and r["_dn"][:10] < floor  # noqa: E731
    while True:
        if page > max_page:                 # the host's ceiling: nothing deeper is servable
            print("  nlx: slice %s reached the host's %d-page ceiling; older rows in its window are "
                  "out of reach" % (slice_, max_page), flush=True)
            break
        if lim is not None and walked >= lim:
            cut = True
            break
        try:
            d = fetch(slice_, page)
        except Stop:
            cut = True
            break
        walked += 1
        if d is None:                       # page skipped after retries
            skipped += 1
            holes += 1
            run_skip += 1
            if run_skip >= 3:               # dead stretch: give the slice up
                print("  nlx: slice %s ends incomplete: 3 consecutive skipped pages" % slice_, flush=True)
                break
            page += 1
            continue
        run_skip = 0
        rows = parse_page(d)
        if not rows:
            break
        fresh = [r for r in rows if r["job_id"] not in seen]
        if not fresh:                       # page of already-seen guids
            break
        seen.update(r["job_id"] for r in fresh)
        for r in fresh:
            if r["_dn"] > max_dn:
                max_dn = r["_dn"]
        out.extend(r for r in fresh if not old(r))
        if all(old(r) for r in fresh):
            break
        if not (d.get("pagination") or {}).get("has_more_pages"):
            break
        page += 1
    if cut:
        cur = {"next_page": page, "walk_floor": floor, "started": started, "last_attempt": today, "max_dn": max_dn,
               "holes": holes}
        return out, wm or "", False, cur, skipped
    if holes:                               # hole in the walk: restart it from page 1
        return out, wm or "", False, None, skipped
    return out, max(wm or "", max_dn), True, None, 0


class Client:
    def __init__(self, deadline, sess=None, sleep=time.sleep):
        self.s = sess or cc.session()
        self.s.headers.update(HEADERS)
        self.deadline = deadline
        self.sleep = sleep
        self.last = 0.0
        self.refusals = 0
        self.requests = 0
        self.gave_up = False

    def _refuse(self):
        self.refusals += 1
        if self.refusals >= 3:
            self.gave_up = True
            raise Stop("host refused 3x")
        self.sleep(BACKOFF0 * 2 ** (self.refusals - 1))

    def fetch(self, slice_, page):
        n504 = nerr = 0
        while True:
            if time.time() >= self.deadline:
                raise Stop("budget")
            gap = SPACING - (time.time() - self.last)
            if gap > 0:
                self.sleep(gap)
            self.last = time.time()
            self.requests += 1
            try:
                r = self.s.get(API, params={"location": slice_, "page": page}, timeout=40)
            except requests.RequestException:
                nerr += 1
                if nerr > 2:
                    return None
                self.sleep(2 * nerr)
                continue
            st = r.status_code
            if st == 200:
                try:
                    d = r.json()
                except ValueError:
                    if cc.is_challenge(st, r.text):
                        self._refuse()
                        continue
                    return None
                self.refusals = 0
                return d
            if st in (403, 429, 503) or cc.is_challenge(st, ""):
                self._refuse()
                continue
            if st == 504:
                n504 += 1
                if n504 > 2:
                    return None
                self.sleep(2 * n504)
                continue
            return None


def load_skip_keys(path):
    """company_alias.canon_key values, one per line ('#' comments and blanks
    ignored); empty when the file does not exist."""
    if not path or not os.path.exists(path):
        return frozenset()
    with open(path, encoding="utf-8", errors="replace") as f:
        return frozenset(k for k in (ln.split("#", 1)[0].strip() for ln in f) if k)


def main(argv=None, client=None, today=None):
    """today (YYYY-MM-DD) is for offline simulations; a real run uses the UTC date."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join(BASE, "contract_norm", "nlx.jsonl"))
    ap.add_argument("--limit-pages", type=int, default=None)
    ap.add_argument("--skip-employers", default=SKIP_FILE,
                    help="file of company_alias.canon_key values whose NLx rows are redundant "
                         "(used when it exists; default %(default)s)")
    a = ap.parse_args(argv)
    budget = float(os.environ.get("NLX_BUDGET_MIN", "45")) * 60
    cap = int(os.environ.get("NLX_SLICE_PAGES") or SLICE_PAGES)
    max_rows = int(os.environ.get("NLX_MAX_ROWS") or MAX_ROWS)
    t0 = time.time()
    sim = today is not None
    today = today or datetime.now(timezone.utc).date().isoformat()
    seq = [0]

    def stamp():
        if sim:                             # strictly increasing within a simulated night
            seq[0] += 1
            return "%sT%09d" % (today, seq[0])
        return datetime.now(timezone.utc).isoformat(timespec="microseconds")

    skip = load_skip_keys(a.skip_employers)
    if skip:
        import company_alias

        def skipped_employer(r):
            return company_alias.canon_key(r.get("company") or "") in skip
        print("nlx: %d employer key(s) with direct ATS rows skipped (%s)" % (len(skip), a.skip_employers),
              flush=True)
    else:
        skipped_employer = None
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    st_path = os.path.join(os.path.dirname(os.path.abspath(a.out)), "nlx_state.json")
    st = cc.load_state(st_path)
    for k in ("__done__", "__attempt__", "__walk__"):
        st.setdefault(k, {})
    cl = client or Client(t0 + budget)
    pending, done_n, skipped_total, n_new, n_kept, n_drop, since = [], 0, 0, 0, 0, 0, 0
    pages, n_skip_emp = [0], [0]

    def fetch(slice_, page):
        d = cl.fetch(slice_, page)          # Stop propagates: not a page walked
        pages[0] += 1
        return d

    def flush():
        nonlocal pending, n_new, n_kept, n_drop
        rows = []
        for r in pending:
            r.pop("_dn", None)
            if skipped_employer is not None and skipped_employer(r):
                n_skip_emp[0] += 1
                continue
            rows.append(r)
        n, k, dr = cc.keep_window_merge(a.out, rows, keep_days=KEEP_DAYS, today=today,
                                        drop=skipped_employer, max_rows=max_rows)
        n_new += n
        n_kept = k
        n_drop += dr
        pending = []
        cc.save_state(st_path, st)

    for sl in order_slices(SLICES, st):
        if time.time() >= cl.deadline or cl.gave_up:
            break
        rows, wm, completed, cur, skipped = walk_slice(
            sl, st.get(sl), fetch, today=today, limit_pages=a.limit_pages,
            cursor=st["__walk__"].get(sl), page_cap=cap)
        pending.extend(rows)
        skipped_total += skipped
        now = stamp()
        st["__attempt__"][sl] = now
        if completed:
            st[sl] = wm
            st["__done__"][sl] = now
            st["__walk__"].pop(sl, None)
            done_n += 1
        elif cur:
            st["__walk__"][sl] = cur
        else:
            st["__walk__"].pop(sl, None)
        print("  %-22s rows=%-5d %s%s" % (sl, len(rows), "done" if completed else "partial",
                                          " skipped=%d" % skipped if skipped else ""), flush=True)
        since += 1
        if since >= FLUSH_EVERY:
            flush()
            since = 0
    flush()
    rate = skipped_total / float(pages[0]) if pages[0] else 0.0
    if cl.gave_up:
        why, rc = "host refused 3x (gave up)", 1
    elif skipped_total and rate > SKIP_RATE:
        why, rc = "%d of %d page(s) skipped after retries (%.1f%% > %.0f%%)" % (
            skipped_total, pages[0], 100 * rate, 100 * SKIP_RATE), 1
    elif time.time() >= cl.deadline:
        why, rc = "budget stop", 0
    else:
        why, rc = "clean", 0
    if skipped_total and rc == 0:
        why += "; %d of %d page(s) skipped (%.1f%%, under %.0f%%)" % (
            skipped_total, pages[0], 100 * rate, 100 * SKIP_RATE)
    print("nlx: %d rows this run, %d older kept, %d dropped, %d skipped as direct employers; "
          "%d slices complete, %d pages, %d requests, %.0fs; %s (rc=%d)"
          % (n_new, n_kept, n_drop, n_skip_emp[0], done_n, pages[0], cl.requests,
             time.time() - t0, why, rc))
    return rc


if __name__ == "__main__":
    sys.exit(main())
