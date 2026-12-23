#!/usr/bin/env python3
"""builtin_fetch.py -- Built In (builtin.com) job listings, remote + hybrid by category.

  BUILTIN_BUDGET_MIN=40 python3 builtin_fetch.py [--out contract_norm/builtin.jsonl] [--limit-pages N]

GET https://builtin.com<path>?handler=SearchResults&pageSize=25&page=N, a listing
partial of job cards (company, title, age, work mode, location).  Slices are
/jobs/<remote|hybrid|office>/<category> for the 15 job-function categories in
BUILTIN_CATEGORIES (the category links on /jobs/remote; the other links there are
cities).  Each slice pages until the first page with 0 cards, capped at 40 pages;
a slice that reaches the cap says so in the log.

robots.txt: re-read at the start of every run; each listing path is checked with
urllib.robotparser AND a wildcard-aware matcher (robotparser does not expand "*",
so "Disallow: /jobs/office*" would slip through it).  Disallowed slices are
skipped and logged: as of 2026-11-18 that removes every /jobs/office/* slice.
Never fetches job detail pages, ?search=, ?trending, or handler=ApplyRedirect.

State builtin_state.json beside the output: {slice: {next_page, last_attempt, done?}}
(a bare int is read as next_page).  Slices rotate least-recently-attempted first;
a cursor whose last attempt is over a day old restarts at page 1.  Rows merge with
a 30-day keep window, flushed every 5 slices.  Exit 1 when the host refused 3x or a
slice ended partial because of skipped pages; 0 for a clean run or a budget stop.
"""
import argparse
import html as htmlmod
import os
import re
import sys
import time
from datetime import date, datetime, timezone

import requests

import contract_common as cc

BASE = os.path.dirname(os.path.abspath(__file__))
HOST = "https://builtin.com"
ROBOTS_URL = HOST + "/robots.txt"
SPACING = 2.0
BACKOFF0 = 30
KEEP_DAYS = 30
FLUSH_EVERY = 5
MAX_PAGES = 40
PAGE_SIZE = 25
# "ai-machine-learning" added 2026-12-20: the site's category filter now leads with
# it, and the remote slice alone holds ~1,300-1,500 cards (page 52 full, page 60
# empty; pages 1/10/30/45 sampled: about a third not in main), so its cap is 60
# pages, not 40.  robots.txt allows /jobs/remote/ and /jobs/hybrid/ for it; the
# office slice is skipped like every other.  +2 slices = at most 120 requests
# (~240 s at SPACING); the 28 older slices used 1,935-1,952 s of the 2,400 s budget
# on 12-10..12-18, so the run still fits.
BUILTIN_CATEGORIES = ["ai-machine-learning", "content", "customer-success", "data-analytics", "design-ux",
                      "dev-engineering", "finance", "hr", "internships", "legal", "marketing", "operations",
                      "product", "project-management", "sales"]
MAX_PAGES_FOR = {"ai-machine-learning": 60}   # category -> page cap (default MAX_PAGES)
MODES = ["remote", "hybrid", "office"]


class Stop(Exception):
    """Budget spent or host gave up: stop the whole run cleanly."""


# ---- robots --------------------------------------------------------------
# robots_checker lives in contract_common (three consumers); re-exported for importers.
robots_checker = cc.robots_checker


def build_slices(allowed):
    """(allowed slice paths, skipped slice paths).  Checks the listing URL with its query."""
    ok, skipped = [], []
    for m in MODES:
        for c in BUILTIN_CATEGORIES:
            p = "/jobs/%s/%s" % (m, c)
            (ok if allowed(p + "?handler=SearchResults&pageSize=%d&page=1" % PAGE_SIZE) and allowed(p) else skipped).append(p)
    return ok, skipped


# ---- parse ---------------------------------------------------------------
_SPLIT = re.compile(r'(?=<div id="job-card-\d+" data-id="job-card")')
_JOB = re.compile(r'href="/job/([^"/]+)/(\d+)"')
_TITLE = re.compile(r'data-id="job-card-title"[^>]*>(.*?)</a>', re.S)
_COMP = re.compile(r'<a href="/company/([^"/?]+)"[^>]*data-id="company-title"[^>]*>\s*<span>(.*?)</span>', re.S)
_AGE = re.compile(r'>\s*((?:re)?posted\s+)?(today|yesterday|\d+\s+(?:minute|hour|day|week|month)s?\s+ago)\s*<', re.I)
_MODE = re.compile(r'fa-house-building[^>]*></i></div>\s*<span[^>]*>([^<]*)</span>')
_LOC = re.compile(r'fa-location-dot[^>]*></i></div>\s*<div><span([^>]*)>([^<]*)</span>')
_TIP = re.compile(r'data-bs-title="([^"]*)"')
_MODE_MAP = {"remote": "Remote", "hybrid": "Hybrid", "in-office": "On-site", "office": "On-site",
             "on-site": "On-site", "onsite": "On-site"}


def _mode(text, slice_mode=None):
    parts = [t.strip() for t in re.split(r"\s+or\s+|[,/]", (text or "").lower())]
    toks = [_MODE_MAP[t] for t in parts if t in _MODE_MAP]
    if not toks:
        return ""
    want = _MODE_MAP.get((slice_mode or "").lower())
    return want if want in toks else toks[0]


def _clean(s):
    return re.sub(r"\s+", " ", htmlmod.unescape(re.sub(r"<[^>]+>", "", s or ""))).strip()


def parse_cards(html, slice_mode=None):
    """Pure.  One dict per job card; combined modes ('Remote or Hybrid') resolve to
    slice_mode when it is one of the options, else the first listed."""
    out = []
    for chunk in _SPLIT.split(html or ""):
        jm = _JOB.search(chunk)
        if not chunk.startswith('<div id="job-card-') or not jm:
            continue
        t, c, a = _TITLE.search(chunk), _COMP.search(chunk), _AGE.search(chunk)
        mm, lm = _MODE.search(chunk), _LOC.search(chunk)
        loc = _clean(lm.group(2)) if lm else ""
        if lm and "tooltip" in lm.group(1):
            tm = _TIP.search(chunk[lm.start():lm.start() + 4000])
            if tm:
                inner = htmlmod.unescape(tm.group(1))
                locs = [_clean(x) for x in re.findall(r"<div[^>]*>(.*?)</div>", inner, re.S)]
                locs = [x for x in locs if x]
                if locs:
                    loc = "; ".join(locs)
        posted = cc.ymd(rel=a.group(0).strip("<> \n")) if a else ""
        out.append({"job_id": jm.group(2), "slug": jm.group(1), "title": _clean(t.group(1)) if t else "",
                    "company": _clean(c.group(2)) if c else "", "company_slug": c.group(1) if c else "",
                    "location": loc, "work_mode": _mode(mm.group(1) if mm else "", slice_mode), "posted": posted})
    return out


def card_row(c):
    url = "%s/job/%s/%s" % (HOST, c["slug"], c["job_id"])
    loc = c["location"]
    return cc.safe_row(cc.row(source="builtin", source_type="board", job_id=c["job_id"], title=c["title"], company=c["company"],
                  location=loc, work_mode=c["work_mode"], posted=c["posted"], apply_url=url, job_url=url,
                  board="builtin", board_url=("%s/company/%s" % (HOST, c["company_slug"])) if c["company_slug"] else "",
                  remote=c["work_mode"] == "Remote"))


# ---- cursor / rotation / walk ---------------------------------------------
def _age_days(last, today):
    try:
        return (date.fromisoformat(today) - date.fromisoformat(last[:10])).days
    except (ValueError, TypeError):
        return 99


def next_page_for(state, slice_, today=None):
    """Resume page for a slice: 1 when unknown, finished, or last attempted over a day ago."""
    today = today or datetime.now(timezone.utc).date().isoformat()
    cur = (state or {}).get(slice_)
    if isinstance(cur, int):
        return max(1, cur)
    if not isinstance(cur, dict) or cur.get("done"):
        return 1
    if _age_days(cur.get("last_attempt") or "", today) > 1:
        return 1
    return max(1, int(cur.get("next_page") or 1))


def order_slices(slices, state):
    """Least-recently-attempted first (never attempted first), stable by list order."""
    def att(s):
        v = (state or {}).get(s)
        return v.get("last_attempt", "") if isinstance(v, dict) else ""
    return sorted(slices, key=lambda s: (att(s), slices.index(s)))


def walk_slice(slice_, fetch, state_entry, today=None, limit_pages=None, slice_mode=None):
    """Page one slice.  Returns (rows, cursor, completed, n_skipped).  cursor is a
    resume point when cut short by the budget or limit_pages (else None)."""
    today = today or datetime.now(timezone.utc).date().isoformat()
    page = next_page_for({slice_: state_entry} if state_entry is not None else {}, slice_, today)
    out, seen = [], set()
    walked = skipped = run_skip = 0
    cut = incomplete = False
    cap = MAX_PAGES_FOR.get(slice_.rstrip("/").rsplit("/", 1)[-1], MAX_PAGES)
    while True:
        if page > cap:
            # Not silent (2026-12-20): a capped slice used to log as plain "done",
            # indistinguishable from one that ran out of cards.
            print("  builtin: slice %s hit the %d-page cap (%d cards); later pages are not read"
                  % (slice_, cap, len(out)), flush=True)
            break
        if limit_pages is not None and walked >= limit_pages:
            cut = True
            break
        try:
            html = fetch(slice_, page)
        except Stop:
            cut = True
            break
        walked += 1
        if html is None:
            skipped += 1
            run_skip += 1
            if run_skip >= 3:
                print("  builtin: slice %s ends incomplete: 3 consecutive skipped pages" % slice_, flush=True)
                incomplete = True
                break
            page += 1
            continue
        run_skip = 0
        cards = parse_cards(html, slice_mode)
        if not cards:
            break
        out.extend(r for r in map(card_row, cards) if r and r["job_id"] not in seen and not seen.add(r["job_id"]))
        page += 1
    if cut:
        return out, {"next_page": page, "last_attempt": today}, False, skipped
    if incomplete or skipped:
        return out, None, False, skipped
    return out, None, True, 0


class Client:
    def __init__(self, deadline, sess=None, sleep=time.sleep):
        self.s = sess or cc.session()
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

    def _get(self, url, params=None):
        """Body text, None for a skipped page; refusals back off and retry."""
        nerr = n5 = 0
        while True:
            if time.time() >= self.deadline:
                raise Stop("budget")
            gap = SPACING - (time.time() - self.last)
            if gap > 0:
                self.sleep(gap)
            self.last = time.time()
            self.requests += 1
            try:
                r = self.s.get(url, params=params, timeout=40)
            except requests.RequestException:
                nerr += 1
                if nerr > 2:
                    return None
                self.sleep(2 * nerr)
                continue
            st, body = r.status_code, r.text
            if st in (403, 429, 503) or cc.is_challenge(st, body):
                self._refuse()
                continue
            if st == 200:
                self.refusals = 0
                return body
            n5 += 1
            if n5 > 2:
                return None
            self.sleep(2 * n5)

    def fetch(self, path, page):
        return self._get(HOST + path, {"handler": "SearchResults", "pageSize": PAGE_SIZE, "page": page})

    def robots(self):
        return self._get(ROBOTS_URL)


def main(argv=None, client=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join(BASE, "contract_norm", "builtin.jsonl"))
    ap.add_argument("--limit-pages", type=int, default=None)
    a = ap.parse_args(argv)
    budget = float(os.environ.get("BUILTIN_BUDGET_MIN", "40")) * 60
    t0 = time.time()
    out_dir = os.path.dirname(os.path.abspath(a.out))
    os.makedirs(out_dir, exist_ok=True)
    st_path = os.path.join(out_dir, "builtin_state.json")
    st = cc.load_state(st_path)
    cl = client or Client(t0 + budget)
    try:
        robots_txt = cl.robots()
    except Stop:
        robots_txt = None
    if not robots_txt:
        print("builtin: robots.txt unreadable; fetching nothing (rc=1)")
        return 1
    slices, skipped_robots = build_slices(robots_checker(robots_txt))
    for s in skipped_robots:
        print("  builtin: %s disallowed by robots.txt, skipped" % s, flush=True)
    pending, done_n, skipped_total, n_new, n_kept, n_drop, since = [], 0, 0, 0, 0, 0, 0

    def flush():
        nonlocal pending, n_new, n_kept, n_drop
        n, k, dr = cc.keep_window_merge(a.out, pending, keep_days=KEEP_DAYS)
        n_new += n
        n_kept = k
        n_drop += dr
        pending = []
        cc.save_state(st_path, st)

    for sl in order_slices(slices, st):
        if time.time() >= cl.deadline or cl.gave_up:
            break
        mode = sl.split("/")[2]
        rows, cur, completed, skipped = walk_slice(sl, cl.fetch, st.get(sl), limit_pages=a.limit_pages, slice_mode=mode)
        pending.extend(rows)
        skipped_total += skipped
        today = datetime.now(timezone.utc).date().isoformat()
        if cur:
            st[sl] = cur
        elif completed:
            st[sl] = {"next_page": 1, "last_attempt": today, "done": True}
            done_n += 1
        else:
            st[sl] = {"next_page": 1, "last_attempt": today}
        print("  %-36s rows=%-5d %s%s" % (sl, len(rows), "done" if completed else "partial",
                                          " skipped=%d" % skipped if skipped else ""), flush=True)
        since += 1
        if since >= FLUSH_EVERY:
            flush()
            since = 0
    flush()
    if cl.gave_up:
        why, rc = "host refused 3x (gave up)", 1
    elif skipped_total:
        why, rc = "%d page(s) skipped after retries" % skipped_total, 1
    elif time.time() >= cl.deadline:
        why, rc = "budget stop", 0
    else:
        why, rc = "clean", 0
    print("builtin: %d rows this run, %d older kept, %d dropped; %d slices complete, %d requests, %.0fs; %s (rc=%d)"
          % (n_new, n_kept, n_drop, done_n, cl.requests, time.time() - t0, why, rc))
    return rc


if __name__ == "__main__":
    sys.exit(main())
