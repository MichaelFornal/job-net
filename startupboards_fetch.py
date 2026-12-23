#!/usr/bin/env python3
"""startupboards_fetch.py -- SimplifyJobs new-grad/internship listings + Wellfound role pages.

  WELLFOUND_BUDGET_MIN=15 python3 startupboards_fetch.py [--out contract_norm/startupboards.jsonl]
                                                         [--only simplify|wellfound]

SIMPLIFY  One GET each of raw.githubusercontent.com/SimplifyJobs/{New-Grad-Positions,
  Summer2027-Internships}/dev/.github/scripts/listings.json (~13 MB each, ~8,000 live
  rows).  raw.githubusercontent.com/robots.txt answers 404 (checked 2026-11-18): no
  rules, so both files may be fetched.  Keeps active == true and is_visible != false.
  apply_url is the employer's own ATS URL (the employer's copy, not a Simplify page);
  the internships file is typed "Internship".  Country comes from the location text
  ("Toronto, ON" is Canada, "London, UK" is the United Kingdom, "Austin, TX" is the
  United States); an entry that names no country leaves the row's country blank.
  The files ARE the live list, so a file that fetches replaces its Simplify rows
  wholesale: a job Simplify closed leaves the output that night (the keep window used
  to carry it as a live copy for 21 days).  A refusal or non-200 is retried twice,
  then the file is given up and only ITS old rows ride the keep window (rc 1); a file
  that parses to 0 live rows is treated the same way.

WELLFOUND  Server-rendered role pages only: /role/<role> and /role/r/<role> for the twelve
  WELLFOUND_ROLES, page 1 of each, parsed from the __NEXT_DATA__ apollo state (a
  JobListingSearchResult joined to its StartupResult).  The brief's /role/l/<role>/remote
  route answers 303 -> /role/<role> (probed 2026-11-18), so the target is fetched
  directly.  Never location URLs (wellfound.com/location/cambridge is Cambridge,
  England), never /search, /_jobs/ or the ?role= / ?jobId= query forms.  robots.txt is
  re-read each run and EVERY url is checked against it (wildcard-aware matcher shared
  with builtin_fetch); unreadable robots fetches nothing (rc 1).  3 s spacing, budget
  WELLFOUND_BUDGET_MIN (default 15).  The FIRST challenge or 403/429/503 ends Wellfound
  for the run (rc 1) and its old rows stay.  Probe 2026-11-18: both role routes answered
  200 with full data, no challenge.  Wellfound carries no country: only locationNames
  that name one set it.  posted = liveStartAt.

Each source merges with a 21-day keep window.  State startupboards_state.json beside the
output.  rc 1 when any source gave up or partly failed; 0 for a clean or budget stop.
"""
import argparse
import json
import os
import re
import sys
import time
from datetime import datetime, timezone

import requests

import contract_common as cc
import us_geo
from builtin_fetch import robots_checker

BASE = os.path.dirname(os.path.abspath(__file__))
KEEP_DAYS = 21
SIMPLIFY_FILES = [
    ("https://raw.githubusercontent.com/SimplifyJobs/New-Grad-Positions/dev/.github/scripts/listings.json", ""),
    ("https://raw.githubusercontent.com/SimplifyJobs/Summer2027-Internships/dev/.github/scripts/listings.json", "Internship"),
]
WF_HOST = "https://wellfound.com"
# "ai-engineer" and "solutions-engineer" added 2026-12-20 (probed that day: /role/r/ai-engineer
# 27 rows, 16 not in main; /role/r/solutions-engineer 38 rows, 14 not in main).  Page 1 only,
# like the rest: DataDome walls deeper paging.  forward-deployed-engineer has no role page (303).
WELLFOUND_ROLES = ["software-engineer", "data-scientist", "product-manager", "machine-learning-engineer",
                   "data-engineer", "designer", "marketing", "sales", "operations", "customer-success",
                   "ai-engineer", "solutions-engineer"]
WF_SPACING = 3.0
SIMPLIFY_BACKOFF = (5, 15)


class Stop(Exception):
    """Wellfound budget spent."""


class Refused(Exception):
    """Wellfound refused or challenged: end Wellfound for this run."""


# ---- country from location text -------------------------------------------
_CA_PROV = {"ON", "QC", "BC", "AB", "MB", "SK", "NS", "NB", "NL", "PE"}
_US_CITIES = {"nyc", "sf", "la", "south sf", "dc", "washington dc", "washington, dc"}
_FOREIGN_TAIL = {"uk": "United Kingdom", "gb": "United Kingdom", "united kingdom": "United Kingdom",
                 "canada": "Canada"}


def entry_country(loc):
    """Country named by one location entry, '' when it names none."""
    s = (loc or "").strip()
    low = s.lower()
    if not s:
        return ""
    if low in _US_CITIES or re.search(r"\b(usa|u\.s\.a?\.?|united states)\b", low) or low in ("us", "remote us"):
        return "United States"
    if re.search(r"\bcanada\b", low):
        return "Canada"
    if re.search(r"\b(united kingdom|uk)\b", low):
        return "United Kingdom"
    if low in us_geo.STATE_BY_NAME:
        return "United States"
    m = re.search(r",\s*([^,]+)$", s)
    tail = m.group(1).strip() if m else ""
    if tail.upper() in _CA_PROV:
        return "Canada"
    if tail.upper() in us_geo.STATE_CODES:
        return "United States"
    if tail.lower() in us_geo.STATE_BY_NAME:
        return "United States"
    if tail.lower() in us_geo._COUNTRY_NAMES:   # a real country name only; "Manhattan, NYC" is not one
        return _FOREIGN_TAIL.get(tail.lower(), tail.title())
    return ""


def locations_country(locs):
    cs = {entry_country(l) for l in locs}
    cs.discard("")
    return next(iter(cs)) if len(cs) == 1 else ""


# ---- parse: Simplify -------------------------------------------------------
def parse_simplify(listings, employment_type=""):
    """Pure.  Live rows only (active true, is_visible not false), one per id."""
    out, seen = [], set()
    for x in listings or []:
        if not isinstance(x, dict) or x.get("active") is not True or x.get("is_visible") is False:
            continue
        jid = str(x.get("id") or "")
        url = x.get("url") or ""
        if not jid or not url or jid in seen:
            continue
        seen.add(jid)
        locs = [l for l in (x.get("locations") or []) if isinstance(l, str) and l.strip()]
        loc = "; ".join(l.strip() for l in locs)
        remote = us_geo.has_remote_word(loc)
        r = cc.safe_row(cc.row(source="simplify", source_type="board", job_id=jid,
                          company=(x.get("company_name") or "").strip(), title=(x.get("title") or "").strip(),
                          location=loc, country=locations_country(locs), employment_type=employment_type,
                          work_mode="Remote" if remote else "", remote=remote,
                          posted=cc.ymd(ts=x.get("date_posted")), apply_url=url, board="simplify",
                          board_url=x.get("company_url") or ""))
        if r:
            out.append(r)
    return out


# ---- parse: Wellfound ------------------------------------------------------
_NEXT = re.compile(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', re.S)
_JT = {"full-time": "Full-time", "part-time": "Part-time", "contract": "Contract", "internship": "Internship"}


def parse_wellfound(html):
    """Pure.  Rows from the __NEXT_DATA__ apollo state; [] for a clean page with no jobs;
    None when __NEXT_DATA__ / the apollo state is missing or malformed (a parse failure)."""
    m = _NEXT.search(html or "")
    if not m:
        return None
    try:
        data = json.loads(m.group(1))["props"]["pageProps"]["apolloState"]["data"]
    except (ValueError, KeyError, TypeError):
        return None
    if not isinstance(data, dict):
        return None
    startup_of = {}
    for k, s in data.items():
        if k.startswith("StartupResult") and isinstance(s, dict):
            for ref in s.get("highlightedJobListings") or []:
                if isinstance(ref, dict) and ref.get("__ref"):
                    startup_of[ref["__ref"]] = s
    out, seen = [], set()
    for k, j in data.items():
        if not k.startswith("JobListingSearchResult") or not isinstance(j, dict):
            continue
        jid = str(j.get("id") or "")
        if not jid or jid in seen:
            continue
        seen.add(jid)
        s = startup_of.get(k) or {}
        slug = j.get("slug") or ""
        url = "%s/jobs/%s%s" % (WF_HOST, jid, "-" + slug if slug else "")
        locs = []
        for l in j.get("locationNames") or []:
            if isinstance(l, str) and l.strip() and l.strip() not in locs:
                locs.append(l.strip())
        cfg = j.get("remoteConfig") or {}
        remote = bool(j.get("remote")) or cfg.get("kind") == "REMOTE"
        r = cc.safe_row(cc.row(source="wellfound", source_type="board", job_id=jid, company=s.get("name") or "",
                          title=(j.get("title") or "").strip(), location="; ".join(locs),
                          country=locations_country(locs), employment_type=_JT.get(j.get("jobType") or "", ""),
                          work_mode="Remote" if remote else "", remote=remote,
                          posted=cc.ymd(ts=j.get("liveStartAt")), apply_url=url, job_url=url, board="wellfound",
                          board_url=("%s/company/%s" % (WF_HOST, s["slug"])) if s.get("slug") else ""))
        if r:
            out.append(r)
    return out


def wellfound_urls(allowed):
    """(urls to fetch, urls robots forbids).  Role routes only."""
    ok, no = [], []
    for r in WELLFOUND_ROLES:
        for p in ("/role/%s" % r, "/role/r/%s" % r):
            (ok if allowed(p) else no).append(WF_HOST + p)
    return ok, no


# ---- http -------------------------------------------------------------------
class Client:
    def __init__(self, budget, sess=None, sleep=time.sleep, clock=time.time):
        """budget seconds, counted from start_wellfound() (Simplify's 26 MB does not eat it)."""
        self.s = sess or cc.session()
        self.budget, self.clock = budget, clock
        self.deadline = clock() + budget
        self.sleep = sleep
        self.last = 0.0
        self.requests = 0
        self.blocked = False

    def start_wellfound(self):
        self.deadline = self.clock() + self.budget

    def simplify(self, url):
        """Parsed JSON list, or None after 3 attempts (refusal, non-200, bad JSON)."""
        for i in range(3):
            self.requests += 1
            try:
                r = self.s.get(url, timeout=120)
                if r.status_code == 200:
                    d = r.json()
                    if isinstance(d, list):
                        return d
            except (requests.RequestException, ValueError):
                pass
            if i < 2:
                self.sleep(SIMPLIFY_BACKOFF[i])
        return None

    def wellfound(self, url):
        """HTML for a 200; "" for a 404 (no such page, not a failure); None for a skipped
        page (5xx/error x2).  Raises Refused on
        the first 403/429/503 or challenge, Stop at the deadline."""
        errs = 0
        while True:
            if self.clock() >= self.deadline:
                raise Stop("budget")
            gap = WF_SPACING - (self.clock() - self.last)
            if gap > 0:
                self.sleep(gap)
            self.last = self.clock()
            self.requests += 1
            try:
                r = self.s.get(url, timeout=40, headers={"Accept": "text/html"})
            except requests.RequestException:
                errs += 1
                if errs > 1:
                    return None
                continue
            st, body = r.status_code, r.text
            if st in (403, 429, 503) or cc.is_challenge(st, body):
                self.blocked = True
                raise Refused("HTTP %s" % st)
            if st == 200:
                return body
            if st == 404:
                return ""
            errs += 1
            if errs > 1:
                return None


# ---- run --------------------------------------------------------------------
def run_simplify(cl, out, st, today):
    """Returns (ok, n_rows).  A file that fetches replaces its old Simplify rows
    wholesale (closed jobs leave now); a file that fails -- or parses to 0 live rows --
    keeps its old rows through the keep window, and the other file still merges."""
    rows, failed, fresh_types = [], 0, set()
    for url, et in SIMPLIFY_FILES:
        data = cl.simplify(url)
        if data is None:
            print("  simplify: %s gave up after 3 attempts, old rows kept" % url.split("/")[4], flush=True)
            failed += 1
            continue
        part = parse_simplify(data, et)
        print("  simplify: %-22s %6d listings -> %5d live rows" % (url.split("/")[4], len(data), len(part)), flush=True)
        if not part:
            print("  simplify: %s parsed to 0 live rows: treated as failed, old rows kept" % url.split("/")[4], flush=True)
            failed += 1
            continue
        fresh_types.add(et)
        rows.extend(part)
    uniq = list({r["job_id"]: r for r in rows}.values())
    if rows:
        # which file an old row came from: parse_simplify types it with the file's
        # employment_type ("" new-grad, "Internship" internships)
        replaced = lambda r: (r.get("source") == "simplify"  # noqa: E731
                              and (r.get("employment_type") or "") in fresh_types)
        cc.keep_window_merge(out, uniq, keep_days=KEEP_DAYS, today=today, drop=replaced)
    st["simplify"] = {"last_run": today, "rows": len(uniq), "failed_files": failed}
    return failed == 0, len(uniq)


def run_wellfound(cl, out, st, today):
    """Returns (ok, n_rows).  ok False on robots unreadable, a refusal/challenge, or skipped pages."""
    if hasattr(cl, "start_wellfound"):
        cl.start_wellfound()
    try:
        txt = cl.wellfound(WF_HOST + "/robots.txt")
    except (Refused, Stop):
        txt = None
    if not txt or "user-agent" not in txt.lower():
        print("  wellfound: robots.txt unreadable; fetching nothing", flush=True)
        st["wellfound"] = {"last_run": today, "rows": 0, "status": "robots unreadable"}
        return False, 0
    urls, no = wellfound_urls(robots_checker(txt))
    for u in no:
        print("  wellfound: %s disallowed by robots.txt, skipped" % u, flush=True)
    rows, skipped, status = {}, 0, "clean"
    parse_fail = pages_ok = 0
    for u in urls:
        try:
            html = cl.wellfound(u)
        except Refused as e:
            status = "challenge/refusal (%s) on %s: Wellfound ended for this run" % (e, u)
            print("  wellfound: " + status, flush=True)
            break
        except Stop:
            status = "budget"
            break
        if html is None:
            skipped += 1
            continue
        if html == "":
            print("  wellfound: %s 404 (no such role page)" % u, flush=True)
            continue
        part = parse_wellfound(html)
        if part is None:
            parse_fail += 1
            print("  wellfound: %s 200 but no apollo state (parse failure)" % u, flush=True)
            continue
        pages_ok += 1
        for r in part:
            rows[r["job_id"]] = r
        print("  wellfound: %-62s %3d rows" % (u, len(part)), flush=True)
    if rows:
        cc.keep_window_merge(out, list(rows.values()), keep_days=KEEP_DAYS, today=today)
    if parse_fail:
        status += "; parse failure on %d page(s)" % parse_fail
    elif pages_ok and not rows:
        status += "; every page parsed to 0 rows"
        parse_fail = 1
    st["wellfound"] = {"last_run": today, "rows": len(rows), "status": status, "skipped": skipped}
    return status.split(";")[0] in ("clean", "budget") and not skipped and not parse_fail, len(rows)


def main(argv=None, client=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join(BASE, "contract_norm", "startupboards.jsonl"))
    ap.add_argument("--only", choices=["simplify", "wellfound"], default=None)
    a = ap.parse_args(argv)
    budget = float(os.environ.get("WELLFOUND_BUDGET_MIN", "15")) * 60
    t0 = time.time()
    out_dir = os.path.dirname(os.path.abspath(a.out))
    os.makedirs(out_dir, exist_ok=True)
    st_path = os.path.join(out_dir, "startupboards_state.json")
    st = cc.load_state(st_path)
    today = datetime.now(timezone.utc).date().isoformat()
    cl = client or Client(budget)
    rc, total = 0, 0
    for name, fn in (("simplify", run_simplify), ("wellfound", run_wellfound)):
        if a.only and a.only != name:
            continue
        ok, n = fn(cl, a.out, st, today)
        total += n
        if not ok:
            rc = 1
        cc.save_state(st_path, st)
    print("startupboards: %d rows this run, %d requests, %.0fs (rc=%d)" % (total, cl.requests, time.time() - t0, rc))
    return rc


if __name__ == "__main__":
    sys.exit(main())
