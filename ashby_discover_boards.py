#!/usr/bin/env python3
"""
ashby_discover_boards.py
Discover every Ashby job-board slug we can find (mirrors
greenhouse_discover_boards.py). Source families:

  1. Wayback Machine CDX (paged, resumable) over three host patterns:
       jobs.ashbyhq.com/*
       api.ashbyhq.com/posting-api/job-board/*
       *.ashbyhq.com/*                (catch-all: embeds, other subdomains)
     Per-host collapse length: urlkey prefix must cover
     "com,ashbyhq,<host>)/<fixed path>" plus ~18 chars of slug.
  2. getro_ats_slugs.json["ashby"] (slug -> job count, pre-extracted).
  3. grep of getro_all_jobs.jsonl for ashby URLs.
  4. grep of all_jobs_master.csv for ashby URLs.
  5. grep of contract_norm/ats_all_ashby.jsonl (the older contract-only pull).

Learned 2026-07-23 (probed against the live API):
  - Slugs are CASE-INSENSITIVE (COSTANOAVC == costanoavc) -> lowercase.
  - A dead slug returns a bare 404 "Not Found" (not JSON).
  - The posting API returns ALL jobs in one response; no pagination.
  - ?includeCompensation=true adds structured salary (min/max/currency/
    interval) — Ashby is the only one of our ATS pipes with real pay data.

Resumable: per-(host,page) state in ashby_discovery_state.json; raw CDX rows
append to ashby_wayback_urls.txt. Output: ashby_candidates.csv
(slug, sources). Exits non-zero while CDX pages are still missing.
"""

import csv
import json
import os
import random
import re
import subprocess
import sys
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

import slug_common as sc          # validate(): CDX 200-with-HTML discriminator
import candidates_common as cnd
import cdx_common as cdx          # the rolling window; see its docstring

BASE = os.path.dirname(os.path.abspath(__file__))
STATE_JSON = os.path.join(BASE, "ashby_discovery_state.json")
RAW_TXT = os.path.join(BASE, "ashby_wayback_urls.txt")
GETRO_JSONL = os.path.join(BASE, "getro_all_jobs.jsonl")
GETRO_SLUGS = os.path.join(BASE, "getro_ats_slugs.json")
# sources tags this script derives itself; any other tag is carried forward.
OWN_TAGS = {"wayback", "getro", "alljobs", "ats", "sidecar"}
ALLJOBS_CSV = os.path.join(BASE, "all_jobs_master.csv")
ATS_JSONL = os.path.join(BASE, "contract_norm", "ats_all_ashby.jsonl")
OUT_CSV = os.path.join(BASE, "ashby_candidates.csv")

CDX = "https://web.archive.org/cdx/search/cdx"
HOSTS = [  # (tag, url pattern, collapse)
    ("jobs", "jobs.ashbyhq.com/*", "urlkey:36"),
    ("api", "api.ashbyhq.com/posting-api/job-board/*", "urlkey:57"),
    ("any", "*.ashbyhq.com/*", "urlkey:50"),
]
WORKERS = 6
# 6 is right on run_all's critical path (~8 min of backoff, then give up and
# retry the same window tomorrow).  A standalone catch-up wants to ride out a
# throttle window instead: CDX_TRIES=12 roughly doubles the patience.  CDX
# serves us selectively rather than banning us -- on 2026-09-02 it answered
# dover's 3-page prefix while refusing lever's 367-page one in the same minute.
TRIES = int(os.environ.get("CDX_TRIES") or 6)
TIMEOUT = 150
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
      "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36")

# Path segments that are never a board slug.
JUNK = {"", "api", "posting-api", "job-board", "embed", "favicon.ico",
        "robots.txt", "sitemap.xml", "assets", "static", "img", "images",
        "css", "js", "fonts", "_next", "undefined", "null", "error",
        "application", "jobs", "job", "login", "signup", "dashboard",
        "settings", "admin", "auth", "oauth", "logout", "index.html"}

_lock = threading.Lock()
_state = {}


def load_state():
    global _state
    _state = cdx.load(STATE_JSON, ref=RAW_TXT)


def save_state():
    cdx.save(STATE_JSON, _state)


def cdx_get(session, params, expect="urls"):
    # The body is validated, not just the status code.  web.archive.org serves
    # nginx 503/504 error pages WITH HTTP 200; returning that text made the
    # caller write HTML into the URL dump and mark the page permanently done,
    # which is why published slug baselines never reproduced.  slug_common
    # already owns the marker list, so reuse it rather than fork it.
    # SHARED CIRCUIT BREAKER (slug_common), added 2026-09-02.  The ladder
    # below costs 705-735s for one permanently-failing request, and nothing
    # used to connect one failure to the next -- so a total outage cost this
    # script TRIES x pages of independent backoff and it never finished.  Once
    # the archive has refused CDX_BREAKER_LIMIT requests in a row, give up
    # instantly so the caller reaches its offline path while it still can.
    sc.cdx_breaker_check()
    last = None
    for attempt in range(TRIES):
        try:
            r = session.get(CDX, params=params, timeout=TIMEOUT)
            if r.status_code == 200:
                ok, why = sc.validate(r.text, expect)
                if ok:
                    sc.cdx_breaker_reset()
                    return r.text
                last = "bad-body: " + why
            else:
                last = f"HTTP {r.status_code}"
        except requests.RequestException as e:
            last = f"{type(e).__name__}"
        # No sleep after the final attempt: 240s of waiting on the way to
        # raising anyway.
        if attempt < TRIES - 1:
            time.sleep(min(15 * (2 ** attempt), 240) + random.uniform(0, 5))
    sc.cdx_breaker_record(last)
    raise RuntimeError(f"CDX failed after {TRIES} tries: {last}")


def numpages(session, pattern, since=None):
    """Pages in this pattern's WINDOW.  Cached per (pattern, window), so a new
    window always re-asks -- the permanent memo here is what froze the pipe."""
    key = cdx.cache_key(pattern, since)
    if key in _state["numpages"]:
        return _state["numpages"][key]
    params = {"url": pattern, "showNumPages": "true"}
    params.update(cdx.params(since))
    n = int(cdx_get(session, params, expect="int").strip() or 0)
    with _lock:
        _state["numpages"][key] = n
        save_state()
    return n


def fetch_page(tag, pattern, collapse, page, since=None):
    session = requests.Session()
    session.headers["User-Agent"] = UA
    params = {"url": pattern, "fl": "original", "collapse": collapse,
              "page": str(page)}
    params.update(cdx.params(since))
    text = cdx_get(session, params)
    lines = [ln for ln in text.splitlines() if ln.strip()]
    with _lock:
        with open(RAW_TXT, "a", encoding="utf-8") as f:
            for ln in lines:
                f.write(f"{tag}\t{ln}\n")
        _state["pages_done"][cdx.page_key(tag, since, page)] = len(lines)
        save_state()
    return len(lines)


def crawl_wayback():
    session = requests.Session()
    session.headers["User-Agent"] = UA
    jobs = []
    for tag, pattern, collapse in HOSTS:
        since = cdx.since_for(_state, pattern, STATE_JSON)
        age = cdx.age_days(_state, pattern, STATE_JSON)
        n = numpages(session, pattern, since)
        print(cdx.describe(tag, pattern, since, n, _state)
              + (f", last crawl {age}d ago" if age is not None else ""),
              flush=True)
        cdx.verify(_state, pattern, since, n)
        for p in range(n):
            if cdx.page_key(tag, since, p) not in _state["pages_done"]:
                jobs.append((tag, pattern, collapse, p, since))
    random.shuffle(jobs)  # spread hosts across workers
    print(f"{len(jobs)} CDX pages to fetch", flush=True)
    if jobs:
        done = 0
        t0 = time.time()
        with ThreadPoolExecutor(max_workers=WORKERS) as ex:
            futs = {ex.submit(fetch_page, t, pat, col, p, s): (t, p)
                    for t, pat, col, p, s in jobs}
            for fut in as_completed(futs):
                tag, p = futs[fut]
                try:
                    fut.result()
                except Exception as e:  # noqa: BLE001 — page retried on re-run
                    print(f"  PAGE FAIL {tag}:{p}: {e}", flush=True)
                    continue
                done += 1
                if done % 10 == 0:
                    rate = (time.time() - t0) / done
                    eta = rate * (len(jobs) - done) / 60
                    print(f"  {done}/{len(jobs)} pages, eta {eta:.0f}m",
                          flush=True)
        missing = sum(1 for t, _pat, _c, p, s in jobs
                      if cdx.page_key(t, s, p) not in _state["pages_done"])
        if missing:
            raise SystemExit(f"{missing} CDX pages still missing — re-run")

    # Clean window: every page landed.  This is AFTER the missing-pages check on
    # purpose -- stamping a partial window would move the next one past the
    # pages this one failed to fetch, and they would never be asked for again.
    for _tag, pattern, _c in HOSTS:
        cdx.mark_crawled(_state, pattern)
    npruned = cdx.prune(_state)
    save_state()
    if npruned:
        print(f"cdx: pruned {npruned} window page(s) older than "
              f"{cdx.KEEP_DAYS}d", flush=True)


# jobs.ashbyhq.com/<slug>[/<uuid>[/application]]
PATH_RE = re.compile(r"^https?://jobs\.ashbyhq\.com/([^/?#]+)", re.I)
# api.ashbyhq.com/posting-api/job-board/<slug>
API_RE = re.compile(
    r"^https?://api\.ashbyhq\.com/posting-api/job-board/([^/?#]+)", re.I)
# embeds sometimes carry ?jobBoardName=<slug>
NAME_RE = re.compile(r"[?&]jobBoardName=([^&#]+)", re.I)
# Inner SPACES are legal.  Ashby board names are display names ("Hippocratic
# AI"), carried in URLs as %20; clean() unquotes them, so the old pattern
# ([a-z0-9_.-] only) dropped every one -- 55 getro slugs and 62 boards in the
# master, reachable only through ats_fetch.  Measured 2026-10-10: the posting
# API answers job-board/hippocratic%20ai 200 with 50 jobs (and the hyphenated
# guess 404s); ashby_fetch_jobs quotes the slug with safe="".  clean() strips,
# so a slug can still never start or end with a space.
SLUG_OK = re.compile(r"^[a-z0-9][a-z0-9 _.-]{0,79}$")
# A bare UUID is a posting id, not a board slug.
UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-"
                     r"[0-9a-f]{4}-[0-9a-f]{12}$")


def clean(seg):
    seg = urllib.parse.unquote(urllib.parse.unquote(seg)).strip().lower()
    if seg in JUNK or UUID_RE.match(seg) or not SLUG_OK.match(seg):
        return None
    return seg


def slugs_of(url):
    """Yield every board slug found in one URL."""
    url = url.strip()
    for rx in (PATH_RE, API_RE):
        m = rx.match(url)
        if m:
            s = clean(m.group(1))
            if s:
                yield s
    if "ashbyhq" in url.lower():
        for m in NAME_RE.finditer(url):
            s = clean(m.group(1))
            if s:
                yield s


GREP_PAT = (r"jobs\.ashbyhq\.com/[^\"'[:space:]\\]+"
            r"|api\.ashbyhq\.com/posting-api/job-board/[A-Za-z0-9_%.-]+")


def grep_file(path, src, add):
    if not os.path.exists(path):
        print(f"  ({src}: {os.path.basename(path)} missing, skipped)",
              flush=True)
        return
    with open(path, "rb") as fh:
        out = subprocess.run(["grep", "-aoE", GREP_PAT], stdin=fh,
                             capture_output=True, text=True).stdout
    hits = set(out.splitlines())
    for u in hits:
        for s in slugs_of("https://" + u if not u.startswith("http") else u):
            add(s, src)
    print(f"  {src}: {len(hits)} url hits", flush=True)


def main():
    load_state()
    # WAYBACK IS OPT-IN as of 2026-09-02, and never fatal.
    #
    # crawl_wayback() used to be the second statement of main() with nothing
    # catching it, so a 429 raised out of numpages() and the ENTIRE offline
    # half below never ran: the re-parse of the raw dump already on disk, the
    # greps of getro_all_jobs.jsonl and all_jobs_master.csv, the candidate
    # rebuild, and candidates_common.readmit.  None of that needs an archive.
    # An outage therefore cost total discovery for this family rather than
    # reduced discovery -- and on 2026-09-02 web.archive.org refused every
    # request for over 24 hours, so "reduced" was the only option on offer.
    #
    # Nothing is lost by skipping: cdx_common.mark_crawled only stamps
    # last_crawl after a window comes back whole, so an unattempted window is
    # re-asked for in full by the next run that passes --cdx / CDX_ENABLE=1.
    # Failing before any page lands also writes neither *_wayback_urls.txt nor
    # *_discovery_state.json, which matters: cdx_common._infer_day derives the
    # window from their mtimes, so touching either here would jump the window
    # to today and silently skip every capture since July.
    # SystemExit too, and deferred rather than swallowed.  crawl_wayback()
    # signals "pages still missing" (and cdx.verify a bad page count) with
    # SystemExit, which `except Exception` does not catch -- so from 2026-10-01
    # every ashby-disc run died before a single grep and the candidate CSV was
    # never rebuilt.  The greps below need no archive; they run regardless and
    # the exit is re-raised at the end so run_all still sees the failure.
    crawl_exit = None
    if "--cdx" in sys.argv or os.environ.get("CDX_ENABLE") == "1":
        try:
            crawl_wayback()
        except (Exception, SystemExit) as e:      # noqa: BLE001
            if isinstance(e, SystemExit):
                crawl_exit = e
            print("CDX UNAVAILABLE (%s: %s) -- continuing with the corpus "
                  "greps and the cached dump; the window is left unstamped "
                  "so the next run retries this exact gap"
                  % (type(e).__name__, str(e)[:90]), flush=True)
    else:
        print("Wayback crawl SKIPPED (opt-in; pass --cdx or CDX_ENABLE=1) -- "
              "harvesting from the cached dump and the corpus greps",
              flush=True)

    cand = {}  # slug -> set(sources)

    def add(slug, src):
        cand.setdefault(slug, set()).add(src)

    n_raw = 0
    if os.path.exists(RAW_TXT):
        with open(RAW_TXT, encoding="utf-8") as f:
            for line in f:
                n_raw += 1
                _tag, _, url = line.partition("\t")
                for s in slugs_of(url):
                    add(s, "wayback")

    # pre-extracted ashby slugs from the getro build
    if os.path.exists(GETRO_SLUGS):
        try:
            with open(GETRO_SLUGS, encoding="utf-8") as f:
                slugs = json.load(f).get("ashby", {})
            for s in slugs:
                t = clean(str(s))
                if t:
                    add(t, "getro")
            print(f"  getro-slugs: {len(slugs)} slugs", flush=True)
        except (ValueError, OSError) as e:
            print(f"  getro-slugs failed: {e}", flush=True)

    grep_file(GETRO_JSONL, "getro", add)
    grep_file(ALLJOBS_CSV, "alljobs", add)
    grep_file(ATS_JSONL, "ats", add)

    # Other producers' sidecars (careers_, aisafety_ ...); ashby_fetch_jobs
    # reads only this CSV.
    for s in cnd.sidecar_slugs("ashby", base=BASE,
                               exclude={os.path.basename(GETRO_SLUGS)}):
        t = clean(str(s))
        if t:
            add(t, "sidecar")

    # LOCKED: alt_discover_boards merges into this file in parallel.
    with cnd.csv_lock(OUT_CSV):
        _prev = cnd.snapshot(OUT_CSV)
        for t, tags in cnd.foreign_tags(_prev, "slug", OWN_TAGS).items():
            if t in cand:
                cand[t] |= tags
        # Atomic: ashby_fetch_jobs and ats_fetch read this file, and a plain
        # open("w") showed them an empty or half-written CSV for the length
        # of the write.
        cnd.write_rows(OUT_CSV, ["slug", "sources"],
                       [{"slug": slug, "sources": "|".join(sorted(cand[slug]))}
                        for slug in sorted(cand)])

        cnd.readmit(OUT_CSV, _prev, ('slug',))
    print(f"{n_raw} raw wayback rows -> {len(cand)} candidate slugs "
          f"-> {OUT_CSV}", flush=True)

    if crawl_exit is not None:
        # Candidates are written; NOW report the crawl's failure.
        raise crawl_exit


if __name__ == "__main__":
    main()
