#!/usr/bin/env python3
"""
lever_discover_boards.py
Discover every Lever job-board slug we can find, from two source families:

  1. Wayback Machine CDX (paged, resumable) over four hosts:
       jobs.lever.co/*  jobs.eu.lever.co/*
       api.lever.co/v0/postings/*  api.eu.lever.co/v0/postings/*
     Learned 2026-07-19:
       - regex `filter=` must be sent URL-encoded (--data-urlencode style)
       - `collapse=urlkey:40` crushes per-posting rows to ~1 row per slug
         (urlkey prefix "co,lever,jobs)/<slug>/..." — first 40 chars) while
         still surfacing slugs whose board ROOT page was never archived
       - ~25s per page regardless of rows; ~380 pages total -> thread pool
       - Common Crawl is useless here (only robots.txt rows; CCBot blocked)
  2. Our own getro_all_jobs.jsonl: apply URLs pointing at lever.co
     (pre-extracted by grep to lever_from_getro_raw.txt in the scratchpad,
      regenerated here directly if that file is missing).

IMPORTANT: Lever slugs are CASE-SENSITIVE (InfrastructureandCapitalProjects
is live, its lowercase 404s) — original casing is preserved everywhere.

Resumable AND re-crawlable: per-(host,window,page) state in
lever_discovery_state.json via cdx_common, which windows the crawl on capture
date (`from=`) so new captures are picked up every run instead of the pipe
declaring itself finished forever. Raw CDX rows append to
lever_wayback_urls.txt. Output: lever_candidates.csv (slug, eu_hint, sources).
"""

import csv
import os
import random
import re
import subprocess
import sys
import threading
import time
import urllib.parse

import requests

import slug_common as sc          # validate(): CDX 200-with-HTML discriminator
import candidates_common as cnd
import cdx_common as cdx          # the rolling window; see its docstring

BASE = os.path.dirname(os.path.abspath(__file__))
STATE_JSON = os.path.join(BASE, "lever_discovery_state.json")
RAW_TXT = os.path.join(BASE, "lever_wayback_urls.txt")
GETRO_JSONL = os.path.join(BASE, "getro_all_jobs.jsonl")
ALLJOBS_CSV = os.path.join(BASE, "all_jobs_master.csv")
OUT_CSV = os.path.join(BASE, "lever_candidates.csv")
# sources tags this script derives itself; any other tag is carried forward.
OWN_TAGS = {"wayback", "getro", "alljobs", "sidecar"}

# One pattern for every corpus grep.  greenhouse_discover_boards.py and
# ashby_discover_boards.py already read all_jobs_master.csv; lever read only the
# getro dump, which is 1.5M rows against the master's 4.65M.
GREP_PAT = r"(jobs|api)\.(eu\.)?lever\.co/(v0/postings/)?[A-Za-z0-9._-]+"

CDX = "https://web.archive.org/cdx/search/cdx"
HOSTS = [  # (tag, url pattern, eu_hint)
    ("us-jobs", "jobs.lever.co/*", False),
    ("eu-jobs", "jobs.eu.lever.co/*", True),
    ("us-api", "api.lever.co/v0/postings/*", False),
    ("eu-api", "api.eu.lever.co/v0/postings/*", True),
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

JUNK = {"favicon.ico", "robots.txt", "sitemap.xml", "$company", "undefined",
        "null", "apply", "login", "assets", "img", "css", "js", "v0",
        "postings", "posting", "api", "jobs", ""}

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


def fetch_page(tag, pattern, page, since=None):
    session = requests.Session()
    session.headers["User-Agent"] = UA
    params = {"url": pattern, "fl": "original", "collapse": "urlkey:40",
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
    for tag, pattern, _eu in HOSTS:
        since = cdx.since_for(_state, pattern, STATE_JSON)
        age = cdx.age_days(_state, pattern, STATE_JSON)
        n = numpages(session, pattern, since)
        print(cdx.describe(tag, pattern, since, n, _state)
              + (f", last crawl {age}d ago" if age is not None else ""),
              flush=True)
        cdx.verify(_state, pattern, since, n)
        for p in range(n):
            if cdx.page_key(tag, since, p) not in _state["pages_done"]:
                jobs.append((tag, pattern, p, since))
    random.shuffle(jobs)  # spread hosts across workers
    print(f"{len(jobs)} CDX pages to fetch", flush=True)
    if jobs:
        done = 0
        t0 = time.time()
        from concurrent.futures import ThreadPoolExecutor, as_completed
        with ThreadPoolExecutor(max_workers=WORKERS) as ex:
            futs = {ex.submit(fetch_page, t, pat, p, s): (t, p)
                    for t, pat, p, s in jobs}
            for fut in as_completed(futs):
                tag, p = futs[fut]
                try:
                    fut.result()
                except Exception as e:
                    print(f"  PAGE FAIL {tag}:{p}: {e}", flush=True)
                    continue
                done += 1
                if done % 20 == 0:
                    rate = (time.time() - t0) / done
                    eta = rate * (len(jobs) - done) / 60
                    print(f"  {done}/{len(jobs)} pages, eta {eta:.0f}m",
                          flush=True)
        missing = sum(1 for t, _pat, p, s in jobs
                      if cdx.page_key(t, s, p) not in _state["pages_done"])
        if missing:
            raise SystemExit(f"{missing} CDX pages still missing — re-run")

    # Clean window: every page landed.  This is AFTER the missing-pages check on
    # purpose -- stamping a partial window would move the next one past the
    # pages this one failed to fetch, and they would never be asked for again.
    for _tag, pattern, _eu in HOSTS:
        cdx.mark_crawled(_state, pattern)
    npruned = cdx.prune(_state)
    save_state()
    if npruned:
        print(f"cdx: pruned {npruned} window page(s) older than "
              f"{cdx.KEEP_DAYS}d", flush=True)


SEG_RE = re.compile(r"^https?://(?:jobs|api)\.(eu\.)?lever\.co/(.*)$")


def _grep(path):
    """Distinct Lever URLs in a corpus file.  Empty set when it is missing."""
    if not os.path.exists(path):
        print(f"  ({os.path.basename(path)} missing, skipped)", flush=True)
        return set()
    with open(path, "rb") as fh:
        out = subprocess.run(["grep", "-aoE", GREP_PAT], stdin=fh,
                             capture_output=True, text=True).stdout
    return set(out.splitlines())


def slug_of(url):
    """(slug, eu) from an archived URL, or (None, False)."""
    m = SEG_RE.match(url.strip())
    if not m:
        return None, False
    eu = bool(m.group(1))
    path = m.group(2)
    if path.startswith("v0/postings/"):
        path = path[len("v0/postings/"):]
    seg = path.split("/", 1)[0].split("?", 1)[0].split("#", 1)[0]
    seg = urllib.parse.unquote(seg).strip()
    if (not seg or seg in JUNK or len(seg) > 80
            or seg.lower() in ("favicon.ico", "robots.txt")
            or any(c in seg for c in "/\\<>\"' \t")):
        return None, eu
    return seg, eu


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

    cand = {}  # slug (exact case) -> {"eu": bool-any, "sources": set}

    def add(slug, eu, src):
        e = cand.setdefault(slug, {"eu": False, "sources": set()})
        e["eu"] = e["eu"] or eu
        e["sources"].add(src)

    n_raw = 0
    with open(RAW_TXT, encoding="utf-8") as f:
        for line in f:
            n_raw += 1
            tag, _, url = line.partition("\t")
            slug, eu = slug_of(url)
            if slug:
                add(slug, eu or tag.startswith("eu"), "wayback")

    # Getro dump: use pre-grepped file if present, else grep now
    scratch = os.environ.get("LEVER_SCRATCH", "")
    pre = os.path.join(scratch, "lever_from_getro_raw.txt") if scratch else ""
    if pre and os.path.exists(pre):
        with open(pre, encoding="utf-8") as f:
            for line in f:
                parts = line.split()
                if len(parts) == 2:
                    slug, eu = slug_of("https://" + parts[1])
                    if slug:
                        add(slug, eu, "getro")
    elif os.path.exists(GETRO_JSONL):
        for u in _grep(GETRO_JSONL):
            slug, eu = slug_of("https://" + u)
            if slug:
                add(slug, eu, "getro")

    # The finished corpus.  greenhouse and ashby have read this for weeks; lever
    # did not, so every Lever board reached only by another pipe was invisible
    # to this one.
    n0 = len(cand)
    hits = _grep(ALLJOBS_CSV)
    for u in hits:
        slug, eu = slug_of("https://" + u)
        if slug:
            add(slug, eu, "alljobs")
    if hits:
        print(f"  alljobs: {len(hits)} url hits, +{len(cand) - n0} new slugs",
              flush=True)

    # Other producers' sidecars (careers_, nonprofit_ ...).  lever_probe
    # reads only this CSV, so their lever keys reached no fetcher.  Parsed
    # through slug_of so case and junk rules match the primary path.
    for s in cnd.sidecar_slugs("lever", base=BASE):
        slug, eu = slug_of("https://jobs.lever.co/" + str(s))
        if slug:
            add(slug, eu, "sidecar")

    # LOCKED: alt_discover_boards merges into this file in parallel.
    with cnd.csv_lock(OUT_CSV):
        _prev = cnd.snapshot(OUT_CSV)
        for sl, tags in cnd.foreign_tags(_prev, "slug", OWN_TAGS,
                                         lower=False).items():
            if sl in cand:
                cand[sl]["sources"] |= tags
        with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["slug", "eu_hint", "sources"])
            for slug in sorted(cand, key=str.lower):
                e = cand[slug]
                w.writerow([slug, int(e["eu"]),
                            "|".join(sorted(e["sources"]))])

        # lever slugs are case-SENSITIVE — see candidates_common._key.
        cnd.readmit(OUT_CSV, _prev, ('slug',), lower=False)
    n_ci = len({s.lower() for s in cand})
    print(f"{n_raw} raw wayback rows -> {len(cand)} exact-case candidates "
          f"({n_ci} case-insensitive) -> {OUT_CSV}", flush=True)

    if crawl_exit is not None:
        # Candidates are written; NOW report the crawl's failure.
        raise crawl_exit


if __name__ == "__main__":
    main()
