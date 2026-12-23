#!/usr/bin/env python3
"""Fetch the *.rippling-ats.com per-tenant boards.

WHY THIS IS A SEPARATE SCRIPT
    slug_common.APEXES harvests two rippling URL spaces, and until 2026-08-24
    both fed one candidate pool that was probed against
    api.rippling.com/platform/api/ats/v1/board/{slug}/jobs.  A tenant HOST is
    not a board SLUG, so 569 of 587 tenant-only identifiers were recorded
    "dead" -- including 9 hosts all_jobs_master.csv sees real jobs on.

    Measured over the 75 tenants that appear as real hostnames in
    slug_wayback_urls.txt: 48 now 302 to app.rippling.com/apps_sso_direct
    (Rippling retired the product for them) and 27 still serve job boards.
    Those 27 do NOT run on Rippling's own stack -- the pages load
    assets.applicant-tracking.com CSS -- and they expose no JSON: jobs.json,
    api/jobs, ?format=json, .rss and /feed are all 404.  So this is an HTML
    scraper, and it is the only rippling code that has to be.

    The listing page is self-contained: one GET yields every posting, with
    id, title, location and a description snippet.  There is no per-job
    request and no posted date anywhere on the page, so these rows fall back
    to the shared first_seen ledger and say so.

OUTPUT
    Records use the SAME envelope as rippling_all_jobs.jsonl, so
    rippling_build_sheet.py reads both files through one norm().  job_url is
    written as {tenant}.rippling-ats.com/job/{id}/{slug}, which is the exact
    shape all_jobs_build.canon_key already parses -- these rows therefore
    dedupe against the copies Getro syndicates instead of double-counting.

USAGE
    python3 rippling_tenant_fetch.py
    SMOKE=20 python3 rippling_tenant_fetch.py
"""
import concurrent.futures as cf
import csv
import html
import json
import os
import re
import sys
import threading
import time
from datetime import datetime, timezone

import requests

BASE = os.path.dirname(os.path.abspath(__file__))
SMOKE = int(os.environ.get("SMOKE") or 0)
PFX = "smoke_" if SMOKE else ""

CAND_CSV = os.path.join(BASE, PFX + "rippling-tenant_candidates.csv")
BOARDS_CSV = os.path.join(BASE, PFX + "rippling_tenant_boards.csv")
OUT_JSONL = os.path.join(BASE, PFX + "rippling_tenant_all_jobs.jsonl")
LEDGER_JSON = os.path.join(BASE, PFX + "rippling_posted_ledger.json")

HOST = "https://%s.rippling-ats.com/"
JOB_URL = "https://%s.rippling-ats.com/job/%s/%s"
# The tell that Rippling retired the product for this tenant: the board host
# bounces to the logged-in app instead of serving a board.
RETIRED_RE = re.compile(r"apps_sso_direct", re.I)

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
      "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36")

WORKERS = int(os.environ.get("RIPPLING_TENANT_WORKERS") or 8)
RPS = float(os.environ.get("RIPPLING_TENANT_RPS") or 6.0)
TIMEOUT = 30
TRIES = 4

TODAY = datetime.now(timezone.utc).strftime("%Y-%m-%d")

_lock = threading.Lock()
_rate_lock = threading.Lock()
_next_t = [0.0]
_interval = [1.0 / RPS]

_JOB_BLOCK = re.compile(
    r'<div class="job-container" data-job-id="(\d+)"(.*?)(?=<div class="job-'
    r'container"|<footer|\Z)', re.S)
_HREF = re.compile(r'href="/job/\d+/([^"?#]+)"')
_H2 = re.compile(r"<h2[^>]*>(.*?)</h2>", re.S)
_LOC = re.compile(r'<div class="job-location">(.*?)</div>', re.S)
_TAG = re.compile(r"<[^>]+>")


def throttle():
    with _rate_lock:
        now = time.time()
        wait = _next_t[0] - now
        if wait > 0:
            time.sleep(wait)
            now = time.time()
        _next_t[0] = now + _interval[0]


def text(s):
    return html.unescape(_TAG.sub(" ", s or "")).replace("\xa0", " ").strip()


def get(sess, url):
    """Returns (status, final_url, body) or (None, "", "") on hard failure."""
    for attempt in range(TRIES):
        throttle()
        try:
            r = sess.get(url, timeout=TIMEOUT, allow_redirects=True)
            if r.status_code in (429, 403, 503):
                with _rate_lock:
                    _interval[0] = min(_interval[0] * 1.5, 1.0)
                time.sleep(5 * (attempt + 1))
                continue
            return r.status_code, r.url, r.text
        except requests.RequestException:
            time.sleep(2 * (attempt + 1))
    return None, "", ""


def parse_jobs(tenant, body):
    """Listing HTML -> list of job dicts in the rippling envelope's `job`
    shape.  Everything comes off the listing; there is no detail page worth
    a second request."""
    out = []
    remote_ids = set()
    m = re.search(r"&quot;remotePositions&quot;:\[([\d,\s]*)\]", body)
    if m:
        remote_ids = {x.strip() for x in m.group(1).split(",") if x.strip()}
    for jid, blk in _JOB_BLOCK.findall(body):
        h = _H2.search(blk)
        title = text(h.group(1)) if h else ""
        if not title:
            continue
        href = _HREF.search(blk)
        slug = href.group(1) if href else re.sub(r"[^a-z0-9]+", "-",
                                                 title.lower()).strip("-")
        lm = _LOC.search(blk)
        loc = text(lm.group(1)) if lm else ""
        if not loc and jid in remote_ids:
            loc = "Remote"
        out.append({
            "uuid": jid,
            "name": title,
            "url": JOB_URL % (tenant, jid, slug),
            "workLocation": {"label": loc, "id": loc},
            "department": {},
        })
    return out


def do_tenant(tenant):
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA})
    try:
        code, final, body = get(sess, HOST % tenant)
        if code is None:
            return tenant, "error", "", []
        if code >= 400:
            return tenant, "dead", "HTTP %d" % code, []
        if RETIRED_RE.search(final or ""):
            return tenant, "retired", "sso_redirect", []
        jobs = parse_jobs(tenant, body or "")
        company = ""
        m = re.search(r'<meta property="og:title" content="([^"]*)"', body or "")
        if m:
            company = html.unescape(m.group(1)).strip()
        return tenant, ("live" if jobs else "empty"), company, jobs
    finally:
        sess.close()


def main():
    if not os.path.exists(CAND_CSV):
        raise SystemExit("missing %s — run "
                         "slug_discover_boards.py --apex rippling-tenant"
                         % CAND_CSV)
    with open(CAND_CSV, newline="", encoding="utf-8") as f:
        tenants = [r["slug"].strip().lower()
                   for r in csv.DictReader(f) if r.get("slug", "").strip()]
    if SMOKE and len(tenants) > SMOKE:
        step = max(1, len(tenants) // SMOKE)
        tenants = tenants[::step][:SMOKE]
        print("SMOKE MODE: %d tenants, artifacts prefixed '%s'"
              % (len(tenants), PFX), flush=True)
    print("%d tenant hosts to check" % len(tenants), flush=True)

    ledger = {}
    if os.path.exists(LEDGER_JSON):
        try:
            with open(LEDGER_JSON, encoding="utf-8") as f:
                ledger = json.load(f)
        except (OSError, ValueError):
            ledger = {}

    counts = {}
    rows = []
    total = 0
    t0 = time.time()
    with open(OUT_JSONL, "w", encoding="utf-8") as out:
        with cf.ThreadPoolExecutor(max_workers=WORKERS) as ex:
            futs = [ex.submit(do_tenant, t) for t in tenants]
            for n, fut in enumerate(cf.as_completed(futs), 1):
                try:
                    tenant, status, company, jobs = fut.result()
                except Exception as e:              # noqa: BLE001
                    print("  ! %s" % str(e)[:100], flush=True)
                    continue
                counts[status] = counts.get(status, 0) + 1
                board_url = HOST % tenant
                with _lock:
                    for j in jobs:
                        key = "%s|%s" % (tenant, j["uuid"])
                        if key not in ledger:
                            ledger[key] = {"first_seen": TODAY}
                        out.write(json.dumps({
                            "slug": tenant,
                            "company": company or tenant,
                            "board_url": board_url,
                            "job": j,
                            "tenant_host": True,
                        }, ensure_ascii=False) + "\n")
                    total += len(jobs)
                    rows.append([tenant, status, company, board_url,
                                 len(jobs)])
                if n % 100 == 0:
                    print("  %d/%d  %s | %.0fs"
                          % (n, len(tenants),
                             " ".join("%s %d" % kv
                                      for kv in sorted(counts.items())),
                             time.time() - t0), flush=True)
                    out.flush()

    rows.sort()
    with open(BOARDS_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["tenant", "status", "company", "board_url", "n_jobs"])
        w.writerows(rows)

    # Re-read and MERGE immediately before writing.  This script shares
    # rippling_posted_ledger.json with rippling_fetch_jobs.py, which holds its
    # own copy in memory for the whole run and flushes it periodically.  Both
    # writing a start-of-run snapshot means whoever finishes last wins and the
    # other's keys vanish -- measured 2026-08-24: 780 tenant keys written,
    # then clobbered to 0 by the board fetch still running alongside.
    # run_all sequences these two, but the file must survive being wrong.
    merged = {}
    if os.path.exists(LEDGER_JSON):
        try:
            with open(LEDGER_JSON, encoding="utf-8") as f:
                cur = json.load(f)
            if isinstance(cur, dict):
                merged.update(cur)
        except (OSError, ValueError):
            pass
    for k, v in ledger.items():
        merged.setdefault(k, v)
    tmp = LEDGER_JSON + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(merged, f)
    os.replace(tmp, LEDGER_JSON)

    print("\nDone in %.0fs. %s" % (time.time() - t0,
          " ".join("%s %d" % kv for kv in sorted(counts.items()))), flush=True)
    print("%d job rows -> %s" % (total, OUT_JSONL), flush=True)
    print("%d tenants -> %s" % (len(rows), BOARDS_CSV), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
