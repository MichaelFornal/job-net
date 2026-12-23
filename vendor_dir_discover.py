#!/usr/bin/env python3
"""
vendor_dir_discover.py — SmartRecruiters slugs straight from the vendor's own
job directory.

  python3 vendor_dir_discover.py [--budget-min 45] [--max-queries N]
                                 [--phases titles,places,companies]
                                 [--all-countries] [--dry-run]

WHY THIS CHANNEL
----------------
jobs.smartrecruiters.com/sr-jobs/search?keyword=K is the public job search
behind SmartRecruiters' candidate site.  Every hit carries
company.identifier, which IS the board slug the fetcher uses
(api.smartrecruiters.com/v1/companies/{identifier}/postings).  Measured
2026-09-16: 352,156 postings; 338 keywords in 286 s, 0 errors, returned 1,621
companies of which 418 were not among our 7,389 -- and every one is a LIVE
board by construction, because it was read off a live posting.

SR identifiers are not guessable (ApexSystems3, McLarenRacingLtd1,
24-HourMedicalStaffingServicesLLC1), so name-guessing can never reach them;
Wayback/Common Crawl only see the ones somebody linked.  This is the only
channel that enumerates the platform itself.

TRAPS, all measured before a line was written
---------------------------------------------
* NO PAGINATOR.  offset / page / start / from / pageNumber / limit / size are
  all silently ignored: 200 + the same first 100 rows.  country / location /
  lat-lng / sort are ignored too.  Only `keyword` bites, so the only way deep
  is many keywords -- the same shape as themuse_fetch.py's search backend.
* `keyword` matches company names as well as titles ("NETZSCH" -> 57 rows, all
  NETZSCHGroup; "Ryanair" -> 95, all RyanairGroupHoldings), so the third phase
  aims queries at exactly the employers slug_universe.py says we lack.
  Multi-word names match loosely (OR-ish), which still harvests 100 rows.
* The API is case-insensitive (NETZSCHGroup and netzschgroup both answer 58),
  and smartrecruiters_candidates.csv is lowercase, so slugs are lowercased.
* A 200 with no `content` list is not "no results" -- it is a failure, and the
  keyword is NOT stamped (a stamped failure is a permanent hole; see the
  frozen-watermark lesson in run_all.rotate_family).

STATE is a TTL, never a completed watermark: vendor_dir_state.json holds
{keyword: yyyymmdd}; a keyword is due again after VENDOR_DIR_TTL_DAYS (14), so
postings that appear later are picked up without anyone deleting the file.

US-LEANING by default: an identifier is admitted only once a
row with location.country == "us" has been seen for it.  Non-US identifiers are
remembered in the state so a later US posting admits them.

SINKS: candidates_common.locked_merge into smartrecruiters_candidates.csv
(tag `srdir`, name_hint = the company name), and vendordir_ats_slugs.json,
which ats_fetch.load_slugs() already globs -- so the next `ats` chain fetches
them with no further wiring.
"""
import argparse
import datetime
import json
import os
import sys
import time

import requests

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)

import candidates_common as cnd  # noqa: E402

SMOKE = int(os.environ.get("SMOKE") or 0)
PFX = "smoke_" if SMOKE else ""
STATE_JSON = os.path.join(BASE, PFX + "vendor_dir_state.json")
SIDECAR = os.path.join(BASE, PFX + "vendordir_ats_slugs.json")
CAND_CSV = os.path.join(BASE, PFX + "smartrecruiters_candidates.csv")
REAL_CAND_CSV = os.path.join(BASE, "smartrecruiters_candidates.csv")

SEARCH = "https://jobs.smartrecruiters.com/sr-jobs/search"
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0 Safari/537.36")
TTL_DAYS = int(os.environ.get("VENDOR_DIR_TTL_DAYS") or 14)
GAP = float(os.environ.get("VENDOR_DIR_GAP") or 0.4)
FLUSH_EVERY = 100
# Broad phases stop early once they stop paying: fewer than SAT_MIN new
# identifiers across the last SAT_WINDOW queries.  The keywords stay due, so
# the next run resumes the phase where this one left it.
SAT_WINDOW, SAT_MIN = 150, 5
MAX_FAILS = 6            # consecutive failures before the host is called down
FAMILY = "smartrecruiters"

US_PLACES = [
    "alabama", "alaska", "arizona", "arkansas", "california", "colorado",
    "connecticut", "delaware", "florida", "georgia", "hawaii", "idaho",
    "illinois", "indiana", "iowa", "kansas", "kentucky", "louisiana", "maine",
    "maryland", "massachusetts", "michigan", "minnesota", "mississippi",
    "missouri", "montana", "nebraska", "nevada", "new hampshire",
    "new jersey", "new mexico", "new york", "north carolina", "north dakota",
    "ohio", "oklahoma", "oregon", "pennsylvania", "rhode island",
    "south carolina", "south dakota", "tennessee", "texas", "utah", "vermont",
    "virginia", "washington", "west virginia", "wisconsin", "wyoming",
    "puerto rico",
    "boston", "worcester", "springfield", "providence", "hartford",
    "new haven", "stamford", "albany", "buffalo", "rochester", "syracuse",
    "newark", "jersey city", "philadelphia", "pittsburgh", "baltimore",
    "richmond", "norfolk", "raleigh", "durham", "charlotte", "greensboro",
    "atlanta", "savannah", "charleston", "columbia", "jacksonville",
    "orlando", "tampa", "miami", "fort lauderdale", "west palm beach",
    "boca raton", "naples", "nashville", "memphis", "knoxville",
    "louisville", "lexington", "birmingham", "huntsville", "new orleans",
    "baton rouge", "houston", "dallas", "fort worth", "austin",
    "san antonio", "el paso", "oklahoma city", "tulsa", "little rock",
    "kansas city", "st. louis", "omaha", "des moines", "minneapolis",
    "milwaukee", "madison", "chicago", "indianapolis", "columbus",
    "cleveland", "cincinnati", "detroit", "grand rapids", "ann arbor",
    "denver", "boulder", "colorado springs", "salt lake city", "phoenix",
    "scottsdale", "tucson", "albuquerque", "las vegas", "reno", "boise",
    "seattle", "tacoma", "spokane", "portland", "sacramento",
    "san francisco", "oakland", "san jose", "palo alto", "mountain view",
    "los angeles", "long beach", "irvine", "san diego", "riverside",
    "fresno", "honolulu", "anchorage", "cambridge", "burlington",
    "manchester", "wilmington", "annapolis", "arlington", "alexandria",
    "reston", "herndon", "remote",
]


def today():
    return datetime.date.today().strftime("%Y%m%d")


def due(stamp):
    if not stamp:
        return True
    try:
        d = datetime.datetime.strptime(stamp, "%Y%m%d").date()
    except ValueError:
        return True
    return (datetime.date.today() - d).days >= TTL_DAYS


def load_json(path, default):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def save_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f)
    os.replace(tmp, path)


def keyword_plan(phases):
    """[(phase, keyword)] in run order, deduped across phases."""
    import slug_universe as U
    plan, seen = [], set()

    def put(phase, kw):
        k = " ".join((kw or "").lower().split())
        if len(k) >= 3 and k not in seen:
            seen.add(k)
            plan.append((phase, k))

    for ph in phases:
        if ph == "titles":
            for w in U.load_title_words():
                put(ph, w)
        elif ph == "places":
            for w in US_PLACES:
                put(ph, w)
        elif ph == "companies":
            for r in U.load_universe():
                name = (r.get("company") or "").strip()
                if len(name) >= 4:
                    put(ph, name)
    return plan


class Host:
    """One polite client: fixed gap, a penalty that DECAYS, Retry-After."""

    def __init__(self):
        self.s = requests.Session()
        self.s.headers.update({"User-Agent": UA,
                               "Accept": "application/json",
                               "Referer": "https://jobs.smartrecruiters.com/"})
        self.penalty = 0.0
        self.clean = 0
        self.fails = 0
        self.next_t = 0.0

    def get(self, kw):
        wait = self.next_t - time.time()
        if wait > 0:
            time.sleep(wait)
        self.next_t = time.time() + GAP + self.penalty
        try:
            r = self.s.get(SEARCH, params={"keyword": kw}, timeout=30)
        except requests.RequestException as e:
            return self._fail("%s" % type(e).__name__)
        if r.status_code == 200:
            try:
                d = r.json()
            except ValueError:
                return self._fail("non-json 200")
            if not isinstance(d, dict) or not isinstance(
                    d.get("content"), list):
                return self._fail("200 without content")
            self.fails = 0
            self.clean += 1
            if self.penalty and self.clean >= 20:
                self.penalty = self.penalty / 2 if self.penalty > 0.5 else 0.0
                self.clean = 0
            return d
        if r.status_code in (429, 503, 502, 504):
            ra = r.headers.get("Retry-After") or ""
            self.penalty = min(60.0, max(2.0, self.penalty * 2))
            if ra.isdigit():
                self.next_t = time.time() + min(300, int(ra))
        return self._fail("HTTP %d" % r.status_code)

    def _fail(self, why):
        self.fails += 1
        self.clean = 0
        self.penalty = min(60.0, max(1.0, self.penalty * 2))
        return why          # a str is a failure; a dict is a response


def known_slugs():
    out = set()
    for p in {CAND_CSV, REAL_CAND_CSV}:
        for r in cnd.snapshot(p):
            s = (r.get("slug") or "").strip().lower()
            if s:
                out.add(s)
    for s in cnd.sidecar_slugs(FAMILY, base=BASE):
        out.add(s.lower())
    return out


def write_sidecar(slugs):
    """Grow-only {smartrecruiters: {slug: 1}}, atomic, under a lock."""
    with cnd.csv_lock(SIDECAR):
        d = load_json(SIDECAR, {})
        if not isinstance(d, dict):
            d = {}
        tgt = d.setdefault(FAMILY, {})
        for s in slugs:
            tgt.setdefault(s, 1)
        save_json(SIDECAR, d)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--budget-min", type=float, default=45.0)
    ap.add_argument("--max-queries", type=int, default=0)
    ap.add_argument("--phases", default="titles,places,companies")
    ap.add_argument("--all-countries", action="store_true",
                    help="admit identifiers with no US posting too")
    ap.add_argument("--dry-run", action="store_true",
                    help="query and report; write no state and no sinks")
    a = ap.parse_args()
    if SMOKE and not a.max_queries:
        a.max_queries = SMOKE
    deadline = time.time() + a.budget_min * 60

    st = load_json(STATE_JSON, {})
    fam = st.setdefault(FAMILY, {})
    kwst = fam.setdefault("kw", {})
    seen = fam.setdefault("seen", {})       # slug -> {"name", "us"}

    phases = [p for p in a.phases.split(",") if p]
    plan = [(ph, kw) for ph, kw in keyword_plan(phases) if due(kwst.get(kw))]
    known = known_slugs()
    print("vendor_dir_discover: %d keyword(s) due across %s; %d %s slugs "
          "already known; budget %.0f min%s"
          % (len(plan), ",".join(phases), len(known), FAMILY, a.budget_min,
             " [DRY RUN]" if a.dry_run else ""), flush=True)

    host = Host()
    admitted = {}                  # slug -> name, not yet flushed
    total_new = 0
    queries = rows = 0
    window = []
    skip_phase = set()
    stopped = ""
    stamps = {}

    def flush():
        nonlocal admitted, stamps
        if a.dry_run:
            admitted, stamps = {}, {}
            return
        if admitted:
            new = cnd.locked_merge(
                CAND_CSV, "slug",
                {s: {"name_hint": n} for s, n in admitted.items()},
                "srdir", lower=True,
                default_cols=["slug", "sources", "name_hint"])
            write_sidecar(admitted)
            print("  flush: +%d slug(s) -> %s" % (
                len(new), os.path.basename(CAND_CSV)), flush=True)
        kwst.update(stamps)
        save_json(STATE_JSON, st)
        admitted, stamps = {}, {}

    phase_q = {}
    try:
        for ph, kw in plan:
            if ph in skip_phase:
                continue
            if time.time() >= deadline:
                stopped = "budget"
                break
            if a.max_queries and queries >= a.max_queries:
                stopped = "max-queries"
                break
            d = host.get(kw)
            if isinstance(d, str):
                print("  fail %r: %s" % (kw, d), flush=True)
                if host.fails >= MAX_FAILS:
                    stopped = "host failing (%s)" % d
                    break
                continue
            queries += 1
            phase_q[ph] = phase_q.get(ph, 0) + 1
            new_here = 0
            for j in d["content"]:
                c = j.get("company") or {}
                slug = (c.get("identifier") or "").strip().lower()
                if not slug:
                    continue
                rows += 1
                us = ((j.get("location") or {}).get("country") or "") \
                    .lower() == "us"
                e = seen.setdefault(slug, {"name": c.get("name") or "",
                                           "us": 0})
                if us:
                    e["us"] = 1
                if (e["us"] or a.all_countries) and slug not in known:
                    known.add(slug)
                    admitted[slug] = e.get("name") or c.get("name") or ""
                    new_here += 1
            total_new += new_here
            stamps[kw] = today()
            window.append(new_here)
            if len(window) > SAT_WINDOW:
                window.pop(0)
            if (ph != "companies" and phase_q[ph] >= SAT_WINDOW
                    and len(window) == SAT_WINDOW
                    and sum(window) < SAT_MIN):
                print("  phase %s saturated after %d queries "
                      "(<%d new in the last %d) -- moving on"
                      % (ph, phase_q[ph], SAT_MIN, SAT_WINDOW), flush=True)
                skip_phase.add(ph)
                window = []
            if queries % FLUSH_EVERY == 0:
                flush()
                print("  %d queries | %d rows | %d new US slug(s) | "
                      "penalty %.1fs | %.0f min left"
                      % (queries, rows, total_new, host.penalty,
                         (deadline - time.time()) / 60), flush=True)
    finally:
        flush()

    pending = sum(1 for ph, kw in plan
                  if due(kwst.get(kw)) and kw not in stamps)
    if a.dry_run:
        pending = len(plan) - queries
    print("vendor_dir_discover done: %d queries, %d rows, %d NEW %s slug(s)"
          " (%d identifiers seen in total, %d US)"
          % (queries, rows, total_new, FAMILY, len(seen),
             sum(1 for e in seen.values() if e.get("us"))), flush=True)
    if stopped and pending:
        # run_all's summary greps this line into its `capped:` list.
        print("INCOMPLETE: stopped on %s, %d keyword(s) still pending, "
              "re-run" % (stopped, pending), flush=True)
    if stopped.startswith("host failing") and not total_new:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
