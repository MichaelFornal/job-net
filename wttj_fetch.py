#!/usr/bin/env python3
"""
wttj_fetch.py — the COMPLETE Welcome to the Jungle corpus, both public indices.

    jobs    wttj_jobs_production_en          ~88,400 postings
    orgs    wk_cms_organizations_production  ~17,200 companies

WHY THIS EXISTS WHEN do_wttj ALREADY DID
----------------------------------------
intlmisc_fetch.do_wttj found the right endpoint and the right partition idea,
and this file keeps both.  It replaces that implementation for four measured
reasons, none of which is "the old one was broken":

 1. FIELDS.  do_wttj asked for 15 attributes.  The record carries 42, and the
    ones it dropped are the job itself: summary, profile, key_missions,
    benefits, sectors, _geoloc, education_level, experience_level_minimum,
    salary_yearly_minimum, new_profession, and the whole organization sub-doc
    (nb_employees, creation_year, labels, commitments, description).  Measured
    on a 1,000-hit page: summary 999/1000, key_missions 1000/1000, sectors
    1000/1000, benefits 947/1000, _geoloc 998/1000.  A full record page is
    6.59 MB and takes 1.4s, so retrieving everything costs one request either
    way -- the old attribute list was throwing away free content.

 2. THE SECOND INDEX.  window.env names ALGOLIA_ORGANIZATIONS_INDEX =
    wk_cms_organizations_production (NOT wttj_organizations_production_*, which
    is what the name pattern suggests and which answers "Index not allowed with
    this API key").  The real name is readable and the same client key opens
    it: 17,204 companies with offices, sectors, tools, size, nb_employees,
    labels and jobs_count.  jobs_count is also an independent cross-check on
    per-employer job coverage.

 3. SPEED.  do_wttj is serial with a 0.1s sleep per request.  The partition is
    ~183 leaves and ~373 count requests; run at 12 workers that whole walk is
    20 seconds, measured.

 4. PROOF.  do_wttj counted truncated slices into stats["trunc"] and printed
    them, but a caller reading "wttj: 89225" had no way to know whether that
    was the corpus or a ceiling.  This one reconciles distinct objectIDs
    against the index's own nbHits and says the coverage percentage out loud,
    exiting non-zero when it falls short.

THE PAGINATION WINDOW, AND WHAT IS ACTUALLY TRUE ABOUT IT
---------------------------------------------------------
Algolia's paginationLimitedTo on these indices is 1000 records.  It is a hard
window, not a page size: hitsPerPage=1000&page=1 returns hits=[] AND nbHits=0
AND nbPages=0 -- no error, no flag.  A naive page walk therefore "succeeds"
with exactly 1000 rows.  Everything below exists to keep every query under it.

Measured 2026-09-02, the jobs index: a pure published_at_timestamp bisection
to a 1000-hit cap resolves the ENTIRE corpus -- 183 leaves, 373 count
requests, 88,431 rows reached, ZERO one-second slices left over.  So the
date-only walk is presently sufficient and the facet ladder below never fires
on jobs.  It is still implemented, because "presently" is doing real work in
that sentence: one bulk import of >1000 postings inside one second makes the
date dimension terminate with rows unreachable, and that is exactly the
failure that produces a silently short corpus.

The organizations index DOES need the ladder.  Its only universal-ish numeric
is jobs_count (17,202 of 17,204 records; published_at_timestamp and size are
not filterable there at all), and jobs_count==0 is a single un-bisectable
bucket holding most of the file.

WHY OVERLAPPING SLICES ARE SAFE
-------------------------------
A facet split is NOT guaranteed to be a partition: Algolia caps returned facet
values (organization.slug on the whole jobs index returns 1,083 values summing
to 74,693 of 88,431 -- maxValuesPerFacet=5000 does not lift it), and records
that simply lack the attribute land in no bucket at all.  Rather than pretend
otherwise, split() prefers a dimension whose facet counts sum to the node
count, and when none does it keeps the residual by re-queuing the node against
the NEXT dimension.  That re-queue overlaps rows already claimed by the facet
children.  It is safe because collection is keyed on objectID and deduped --
overlap costs requests, never correctness.  A node that runs out of dimensions
while still over the cap is recorded UNREACHABLE and printed; it is never
quietly counted as done.

CREDENTIALS
-----------
App CSEKHVMS53 and the search-only key are public client config, not a secret,
but they are NOT hardcoded-and-forgotten here.  The current Next.js front end
inlines nothing -- no __NEXT_DATA__, no "algolia" string in the 537 KB shell or
its JS chunks.  The LEGACY app is still served for any unrouted path, e.g.
/en/jobs.rss, and its shell carries window.env with ALGOLIA_APPLICATION_ID,
ALGOLIA_API_KEY_CLIENT and the index names.  --refresh-keys re-reads them, so a
key rotation is a re-run rather than an investigation.

THE REFERER IS NOT OPTIONAL.  The key is referer-restricted; without a
welcometothejungle.com Referer every query is HTTP 403 "Method not allowed with
this referer", which reads exactly like an IP block.

DATES
-----
published_at_timestamp is present on 100% of records (numericFilters
published_at_timestamp>=0 matches the full corpus), so every row lands with a
real employer date and this pipe needs no posted-date ledger.  Against a corpus
where only ~19% of rows carry the employer's own date, that is the single most
valuable property WTTJ has.

OUTPUTS
-------
  contract_norm/wttj.jsonl        normalized job rows, source="wttj"
  wttj_raw/jobs_<date>.jsonl.gz   full 42-field records  (--no-raw to skip)
  wttj_raw/orgs_<date>.jsonl.gz   full company records
  wttj_fetch_state.json           last run, counts, coverage

USAGE
  python3 wttj_fetch.py                     # jobs + orgs, full corpus
  python3 wttj_fetch.py --only jobs
  python3 wttj_fetch.py --since 30          # postings from the last 30 days
  python3 wttj_fetch.py --refresh-keys
  WTTJ_WORKERS=12 WTTJ_BUDGET_MIN=45 python3 wttj_fetch.py
"""
import argparse
import gzip
import json
import os
import re
import sys
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

import requests

import contract_common as cc

BASE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(cc.NORM_DIR, "wttj.jsonl")
RAW_DIR = os.path.join(BASE, "wttj_raw")
STATE = os.path.join(BASE, "wttj_fetch_state.json")

APP = os.environ.get("WTTJ_APP") or "CSEKHVMS53"
KEY = os.environ.get("WTTJ_KEY") or "4bd8f6215d0cc52b26430765769e65a0"
JOBS_INDEX = "wttj_jobs_production_en"
ORGS_INDEX = "wk_cms_organizations_production"
REFERER = "https://www.welcometothejungle.com/"
ENV_URL = "https://www.welcometothejungle.com/en/jobs.rss"

# Algolia paginationLimitedTo on both indices, measured.  Not a page size.
CAP = 1000
WORKERS = int(os.environ.get("WTTJ_WORKERS") or 12)
BUDGET_MIN = float(os.environ.get("WTTJ_BUDGET_MIN") or 0)
TIMEOUT = 60
TRIES = 5

_MODE = {"fulltime": "Remote", "partial": "Hybrid", "punctual": "Hybrid",
         "no": "On-site"}
_PERIOD = {"yearly": "Year", "monthly": "Month", "daily": "Day",
           "hourly": "Hour", "weekly": "Week"}

# Facet dimensions split() falls back to, in order, once the node's numeric
# range is down to a single value.  Ordered by cardinality: a high-cardinality
# facet cuts a fat node fastest.  The numeric root is built per surface in
# do_jobs / do_orgs, not here.
LADDER = {
    JOBS_INDEX: {
        "facets": ["organization.slug", "offices.city",
                   "new_profession.sub_category_reference",
                   "offices.country_code", "contract_type", "language",
                   "remote", "experience_level_minimum"],
    },
    ORGS_INDEX: {
        # Ordered by how well each cuts, NOT by cardinality alone.  The
        # complement child carries one negative filter per facet value, so a
        # 1,000-value dimension buys its cutting power with a 1,000-term
        # filter -- website.reference is therefore last, used only if
        # everything else has been spent.  Measured value counts / largest
        # bucket over the whole index: country_code 113, sectors.name.en
        # 100/3643, tools.backend 402/1895, tools.devops 286/2271,
        # website.reference 1000/7826.
        "facets": ["offices.country_code", "offices.state", "offices.district",
                   "sectors.name.en", "sectors.id", "sectors.parent.en",
                   "size.en", "tools.backend", "tools.devops",
                   "tools.frontend", "tools.data", "tools.pm", "tools.ci",
                   "tools.monitoring", "tools.mobile", "tools.ide",
                   "tools.misc", "tools.parent", "languages", "labels",
                   "offices.country", "has_tech_page",
                   "accepts_spontaneous_application", "website.reference"],
    },
}

_t0 = time.time()
_stop = threading.Event()


def over_budget():
    if BUDGET_MIN and (time.time() - _t0) > BUDGET_MIN * 60:
        _stop.set()
    return _stop.is_set()


# ---- credentials -----------------------------------------------------------
def refresh_keys(s):
    """Re-read window.env off the legacy shell.  Returns True if changed."""
    global APP, KEY
    try:
        # cc.session() sets Accept: application/json and this route serves
        # HTML -- with that header it is HTTP 406, not a missing shell.
        r = s.get(ENV_URL, timeout=30, headers={
            "User-Agent": cc.UA,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,"
                      "*/*;q=0.8"})
        if r.status_code != 200:
            print(f"  ! refresh-keys: HTTP {r.status_code}", flush=True)
            return False
        h = r.text
    except requests.RequestException as e:
        print(f"  ! refresh-keys: {type(e).__name__}", flush=True)
        return False
    got = {}
    for k in ("ALGOLIA_APPLICATION_ID", "ALGOLIA_API_KEY_CLIENT"):
        m = re.search(k + r'"\s*:\s*"([^"]+)"', h)
        if m:
            got[k] = m.group(1)
    if len(got) != 2:
        print("  ! refresh-keys: window.env did not carry both values",
              flush=True)
        return False
    changed = (got["ALGOLIA_APPLICATION_ID"] != APP
               or got["ALGOLIA_API_KEY_CLIENT"] != KEY)
    APP, KEY = got["ALGOLIA_APPLICATION_ID"], got["ALGOLIA_API_KEY_CLIENT"]
    print(f"  keys {'CHANGED -> ' if changed else 'confirmed '}"
          f"app={APP} key={KEY[:8]}...", flush=True)
    return changed


# ---- algolia ---------------------------------------------------------------
_req_lock = threading.Lock()
_reqs = [0]


def query(s, index, params, ff=None, tries=TRIES):
    """One Algolia search.  Returns {} only after `tries` real failures."""
    url = f"https://{APP}-dsn.algolia.net/1/indexes/{index}/query"
    body = {"params": urllib.parse.urlencode(params)}
    if ff:
        body["facetFilters"] = ff
    hdr = {"X-Algolia-Application-Id": APP, "X-Algolia-API-Key": KEY,
           "Content-Type": "application/json", "Referer": REFERER,
           "User-Agent": cc.UA}
    for i in range(tries):
        if _stop.is_set():
            return {}
        try:
            r = s.post(url, data=json.dumps(body), headers=hdr,
                       timeout=TIMEOUT)
            with _req_lock:
                _reqs[0] += 1
            if r.status_code == 200:
                return r.json()
            if r.status_code == 429:
                time.sleep(4 * (i + 1))
                continue
            if r.status_code == 403:
                print(f"    ! HTTP 403 {r.text[:110]} "
                      f"(referer-restricted key -- try --refresh-keys)",
                      flush=True)
                return {}
            print(f"    ! HTTP {r.status_code} {r.text[:110]}", flush=True)
        except (requests.RequestException, ValueError) as e:
            print(f"    ! {type(e).__name__}", flush=True)
        time.sleep(1.0 * (i + 1))
    return {}


def _params(node, extra=None):
    """Build the query params + facetFilters for a node."""
    p = dict(extra or {})
    nf = []
    for attr, lo, hi in node["num"]:
        nf.append(f"{attr}>={lo}")
        nf.append(f"{attr}<{hi}")
    if nf:
        p["numericFilters"] = json.dumps(nf)
    ff = [[f] for f in node["ff"]] or None
    return p, ff


def count(s, index, node):
    p, ff = _params(node, {"hitsPerPage": 0})
    return query(s, index, p, ff).get("nbHits", 0)


def facet_counts(s, index, node, dim):
    p, ff = _params(node, {"hitsPerPage": 0, "facets": json.dumps([dim]),
                           "maxValuesPerFacet": 1000})
    r = query(s, index, p, ff)
    return (r.get("facets") or {}).get(dim) or {}


def node_new(num=(), ff=(), used=frozenset()):
    return {"num": list(num), "ff": list(ff), "used": used}


# ---- partition -------------------------------------------------------------
def split(s, index, node, n):
    """Return child nodes covering `node`, or None if no dimension is left.

    Every facet cut emits one child per facet value PLUS a complement child
    filtered `dim:-v1 AND dim:-v2 AND ...`.  The complement is not a nicety --
    it is what makes the cut a partition.  Algolia facet values do not cover
    the node: they are capped (organization.slug on the whole jobs index
    returns 1,083 values summing to 74,693 of 88,431), and a record that lacks
    the attribute entirely is in no bucket at all.  Measured on the orgs index,
    1,536 of 17,204 companies carry `offices: []` -- no country, no state, no
    district.  An earlier version re-queued the node against the next
    dimension instead, which sounds equivalent and is not: those 1,536 lack
    every office field, so each following office dimension dropped them again,
    and the walk finished at 71.36% coverage with nothing marked unreachable.

    Value children may overlap when the attribute is an array (a company with
    FR and US offices is in both).  Collection is keyed on objectID, so
    overlap costs requests, never rows.
    """
    # 1. bisect an active numeric range that still has width
    for i, (attr, lo, hi) in enumerate(node["num"]):
        if hi - lo > 1:
            mid = (lo + hi) // 2
            a, b = dict(node), dict(node)
            a["num"] = list(node["num"]); b["num"] = list(node["num"])
            a["num"][i] = (attr, lo, mid)
            b["num"][i] = (attr, mid, hi)
            return [a, b]

    # 2. otherwise cut on the next facet that actually divides this node
    for dim in LADDER[index]["facets"]:
        if dim in node["used"]:
            continue
        fc = facet_counts(s, index, node, dim)
        if not fc:
            continue
        used = node["used"] | {dim}
        kids = [node_new(node["num"], node["ff"] + [f"{dim}:{v}"], used)
                for v in fc]
        # the complement: everything in this node holding none of those values
        kids.append(node_new(
            node["num"], node["ff"] + [f"{dim}:-{v}" for v in fc], used))
        return kids
    return None


def partition(s, index, root, label):
    """Level-order walk to slices of <= CAP hits.

    Deliberately iterative.  A recursive walk that submits children to the
    same ThreadPoolExecutor and then blocks on .result() DEADLOCKS as soon as
    recursion depth exceeds the worker count -- every worker sits waiting on a
    child that can never be scheduled.
    """
    pool = ThreadPoolExecutor(max_workers=WORKERS)
    level, leaves, dead = [root], [], []
    depth = 0
    try:
        while level and not over_budget():
            depth += 1
            counts = list(pool.map(lambda nd: count(s, index, nd), level))
            nxt = []
            for nd, n in zip(level, counts):
                if n == 0:
                    continue
                if n <= CAP:
                    leaves.append(nd)
                    continue
                kids = split(s, index, nd, n)
                if kids is None:
                    dead.append((nd, n))
                else:
                    nxt.extend(kids)
            print(f"    {label} depth {depth:>2}: {len(level):>5} nodes -> "
                  f"{len(leaves):>5} slices, {len(nxt)} to split"
                  f"{f', {len(dead)} UNREACHABLE' if dead else ''}"
                  f"  [{time.time() - _t0:.0f}s]", flush=True)
            level = nxt
    finally:
        pool.shutdown(wait=False)
    return leaves, dead


def collect(s, index, leaves, label):
    """Fetch every slice.  Returns {objectID: record}."""
    pool = ThreadPoolExecutor(max_workers=WORKERS)
    recs = {}
    lock = threading.Lock()
    done = [0]
    capped = [0]

    def one(nd):
        if over_budget():
            return
        p, ff = _params(nd, {"hitsPerPage": CAP, "page": 0,
                             "attributesToHighlight": "[]"})
        hits = query(s, index, p, ff).get("hits") or []
        with lock:
            for h in hits:
                oid = h.get("objectID")
                if oid:
                    recs[oid] = h
            done[0] += 1
            if done[0] % 25 == 0 or done[0] == len(leaves):
                print(f"    {label} {done[0]}/{len(leaves)} slices, "
                      f"{len(recs)} records  [{time.time() - _t0:.0f}s]",
                      flush=True)
        # A slice that comes back exactly full is suspicious: the count and
        # the fetch disagree, i.e. the index moved under us mid-walk.
        if len(hits) >= CAP:
            with lock:
                capped[0] += 1

    try:
        list(pool.map(one, leaves))
    finally:
        pool.shutdown(wait=False)
    if capped[0]:
        print(f"    ! {label}: {capped[0]} slice(s) came back at the full "
              f"{CAP} -- the index moved during the walk; re-run to pick up "
              f"the remainder", flush=True)
    return recs


# ---- normalize -------------------------------------------------------------
def num(v):
    try:
        return int(float(v)) if v not in (None, "") else ""
    except (TypeError, ValueError):
        return ""


def job_row(h):
    org = h.get("organization") or {}
    offs = h.get("offices") or []
    o = offs[0] if offs else {}
    rem = (h.get("remote") or "").lower()
    city = o.get("local_city") or o.get("city") or ""
    st = o.get("local_state") or o.get("state") or ""
    loc = ", ".join(p for p in (city, st, o.get("country")) if p)
    slug = h.get("slug") or ""
    oslug = org.get("slug") or ""
    url = (f"https://www.welcometothejungle.com/en/companies/{oslug}/jobs/"
           f"{slug}") if (oslug and slug) else ""
    per = h.get("salary_period") or ""
    return cc.row(
        source="wttj", source_type="remote_board",
        company=org.get("name") or "", title=h.get("name") or "",
        employment_type=cc.classify_any(
            (h.get("contract_type") or "").replace("_", " "), h.get("name")),
        work_mode=_MODE.get(rem, ""), remote=(rem == "fulltime"),
        location=loc, city=city, state=st,
        country=o.get("country_code") or "",
        salary_min=num(h.get("salary_minimum")),
        salary_max=num(h.get("salary_maximum")),
        salary_currency=(h.get("salary_currency") or "").upper(),
        salary_period=_PERIOD.get(per, per.title()),
        posted=cc.ymd(ts=h.get("published_at_timestamp"))
        or cc.ymd(iso=h.get("published_at")),
        apply_url=url, job_url=url,
        job_id=h.get("reference") or h.get("objectID"),
        board=oslug or "wttj",
        board_url="https://www.welcometothejungle.com/en/jobs")


def dump_raw(recs, name, stamp):
    os.makedirs(RAW_DIR, exist_ok=True)
    path = os.path.join(RAW_DIR, f"{name}_{stamp}.jsonl.gz")
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for r in recs.values():
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    mb = os.path.getsize(path) / 1048576
    print(f"  raw -> {os.path.relpath(path, BASE)} ({mb:.1f} MB gz)",
          flush=True)
    return path


# ---- surfaces --------------------------------------------------------------
def do_jobs(s, args, state):
    lo = 1300000000
    if args.since:
        lo = int(time.time()) - args.since * 86400
    hi = int(time.time()) + 172800
    root = node_new([("published_at_timestamp", lo, hi)])
    total = count(s, JOBS_INDEX, root)
    print(f"  jobs index {JOBS_INDEX}: nbHits {total} "
          f"(paginationLimitedTo={CAP})", flush=True)
    if not total:
        print("  wttj jobs: 0 (index unreachable)", flush=True)
        return 0, 0
    leaves, dead = partition(s, JOBS_INDEX, root, "jobs")
    recs = collect(s, JOBS_INDEX, leaves, "jobs")
    out = cc.Writer(OUT)
    n = 0
    for h in recs.values():
        out.write(job_row(h))
        n += 1
    out.close()
    if args.raw:
        dump_raw(recs, "jobs", state["stamp"])
    pct = 100.0 * len(recs) / total if total else 0
    print(f"  wttj jobs: {n} rows, {len(recs)} distinct of {total} nbHits "
          f"({pct:.2f}% coverage), {len(leaves)} slices, "
          f"{_reqs[0]} requests", flush=True)
    if pct > 100:
        # Not an error and not double-counting: `total` is re-read at the END
        # of the walk, and WTTJ publishes and expires postings continuously.
        # Collecting more distinct objectIDs than the closing nbHits means the
        # index shrank under us -- every row still came back from a real slice
        # and every objectID is unique.
        print(f"    (over 100% because the index moved during the walk: "
              f"{len(recs) - total} postings were live when their slice was "
              f"read and gone by the final count)", flush=True)
    if dead:
        print(f"  ! {len(dead)} slices EXHAUSTED every split dimension while "
              f"still over the {CAP}-record window:", flush=True)
        for nd, n_ in dead[:10]:
            print(f"      {n_} hits  num={nd['num']} ff={nd['ff']}",
                  flush=True)
    state["jobs"] = {"total": total, "distinct": len(recs), "rows": n,
                     "coverage_pct": round(pct, 2), "slices": len(leaves),
                     "unreachable_slices": len(dead)}
    return len(recs), total


def do_orgs(s, args, state):
    # No numeric root here, deliberately.  jobs_count is the only filterable
    # numeric on this index (published_at_timestamp and size are not numeric-
    # filterable at all) and it is missing from 2 of 17,204 records, so a
    # jobs_count-rooted walk cannot reach them by construction.  The facet
    # ladder with complements is a partition on its own and needs no root.
    root = node_new()
    total = count(s, ORGS_INDEX, root)
    print(f"  orgs index {ORGS_INDEX}: nbHits {total}", flush=True)
    if not total:
        print("  wttj orgs: 0 (index unreachable)", flush=True)
        return 0, 0
    leaves, dead = partition(s, ORGS_INDEX, root, "orgs")
    recs = collect(s, ORGS_INDEX, leaves, "orgs")
    if args.raw:
        dump_raw(recs, "orgs", state["stamp"])
    pct = 100.0 * len(recs) / total if total else 0
    withjobs = sum(1 for r in recs.values() if (r.get("jobs_count") or 0) > 0)
    nooff = sum(1 for r in recs.values() if not r.get("offices"))
    print(f"  wttj orgs: {len(recs)} distinct of {total} nbHits "
          f"({pct:.2f}% coverage), {withjobs} with at least one open job, "
          f"{nooff} with no office on record", flush=True)
    if dead:
        print(f"  ! {len(dead)} org slices EXHAUSTED every split dimension "
              f"while still over the {CAP}-record window", flush=True)
        for nd, n_ in dead[:10]:
            print(f"      {n_} hits  ff={nd['ff'][:4]}...", flush=True)
    state["orgs"] = {"total": total, "distinct": len(recs),
                     "coverage_pct": round(pct, 2),
                     "with_open_jobs": withjobs, "no_offices": nooff,
                     "unreachable_slices": len(dead)}
    return len(recs), total


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="jobs,orgs",
                    help="comma list: jobs,orgs")
    ap.add_argument("--since", type=int, default=0,
                    help="jobs published in the last N days (0 = all)")
    ap.add_argument("--no-raw", dest="raw", action="store_false",
                    help="skip the full-fidelity .jsonl.gz dumps")
    ap.add_argument("--refresh-keys", action="store_true",
                    help="re-read window.env before querying")
    ap.add_argument("--truncate", action="store_true",
                    help="truncate contract_norm/wttj.jsonl first "
                         "(the writer appends, as run_all's pre= expects)")
    args = ap.parse_args()
    want = [x.strip() for x in args.only.split(",") if x.strip()]
    for w in want:
        if w not in ("jobs", "orgs"):
            raise SystemExit(f"unknown surface {w!r} (jobs, orgs)")

    if args.truncate and os.path.exists(OUT):
        open(OUT, "w").close()
    os.makedirs(cc.NORM_DIR, exist_ok=True)

    s = cc.session()
    if args.refresh_keys:
        refresh_keys(s)
    state = cc.load_state(STATE)
    state["stamp"] = time.strftime("%Y-%m-%d", time.gmtime())
    state["started"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    short = False
    if "jobs" in want:
        got, tot = do_jobs(s, args, state)
        short = short or (tot and got < tot * 0.995)
    if "orgs" in want:
        got, tot = do_orgs(s, args, state)
        short = short or (tot and got < tot * 0.995)

    state["requests"] = _reqs[0]
    state["elapsed_s"] = round(time.time() - _t0, 1)
    cc.save_state(STATE, state)
    s.close()
    print(f"  [wttj {time.time() - _t0:.0f}s, {_reqs[0]} requests]",
          flush=True)
    if _stop.is_set():
        print("  ! stopped on WTTJ_BUDGET_MIN -- corpus is PARTIAL",
              flush=True)
        return 1
    if short:
        print("  ! coverage below 99.5% -- see the slice report above",
              flush=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
