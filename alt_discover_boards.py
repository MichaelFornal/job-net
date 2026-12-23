#!/usr/bin/env python3
"""
alt_discover_boards.py — board discovery for every ATS family WITHOUT
Wayback CDX.

WHY THIS EXISTS
    All three families discover boards from exactly one surface: Wayback CDX
    (plus greps of corpora we already have).  On 2026-09-02 web.archive.org
    returned HTTP 429 to every request for hours -- `jobs.lever.co/*`,
    `jobs.lever.co/a*` and even `jobs.lever.co/palantir` with `limit=1`, the
    cheapest query the API accepts, all refused in the same minute.  It is a
    time-varying IP limit, not a per-query cost limit, so there is no query
    shape that gets through and no amount of concurrency that helps.  With CDX
    down these pipes have NO discovery channel at all.

    This adds three that do not touch web.archive.org.  Each was measured on
    2026-09-02 before being written, not assumed:

    (rippling was added 2026-09-02: it already has a healthy Common Crawl
    discoverer of its own, so only urlscan + norm apply to it here.)

    channel    lever                     greenhouse            ashby
    ---------  ------------------------  --------------------  -----------------
    cc         ~0  CCBot is blocked on   works                 works
               jobs.lever.co (robots     (boards.* served;     +89 new slugs
               .txt is the ONLY row);    job-boards.* was      from ONE page of
               api.lever.co has ~3 urls  502, retries)         14,273 urls
    urlscan    WORKS -- 3,809 results    works, 1,575          works, 1,247
               and the only archive
               that reaches lever
    norm       +59 new                   +5 new                +10 new

    So: `cc` carries greenhouse/ashby, `urlscan` is the one that reaches lever,
    and `norm` is free.  Run all three.

    Common Crawl was previously recorded as tried-and-rejected for Lever
    (lever_discover_boards.py:15).  That verdict is CONFIRMED here and it is
    about robots.txt, not about coverage -- it does not transfer to greenhouse
    or ashby, exactly as rippling_cc_discover.py:34 argues for rippling.

THE slug_common FAMILIES (added 2026-09-02)
    bamboohr, breezy, recruitee, jazzhr, teamtailor, smartrecruiters,
    workable, personio and rippling-tenant were reachable through exactly one
    channel -- slug_discover_boards.py's Wayback sweep -- and that is the pipe
    that froze hardest (3,596 pages marked done, zero requests for six weeks).
    Common Crawl carries all of them.

    Ten of the sixteen apexes in slug_common.APEXES are subdomain wildcards
    (*.bamboohr.com), and for those the query shape is load-bearing:
    `url=*.bamboohr.com/*` returns the marketing apex and nothing else, while
    `matchType=domain` returned 613 tenants from the first page.  Measured
    2026-09-02, one crawl, first page: bamboohr +248 new, workable +102.
    Modest -- the corpus greps already cover these families well -- but real.

    workday is deliberately NOT here.  Its slugs are (tenant, pod, site)
    triples parsed by workday_discover_boards.py; slug_common marks its apexes
    raw_only for that reason, and writing first-label slugs into
    workday_candidates.csv would corrupt a keyspace this script does not own.

    New slugs are published to alt_ats_slugs.json, NOT just to the candidate
    CSVs.  ats_fetch.load_slugs() globs *_ats_slugs.json and never reads a
    <family>_candidates.csv, so a slug merged only into the CSV is discovered
    and then never fetched.

GITHUB CODE SEARCH — MEASURED AND REJECTED FOR SLUG DISCOVERY, DO NOT RETRY
    startup_sources_2026-07-27.md:112 kept this open as "the only lane that
    can find Lever slugs CC structurally cannot see" -- CCBot is blocked on
    jobs.lever.co, so the reasoning was sound.  Measured 2026-09-15 and it
    does not pay.

    `gh api search/code q="jobs.lever.co"` reports total_count=30,720, but the
    endpoint caps retrieval at 1,000 files (10 pages x 100) per query.  Pulling
    the whole cap with text-match fragments gave 405 distinct URLs -> 404
    slugs -> 32 not already on file.  Probing all of the plausible ones plus
    three controls against api.lever.co/v0/postings/{slug}: ONE live board,
    carrying two postings.

    The failure is structural, not a matter of query shape.  An archive holds
    urls somebody VISITED; a code host holds urls somebody TYPED.  So the
    residue is dominated by placeholders -- `company`, `companyslug`, `dummy`,
    `example-security`, `enterprise`, `empresa`, `integration` -- and by dead
    employers preserved in years-old interview-prep lists (`avecto`, `capio`,
    `northwind` all 404).  This is the CT trap in another costume: names that
    look like tenants and are not boards.  Partitioning the query to beat the
    1,000-file cap multiplies the placeholders at the same ~7% live rate.

    It stays RIGHT for bullhorn (bh_github_discover.py), and that is not a
    contradiction: a Bullhorn corpToken is a SECRET pasted into committed
    config, so a hit is evidence of a real deployment.  A lever slug in a
    README is evidence of somebody writing a README.

CERTIFICATE TRANSPARENCY — MEASURED AND REJECTED, DO NOT RETRY
    crt.sh looks like the obvious channel for ten subdomain families and it is
    a trap.  `%.bamboohr.com` returns 9,289 certs / 4,280 concrete tenants, of
    which 4,081 are absent from our 23,240 candidates -- an apparent 17x win.
    24 of those were probed against the same endpoint ats_fetch uses
    (`{slug}.bamboohr.com/careers/list`): ZERO had a job board.  Eleven of
    twelve re-probed slugs returned the BYTE-IDENTICAL 44,138-byte page
    (md5 52fc176f), i.e. one canned response, while a control group of twelve
    known-live boards returned 43-197 real openings through the same parser.

    BambooHR is an HRIS first; a cert is issued per ACCOUNT and the careers
    module is off for almost all of them (names like `vvtzegymycsrabj` and
    `000000000000000` are trial tenants).  The 199/4,280 overlap with our
    corpus was the tell: our candidates came from archives of real careers
    pages, so they are board-bearing; CT names are accounts.  This is
    [[notion-board-gate]] in another costume -- a BambooHR account is not a
    job board.

    The other families fail for the opposite reason: recruitee, teamtailor,
    breezy, workable and personio serve tenants off WILDCARD certs, so CT
    shows only infrastructure hosts (api.s.recruitee.com and the like) and
    yields 9-19 new names each.  Either way there is nothing here.

DESIGN
    One script, many families.  These pipes had three byte-identical copies of
    the same CDX bug and it hid for six weeks in all three (see
    cdx_common.py); adding three more near-identical discoverers would rebuild
    that trap.  Per-family differences are data (TARGETS, the extractor, the
    candidate schema), not code.

    Slug extraction REUSES each family's own parser -- L.slug_of,
    G.tokens_of, A.slugs_of -- so this can never disagree with the primary
    path about what a slug is.  The slug_common families use generic
    subdomain/path extractors, but every one of them routes its result through
    slug_common.clean, so an alt-channel slug clears exactly the JUNK / UUID /
    digits-only bar a Wayback slug does.  A second intake path with a looser
    filter would quietly lower the quality of every downstream board count.

    Merging is grow-only and schema-preserving: existing rows keep every
    column they have, new rows are appended with the family's key column and
    a `sources` tag, and the header is whatever the file already used.  The
    primary discover scripts rebuild these CSVs from their own sources and
    then call candidates_common.readmit, which re-admits anything the fresh
    crawl did not produce -- so rows added here SURVIVE later CDX runs.

USAGE
    python3 alt_discover_boards.py                      # the 4 CDX families
    python3 alt_discover_boards.py --family all         # every family
    python3 alt_discover_boards.py --family lever       # one family
    python3 alt_discover_boards.py --channels cc,norm   # pick channels
    python3 alt_discover_boards.py --dry-run            # measure, write nothing
    ALT_CC_CRAWLS=4 python3 alt_discover_boards.py      # fewer CC crawls
    URLSCAN_API_KEY=... python3 alt_discover_boards.py  # higher urlscan limits
"""
import argparse
import datetime
import email.utils
import gzip
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import candidates_common as cnd  # noqa: E402
import cc_shards as ccs
import slug_common as sc

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)

import ashby_discover_boards as A          # noqa: E402
import greenhouse_discover_boards as G     # noqa: E402
import lever_discover_boards as L          # noqa: E402
import rippling_cc_discover as R           # noqa: E402  (slug_of_url only)

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
COLLINFO = "https://index.commoncrawl.org/collinfo.json"
CC_INDEX = "https://index.commoncrawl.org/%s-index"
URLSCAN = "https://urlscan.io/api/v1/search/"
STATE_JSON = os.path.join(BASE, "alt_discovery_state.json")
NORM_DIR = os.path.join(BASE, "contract_norm")
TODAY = datetime.date.today().isoformat()

CC_CRAWLS = int(os.environ.get("ALT_CC_CRAWLS") or 6)
# ...and a sample of the BACK CATALOGUE, which is where the boards actually are.
# collinfo lists 127 crawls back to 2008 and this script only ever read the
# newest six -- the exact window in which CC's coverage of these hosts has
# collapsed.  Measured 2026-09-15 on jobs.lever.co/*:
#
#   CC-MAIN-2026-34 (newest)     62 records, 62 of them robots.txt,    1 slug
#   CC-MAIN-2025-33          12,075 records,  0 robots.txt,        1,434 slugs
#   CC-MAIN-2024-33          13,906 records, 100 robots.txt,       1,890 slugs
#
# That is the whole "CCBot is blocked on jobs.lever.co" verdict in one table:
# it is TRUE, and it is true only of the recent crawls.  The archive still
# holds the years before the block.  cc_sweep skips any (crawl, target) already
# in the state file without spending a request, so widening the window is
# self-pacing: each run banks a few more crawls and later runs skip them.
CC_BACKFILL = int(os.environ.get("ALT_CC_BACKFILL") or 12)
URLSCAN_PAGES = int(os.environ.get("ALT_URLSCAN_PAGES") or 40)
# ...and a GLOBAL ceiling on top of it.  URLSCAN_PAGES is per-domain, so
# before this the first family in the loop could take as many pages as it
# liked and leave nothing for the rest.  Split across the families a run
# actually sweeps; see the note in urlscan_sweep.
URLSCAN_BUDGET = int(os.environ.get("ALT_URLSCAN_BUDGET") or 240)
URLSCAN_SLEEP = float(os.environ.get("ALT_URLSCAN_SLEEP") or 3.0)
TRIES = 5
TIMEOUT = 240
# 429 is not the same failure as a 502.  urlscan.io and index.commoncrawl.org
# both meter per IP over a WINDOW, so the cure is waiting out the window, not
# retrying sooner -- and the old ladder (10/20/30/40/50s, ~150s total) never
# outlasts one.  The cost was exact: on 2026-09-15 greenhouse spent the urlscan
# quota on 56 pages, then bamboohr, breezy, recruitee, rippling, ashby and the
# rest each burned five quick retries, printed "! giving up: HTTP 429" and
# banked NOTHING.  The step still exited 0, so run_all scored it `ok` and the
# state file has been frozen at 2026-09-02 ever since.
#
# So: honour Retry-After when the server sends one, otherwise climb
# 30/60/120/240/300, and bound the whole thing with a per-URL budget so a
# genuinely dead endpoint cannot eat the step's ceiling.
TRIES_429 = int(os.environ.get("ALT_TRIES_429") or 6)
BACKOFF_429_CAP = float(os.environ.get("ALT_BACKOFF_429_CAP") or 300)
# PER RUN, not per URL -- fixed 2026-09-16 after this shipped as a regression.
# It was a per-call budget, so 13 families x several URLs each could spend
# 600s apiece: the step ran 90.0 MINUTES and was SIGTERM'd by
# ALT_DISC_CEILING, where the old too-short ladder had at least failed fast in
# ~5 min.  I traded a fast no-op for a slow one that ate the ceiling and took
# the whole discovery barrier with it.  A global counter is the only thing that
# bounds a sweep; a per-call limit bounds nothing when the caller loops.
BUDGET_429 = float(os.environ.get("ALT_BUDGET_429") or 600)
# Whole-run wall-clock budget, split fairly across families (2026-11-10).
# run_all kills this step at ALT_DISC_CEILING (5,400s); it hit that on 7 of 8
# runs from 10-19, every time inside the Common Crawl sweep of whichever family
# went first -- greenhouse and ashby's api host 504 for hours -- so the rest of
# the 13 families got no sweep at all.  Each family now gets an equal share of
# what is left; a family that runs out leaves its unfinished crawls unbanked
# (retried next run) and hands the clock to the next one.  0 = no budget.
RUN_BUDGET = float(os.environ.get("ALT_RUN_BUDGET") or 4800)
_DEADLINE = {"family": None}


def _out_of_time():
    d = _DEADLINE["family"]
    return d is not None and time.time() >= d
_spent_429 = {"s": 0.0}


def _lev(u):
    s, eu = L.slug_of(u)
    return [(s, eu)] if s else []


def _gh(u):
    return [(t.lower(), eu) for t, eu in G.tokens_of(u)]


def _ash(u):
    return [(s, False) for s in A.slugs_of(u)]


def _rip(u):
    """Reuses rippling_cc_discover.slug_of_url, which anchors on the segment
    BEFORE `jobs` rather than the first path segment.  That is load-bearing:
    4,567 of rippling's cached rows are locale-first (/en-US/{org}/jobs/...)
    and taking parts[0] yields the LOCALE and drops the board, while a regex
    for locales eats `ko-op`, a real live board."""
    s = R.slug_of_url(u)
    return [(s, False)] if s else []


def _multi(*fns):
    """Union of several extractors for one family."""
    def f(u):
        out = []
        for fn in fns:
            out.extend(fn(u))
        return out
    return f


def _sub_extract(apexhost, junk=()):
    """Factory: *.apexhost/... -> the leftmost label, cleaned.

    Everything routes through slug_common.clean so an alt-channel slug meets
    exactly the bar a Wayback slug does -- the JUNK list, the UUID/hex tests,
    the digits-only test.  A second intake path with a looser filter would
    quietly lower the quality of every downstream board count.
    """
    rx = re.compile(r"^https?://([A-Za-z0-9][A-Za-z0-9._-]*)\."
                    + re.escape(apexhost) + r"(?:[:/]|$)", re.I)

    def f(u):
        m = rx.match(u or "")
        if not m:
            return []
        label = m.group(1)
        if apexhost == "teamtailor.com" and re.match(
                r"^[A-Za-z0-9][A-Za-z0-9_-]*\.(na|au)$", label, re.I):
            c = sc.clean(label)         # "acme.na": a region-hosted tenant
            return [(c, False)] if c and c not in junk else []
        if "." in label:            # deeper than one label -> not a tenant
            return []
        c = sc.clean(label)
        return [(c, False)] if c and c not in junk else []
    return f


def _path_extract(prefix, junk=()):
    """Factory: prefix/<slug>/... -> the first path segment, cleaned."""
    rx = re.compile(r"^https?://" + re.escape(prefix)
                    + r"/([A-Za-z0-9][A-Za-z0-9._%-]*)", re.I)

    def f(u):
        m = rx.match(u or "")
        if not m:
            return []
        c = sc.clean(m.group(1))
        return [(c, False)] if c and c not in junk else []
    return f


FAMILIES = {
    # cc_targets is EMPTY for lever on purpose: CCBot is blocked on
    # jobs.lever.co, so the index holds robots.txt and nothing else.  Listing
    # it would spend six crawl sweeps to find zero boards and read, in the
    # log, exactly like a working channel returning nothing.
    "lever": {
        "cand": "lever_candidates.csv", "key": "slug", "lower": False,
        "cc_targets": [],
        "urlscan_domains": ["jobs.lever.co", "jobs.eu.lever.co"],
        "grep": r"(jobs|api)\.(eu\.)?lever\.co/(v0/postings/)?[A-Za-z0-9._%-]+",
        "extract": _lev,
    },
    "greenhouse": {
        "cand": "greenhouse_candidates.csv", "key": "token", "lower": True,
        "cc_targets": ["boards.greenhouse.io/*", "job-boards.greenhouse.io/*",
                       "boards-api.greenhouse.io/v1/boards/*"],
        "urlscan_domains": ["boards.greenhouse.io", "job-boards.greenhouse.io"],
        "grep": (r"(boards|job-boards|boards-api|api)\.(eu\.)?greenhouse\.io/"
                 r"(embed/job_board\?for=|v1/boards/)?[A-Za-z0-9._-]+"),
        "extract": _gh,
    },
    # Rippling deliberately has NO cc_targets: rippling_cc_discover.py already
    # owns that channel and is healthy -- its state is keyed by crawl id and it
    # re-reads collinfo every run, so a newly published crawl is always swept.
    # It returned 0 new on 2026-09-02 because all 12 newest crawls were done on
    # 08-24 and Common Crawl has not published one since; that is SATURATED,
    # not frozen.  Duplicating it here would double-sweep for nothing.  What
    # rippling gains from this script is urlscan, an archive it has never used.
    "rippling": {
        "cand": "rippling_candidates.csv", "key": "slug", "lower": True,
        "cc_targets": [],
        "urlscan_domains": ["ats.rippling.com"],
        "grep": r"ats\.rippling\.com/[A-Za-z0-9._%/-]+",
        "extract": _rip,
    },
    "ashby": {
        "cand": "ashby_candidates.csv", "key": "slug", "lower": True,
        "cc_targets": ["jobs.ashbyhq.com/*",
                       "api.ashbyhq.com/posting-api/job-board/*"],
        "urlscan_domains": ["jobs.ashbyhq.com"],
        "grep": (r"jobs\.ashbyhq\.com/[A-Za-z0-9._%-]+"
                 r"|api\.ashbyhq\.com/posting-api/job-board/[A-Za-z0-9._%-]+"),
        "extract": _ash,
    },

    # ---- the slug_common families ---------------------------------------
    # These were reachable ONLY through slug_discover_boards.py's Wayback
    # sweep, which is exactly the pipe that froze.  Common Crawl carries all
    # of them and is a different provider, so a Wayback outage no longer means
    # no discovery.  Measured new-slug yield on 2026-09-02 (one crawl, first
    # page): workable +106, breezy +6 -- small, because the corpus greps
    # already cover these families well.  Small and real beats large and
    # imaginary: certificate transparency looked like +4,081 bamboohr tenants
    # and every one of the 24 probed was an HRIS account with no careers
    # module, returning a byte-identical 44,138-byte page.  See the CT note in
    # the module docstring.
    #
    # workday is deliberately ABSENT.  Its slugs are (tenant, pod, site)
    # triples parsed by workday_discover_boards.py, not single labels, and
    # slug_common marks its apexes raw_only for that reason.  Writing
    # first-label slugs into workday_candidates.csv would corrupt a keyspace
    # this script does not own.
    "bamboohr": {
        "cand": "bamboohr_candidates.csv", "key": "slug", "lower": True,
        "cc_targets": ["domain:bamboohr.com"],
        "urlscan_domains": ["bamboohr.com"], "ats": "bamboohr",
        "grep": r"[A-Za-z0-9_-]+\.bamboohr\.com",
        "extract": _sub_extract("bamboohr.com"),
    },
    "breezy": {
        "cand": "breezy_candidates.csv", "key": "slug", "lower": True,
        "cc_targets": ["domain:breezy.hr"],
        "urlscan_domains": ["breezy.hr"], "ats": "breezy",
        "grep": r"[A-Za-z0-9_-]+\.breezy\.hr",
        "extract": _sub_extract("breezy.hr"),
    },
    "recruitee": {
        "cand": "recruitee_candidates.csv", "key": "slug", "lower": True,
        "cc_targets": ["domain:recruitee.com"],
        "urlscan_domains": ["recruitee.com"], "ats": "recruitee",
        "grep": r"[A-Za-z0-9_-]+\.recruitee\.com",
        "extract": _sub_extract("recruitee.com"),
    },
    "jazzhr": {
        "cand": "jazzhr_candidates.csv", "key": "slug", "lower": True,
        "cc_targets": ["domain:applytojob.com"],
        "urlscan_domains": ["applytojob.com"], "ats": "jazzhr",
        "grep": r"[A-Za-z0-9_-]+\.applytojob\.com",
        "extract": _sub_extract("applytojob.com"),
    },
    "teamtailor": {
        "cand": "teamtailor_candidates.csv", "key": "slug", "lower": True,
        "cc_targets": ["domain:teamtailor.com"],
        "urlscan_domains": ["teamtailor.com"], "ats": "teamtailor",
        "grep": r"[A-Za-z0-9_-]+\.teamtailor\.com",
        "extract": _sub_extract("teamtailor.com", junk=("na", "au")),
    },
    "smartrecruiters": {
        "cand": "smartrecruiters_candidates.csv", "key": "slug",
        "lower": True,
        # api.smartrecruiters.com/v1/companies/* is deliberately absent: it
        # returned 0 records on every crawl, so it was never banked and was
        # re-queried each run (2026-09-16: 9 crawls banked for jobs.*, 0 for
        # api.*).  vendor_dir_discover.py enumerates SR slugs directly.
        "cc_targets": ["jobs.smartrecruiters.com/*"],
        "urlscan_domains": ["jobs.smartrecruiters.com"],
        "ats": "smartrecruiters",
        "grep": r"jobs\.smartrecruiters\.com/[A-Za-z0-9._-]+",
        "extract": _path_extract("jobs.smartrecruiters.com"),
    },
    "workable": {
        "cand": "workable_candidates.csv", "key": "slug", "lower": True,
        "cc_targets": ["apply.workable.com/*"],
        "urlscan_domains": ["apply.workable.com"], "ats": "workable",
        "grep": r"apply\.workable\.com/[A-Za-z0-9._-]+",
        "extract": _path_extract("apply.workable.com"),
    },
    "personio": {
        "cand": "personio_candidates.csv", "key": "slug", "lower": True,
        "cc_targets": ["domain:jobs.personio.com", "domain:jobs.personio.de"],
        "urlscan_domains": ["jobs.personio.com", "jobs.personio.de"],
        "grep": r"[A-Za-z0-9_-]+\.jobs\.personio\.(de|com)",
        # Two apex hosts, one keyspace: a tenant is reachable at BOTH
        # <slug>.jobs.personio.com and <slug>.jobs.personio.de, and
        # personio_candidates.csv keys on the bare slug.
        "extract": _multi(_sub_extract("jobs.personio.com"),
                          _sub_extract("jobs.personio.de")),
    },
    "rippling-tenant": {
        "cand": "rippling-tenant_candidates.csv", "key": "slug",
        "lower": True,
        "cc_targets": ["domain:rippling-ats.com"],
        "urlscan_domains": ["rippling-ats.com"],
        "grep": r"[A-Za-z0-9_-]+\.rippling-ats\.com",
        "extract": _sub_extract("rippling-ats.com"),
    },
}


# ---------------------------------------------------------------- transport
_THROTTLED = {"n": 0}    # 429s seen this process; reported in the final line


def _retry_after(e):
    """Seconds from a Retry-After header, or None when it is absent/unusable.

    RFC 9110 allows both a delta-seconds and an HTTP-date; urlscan sends the
    former, some CDNs in front of Common Crawl send the latter.  A value past
    BACKOFF_429_CAP is clamped rather than honoured -- a server asking for an
    hour is telling us to come back next run, not to block this one.
    """
    raw = (e.headers.get("Retry-After") or "").strip() if e.headers else ""
    if not raw:
        return None
    try:
        return max(0.0, min(float(raw), BACKOFF_429_CAP))
    except ValueError:
        pass
    try:
        when = email.utils.parsedate_to_datetime(raw)
    except (TypeError, ValueError):
        return None
    if when is None:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=datetime.timezone.utc)
    now = datetime.datetime.now(datetime.timezone.utc)
    return max(0.0, min((when - now).total_seconds(), BACKOFF_429_CAP))


def _get(url, headers=None):
    """GET with backoff.  Returns text, "" for 404, or None when it gave up.

    404 means "this crawl has no rows for this prefix" and is a real answer.
    Transient 502/503 under load are NOT -- rippling_cc_discover.py:90 records
    both, and reading one as an empty crawl would bank a false verdict.
    """
    last = None
    h = {"User-Agent": UA, "Accept-Encoding": "gzip"}
    h.update(headers or {})
    attempt = 0
    tries = TRIES
    while attempt < tries:
        try:
            req = urllib.request.Request(url, headers=h)
            with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
                raw = r.read()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return raw.decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            last = "HTTP %d" % e.code
            if e.code == 404:
                return ""
            if e.code == 429:
                _THROTTLED["n"] += 1
                tries = max(tries, TRIES_429)
                nap = _retry_after(e)
                if nap is None:
                    nap = min(30 * (2 ** attempt), BACKOFF_429_CAP)
                if _spent_429["s"] + nap > BUDGET_429:
                    print("    ! giving up: HTTP 429 — this RUN has spent "
                          "%.0fs of its %.0fs 429 budget (ALT_BUDGET_429)"
                          % (_spent_429["s"], BUDGET_429), flush=True)
                    return None
                _spent_429["s"] += nap
                time.sleep(nap)
            else:
                time.sleep(min(10 * (attempt + 1), 60))
        except Exception as e:                      # noqa: BLE001
            last = type(e).__name__
            time.sleep(min(10 * (attempt + 1), 60))
        attempt += 1
    print("    ! giving up: %s" % last, flush=True)
    return None


# -------------------------------------------------------------------- state
def load_state():
    if os.path.exists(STATE_JSON):
        try:
            with open(STATE_JSON, encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            pass
    return {}


def save_state(st):
    tmp = STATE_JSON + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f, indent=1, sort_keys=True)
    os.replace(tmp, STATE_JSON)


# ----------------------------------------------------------------- channels
def crawl_ids(n, backfill=0):
    """The newest `n` crawls, plus `backfill` sampled evenly across the rest.

    collinfo is ordered newest-first.  Taking a stride rather than the next
    `backfill` consecutive crawls matters: consecutive crawls overlap heavily
    (CC re-crawls the same hosts months apart), so a spread buys far more
    distinct slugs per request.  Measured on lever, one crawl per year:
    2025-33 gave 2,450 slugs, 2024-33 added 871 new, 2023-40 added 777.
    """
    txt = _get(COLLINFO)
    if not txt:
        return []
    try:
        ids = [c["id"] for c in json.loads(txt)]
    except (ValueError, KeyError, TypeError):
        return []
    out = ids[:n]
    rest = ids[n:]
    if backfill > 0 and rest:
        step = max(1, len(rest) // backfill)
        out += rest[::step][:backfill]
    return out


def cc_sweep(fam, spec, state, dry):
    """Common Crawl URL index: newest N crawls plus a backfill stride,
    every page of every target."""
    out = set()
    targets = spec["cc_targets"]
    if not targets:
        print("  cc: skipped (no usable target for this family)", flush=True)
        return out
    for cid in crawl_ids(CC_CRAWLS, CC_BACKFILL):
        for target in targets:
            key = "cc:%s:%s:%s" % (fam, cid, target)
            if key in state:
                continue
            if _out_of_time():
                print("  cc: family time share used up -- the rest of its "
                      "crawls stay open for the next run", flush=True)
                return out
            # 2026-12-20: the shards on data.commoncrawl.org first (cc_shards.py);
            # index.commoncrawl.org 504'd most of the 12-18 run and left CC-51
            # partial for 10 families.  The index server stays the fallback for a
            # crawl the shards cannot serve (an old backfill crawl) or a partial read.
            urls, complete, via = None, False, "shards"
            sh = ccs.query(cid, target, stop=_out_of_time)
            if sh is not None:
                urls, complete = [d.get("url") or "" for d in sh[0]], sh[1]
            if not complete and not _out_of_time():
                srv = _cc_server_urls(cid, target)
                if srv is not None:
                    urls, complete, via = srv[0], srv[1], "index"
            if urls is None:
                continue
            recs, got = 0, set()
            for u in urls:
                recs += 1
                for s, _eu in spec["extract"](u):
                    got.add(s)
            out |= got
            # Bank a crawl only when every page parsed.  The CC index answers
            # 200 with a TRUNCATED body under load, and a short read is
            # indistinguishable from a small crawl -- banking it would freeze
            # the shortfall forever.
            # The slugs are published (bank) BEFORE the key is written, so a
            # kill between the two costs a re-crawl, never the slugs.
            if complete and recs and not dry:
                bank(fam, spec, got, dry)
                state[key] = {"records": recs, "slugs": len(got), "at": TODAY}
                save_state(state)
            print("  cc %-14s %-38s %7d recs %5d slugs [%s]%s"
                  % (cid, target, recs, len(got), via,
                     "" if (complete and recs) else "  (partial, will retry)"),
                  flush=True)
    return out


def _cc_server_urls(cid, target):
    """(urls, complete) for one crawl and target from index.commoncrawl.org, every
    page; None when it would not even say how many pages there are."""
    # "domain:host" asks the index for every subdomain of host.
    # Ten of the sixteen ATS apexes are subdomain-wildcards
    # (*.bamboohr.com), and a bare prefix query returns only the
    # marketing apex for those -- measured 2026-09-02: `*.bamboohr.com/*`
    # yielded www.bamboohr.com and nothing else, while matchType=domain
    # yielded 613 tenants from the first page alone.
    if target.startswith("domain:"):
        base = "%s?url=%s&matchType=domain" % (
            CC_INDEX % cid,
            urllib.parse.quote(target[7:], safe=""))
    else:
        base = "%s?url=%s" % (CC_INDEX % cid,
                              urllib.parse.quote(target, safe=""))
    meta = _get(base + "&output=json&showNumPages=true")
    if meta is None:
        return None
    try:
        pages = max(1, int(json.loads(meta.strip() or "{}")
                           .get("pages", 1)))
    except (ValueError, AttributeError):
        pages = 1
    urls, complete = [], True
    for pg in range(pages):
        if _out_of_time():
            complete = False
            break
        txt = _get("%s&output=json&fl=url&page=%d" % (base, pg))
        if txt is None:
            complete = False
            continue
        for line in txt.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                urls.append(json.loads(line).get("url") or "")
            except ValueError:
                continue
    return urls, complete


def urlscan_sweep(fam, spec, state, dry):
    """urlscan.io search — the only archive that still reaches jobs.lever.co."""
    out = set()
    headers = {}
    key_env = os.environ.get("URLSCAN_API_KEY")
    if key_env:
        headers["API-Key"] = key_env
    # Fair share, across this family's domains TOGETHER.  urlscan meters per IP
    # over a window, and URLSCAN_PAGES was a per-domain cap with no global
    # ceiling -- so on 2026-09-15 greenhouse spent 56 pages on two domains and
    # bamboohr, breezy, recruitee, rippling and ashby all got HTTP 429 and
    # banked nothing.  main() divides URLSCAN_BUDGET by the family count; the
    # rotation there makes sure a different family goes first each run, so a
    # genuinely tight window costs everyone a little instead of costing the
    # tail of the list everything.
    left = _URLSCAN_ALLOW.get("pages", URLSCAN_PAGES)
    if not dry:
        state["urlscan:%s" % fam] = {"at": TODAY}
        save_state(state)
    for domain in spec["urlscan_domains"]:
        after, pages, recs = None, 0, 0
        while pages < URLSCAN_PAGES and left > 0:
            q = [("q", "page.domain:%s" % domain), ("size", "100")]
            if after:
                q.append(("search_after", after))
            txt = _get(URLSCAN + "?" + urllib.parse.urlencode(q), headers)
            if not txt:
                break
            try:
                d = json.loads(txt)
            except ValueError:
                break
            res = d.get("results") or []
            if not res:
                break
            for r in res:
                u = ((r.get("page") or {}).get("url")) or ""
                recs += 1
                for s, _eu in spec["extract"](u):
                    out.add(s)
            pages += 1
            left -= 1
            # DO NOT gate on has_more.  urlscan returns has_more=False on the
            # very first page while reporting total=3809, but `search_after`
            # keeps paging correctly regardless -- verified 2026-09-02, page 2
            # returned 100 different results.  Gating on has_more capped lever
            # at 100 of 3,809 records, i.e. 2.6% of the archive.
            sort = res[-1].get("sort")
            if not sort:
                break
            nxt = ",".join(str(x) for x in sort)
            if nxt == after:          # cursor did not advance -- stop, never spin
                break
            after = nxt
            time.sleep(URLSCAN_SLEEP)
        print("  urlscan %-28s %4d pages %7d recs %5d slugs"
              % (domain, pages, recs, len(out)), flush=True)
    return out


_URLSCAN_ALLOW = {"pages": URLSCAN_PAGES}   # per-family share, set by main()

_NORM_HITS = {}          # one 4.2 GB scan per process, not one per family


def _norm_hits():
    """Every ATS url in contract_norm/*.jsonl, scanned ONCE.

    The three families' patterns are unioned into a single grep because the
    directory is 4.2 GB and scanning it per family tripled the cost for no
    extra rows.  Each family's extractor already yields nothing for a URL
    belonging to another family, so one hit set can feed all three.
    """
    if _NORM_HITS:
        return _NORM_HITS.get("hits", set())
    _NORM_HITS["hits"] = set()
    if not os.path.isdir(NORM_DIR):
        print("  norm: contract_norm/ missing, skipped", flush=True)
        return _NORM_HITS["hits"]
    files = [os.path.join(NORM_DIR, f) for f in sorted(os.listdir(NORM_DIR))
             if f.endswith(".jsonl")]
    if not files:
        return _NORM_HITS["hits"]
    pat = "|".join(sp["grep"] for sp in FAMILIES.values())
    t0 = time.time()
    p = subprocess.run(["grep", "-haoE", pat] + files,
                       capture_output=True, text=True)
    _NORM_HITS["hits"] = set(p.stdout.splitlines())
    print("  norm: scanned %d files in %.0fs -> %d distinct urls"
          % (len(files), time.time() - t0, len(_NORM_HITS["hits"])), flush=True)
    return _NORM_HITS["hits"]


def norm_sweep(fam, spec, state, dry):
    """grep the RAW per-source JSONLs.

    Deliberately not all_jobs_master.csv, which the primary scripts already
    read: the master is deduped and unified, so a board reached only by a row
    that lost a merge never appears in it.  Measured 2026-09-02: +59 lever,
    +7 greenhouse, +10 ashby that the master grep did not have.
    """
    out = set()
    for u in _norm_hits():
        for sl, _eu in spec["extract"]("https://" + u.lstrip("/")):
            out.add(sl)
    print("  norm %d slugs for %s" % (len(out), fam), flush=True)
    return out


CHANNELS = {"cc": cc_sweep, "urlscan": urlscan_sweep, "norm": norm_sweep}


# ------------------------------------------------------------------- merge
def merge(spec, found, dry):
    """Grow-only, schema-preserving merge into <fam>_candidates.csv.

    Delegates to candidates_common.locked_merge, which holds the file lock
    that slug_discover_boards.aggregate() also takes: the two run in parallel
    under run_all, and before the lock the sweep's end-of-run rewrite
    silently dropped whatever this merge had added (137 bamboohr, 95 breezy,
    138 recruitee on 2026-09-16).
    """
    path = os.path.join(BASE, spec["cand"])
    new = cnd.locked_merge(path, spec["key"], found, "altdisc",
                           lower=spec["lower"], dry=dry)
    if not new:
        print("  merge: 0 new (all %d already known)" % len(found), flush=True)
    elif dry:
        print("  merge: WOULD add %d new -> %s" % (len(new), spec["cand"]),
              flush=True)
    else:
        print("  merge: +%d new -> %s" % (len(new), spec["cand"]), flush=True)
    return new


SIDECAR = os.path.join(BASE, "alt_ats_slugs.json")


def write_cc_slugs(fam, slugs):
    """Publish this family's slugs to <family>_cc_slugs.txt, append-merged.

    THE SECOND CONSUMER, added 2026-09-02.  The sidecar below reaches
    ats_fetch, but it does NOT reach slug_discover_boards: its aggregate()
    merges seven sources and one of them is exactly this file, read by
    cc_slugs() with the source tag `commoncrawl` (slug_discover_boards.py
    :471-477, :520).  Until now only rippling_cc_discover.py wrote one, so
    every slug this script found for the nine slug_common families landed in
    alt_ats_slugs.json and was fetched, but never appeared in
    <family>_candidates.csv -- which means it was never PROBED, never counted
    in coverage, and was silently dropped the next time a full sweep rebuilt
    the CSV from its own sources.

    Writing the file is the whole integration: aggregate() already reads it,
    so this needs no change on the other side.  Grow-only and lowercase, to
    match cc_slugs()'s own `ln.strip().lower()`.
    """
    if not slugs:
        return 0
    path = os.path.join(BASE, fam + "_cc_slugs.txt")
    cur = set()
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            cur = {ln.strip().lower() for ln in f if ln.strip()}
    new = sorted({s.strip().lower() for s in slugs if s and s.strip()} - cur)
    if not new:
        return 0
    with open(path, "a", encoding="utf-8") as f:
        f.write("\n".join(new) + "\n")
    print("  cc_slugs: +%d -> %s (now %d)"
          % (len(new), os.path.basename(path), len(cur) + len(new)),
          flush=True)
    return len(new)


def write_sidecar(added):
    """Publish new slugs where ats_fetch.py will actually read them.

    ats_fetch.load_slugs() globs *_ats_slugs.json and ignores the
    <family>_candidates.csv files entirely, so a slug merged only into the CSV
    is discovered but never FETCHED -- it waits for the next full
    slug_discover_boards run to be promoted.  That is the whole gap this
    script exists to close, so it writes its own sidecar rather than editing
    wayback_ats_slugs.json, which slug_discover rewrites from scratch.

    Grow-only, like every other candidate store here: a board that stops
    appearing in an archive has not necessarily closed.
    """
    if not added:
        return
    cur = {}
    if os.path.exists(SIDECAR):
        try:
            with open(SIDECAR, encoding="utf-8") as f:
                cur = json.load(f)
            if not isinstance(cur, dict):
                cur = {}
        except (OSError, ValueError) as e:
            print("  sidecar unreadable (%s), starting fresh" % e, flush=True)
            cur = {}
    n = 0
    for plat, slugs in added.items():
        tgt = cur.setdefault(plat, {})
        for sl in slugs:
            if sl and sl not in tgt:
                tgt[sl] = 1
                n += 1
    if not n:
        print("  sidecar: 0 new", flush=True)
        return
    tmp = SIDECAR + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cur, f)
    os.replace(tmp, SIDECAR)
    print("  sidecar: +%d slug(s) -> %s (%s)"
          % (n, os.path.basename(SIDECAR),
             ", ".join("%s=%d" % (k, len(v)) for k, v in sorted(cur.items()))),
          flush=True)


# family -> slugs already published by bank(), so main() can report the
# family's true new count even though most of it landed mid-sweep.
_BANKED = {}


def bank(fam, spec, got, dry):
    """Publish one crawl's slugs to all three stores NOW, before its state key
    is written.

    Added 2026-11-10.  A crawl's key went into state as soon as it parsed,
    but its slugs were only merged when the WHOLE family finished.  run_all
    kills this step at its 5,400s ceiling, and it hit that ceiling on 7 of 8
    runs from 10-19 to 11-09 -- so the family in flight had crawls marked
    done whose slugs were never written, and nothing ever asked for them
    again: ashby 869 + 1,078 (10-28), workable 3,816 (11-01), rippling-tenant
    93 (11-06), greenhouse 1,406 (11-09).  All three stores are grow-only,
    so publishing per crawl costs nothing but a few small writes.
    """
    if dry or not got:
        return
    new = merge(spec, got, dry)
    if new:
        _BANKED.setdefault(fam, set()).update(new)
        write_cc_slugs(fam, new)
        if spec.get("ats"):
            write_sidecar({spec["ats"]: new})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--family", default="lever,greenhouse,ashby,rippling",
                    help="comma list, or 'all' for every family")
    ap.add_argument("--channels", default="cc,urlscan,norm")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    fams = ([f for f in FAMILIES] if a.family.strip() == "all"
            else [f.strip() for f in a.family.split(",") if f.strip()])
    chans = [c.strip() for c in a.channels.split(",") if c.strip()]
    for c in chans:
        if c not in CHANNELS:
            raise SystemExit("unknown channel %r (have %s)"
                             % (c, ",".join(CHANNELS)))
    state = load_state()

    # Rotate, and size the urlscan share.  Both exist for the same 2026-09-15
    # failure: the loop ran in a fixed order, greenhouse drained the urlscan
    # window, and every family behind it printed "! giving up: HTTP 429" and
    # banked nothing -- while the step still exited 0 and run_all scored it
    # `ok`.  A fixed order means the SAME families starve every run, so the
    # oldest sweep goes first; never-swept families sort first of all.
    if "urlscan" in chans and len(fams) > 1:
        fams = sorted(fams, key=lambda f: (state.get("urlscan:%s" % f)
                                           or {}).get("at", ""))
        print("urlscan order (oldest sweep first): %s" % ", ".join(fams),
              flush=True)
    if "urlscan" in chans and fams:
        # The floor wins on a tiny budget, so report what will actually be
        # spent rather than the nominal ceiling -- a per-family share of 4 x 13
        # families is 52 pages, not the 6 someone may have asked for.
        _URLSCAN_ALLOW["pages"] = max(4, URLSCAN_BUDGET // len(fams))
        print("urlscan budget: %d pages per family x %d = %d max (ceiling %d)"
              % (_URLSCAN_ALLOW["pages"], len(fams),
                 _URLSCAN_ALLOW["pages"] * len(fams), URLSCAN_BUDGET),
              flush=True)

    total = {}
    t_run = time.time()
    for i, fam in enumerate(fams):
        spec = FAMILIES.get(fam)
        if not spec:
            raise SystemExit("unknown family %r" % fam)
        print("\n=== %s ===" % fam, flush=True)
        if RUN_BUDGET:
            share = max(60.0, (RUN_BUDGET - (time.time() - t_run))
                        / (len(fams) - i))
            _DEADLINE["family"] = time.time() + share
            print("  time share: %.0fs" % share, flush=True)
        # Stamp the family's TURN now, not when its urlscan sweep starts.
        # The rotation sorts on this key, and the cc channel runs first: when
        # cc hung (greenhouse, every night) urlscan never ran, the stamp was
        # never written, and the same family went first again next run.
        if "urlscan" in chans and not a.dry_run:
            state["urlscan:%s" % fam] = {"at": TODAY}
            save_state(state)
        found = set()
        for c in chans:
            try:
                found |= CHANNELS[c](fam, spec, state, a.dry_run)
            except Exception as e:                  # noqa: BLE001
                print("  %s: FAILED %s: %s"
                      % (c, type(e).__name__, str(e)[:100]), flush=True)
        new = merge(spec, found, a.dry_run)
        new = sorted(set(new) | _BANKED.get(fam, set()))
        total[fam] = len(new)
        if new:
            print("  sample: %s" % ", ".join(new[:12]), flush=True)
            # FLUSH PER FAMILY, not once at the end.  merge() above is already
            # durable per family, but the sidecar used to be written only after
            # the whole loop -- so a run killed by run_all's hard_timeout kept
            # every candidate CSV and lost every slug bound for ats_fetch.
            # Not hypothetical: on 2026-09-02 this script ran 37+ minutes
            # against a 45-minute ceiling.  Both stores are grow-only, so
            # writing 13 times costs nothing and truncates the blast radius of
            # a kill to the family in flight.
            if not a.dry_run:
                write_cc_slugs(fam, new)
                if spec.get("ats"):
                    write_sidecar({spec["ats"]: new})
    n_new = sum(total.values())
    print("\nNEW candidates: %s  (total %d)"
          % (", ".join("%s=%d" % kv for kv in sorted(total.items())), n_new),
          flush=True)
    # Say INCOMPLETE out loud when throttling cost us the run.  run_all's
    # summary greps its steps' last line for INCOMPLETE|BUDGET REACHED|still
    # pending and lists the hits under `capped:`; without a match, a step that
    # banked nothing is indistinguishable from one that found nothing new.
    # That is exactly how this script's state file sat frozen at 2026-09-02
    # for a fortnight while every run reported `ok`.
    if _THROTTLED["n"] and not n_new:
        print("alt_discover INCOMPLETE: 0 new candidates and %d HTTP 429s "
              "across %d famil%s — the urlscan/CC window is closed, still "
              "pending, re-run" % (_THROTTLED["n"], len(fams),
                                   "y" if len(fams) == 1 else "ies"),
              flush=True)
        return 1
    if _THROTTLED["n"]:
        print("  (%d HTTP 429s absorbed by backoff)" % _THROTTLED["n"],
              flush=True)
    print("Next: run the family's probe to turn candidates into live boards.",
          flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main() or 0)
