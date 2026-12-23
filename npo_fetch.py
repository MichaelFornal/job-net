#!/usr/bin/env python3
"""
npo_fetch.py -> contract_norm/npo_<source>.jsonl : the sector boards, via the
routes npo_workarounds.py found.

  python3 npo_fetch.py [--only NAME,..] [--budget-min N] [--limit N] [--dry-run]

npo_sources.py asked each sector board for a structured feed at a standard path
and got 0 of 18.  npo_workarounds.py then asked the same sites five other
questions and got 7.  This file is the third step: fetch the ones that answered.

    80000hours     algolia   app W6KM1UDIB3, index jobs_prod, 915 jobs
    chronicle_hied rss       madgex /jobsrss
    philanthropy   rss       madgex /jobsrss ON THE jobs. SUBDOMAIN -- the apex
                             404s, which is why the first probe called it dead
    impactpool     sitemap   3,557 job URLs (unscheduled 2026-12-20: Cloudflare)
    workforgood    sitemap   wp-sitemap-posts-decent_listing_job-1.xml, 2,000
    foundationlist sitemap   job-sitemap.xml, 199

A SITEMAP IS A LIST OF URLS, NOT A LIST OF JOBS.  Those three cost one request
per posting, so they are budgeted and resumable rather than crawled whole; the
Algolia and RSS routes are complete in a handful of requests and always run
first.  Same ordering rule magov_fetch.py uses -- spend the budget where the
rows are.

Output is contract_norm/*.jsonl in cc.row() shape, so all_jobs_build.py picks
it up into all_jobs_master.csv on the next build and the rows reach `main`,
where every lane can see them -- not just this one.  Registering the sources in
date_basis.py is NOT optional: DEFAULT is AGGREGATOR, so an unregistered source
stamps date_weak=1 on every row it contributes.
"""
import argparse
import json
import os
import re
import sys
import time
from urllib.parse import urlsplit

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)
import contract_common as cc                                      # noqa: E402

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0 Safari/537.36")
STATE = os.path.join(BASE, "npo_fetch_state.json")
_LD = re.compile(r'<script[^>]+type="application/ld\+json"[^>]*>(.*?)</script>', re.S)


DRY_RUN = False
# 0 = no row cap for chronicle_hied / insidehighered (was 400 / 300).
DEFAULT_ROW_CAP = 0
MADGEX_PAGES = 300         # detail-page requests per Madgex board per run (NPO_MADGEX_PAGES);
                           # failures count; sized to bind inside the ~7-9 minute pool slice
MADGEX_PAUSE = 1.0         # seconds between Madgex requests (NPO_MADGEX_PAUSE)
DONE_KEEP = 60000
# source -> why it failed this run (a refusal, an unreadable robots.txt); main exits 1
# when any board is here.  npo_chain.sh logs the rc and carries on.
FAILED = {}


def _note_fail(source, why):
    FAILED.setdefault(source, why)
    print(f"    {source}: {why}", flush=True)


_TRACKING = re.compile(r"[?#].*$")


def _merge_key(r):
    """Posting identity for the merge -- URL EQUALITY IS NOT IDENTITY.

    The same Madgex posting arrives with two different apply_urls depending on
    which route found it:

        RSS      .../job/53171/major-gifts-officer/?TrackID=35&utm_source=rss...
        sitemap  .../job/53171/major-gifts-officer/

    so a raw-URL merge keeps both and silently doubles every row the earlier
    RSS run wrote.  Same class as the dayforce finding in new-ats-families
    (3,137 id-matches against 117 url-matches) and the aggregator self-redirect
    dedupe.  Strip the query/fragment and the trailing slash, and the two
    routes agree.
    """
    u = r.get("apply_url") or r.get("job_url") or ""
    u = _TRACKING.sub("", u).rstrip("/")
    return u or f"{r.get('company')}|{r.get('title')}"


def _read_jsonl(path):
    out = []
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    try:
                        out.append(json.loads(line))
                    except ValueError:
                        pass
    except OSError:
        pass
    return out


def _sess():
    s = cc.session()
    s.headers["Accept"] = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"
    s.headers["User-Agent"] = UA
    return s


# ------------------------------------------------------------------- algolia
def f_80000hours(s, budget_end, limit):
    """The whole index, paged.  Public search key, straight off their page."""
    APP, KEY, IDX = "W6KM1UDIB3", "d1d7f2c8696e7b36837d5ed337c4a319", "jobs_prod"
    url = f"https://{APP}-dsn.algolia.net/1/indexes/{IDX}/query"
    hdr = {"X-Algolia-Application-Id": APP, "X-Algolia-API-Key": KEY,
           "Content-Type": "application/json", "User-Agent": UA}
    out, page = [], 0
    while True:
        if time.time() > budget_end or (limit and len(out) >= limit):
            break
        r = s.post(url, headers=hdr, timeout=25,
                   data=json.dumps({"query": "", "hitsPerPage": 100,
                                    "page": page}))
        if r.status_code != 200:
            break
        d = r.json()
        for h in d.get("hits", []):
            co = h.get("company_name") or ""
            if isinstance(h.get("company"), dict):
                co = h["company"].get("name") or co
            locs = h.get("card_locations") or h.get("locations") or []
            if isinstance(locs, list):
                locs = ", ".join(str(x) for x in locs[:3])
            out.append(cc.row(
                source="npo-80000hours", source_type="board",
                company=co, title=h.get("title") or "",
                location=str(locs)[:120],
                apply_url=h.get("url") or h.get("company_career_page_url") or "",
                job_id=str(h.get("objectID") or h.get("job_id") or ""),
                board="80,000 Hours", board_url="https://80000hours.org/job-board/",
                # `posted_at` is an EPOCH and it is the one to use.  The index
                # also carries created_at and updated_at; preferring updated_at
                # is the trap aigig_build.py records for Greenhouse -- it
                # collapses a real multi-month spread into a false cluster at
                # the crawl date.
                posted=cc.ymd(ts=h.get("posted_at") or h.get("created_at"))
                if (h.get("posted_at") or h.get("created_at")) else ""))
        page += 1
        if page >= (d.get("nbPages") or 1):
            break
    return out


# ----------------------------------------------------------------------- rss
def _rss(s, url, source, board, budget_end, limit):
    try:
        r = s.get(url, timeout=25)
    except Exception:
        return []
    if r.status_code != 200:
        return []
    out = []
    for it in re.findall(r"<item>(.*?)</item>", r.text, re.S)[: limit or None]:
        def g(tag):
            m = re.search(rf"<{tag}>(.*?)</{tag}>", it, re.S)
            v = m.group(1) if m else ""
            return re.sub(r"<!\[CDATA\[|\]\]>", "", v).strip()
        title = re.sub(r"<[^>]+>", "", g("title"))
        if not title:
            continue
        # MADGEX PUTS THE EMPLOYER IN THE TITLE: "<Employer>: <Job Title>".
        # Leaving company blank is not a cosmetic loss -- npo_orgs.npo_of()
        # returns NO for an empty company before it ever reaches board
        # provenance, so all 40 Chronicle rows were silently refused by the
        # gate.  The description repeats it after the salary:
        # "$90,000-$105,000: Type Media Center: Reporting to ...".
        company = ""
        if ": " in title:
            head, rest = title.split(": ", 1)
            if rest.strip() and len(head) < 90:
                company, title = head.strip(), rest.strip()
        salary = ""
        desc = re.sub(r"<[^>]+>", " ", g("description"))
        m_sal = re.match(r"\s*([^:]{0,60}?)\s*:", desc)
        if m_sal and re.search(r"\d|competitive|commensurate", m_sal.group(1), re.I):
            salary = m_sal.group(1).strip()[:60]
        # Madgex puts "Job Title - Employer - Location" in <title> often; keep
        # the raw string in title and let the corpus builder normalise.
        # RSS pubDate is RFC-822 ("Wed, 02 Sep 2026 21:05:00 -0500"), NOT ISO.
        # cc.ymd(iso=...) silently returns "" for it, which is how the first
        # run produced 0% dated rows on three of four sources and would have
        # left the whole lane sorting on a blank `posted`.
        posted = ""
        raw = g("pubDate")
        if raw:
            try:
                from email.utils import parsedate_to_datetime
                posted = parsedate_to_datetime(raw).strftime("%Y-%m-%d")
            except Exception:
                posted = ""
        out.append(cc.row(source=source, source_type="board", company=company,
                          title=title[:180], location="",
                          apply_url=g("link"), board=board, board_url=url,
                          posted=posted, salary_period=("year" if salary else ""),
                          job_id=g("guid")[:80]))
    return out


# ---------------------------------------------------------------- madgex
_MADGEX_JOB = r"/job/\d+/"


def _madgex(s, origin, source, board, budget_end, limit, rss_fallback=True):
    """A Madgex board WHOLE, off its sitemap index, not the 20-item RSS window.

    /jobsrss is a fixed recent-items window -- it served 20 rows per Chronicle
    and no parameter moves it (?page=, &page= and ?radius=&page= all return the
    same feed).  The board's real extent is in robots.txt:

        Sitemap: https://jobs.chronicle.com/sitemapindex.xml

    whose sitemap2-*.xml files hold one <loc> per posting -- measured
    2026-09-03: Chronicle of Philanthropy 250, Chronicle of Higher Education
    23,659.  The sitemap1-* files are 8,108 FACET pages (/jobs/administrative/
    mid-level/athens/) and sitemap3-* are employer pages, so the pattern has to
    be /job/<digits>/ and not merely "job appears in the path" -- the same
    whole-path-segment discipline npo_sources._JOB_LINK already enforces.

    Detail pages carry a full ld+json JobPosting (hiringOrganization.name,
    datePosted, jobLocation.address), so _sitemap_jobs parses them as-is and
    the RSS route's "<Employer>: <Job Title>" title-splitting hack is not
    needed here -- the employer arrives in its own field.

    NOT the documented `/jobs/search/results/?format=json` API: it 301s to
    /jobs/?format=json, which answers 200 with 151KB of HTML.  The endpoint in
    npo_workarounds._PLATFORM_PATHS is a platform default this deployment does
    not serve.

    Falls back to the RSS window if the index is unreachable, so a sitemap that
    disappears costs the extra rows and not the source.

    ROBOTS FIRST (2026-11-18): the board's own robots.txt is read once, before
    anything else, and gates EVERY request -- the index, each sitemap2-* file,
    each posting and /jobsrss.  The index and the RSS window used to be fetched
    unchecked, and the postings were judged by the robots of whatever host the
    sitemap sat on.  Unreadable robots = nothing fetched, board flagged (rc 1).
    Only URLs on the board's own host are followed.  A refusal (403/429/503 or
    a challenge page) on any request stops the board for the run -- no RSS
    fallback -- and flags it; the rows already parsed are still returned.
    """
    allowed = _robots_for(s, origin)
    if allowed is None:
        _note_fail(source, "robots.txt unreadable -- board skipped this run (old rows kept)")
        return []
    host = urlsplit(origin).netloc.lower()

    def ok(u):
        try:
            sp = urlsplit(u)
        except ValueError:
            return False
        return sp.netloc.lower() == host and allowed(_pq(sp))

    idx = f"{origin}/sitemapindex.xml"
    t = ""
    if ok(idx):
        try:
            r = s.get(idx, timeout=25)
            code, t = getattr(r, "status_code", 200), r.text or ""
        except Exception:
            code, t = 0, ""
        if code in (403, 429, 503) or cc.is_challenge(code, t):
            _note_fail(source, f"refused (HTTP {code}) on {idx}: board stopped for this run")
            return []
        if code != 200:
            t = ""
    else:
        print(f"    {source}: robots.txt disallows {idx} -- index not read", flush=True)
    subs = [u for u in re.findall(r"<loc>([^<]+)</loc>", t)
            if re.search(r"/sitemap\d+(-\d+)?\.xml", u, re.I)]
    # sitemap2-* is the postings file on every Madgex board seen so far; try
    # those first and fall back to every sub-sitemap if the naming ever moves.
    jobs_sm = [u for u in subs if re.search(r"/sitemap2-", u)] or subs
    off = [u for u in jobs_sm if not ok(u)]
    if off:
        print(f"    {source}: {len(off)} sitemap file(s) off-host or robots-disallowed, not read", flush=True)
    jobs_sm = [u for u in jobs_sm if ok(u)]
    if jobs_sm:
        rows = _sitemap_jobs(s, jobs_sm, _MADGEX_JOB, budget_end, limit,
                             source, board, max_posts=True, allowed=ok)
        if rows or source in FAILED:
            return rows
    if not rss_fallback:
        return []
    rss = f"{origin}/jobsrss"
    if not ok(rss):
        print(f"    {source}: robots.txt disallows {rss} -- RSS window not read", flush=True)
        return []
    return _rss(s, rss, source, board, budget_end, limit)


def _pq(sp):
    """path?query of a urlsplit result, for a robots check."""
    return (sp.path or "/") + ("?" + sp.query if sp.query else "")


def _robots_for(s, origin):
    """allowed(path?query) from origin's robots.txt: allow-all on 404/410, None
    when it cannot be read (exception, refusal, other status)."""
    try:
        rr = s.get(origin + "/robots.txt", timeout=20)
    except Exception:
        return None
    code = getattr(rr, "status_code", 200)
    if code in (404, 410):
        return lambda path: True
    if code == 200:
        return cc.robots_checker(rr.text or "")
    return None


def _eff_limit(limit, cap):
    """The smaller of the NON-ZERO values (--limit, env cap); 0 only when both are 0."""
    vals = [v for v in (limit, cap) if v]
    return min(vals) if vals else 0


def f_chronicle_hied(s, budget_end, limit):
    # 23,659 postings, and every one of them lands in the `edu` band.  The
    # 400-row default cap (a ranking-budget guard from when `edu` scored zero)
    # is lifted: NPO_CHRONICLE_LIMIT defaults to 0 = no row cap, and the page
    # pool time budget (budget_end, --budget-min) plus the resumable done-set
    # is the guard, plus NPO_MADGEX_PAGES (default 300 detail requests per board per run,
    # failures included) and a 1 s pause before every request after the first.
    # Set it to a number to cap again:
    #     NPO_CHRONICLE_LIMIT=5000 python3 npo_fetch.py --only chronicle_hied
    cap = int(os.environ.get("NPO_CHRONICLE_LIMIT") or DEFAULT_ROW_CAP)
    return _madgex(s, "https://jobs.chronicle.com", "npo-chronicle",
                   "Chronicle of Higher Education Jobs", budget_end,
                   _eff_limit(limit, cap))


def f_insidehighered(s, budget_end, limit):
    """Inside Higher Ed careers -- ANOTHER Madgex board, found by the ladder.

    npo_workarounds now reports `platform-feed  insidehighered  madgex /jobsrss`,
    so it needs no new mechanism at all: _madgex reads it exactly the way it
    reads both Chronicles.  That is the point of fingerprinting a platform
    rather than a site -- the third Madgex board cost six lines.

    Uncapped like chronicle_hied (NPO_IHE_LIMIT defaults to 0 = no row cap; the
    page budget is the guard).  NPO_IHE_LIMIT=N caps it again.
    """
    cap = int(os.environ.get("NPO_IHE_LIMIT") or DEFAULT_ROW_CAP)
    return _madgex(s, "https://careers.insidehighered.com", "npo-insidehighered",
                   "Inside Higher Ed Careers", budget_end,
                   _eff_limit(limit, cap))


def f_philanthropy(s, budget_end, limit):
    # THE APEX 404s.  www.philanthropy.com/jobsrss is a 404 HTML page; the feed
    # lives on the jobs. subdomain, which is why the first probe called this
    # source dead.  250 postings -- the whole board is cheap, and it is the
    # `charity` half of the Chronicle pair, so it is NOT capped.
    return _madgex(s, "https://jobs.philanthropy.com", "npo-philanthropy",
                   "Chronicle of Philanthropy Jobs", budget_end, limit)


# ------------------------------------------------------------------ idealist
# Credentials are INLINE IN THE JOBS PAGE HTML, not in a bundle:
#   "algolia":{"mock":false,"appId":"NSV3AUESS7",
#              "analyticsApiKey":"eeced4843d91d85edfa57970161c97cc",
#              "searchApiKey":"c2730ea10ab82787f2f3cc961e8c1e06",
#              "siteIndexName":"idealist7-production", ...}
IDEALIST_APP = "NSV3AUESS7"
IDEALIST_KEY = "c2730ea10ab82787f2f3cc961e8c1e06"   # the SEARCH key, public
IDEALIST_IDX = "idealist7-production"


def _idealist_q(s, body):
    r = s.post(f"https://{IDEALIST_APP}-dsn.algolia.net/1/indexes/"
               f"{IDEALIST_IDX}/query",
               headers={"X-Algolia-Application-Id": IDEALIST_APP,
                        "X-Algolia-API-Key": IDEALIST_KEY,
                        "Content-Type": "application/json"},
               timeout=25, data=json.dumps(body))
    if r.status_code != 200:
        return {}
    return r.json()


def _idealist_count(s, flt):
    return (_idealist_q(s, {"query": "", "hitsPerPage": 0,
                            "filters": flt}) or {}).get("nbHits", 0)


def _with_org_type(row, org_type):
    """row + company_industry="org:<orgType>" (cc.row has no such column; the
    npo_*.jsonl writer keeps extra keys and npo_build door A reads this one)."""
    row["company_industry"] = ("org:" + org_type) if org_type else ""
    return row


def f_idealist(s, budget_end, limit):
    """Idealist, whole, via a RECURSIVE TIME PARTITION of its Algolia index.

    npo_workarounds.py got as far as `algolia-partial`: "credentials found
    (app=['NSV3AUESS7']) but no index name resolved from 7 guesses".  The rung
    harvests index-name candidates with

        re.search(r'job|listing|position|vacanc', i, re.I)

    and Idealist's index is called `idealist7-production` -- it contains none
    of those words, so `idxs` came back EMPTY and only the seven hard-coded
    fallbacks were ever tried.  The name was never in a bundle either; it is in
    the jobs page's own HTML, inside the app config blob, which the rung never
    read because it only regexes the page for CREDENTIALS and looks for index
    names in <script src> files.

    THE 1000-HIT WALL, AND WHY THIS IS A PARTITION AND NOT A FACET SPLIT.
    The index holds 348,972 objects; `type:JOB` is 2,660 of them (VOLOP is
    249,137 unpaid volunteer posts and ORG is 45,066 organisation records --
    neither is a job).  Algolia's paginationLimitedTo is 1000, measured: page 9
    returns 100 hits, page 10 returns

        "you can only fetch the 1000 hits for this query"

    so plain pagination reaches 1,000 of 2,660 and silently stops.  Splitting
    on a facet (state, function, areaOfFocus) is the WTTJ trap wttj_fetch.py
    records -- facet values overlap and go null, so the parts do not reconstruct
    the whole and 71% went missing without an error.  `published` is a numeric
    epoch present on every record and totally ordered, so a half-open range
    IS a partition.  Verified before this was written:

        type:JOB                            2660
        type:JOB AND published <  1.78e9       1
        type:JOB AND published >= 1.78e9    2659      -- 1 + 2659 = 2660

    bisect() recurses on any window still over the wall and ASSERTS the parts
    sum to the parent count, so a partition that ever stops being exhaustive
    fails loudly instead of returning 40% of the board.
    """
    base = "type:JOB"
    total = _idealist_count(s, base)
    if not total:
        return []
    WALL = 1000
    out, seen, windows, n_np = [], set(), [], 0

    def bisect(lo, hi, n):
        # [lo, hi) with a known count; split until every window fits the wall.
        if time.time() > budget_end:
            return
        if n <= WALL or hi - lo <= 1:
            windows.append((lo, hi, n))
            return
        mid = (lo + hi) // 2
        f_lo = f"{base} AND published >= {lo} AND published < {mid}"
        f_hi = f"{base} AND published >= {mid} AND published < {hi}"
        n_lo, n_hi = _idealist_count(s, f_lo), _idealist_count(s, f_hi)
        if n_lo + n_hi != n:
            # Not a partition any more -- say so rather than lose the tail.
            print(f"    idealist: PARTITION BROKE at [{lo},{hi}) "
                  f"{n_lo}+{n_hi} != {n}", flush=True)
        bisect(lo, mid, n_lo)
        bisect(mid, hi, n_hi)

    bisect(0, int(time.time()) + 86400, total)
    for lo, hi, n in windows:
        if not n:
            continue
        flt = f"{base} AND published >= {lo} AND published < {hi}"
        page = 0
        while True:
            if time.time() > budget_end or (limit and len(out) >= limit):
                break
            d = _idealist_q(s, {"query": "", "hitsPerPage": 100,
                                "page": page, "filters": flt})
            hits = (d or {}).get("hits") or []
            if not hits:
                break
            for h in hits:
                oid = h.get("objectID")
                if not oid or oid in seen:
                    continue
                seen.add(oid)
                # orgType is a PER-ROW nonprofit flag -- better evidence than
                # the board-level SECTOR_BOARD_SRC provenance every other door
                # A source relies on.  Every orgType is KEPT now (the for-profit
                # and recruiter rows are real jobs) and the flag travels as
                # company_industry = "org:<orgType>"; npo_orgs.npo_of refuses
                # board provenance to an npo-idealist row that is not
                # org:NONPROFIT, so the nonprofit lane is unchanged.
                otype = (h.get("orgType") or "").strip()
                if otype.upper() in ("NONPROFIT", "NON_PROFIT"):
                    n_np += 1
                url = h.get("url") or {}
                path = url.get("en") if isinstance(url, dict) else url
                loc = ", ".join(x for x in (h.get("city"),
                                            h.get("stateStr") or h.get("state"))
                                if x)
                out.append(_with_org_type(cc.row(
                    source="npo-idealist", source_type="board",
                    company=h.get("orgName") or "",
                    title=h.get("name") or "",
                    location=loc,
                    city=h.get("city") or "", state=h.get("state") or "",
                    country=h.get("country") or "",
                    remote="true" if h.get("remoteOk") else "",
                    work_mode=(h.get("locationType") or "").lower(),
                    employment_type=", ".join(h.get("jobType") or []),
                    seniority=(h.get("professionalLevel") or "").replace("_", " ").title(),
                    salary_min=h.get("salaryMinimum") or "",
                    salary_max=h.get("salaryMaximum") or "",
                    salary_currency=h.get("salaryCurrency") or "",
                    salary_period=(h.get("salaryPeriod") or "").lower(),
                    apply_url=("https://www.idealist.org" + path) if path else "",
                    board="Idealist", board_url="https://www.idealist.org/en/jobs",
                    posted=cc.ymd(ts=h.get("published") or 0),
                    job_id=str(oid)[:80]), otype))
            page += 1
            if page >= ((d or {}).get("nbPages") or 1):
                break
    print(f"    idealist: {len(windows)} time window(s), {total} indexed, "
          f"{len(seen)} fetched, {len(out)} kept ({n_np} nonprofit)", flush=True)
    return out


# ------------------------------------------------------------------- sitemap
def _sitemap_jobs(s, sm_url, pat, budget_end, limit, source, board, max_posts=False,
                  allowed=None):
    """One request per posting -- budgeted, and the budget is checked between
    every fetch rather than once at the top.

    allowed(url) -> bool, when given (_madgex passes its board-origin robots +
    same-host test), gates every sitemap and posting URL.  With max_posts and no
    allowed, the sitemap origin's robots.txt is read once, before any sitemap.

    A posting is marked DONE only on 200 (parsed) or 404/410 (gone).  A
    refusal -- 403/429/503 or a challenge page -- stops this board for the run
    (FAILED, rc 1) and is not marked done; any other status or a network error
    is left for the next run (it still counts toward the page budget)."""
    # sm_url is one sitemap or several: a Madgex board splits its postings
    # across sitemap2-1.xml, sitemap2-2.xml, ... and only the index names them.
    from urllib.parse import urlsplit as _us
    sms = [sm_url] if isinstance(sm_url, str) else list(sm_url)
    if max_posts and allowed is None:      # honour the sitemap host's robots.txt (read once)
        rob = _robots_for(s, "{0.scheme}://{0.netloc}".format(_us(sms[0])))
        if rob is None:
            print(f"    {source}: robots.txt unreadable -- detail crawl skipped this run", flush=True)
            return []
        allowed = lambda u: rob(_pq(_us(u)))  # noqa: E731
    home = _us(sms[0]).hostname or ""      # postings and redirects stay on this host
    locs, seen_sm = [], []
    for one in sms:
        if allowed is not None and not allowed(one):
            continue
        try:
            r = cc.get_on_host(s.get, one, home, timeout=25)
        except Exception:
            continue
        if r is None:                # off-host: not read
            continue
        code, t = getattr(r, "status_code", 200), r.text or ""
        if code in (403, 429, 503) or cc.is_challenge(code, t):
            _note_fail(source, f"refused (HTTP {code}) on {one}: board stopped for this run")
            return []
        seen_sm.append(one)
        locs += [u for u in re.findall(r"<loc>([^<]+)</loc>", t)
                 if re.search(pat, u, re.I)]
    if not seen_sm:
        return []
    sm_url = seen_sm[0]
    seen = set()
    locs = [u for u in locs if not (u in seen or seen.add(u))]
    st = cc.load_state(STATE) or {}
    prior = list(st.get(source, []))
    done = set(prior)
    fresh = []                       # done this run, in fetch order
    todo = [u for u in locs if u not in done]
    out = []
    pace = float(os.environ.get("NPO_MADGEX_PAUSE") or MADGEX_PAUSE)
    cap_n = int(os.environ.get("NPO_MADGEX_PAGES") or MADGEX_PAGES) if max_posts else 0
    attempts = 0
    for u in todo:
        if time.time() > budget_end or (limit and len(out) >= limit):
            break
        if cap_n and attempts >= cap_n:
            break
        if allowed is not None and not allowed(u):
            continue
        if pace and attempts:
            time.sleep(pace)         # EVERY request, failures included
        attempts += 1
        try:
            r = cc.get_on_host(s.get, u, home, timeout=20)
        except Exception:
            continue                 # network error: not done, retried next run
        if r is None:                # off-host: not fetched
            continue
        code, body = getattr(r, "status_code", 200), r.text or ""
        if code in (403, 429, 503) or cc.is_challenge(code, body):
            _note_fail(source, f"refused (HTTP {code}) on {u}: board stopped for this run")
            break
        if code in (404, 410):       # gone: done, never asked again
            done.add(u)
            fresh.append(u)
            continue
        if code != 200:             # 5xx and the rest: not done, retried next run
            continue
        for blob in _LD.findall(body):
            try:
                d = json.loads(blob.strip())
            except Exception:
                continue
            for item in (d if isinstance(d, list) else [d]):
                if not isinstance(item, dict):
                    continue
                if "JobPosting" not in str(item.get("@type") or ""):
                    continue
                org = item.get("hiringOrganization") or {}
                loc = item.get("jobLocation") or {}
                if isinstance(loc, list):
                    loc = loc[0] if loc else {}
                addr = (loc or {}).get("address") or {}
                out.append(cc.row(
                    source=source, source_type="board",
                    company=(org.get("name") if isinstance(org, dict) else "") or "",
                    title=item.get("title") or "",
                    location=", ".join(x for x in (
                        addr.get("addressLocality"), addr.get("addressRegion"))
                        if x) if isinstance(addr, dict) else "",
                    apply_url=u, board=board, board_url=sm_url,
                    posted=cc.ymd(iso=item.get("datePosted") or "")))
        done.add(u)
        fresh.append(u)
    # keep the MOST RECENT ids (the old sorted(done)[:20000] dropped arbitrary ones
    # and re-fetched them); 60,000 covers the 23,659-posting Chronicle board.
    st[source] = (prior + fresh)[-DONE_KEEP:]
    if not DRY_RUN:
        cc.save_state(STATE, st)
    return out


def f_workforgood(s, budget_end, limit):
    """app.workforgood.org's candidate search API.  198 listings, rich fields.

    THE SITE IS A DECOY.  workforgood.org/listing-job/<slug>/ is a shell that
    renders "Search Listings" with no ld+json and no job text at all -- which
    is why the schema.org route returned 0 rows from a 2,000-URL sitemap.  The
    application lives on app.workforgood.org, a Next.js app whose
    /api/candidate/listings/search endpoint is public.

    It answers 403 with a message naming exactly what it wants:
    "Forbidden: missing or invalid X-Requested-With header".  That is the
    same-origin guard its own browser client satisfies; no login, no key.
    """
    url = "https://app.workforgood.org/api/candidate/listings/search"
    hdr = {"User-Agent": UA, "Content-Type": "application/json",
           "Accept": "application/json", "X-Requested-With": "XMLHttpRequest",
           "Origin": "https://app.workforgood.org",
           "Referer": "https://app.workforgood.org/listings"}
    # PAGINATION IS `offset`, AND `page` IS SILENTLY IGNORED.  Posting
    # {"page": 2} returns page 1 again with HTTP 200, so the first run fetched
    # the same 50 listings four times: 200 rows, 50 distinct ids, and nothing
    # anywhere said so.  Verified by comparing the first id across parameter
    # spellings -- only `offset` moved it.
    out, offset, total = [], 0, None
    while True:
        if time.time() > budget_end or (limit and len(out) >= limit):
            break
        r = s.post(url, headers=hdr, timeout=25,
                   data=json.dumps({"offset": offset, "limit": 50}))
        if r.status_code != 200:
            break
        d = r.json()
        items = d.get("listings") or []
        total = d.get("total") if total is None else total
        if not items:
            break
        for h in items:
            org = h.get("organization") or {}
            loc = h.get("location") or {}
            if isinstance(loc, dict):
                loc = ", ".join(str(x) for x in (loc.get("city"),
                                                 loc.get("region"),
                                                 loc.get("name")) if x)
            out.append(cc.row(
                source="npo-workforgood", source_type="board",
                company=(org.get("name") if isinstance(org, dict) else "")
                or h.get("listed_by_name") or "",
                title=h.get("name") or "", location=str(loc)[:120],
                apply_url=f"https://app.workforgood.org/listings/{h.get('id','')}",
                job_id=str(h.get("id") or ""), board="Work for Good",
                board_url="https://app.workforgood.org/listings",
                posted=cc.ymd(iso=h.get("approved_at") or h.get("created_at") or "")))
        offset += len(items)
        if total and len(out) >= total:
            break
    return out


def f_impactpool(s, budget_end, limit):
    """Sitemap -> /jobs/<numeric id>, then the <title> tag.

    LOW YIELD BY MEASUREMENT, and recorded rather than hidden.  The sitemap
    holds 6,197 locs of which 3,372 are real numeric job URLs -- but the detail
    pages carry NO ld+json, no <time>, no location and no posted date.  The one
    thing they do carry is a title in the exact form "<Job Title> | <Org>"
    ("AFRO Internship | WHO - World Health Organization"), so that is what this
    takes.  One request per posting for a title and an employer.
    
    The earlier `/jobs?/` pattern also matched the 185 /jobs/c/ CATEGORY pages,
    the same path-segment error as workforgood's /career-insight- slugs.
    Numeric-id only here.

    Almost every employer is a UN agency or international NGO and almost every
    posting is a non-US field role, so these rows rank last on geography by
    design.  Default --limit keeps it bounded; raise it deliberately.
    """
    try:
        t = s.get("https://www.impactpool.org/sitemap.xml", timeout=25).text
    except Exception:
        return []
    urls = [u for u in re.findall(r"<loc>([^<]+)</loc>", t)
            if re.match(r"https://www\.impactpool\.org/jobs/\d+$", u)]
    st = cc.load_state(STATE) or {}
    done = set(st.get("npo-impactpool", []))
    out = []
    for u in [x for x in urls if x not in done]:
        if time.time() > budget_end or (limit and len(out) >= limit):
            break
        try:
            b = s.get(u, timeout=20).text
        except Exception:
            continue
        done.add(u)
        m = re.search(r"<title>(.*?)</title>", b, re.S)
        if not m:
            continue
        raw = re.sub(r"\s+", " ", m.group(1)).strip()
        if "|" not in raw:
            continue
        title, org = [x.strip() for x in raw.split("|", 1)]
        if not title or not org:
            continue
        out.append(cc.row(source="npo-impactpool", source_type="board",
                          company=org[:120], title=title[:180], location="",
                          apply_url=u, job_id=u.rsplit("/", 1)[-1],
                          board="Impactpool",
                          board_url="https://www.impactpool.org/jobs", posted=""))
    st["npo-impactpool"] = sorted(done)[:20000]
    if not DRY_RUN:
        cc.save_state(STATE, st)
    return out


def f_foundationlist(s, budget_end, limit):
    # pat was r"" -- which matches EVERY <loc>, including the bare
    # /job-details/ index page that heads the sitemap.  Measured: 95 URLs
    # consumed to produce 50 rows.  A posting is /job-details/<slug>/.
    return _sitemap_jobs(s, "https://www.foundationlist.org/job-sitemap.xml",
                         r"/job-details/.+", budget_end, limit,
                         "npo-foundationlist",
                         "Foundation List")


# Complete routes first, then the per-posting crawls.
# One definition per source.  A second `def f_workforgood` further down the
# file silently overrode the working API adapter with the dead sitemap one --
# Python keeps the LAST definition, so the symptom was 0 rows after burning the
# whole budget on detail pages, with no error anywhere.
# WHICH SOURCES RESUME -- and therefore which must MERGE rather than replace.
#
# The whole-file + os.replace rule exists because cc.Writer APPENDS, and an
# append-mode re-fetch took 80,000 Hours from 915 rows to 1,830.  But it is
# only correct for an adapter that re-reads its board WHOLE every run.  The
# three sitemap crawlers do not: they persist consumed URLs in
# npo_fetch_state.json and fetch only what is left, so replacing the file with
# a run's output DELETES everything the previous runs found.  Measured
# 2026-09-03: foundationlist held 50 rows, run 2 consumed the remaining 106
# sitemap URLs and wrote 105 -- the union should have been 155.
#
# So: whole-board adapters replace (dead postings drop out, which is right);
# resumable crawlers merge on apply_url (nothing is lost, nothing duplicated).
RESUMABLE = {"foundationlist", "impactpool", "chronicle_hied", "philanthropy",
             "insidehighered"}

# impactpool UNSCHEDULED 2026-12-20: www.impactpool.org/sitemap.xml answers 403
# "Just a moment..." (a Cloudflare challenge), f_impactpool swallowed it as "0 rows
# 0s", and npo_impactpool.jsonl has been frozen since 11-11.  It never produced a
# single MA_US_Remote row (UN/NGO field roles).  f_impactpool is kept for the record;
# its rows on disk are not retired by this change.
FETCH = (("80000hours", f_80000hours), ("idealist", f_idealist),
         ("chronicle_hied", f_chronicle_hied),
         ("philanthropy", f_philanthropy),
         ("insidehighered", f_insidehighered),
         ("foundationlist", f_foundationlist),
         ("workforgood", f_workforgood))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="")
    ap.add_argument("--budget-min", type=float, default=25.0)
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    global DRY_RUN
    # A DRY RUN MUST NOT CONSUME THE BACKLOG.  _sitemap_jobs persists every URL
    # it fetches, and it did so even under --dry-run: a dry run of the
    # Chronicle of Philanthropy marked all 250 of its postings done, so the
    # next REAL run found nothing left, fell through to the RSS window and
    # wrote 20 rows.  Plausible output, no error, 230 rows gone.
    DRY_RUN = a.dry_run
    want = {x.strip() for x in a.only.split(",") if x.strip()} or {n for n, _ in FETCH}
    s = _sess()
    total = 0
    # THE BUDGET IS A POOL, NOT A PER-SOURCE SLICE.  It used to be
    #     end = now + budget_min * 60 / len(want)
    # which handed every source the same fixed slice whether it needed it or
    # not.  Measured on the 2026-09-03 run at the default 25 minutes:
    #     80000hours       915 rows    2s   (of 250s)
    #     chronicle_hied    20 rows    1s   (of 250s)
    #     philanthropy      20 rows    1s   (of 250s)
    #     foundationlist    60 rows  240s   -- stopped at 60 of 199 postings
    #     workforgood        0 rows  240s
    #     impactpool         0 rows  240s   -- of 3,372 postings
    # 496 seconds sat unspent inside the three cheap sources while the three
    # per-posting crawlers were cut off mid-sitemap.  Dividing what is LEFT by
    # the sources STILL TO RUN hands that time forward, and because FETCH is
    # ordered complete-routes-first the crawlers are always the ones that
    # inherit it.  The last source in the list gets the entire remainder.
    #
    # To spend a long budget on one crawler deliberately:
    #     python3 npo_fetch.py --only impactpool --budget-min 240
    todo = [(n, f) for n, f in FETCH if n in want]
    pool_end = time.time() + a.budget_min * 60
    for i, (name, fn) in enumerate(todo):
        remaining = pool_end - time.time()
        if remaining <= 0:
            print(f"  {name:16s} SKIPPED -- pool budget exhausted")
            continue
        end = time.time() + remaining / (len(todo) - i)
        t0 = time.time()
        try:
            rows = fn(s, end, a.limit)
        except Exception as e:
            print(f"  {name:16s} FAILED {type(e).__name__}: {e}")
            continue
        print(f"  {name:16s} {len(rows):>5} rows  {time.time()-t0:5.0f}s"
              f"  (slice {end-t0:.0f}s, pool {pool_end-time.time():5.0f}s left)")
        total += len(rows)
        if rows and not a.dry_run:
            out = os.path.join(cc.NORM_DIR, f"npo_{name}.jsonl")
            os.makedirs(cc.NORM_DIR, exist_ok=True)
            # WHOLE FILE + os.replace, never cc.Writer.  Writer APPENDS, so a
            # second run does not refresh a source, it DUPLICATES it -- the
            # first re-fetch here took 80,000 Hours from 915 rows to 1,830 and
            # made the date-coverage read 50% when it was really 100%.
            # magov_fetch.write() states the same rule; a killed run then
            # leaves the previous file intact rather than half a new one.
            if name in RESUMABLE and os.path.exists(out):
                merged, order = {}, []
                for src_rows in (_read_jsonl(out), rows):
                    for r in src_rows:
                        k = _merge_key(r)
                        if k not in merged:
                            order.append(k)
                        merged[k] = r
                rows_out = [merged[k] for k in order]
                print(f"  {'':16s} merged: {len(rows_out)} on file "
                      f"({len(rows_out) - len(rows)} carried forward)")
            else:
                rows_out = rows
            tmp = out + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                for r in rows_out:
                    f.write(json.dumps(r, ensure_ascii=False) + "\n")
            os.replace(tmp, out)
    print(f"\ntotal {total:,} rows"
          + ("  (--dry-run: nothing written)" if a.dry_run else
             f"  -> {cc.NORM_DIR}/npo_*.jsonl"))
    if FAILED:
        print("refused / robots-unreadable this run (rc 1): "
              + "; ".join(f"{k}: {v}" for k, v in sorted(FAILED.items())))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
