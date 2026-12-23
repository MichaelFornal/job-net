#!/usr/bin/env python3
"""
careers_resolve.py — turn a careers hostname into (family, tenant) and hand it
to the fetcher that already exists.

  python3 careers_resolve.py                        # resolve pending candidates
  python3 careers_resolve.py --limit 200            # smoke test
  python3 careers_resolve.py --hosts a.com,b.com    # named hosts (fixtures)
  python3 careers_resolve.py --dry-run              # resolve, write no sink
  python3 careers_resolve.py --retry-blocked        # re-probe bot-blocked hosts

THE POINT.  Measured 2026-08-25, 79% of the 422k careers-subdomain rows in
all_jobs_master.csv are a platform this repo ALREADY FETCHES wearing a vanity
CNAME.  So the win is not a new fetcher — it is a resolver that feeds new
tenants to the old ones:

    careers.datadoghq.com  -> greenhouse `datadog`   (451 jobs, verified)
    careers.mongodb.com    -> greenhouse `mongodb`   (406 jobs, verified)
    jobs.cisco.com         -> phenom
    jobs.disneycareers.com -> radancy
    jobs.netflix.com       -> eightfold

A FINGERPRINT IS NEVER A VERDICT.  It only picks which API to call.  What
admits a board is that API answering with real jobs — the rule
radancy_discover_boards.py (`data-total-results`) and
phenom_discover_boards.py (a `refineSearch` dict) already enforce, and the
reason it exists: jobs.bd.com and jobs.walgreens.com match Phenom's URL
fingerprint and are Radancy.  A family with no cheap public API gets the
verdict `unverified` and is written to NO sink; it lands in the audit CSV so a
later pass can pick it up.

BLOCKED IS NOT DEAD.  Measured on a 60-host sample, 10 hosts failed on
Cloudflare/Akamai bot protection while being perfectly live boards.  Those get
verdict `blocked` and stay retryable forever.  Folding them into `dead` would
permanently discard live boards.

WHERE RESOLVED BOARDS GO.
  careers_ats_slugs.json   for the platforms ats_fetch.load_slugs() globs
                           (*_ats_slugs.json is merged automatically, so a
                           slug written there needs no other wiring)
  tenants/<family>.csv     for the corpus-mined families, ALWAYS with
                           src="careers" -- ats_mine_tenants.py preserves only
                           rows whose src is not "corpus", and writing
                           "corpus" here would make the next run_all prelude
                           silently delete every board this pipe found.  That
                           is the exact failure that cost 3,293 probed-live
                           Workday boards on 2026-08-20.
"""
import argparse
import csv
import json
import os
import re
import sys
import threading
import time
from collections import Counter
from concurrent.futures import (FIRST_COMPLETED, ThreadPoolExecutor,
                                wait)
from datetime import date

import requests

import careers_common as cx

BASE = os.path.dirname(os.path.abspath(__file__))
CAND_CSV = os.path.join(BASE, "careers_candidates.csv")
STATE = os.path.join(BASE, "careers_resolve_state.json")
AUDIT_CSV = os.path.join(BASE, "careers_resolved.csv")
SLUG_SIDECAR = os.path.join(BASE, "careers_ats_slugs.json")
TENANT_DIR = os.path.join(BASE, "tenants")

RPS = float(os.environ.get("CAREERS_RPS", "20"))
WORKERS = int(os.environ.get("CAREERS_WORKERS", "32"))
# Split connect/read.  This sweep is ~157k DIFFERENT hosts, most of which are
# not boards and many of which answer nothing; the run is bound by how long a
# dead host may hang, not by rate.  Each host gets exactly ONE hit, so a high
# aggregate rate is still polite per-host.
TIMEOUT = (float(os.environ.get("CAREERS_CONNECT", "5")),
           float(os.environ.get("CAREERS_TIMEOUT", "12")))
BUDGET = float(os.environ.get("CAREERS_BUDGET", "0"))     # seconds, 0 = none

class KeyedThrottle:
    """One cx.Throttle per TARGET APEX, instead of one for the whole sweep.

    THE BUG THIS REPLACES.  A single shared Throttle is correct for a fetcher
    pointed at ONE vendor; this sweep points at 157,700 UNRELATED domains, and
    Throttle.slow_down() sets `_until = now + pause` — a GLOBAL 10-second stop
    for every worker.  With that many hosts, some server is always answering
    429, so the pool is nearly always frozen.

    Measured 2026-08-26, 20 hosts / 32 workers, instrumented:
        19 slow_down() calls  = 190s of global pause  (wall clock was 183s)
        1,548 thread-seconds blocked inside wait() — 26% of all worker time
        _interval ratcheted 0.050s -> its 0.500s ceiling inside 20 hosts
        throughput 0.11 hosts/s, and a FRESH un-ratcheted Throttle measured
        0.10 — so this is the shared scope, not the ratchet.
    Keyed by apex, the same 40 hosts ran at 1.04 hosts/s — 10x — with
    byte-identical verdicts.

    Keying by apex keeps every protection that matters: all the guessed-slug
    probes against boards-api.greenhouse.io still share one bucket, so a 429
    storm still backs THAT vendor off.  It just no longer freezes the other
    157,699 candidates.  cx.Throttle is unchanged — the ats_fetch pipes that
    genuinely do face one vendor keep the global semantics.
    """

    def __init__(self, **kw):
        self._kw = kw
        self._by_key = {}
        self._lock = threading.Lock()

    def _t(self, key):
        k = cx.apex_of(cx.host_of(key)[0] or key) or "?"
        with self._lock:
            t = self._by_key.get(k)
            if t is None:
                t = self._by_key[k] = cx.Throttle(**self._kw)
            return t

    def wait(self, key):
        self._t(key).wait()

    def slow_down(self, key):
        self._t(key).slow_down()

    def speed_up(self, key):
        self._t(key).speed_up()


# pause= is the spike absorber and it is the single most expensive knob here.
# cx.Throttle defaults to 10s, which is right for a fetcher facing ONE vendor
# and ruinous across a guess path that probes the SAME half-dozen vendor APIs
# for every candidate: one 429 on greenhouse.io stalls every host still to be
# resolved.  The sustained protection is the interval ratchet (to 2 rps per
# vendor), not the pause, so the pause only has to absorb the spike.
PAUSE = float(os.environ.get("CAREERS_PAUSE", "2"))

THROTTLE = KeyedThrottle(rps=RPS, pause=PAUSE)
# iCIMS keeps its own gentler rate.  Every tenant is careers-N.icims.com, so
# apex keying already collapses them to a single bucket — same posture as
# icims_fetch.py, now stated by construction rather than by a separate object.
ICIMS_THROTTLE = KeyedThrottle(
    rps=float(os.environ.get("CAREERS_ICIMS_RPS", "2")), pause=PAUSE)

# Verdicts that are SETTLED — a re-run skips them.  `blocked` and `transient`
# are deliberately absent: they mean "ask again later", not "no".
SETTLED = {"resolved", "aggregator", "not-a-board", "dead", "unverified",
           "blocked", "declined"}
# `blocked` is settled only for THIS run -- a sweep of 157k hosts cannot
# re-probe every bot-walled host every time -- but --retry-blocked lifts it,
# and it is the one verdict that is expected to change on its own.

_BOT_WALL = re.compile(
    r"cloudflare|attention required|just a moment|checking your browser"
    r"|access denied|akamai|incapsula|perimeterx|datadome|captcha", re.I)


# ---------------------------------------------------------------------------
# verifiers — the only thing that can admit a board
# ---------------------------------------------------------------------------
def _json(s, url, timeout=TIMEOUT):
    """(parsed, final_url).  (None, url) when it is not usable JSON.

    The final url matters: an ATS answers an ALIAS slug with a 302 to the
    canonical one.  Measured -- dunkindonuts.recruitee.com redirects to
    dunkin.recruitee.com, so a naive read writes the alias and the fetcher
    then harvests the same board under two slugs.
    """
    THROTTLE.wait(url)
    r = s.get(url, timeout=timeout, headers={"Accept": "application/json"})
    if r.status_code == 429:
        THROTTLE.slow_down(url)
        raise Transient("429")
    if r.status_code != 200:
        return None, r.url
    if "json" not in (r.headers.get("content-type") or "").lower():
        return None, r.url
    try:
        d = r.json()
    except ValueError:
        return None, r.url
    THROTTLE.speed_up(url)
    return d, r.url


class Transient(Exception):
    """Unreachable, not absent.  The host stays retryable."""


def _v_greenhouse(t, s):
    d, u = _json(s, "https://boards-api.greenhouse.io/v1/boards/%s/jobs" % t)
    n = len((d or {}).get("jobs") or []) if isinstance(d, dict) else 0
    return n > 0, n, u


def _v_lever(t, s):
    d, u = _json(s, "https://api.lever.co/v0/postings/%s?mode=json&limit=5" % t)
    n = len(d) if isinstance(d, list) else 0
    return n > 0, n, u


def _v_ashby(t, s):
    d, u = _json(s, "https://api.ashbyhq.com/posting-api/job-board/%s" % t)
    n = len((d or {}).get("jobs") or []) if isinstance(d, dict) else 0
    return n > 0, n, u


def _v_smartrecruiters(t, s):
    d, u = _json(s, "https://api.smartrecruiters.com/v1/companies/%s/postings"
                    "?limit=1" % t)
    n = int((d or {}).get("totalFound") or 0) if isinstance(d, dict) else 0
    return n > 0, n, u


def _v_recruitee(t, s):
    d, u = _json(s, "https://%s.recruitee.com/api/offers/" % t)
    n = len((d or {}).get("offers") or []) if isinstance(d, dict) else 0
    return n > 0, n, u


def _v_workable(t, s):
    d, u = _json(s, "https://apply.workable.com/api/v1/widget/accounts/%s"
                    "?details=true" % t)
    n = len((d or {}).get("jobs") or []) if isinstance(d, dict) else 0
    return n > 0, n, u


def _v_breezy(t, s):
    d, u = _json(s, "https://%s.breezy.hr/json" % t)
    n = len(d) if isinstance(d, list) else 0
    return n > 0, n, u


def _v_bamboohr(t, s):
    d, u = _json(s, "https://%s.bamboohr.com/careers/list" % t)
    n = len((d or {}).get("result") or []) if isinstance(d, dict) else 0
    return n > 0, n, u


def _v_rippling(t, s):
    d, u = _json(s, "https://api.rippling.com/platform/api/ats/v1/board/%s"
                    "/jobs" % t)
    n = len(d) if isinstance(d, list) else 0
    return n > 0, n, u


def _v_personio(t, s):
    url = "https://%s.jobs.personio.de/xml" % t
    THROTTLE.wait(url)
    try:
        r = s.get(url, timeout=TIMEOUT)
    except requests.RequestException as e:
        raise Transient(type(e).__name__)
    if r.status_code != 200 or "<position>" not in r.text[:200000]:
        return False, 0, r.url
    THROTTLE.speed_up(url)
    return True, r.text.count("<position>"), r.url


def _v_teamtailor(t, s):
    """Teamtailor has no public JSON API, but jobs.rss is unauthenticated —
    the same endpoint ats_fetch.f_teamtailor harvests.

    Accepted on payload SHAPE, not on job count: a well-formed <rss><channel>
    proves the tenant exists even at zero open roles, and an empty board is
    still a board that will have postings later.  That is the rule
    phenom_discover_boards already follows (totalHits may be 0).  A non-tenant
    answers 404 with an HTML shell, which is what this rejects.
    """
    url = "https://%s.teamtailor.com/jobs.rss" % t
    THROTTLE.wait(url)
    try:
        r = s.get(url, timeout=TIMEOUT)
    except requests.RequestException as e:
        raise Transient(type(e).__name__)
    if r.status_code == 429:
        THROTTLE.slow_down(url)
        raise Transient("429")
    body = (r.text or "")[:400000]
    if r.status_code != 200 or "<rss" not in body or "<channel" not in body:
        return False, 0, r.url
    THROTTLE.speed_up(url)
    return True, body.count("<item>"), r.url


def _v_workday(quad, s):
    """Workday CxS — the highest rows-per-board family in the repo.

    quad is (tenant, pod, site, domain), which the fingerprint reads straight
    off the vanity page's embedded board url.  The endpoint is the same one
    workday_fetch harvests:

        POST https://{t}.{pod}.{domain}/wday/cxs/{t}/{site}/jobs

    Measured 2026-08-25 on quads this resolver captured: gevernova 2,136 jobs,
    att 1,320, walmart 2,000, citi 2,000, bdx 544.  A wrong tenant answers 422,
    so the endpoint discriminates on its own -- no shape heuristic needed.
    """
    t, pod, site, dom = quad
    if not (t and pod and site):
        return False, 0, ""
    url = "https://%s.%s.%s/wday/cxs/%s/%s/jobs" % (
        t, pod, dom or "myworkdayjobs.com", t, site)
    THROTTLE.wait(url)
    try:
        r = s.post(url, json={"appliedFacets": {}, "limit": 1, "offset": 0,
                              "searchText": ""},
                   timeout=TIMEOUT, headers={"Accept": "application/json"})
    except requests.RequestException as e:
        raise Transient(type(e).__name__)
    if r.status_code == 429:
        THROTTLE.slow_down(url)
        raise Transient("429")
    if r.status_code != 200:
        return False, 0, r.url
    try:
        d = r.json()
    except ValueError:
        return False, 0, r.url
    if not isinstance(d, dict) or "jobPostings" not in d:
        return False, 0, r.url
    THROTTLE.speed_up(url)
    return True, int(d.get("total") or 0), r.url


def _v_icims(t, s):
    """iCIMS classic portal, via the in_iframe=1 server-rendered listing.

    This is the same route icims_fetch.py harvests: the SPA shell carries no
    job data, but `in_iframe=1` switches the portal into the classic listing
    whose markup iCIMS itself emits, so the class names are identical across
    customers.  The portal answers 200 on unrecognised paths, so the verdict
    comes from those markers and never from the status code.

    SCOPE NOTE, recorded so the choice is visible rather than buried -- the
    same way icims_fetch.py records its own.  That file justifies its
    robots.txt posture partly on the pipe running "over boards whose URLs are
    already in the corpus".  Boards reached here come from the Common Crawl
    sweep and are NOT in the corpus; the user was asked and chose to resolve
    them anyway on 2026-08-26.  iCIMS is given its own slower throttle below
    to keep the per-vendor load proportionate.
    """
    url = ("https://%s.icims.com/jobs/search?ss=1&in_iframe=1&pr=0" % t)
    ICIMS_THROTTLE.wait(url)
    try:
        r = s.get(url, timeout=TIMEOUT, allow_redirects=True)
    except requests.RequestException as e:
        raise Transient(type(e).__name__)
    if r.status_code == 429:
        ICIMS_THROTTLE.slow_down(url)
        raise Transient("429")
    if r.status_code != 200:
        return False, 0, r.url
    b = r.text or ""
    if "iCIMS_JobsTable" not in b and "iCIMS_JobCardItem" not in b:
        return False, 0, r.url
    ICIMS_THROTTLE.speed_up(url)
    return True, b.count("iCIMS_JobCardItem"), r.url


_EF_DOMAIN_RX = [re.compile(r'domain&\#34;:\s*&\#34;([^&<"]+)&\#34;'),
                 re.compile(r'"domain"\s*:\s*"([^"]+)"'),
                 re.compile(r'[?&]domain=([A-Za-z0-9.\-]+)')]


def _v_eightfold(t, s):
    """Eightfold, both API generations.

    The `domain=` parameter is NOT optional and is never guessed: without it
    both APIs answer 200 with an empty envelope, which is exactly the shape of
    a live board with no jobs.  It is read off the tenant's own /careers shell,
    the way eightfold_fetch.discover does.

    A 403 whose body mentions PCSX is ROUTING information, not a block: a PCSX
    tenant refuses the legacy path and vice versa, and eightfold_fetch records
    that reading it as throttling once marked 8 of 10 live tenants dead.  So
    both generations are tried before concluding anything.
    """
    base = "https://%s.eightfold.ai" % t
    THROTTLE.wait(base)
    try:
        r = s.get(base + "/careers", timeout=TIMEOUT)
    except requests.RequestException as e:
        raise Transient(type(e).__name__)
    if r.status_code == 404:
        return False, 0, r.url          # retired tenant: DNS lives, app 404s
    dom = ""
    for rx in _EF_DOMAIN_RX:
        m = rx.search(r.text or "")
        if m:
            dom = m.group(1).strip()
            break
    if not dom:
        return False, 0, r.url
    for path in ("/api/apply/v2/jobs?domain=%s&start=0&num=1",
                 "/api/pcsx/search?domain=%s&start=0&num=1"):
        THROTTLE.wait(base)
        try:
            rr = s.get(base + (path % dom), timeout=TIMEOUT,
                       headers={"Accept": "application/json"})
        except requests.RequestException:
            continue
        if rr.status_code == 403:
            continue                    # wrong generation — try the other
        if rr.status_code != 200:
            continue
        try:
            d = rr.json()
        except ValueError:
            continue
        if not isinstance(d, dict):
            continue
        env = d.get("data") if isinstance(d.get("data"), dict) else d
        if "positions" in env:
            THROTTLE.speed_up(base)
            return True, int(env.get("count") or 0), rr.url
    return False, 0, r.url


def _v_oracle(host, s):
    """Oracle HCM — one unauthenticated request lists every career site.

        GET {host}/hcmRestApi/resources/latest/recruitingCESites?onlyData=true

    `host` is the FULL {tenant}.fa.{region}.oraclecloud.com, because the region
    varies per tenant and a guessed one 504s rather than 404s.  Returns the
    active SiteNumber so the example_url written to tenants/oracle.csv points
    at a site that actually exists — oracle_fetch reads host AND site out of
    that column.
    """
    if ".oraclecloud.com" not in (host or ""):
        return False, 0, ""
    url = ("https://%s/hcmRestApi/resources/latest/recruitingCESites"
           "?onlyData=true" % host)
    THROTTLE.wait(url)
    try:
        r = s.get(url, timeout=TIMEOUT, headers={"Accept": "application/json"})
    except requests.RequestException as e:
        raise Transient(type(e).__name__)
    if r.status_code == 429:
        THROTTLE.slow_down(url)
        raise Transient("429")
    if r.status_code != 200:
        return False, 0, r.url
    try:
        d = r.json()
    except ValueError:
        return False, 0, r.url
    items = (d or {}).get("items") or []
    active = [i for i in items
              if (i.get("StatusCode") or "").upper() == "ORA_ACTIVE"]
    if not active:
        return False, 0, r.url
    site = active[0].get("SiteNumber") or active[0].get("SiteURLName") or ""
    THROTTLE.speed_up(url)
    return True, len(active), (
        "https://%s/hcmUI/CandidateExperience/en/sites/%s/" % (host, site))


VERIFIERS = {
    "greenhouse": _v_greenhouse,
    "teamtailor": _v_teamtailor,
    "icims": _v_icims,
    "eightfold": _v_eightfold,
    "oracle": _v_oracle,
    "lever": _v_lever,
    "ashby": _v_ashby,
    "smartrecruiters": _v_smartrecruiters,
    "recruitee": _v_recruitee,
    "workable": _v_workable,
    "breezy": _v_breezy,
    "bamboohr": _v_bamboohr,
    "rippling": _v_rippling,
    "personio": _v_personio,
}
# Families we can fingerprint but not cheaply prove from here.  They are
# RECORDED, never written to a sink — see the module docstring.
UNVERIFIABLE = (cx.FAMILIES - set(VERIFIERS))

# Which families a token guess is worth trying against.  Ordered by measured
# yield; each guess is one request, so this list is a cost multiplier.
GUESS_FAMILIES = ["greenhouse", "lever", "ashby", "teamtailor", "workable",
                  "recruitee", "smartrecruiters"]

# NOTE "co" is deliberately ABSENT.  It is the one suffix here that is also a
# common word ending: stripping it turned tesco -> tes, and greenhouse board
# `tes` exists, belongs to an unrelated company called TES, and answered with
# a real job -- so careers.tesco.com resolved to the wrong employer's board
# (tesco itself 404s on greenhouse).  Every other entry is long enough or odd
# enough not to collide.
_CORP_SUFFIX = re.compile(
    r"(hq|inc|corp|corporation|group|global|holdings|company|llc|ltd|"
    r"plc|gmbh|labs|technologies|software|digital)$")
# A stripped token must still be a plausible company name.  Paired with the
# rule above this is belt and braces: "tesco" minus a 2-char suffix is 3
# characters, and a 3-character guess is where the collisions live.
MIN_STRIPPED = 4


def tokens_for(host):
    """Ordered tenant guesses for a host.  Verified: careers.datadoghq.com ->
    board_id 'datadoghq' -> strip the 'hq' -> 'datadog' -> Greenhouse 200."""
    # A .gov/.edu/.mil host is a government body or a university.  Guessing an
    # SMB-ATS tenant from one is wrong by construction -- those employers are
    # reached through the neogov/governmentjobs/schooljobs pipes, never through
    # a greenhouse slug -- and it produced 6 of the 29 wrong boards found on
    # 2026-09-04 (opportunities.columbia.edu, apply-global.rowan.edu, four
    # education.gov.uk hosts).  This suppresses only BLIND GUESSING; a civic
    # host that actually fingerprints to an ATS still resolves normally.
    if cx.apex_of(host).endswith(cx.CIVIC_TLD):
        return []
    out = []
    bid = cx.board_id(host)
    if bid:
        out.append(bid)
        stripped = _CORP_SUFFIX.sub("", bid)
        if stripped and stripped != bid and len(stripped) >= MIN_STRIPPED:
            out.append(stripped)
    # THE APEX FALLBACK IS THE DANGEROUS ONE.  It is a pure guess -- the host
    # told us nothing, so we try its apex label -- and on 2026-09-04 it was
    # responsible for every wrong board in the audit.  Three suppressions,
    # each from a measured case:
    #   PAAS_APEX  -- the label names the platform, not the employer
    #                 (*.cdn.slate.app -> lever "slate", 4 university CDNs).
    #   CIVIC_TLD  -- the label is a place or institution
    #                 (www.jobs.virginia.gov -> greenhouse "virginia").
    #   MIN_STRIPPED -- a 2-3 char label is where the collisions live, which
    #                 is why the stripped guess above already has this floor
    #                 (career.ame.nu -> "ame", apply-*.si.se -> "si").
    apex_full = cx.apex_of(host)
    apex = apex_full.split(".")[0]
    if (apex and apex not in out
            and apex_full not in cx.PAAS_APEX
            and not apex_full.endswith(cx.CIVIC_TLD)
            and len(apex) >= MIN_STRIPPED):
        out.append(apex)
    # Every guess goes through the same validity gate the capture path uses.
    # tokens_for was the one producer that bypassed clean_tenant, so BAD_TENANT
    # and the digit/pod rules simply did not apply to guessed tenants -- which
    # is how smartrecruiters/"42" was minted despite clean_tenant rejecting
    # bare digits since the day it was written.
    return [t for t in out[:3] if cx.clean_tenant(t)]


def canonicalise(fam, tenant, final_url):
    """Prefer the tenant the ATS itself redirected to.

    An alias slug answers with a 302 to the canonical board; taking the alias
    means the fetcher harvests one board under two slugs.  Only accepted when
    the final url still fingerprints to the SAME family, so a redirect to a
    marketing page cannot rewrite the tenant.
    """
    if not final_url:
        return tenant
    fam2, t2 = cx.fingerprint(final_url)
    if fam2 == fam and isinstance(t2, str) and t2 and t2 != tenant:
        return t2
    return tenant


# ---------------------------------------------------------------------------
# resolve one host
# ---------------------------------------------------------------------------
def fetch_root(host, s):
    """(final_url, body, code) or raises Transient.  Follows redirects."""
    last = None
    for attempt in range(2):
        THROTTLE.wait(host)
        try:
            r = s.get("https://%s/" % host, timeout=TIMEOUT,
                      allow_redirects=True,
                      headers={"User-Agent": cx.UA,
                               "Accept": "text/html,application/xhtml+xml,*/*"})
        except requests.exceptions.SSLError as e:
            raise Transient("tls-%s" % type(e).__name__)
        except requests.exceptions.ConnectionError as e:
            # NXDOMAIN is the host ASSERTING it does not exist; every other
            # connection error is a blip and must stay retryable.
            msg = str(e)
            if "NameResolutionError" in msg or "nodename" in msg:
                raise Dead("dns-nxdomain")
            last = type(e).__name__
            time.sleep(0.5 * (attempt + 1))
            continue
        except requests.RequestException as e:
            last = type(e).__name__
            time.sleep(0.5 * (attempt + 1))
            continue
        if r.status_code == 429:
            THROTTLE.slow_down(host)
            raise Transient("429")
        THROTTLE.speed_up(host)
        return r.url, (r.text or "")[:400000], r.status_code
    raise Transient(last or "unreachable")


class Dead(Exception):
    """The host asserts it does not exist.  Settled."""


def resolve_one(host, guess=True, meta=None):
    """-> dict(host, verdict, family, tenant, n, employer, note)."""
    out = {"host": host, "verdict": "", "family": "", "tenant": "",
           "n": 0, "employer": "", "note": "", "example_url": ""}
    s = requests.Session()
    s.headers.update({"User-Agent": cx.UA})
    try:
        try:
            final, body, code = fetch_root(host, s)
        except Dead as e:
            out.update(verdict="dead", note=str(e))
            return out
        except Transient as e:
            out.update(verdict="blocked", note=str(e))
            return out

        if code >= 400:
            if code in (403, 429, 503) or _BOT_WALL.search(body[:20000]):
                out.update(verdict="blocked", note="http-%d" % code)
            else:
                out.update(verdict="dead", note="http-%d" % code)
            return out
        if _BOT_WALL.search(body[:20000]) and len(body) < 20000:
            out.update(verdict="blocked", note="bot-wall")
            return out

        out["employer"] = cx.site_name_from_html(body)

        # The aggregator gate runs BEFORE the fingerprint: a classifieds site
        # running on Greenhouse is still a classifieds site, and admitting it
        # injects other employers' rows into an employer-direct pipe.
        meta_ = meta or {}
        agg, why = cx.looks_like_aggregator(
            host, body, out["employer"],
            int(meta_.get("employers") or 0),
            meta_.get("top_employers") or "")
        if agg:
            out.update(verdict="aggregator", note=why)
            return out

        # TWO independent fingerprint sources, and neither is trusted over
        # the other on shape alone:
        #
        #   corpus apply url  the POSTING url, emitted by the platform itself.
        #                     Far more reliable than the board's root page,
        #                     which is a SPA shell that may name a vendor only
        #                     through an asset host -- a consent script on
        #                     cookie-policy-scripts.icims.com read four
        #                     Phenom/Radancy boards as iCIMS.
        #   the live page     the only source for the 154,858 hosts Common
        #                     Crawl found that the corpus has never held.
        #
        # A candidate that VERIFIES beats one that merely matches.  Measured:
        # jobs.aus.com (Allied Universal) runs a Radancy front AND a real
        # icims board, securitycareers-aus, with 9,597 rows. Letting the
        # corpus url win on shape alone would have thrown the verified board
        # away.
        cands = []
        corpus_url = (meta_.get("example_url") or "").strip()
        if corpus_url:
            cands.append(cx.fingerprint(corpus_url))
        cands.append(cx.fingerprint(final + "\n" + body))
        cands = [c for c in cands if c[0]]

        for fam, tenant in cands:
            if fam == "workday" and isinstance(tenant, tuple):
                flat = "/".join(x for x in tenant if x)
                try:
                    ok, n, _u = _v_workday(tenant, s)
                except Transient as e:
                    out.update(verdict="blocked", family=fam, tenant=flat,
                               note="verify-%s" % e)
                    return out
                if ok:
                    out.update(verdict="resolved", family="workday",
                               tenant=flat, n=n, note="cxs")
                    return out
                continue
            if fam in cx.DECLINED:
                continue
            if not (tenant and fam in VERIFIERS):
                continue
            try:
                ok, n, furl = VERIFIERS[fam](tenant, s)
            except Transient as e:
                out.update(verdict="blocked", family=fam, tenant=tenant,
                           note="verify-%s" % e)
                return out
            except requests.RequestException as e:
                out.update(verdict="blocked", family=fam, tenant=tenant,
                           note="verify-%s" % type(e).__name__)
                return out
            if ok:
                out.update(verdict="resolved", family=fam,
                           tenant=canonicalise(fam, tenant, furl), n=n,
                           note="fingerprint", example_url=furl or "")
                return out

        # Nothing verified.  Attribute to the first family that matched --
        # corpus url first, because for the shape-only platforms (phenom,
        # radancy) that url IS the evidence and there is nothing to verify.
        fam = cands[0][0] if cands else ""
        tenant = cands[0][1] if cands else ""
        if isinstance(tenant, tuple):
            tenant = "/".join(x for x in tenant if x)

        if fam in cx.DECLINED:
            # Not a gap to fill later — somebody already probed this platform
            # and concluded no.  Kept as a distinct verdict so it never reads
            # as unfinished work.
            out.update(verdict="declined", family=fam, tenant=tenant,
                       note=cx.DECLINED[fam][:70])
            return out

        if fam and fam not in VERIFIERS:
            out.update(verdict="unverified", family=fam, tenant=tenant,
                       note="no-public-api")
            return out

        if guess:
            for tok in tokens_for(host):
                for gfam in GUESS_FAMILIES:
                    try:
                        ok, n, furl = VERIFIERS[gfam](tok, s)
                    except (Transient, requests.RequestException):
                        continue
                    if ok:
                        out.update(verdict="resolved", family=gfam,
                                   tenant=canonicalise(gfam, tok, furl), n=n,
                                   note="token-guess", example_url=furl or "")
                        return out

        # Keep the fingerprinted family even when nothing verified, or the
        # audit loses why the host was probed at all -- 61 hosts silently shed
        # their family attribution before this.
        out.update(verdict="not-a-board", family=fam or "",
                   note="no-tenant" if fam else "no-fingerprint")
        return out
    finally:
        s.close()


# ---------------------------------------------------------------------------
# sinks
# ---------------------------------------------------------------------------
_sink_lock = threading.Lock()


def write_slug_sidecar(pairs):
    """{family: {slug: 1}} merged into careers_ats_slugs.json.

    ats_fetch.load_slugs() globs *_ats_slugs.json and merges every file it
    finds, so nothing else has to know this file exists.
    """
    with _sink_lock:
        d = {}
        if os.path.exists(SLUG_SIDECAR):
            try:
                with open(SLUG_SIDECAR, encoding="utf-8") as f:
                    d = json.load(f) or {}
            except (OSError, json.JSONDecodeError):
                d = {}
        added = 0
        for fam, slug in pairs:
            tgt = d.setdefault(fam, {})
            if slug not in tgt:
                tgt[slug] = 1
                added += 1
        tmp = SLUG_SIDECAR + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, indent=0, sort_keys=True)
        os.replace(tmp, SLUG_SIDECAR)
        return added



WORKDAY_COLS = ["tenant", "wd_host", "site", "n_rows", "example_url",
                "wd_domain", "src"]


def write_workday_csv(rows):
    """tenants/workday.csv keeps a row PER CAREER SITE, not per tenant.

    One tenant hosts several sites (External, Campus, ...) and each needs its
    own CxS call, so the identity here is the (tenant, pod, site) triple --
    the same key ats_mine_tenants.py writes.  src="careers" so that script's
    preserve-merge keeps these rows.
    """
    path = os.path.join(TENANT_DIR, "workday.csv")
    with _sink_lock:
        os.makedirs(TENANT_DIR, exist_ok=True)
        existing, cols = [], WORKDAY_COLS
        if os.path.exists(path):
            with open(path, newline="", encoding="utf-8") as f:
                rd = csv.DictReader(f)
                cols = rd.fieldnames or WORKDAY_COLS
                existing = list(rd)
        have = {(r.get("tenant", ""), r.get("wd_host", ""), r.get("site", ""))
                for r in existing}
        added = 0
        for r in rows:
            parts = (r["tenant"] or "").split("/")
            if len(parts) < 3:
                continue
            t, pod, site = parts[0], parts[1], parts[2]
            dom = parts[3] if len(parts) > 3 else "myworkdayjobs.com"
            if (t, pod, site) in have:
                continue
            rec = {c: "" for c in cols}
            rec.update({"tenant": t, "wd_host": pod, "site": site,
                        "n_rows": r["n"], "wd_domain": dom, "src": "careers",
                        "example_url": "https://%s/" % r["host"]})
            existing.append(rec)
            have.add((t, pod, site))
            added += 1
        tmp = path + ".tmp"
        with open(tmp, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
            w.writeheader()
            w.writerows(existing)
        os.replace(tmp, path)
        return added


GENERIC_TENANT_COLS = ["tenant", "n_rows", "example_url", "src"]


def write_tenant_csv(family, rows):
    """Append resolved boards to tenants/<family>.csv, src='careers'.

    Existing rows are read back and preserved -- this file has other authors
    (ats_mine_tenants.py owns src='corpus').  Merged by tenant, ours never
    clobbers a row another channel proved.
    """
    if not rows:
        return 0
    path = os.path.join(TENANT_DIR, "%s.csv" % family)
    with _sink_lock:
        os.makedirs(TENANT_DIR, exist_ok=True)
        existing, cols = [], GENERIC_TENANT_COLS
        if os.path.exists(path):
            with open(path, newline="", encoding="utf-8") as f:
                rd = csv.DictReader(f)
                cols = rd.fieldnames or GENERIC_TENANT_COLS
                existing = list(rd)
        have = {(r.get("tenant") or "").lower() for r in existing}
        added = 0
        for t, n, ex in rows:
            if t.lower() in have:
                continue
            rec = {c: "" for c in cols}
            rec.update({"tenant": t, "n_rows": n, "example_url": ex,
                        "src": "careers"})
            existing.append(rec)
            have.add(t.lower())
            added += 1
        tmp = path + ".tmp"
        with open(tmp, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
            w.writeheader()
            w.writerows(existing)
        os.replace(tmp, path)
        return added



# ---------------------------------------------------------------------------
# handoff — the families that own a prober we should not reimplement
# ---------------------------------------------------------------------------
# `unverified` is the biggest bucket by far (399 of 549 on the first real
# pass): hosts that fingerprint to phenom / radancy / successfactors / icims /
# workday, families with no cheap public API to call from here.  Two of them
# already own a discovery script with a live-payload prover, and those provers
# read a candidate file:
#
#   phenom_discover_boards.py  POST /widgets     -> phenom_candidates.csv
#   radancy_discover_boards.py /search-jobs/results -> radancy_candidates.csv
#
# Handing the hosts over is strictly better than reimplementing either probe.
# It also reaches boards those scripts cannot find on their own: both mine the
# MASTER, so a host the Common Crawl sweep found but the corpus has never seen
# is invisible to them until we put it in front of them.
HANDOFF = {
    "phenom": os.path.join(BASE, "phenom_candidates.csv"),
    "radancy": os.path.join(BASE, "radancy_candidates.csv"),
}


def write_handoff(family, rows):
    """Merge hosts into another discoverer's candidate file.

    Both readers are csv.DictReader, so an extra `src` column is inert to
    them; it is there so their own rewrite can tell our rows from their mined
    ones.  radancy_discover_boards.py had to be taught to preserve src=careers
    rows -- it rewrote that file from its corpus mining alone, which would
    have deleted every host handed to it.  phenom already merged by setdefault.
    """
    path = HANDOFF.get(family)
    if not path or not rows:
        return 0
    with _sink_lock:
        existing, cols = [], []
        if os.path.exists(path):
            with open(path, newline="", encoding="utf-8") as f:
                rd = csv.DictReader(f)
                cols = list(rd.fieldnames or [])
                existing = list(rd)
        if not cols:
            cols = (["host", "company", "kind", "rows", "shaped", "verdict"]
                    if family == "phenom"
                    else ["host", "n_rows", "prefix_hint", "example_url"])
        if "src" not in cols:
            cols.append("src")
        have = {(r.get("host") or "").strip().lower() for r in existing}
        added = 0
        for host, employer, nrows in rows:
            if host in have:
                continue
            rec = {c: "" for c in cols}
            rec["host"] = host
            rec["src"] = "careers"
            if family == "phenom":
                rec.update({"company": employer, "kind": "ats",
                            "rows": nrows, "shaped": 0, "verdict": ""})
            else:
                rec.update({"n_rows": nrows, "prefix_hint": "",
                            "example_url": "https://%s/" % host})
            existing.append(rec)
            have.add(host)
            added += 1
        tmp = path + ".tmp"
        with open(tmp, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
            w.writeheader()
            w.writerows(existing)
        os.replace(tmp, path)
        return added


# ---------------------------------------------------------------------------
# driver
# ---------------------------------------------------------------------------
# Registrar-bargain TLDs.  Effectively free, so they are where throwaway and
# spam job-scrape sites live; 0 of the ones drained on 2026-09-04 resolved.
_JUNK_TLD = (".cfd", ".fun", ".icu", ".top", ".xyz", ".click", ".link",
             ".buzz", ".rest", ".sbs", ".cyou", ".quest", ".monster", ".bond",
             ".lol", ".makeup", ".skin", ".hair", ".beauty", ".mom")
_DIGITY = re.compile(r"^[0-9][0-9\-]*")


def _structural_rank(host):
    """Lower is better.  A cheap plausibility prior for the rows==0 tail.

    Only ever used as a TIEBREAK behind row count, and it never drops a host --
    a budgeted drain that reorders loses nothing, whereas one that filters can
    lose a real board to a bad heuristic.
    """
    h = (host or "").lower()
    score = 0
    if h.endswith(_JUNK_TLD):
        score += 4
    if _DIGITY.match(h):                      # 001-jobs-317.cfd, 0066-daycare-
        score += 3
    if cx.apex_of(h) in cx.PAAS_APEX:         # 004-recruit.vercel.app
        score += 3
    if h.count("-") >= 3:                     # 0-hi--careers-com-0.cdn...
        score += 2
    if len(h.split(".")) < 3 and "-" not in h:
        score -= 1                            # short clean apex: likely real
    return score


def load_candidates():
    """[(host, meta)], corpus hosts first.

    Ordered by row count so a run that is interrupted has already done the
    hosts known to carry postings.  The meta rides along because the
    aggregator gate needs the corpus employer count, which cannot be seen
    from the page.

    THE TAIL NEEDED A SECOND KEY.  154,858 of the 158,000 candidates have
    rows=0, and Python's sort is stable, so past the ~3,142-host corpus head
    this list was drained in CSV order -- which is alphabetical.  The
    2026-09-04 audit found the resolver had spent 7,120 hosts on the
    '0'-'apply.as' slice (007-find-jobs-1.cfd, 0066-daycare-jobs-201.fun) at a
    1.81% resolve rate, against 37.9% on the head it had already finished.
    Ordering the tail by structural plausibility is free and was measured at
    ~2.1x.  It does not make this a good channel -- the 2026-09-04 measurement
    was 12.1h for 2 net-new employers -- it just stops it wasting its budget
    on the least plausible hosts first.
    """
    if not os.path.exists(CAND_CSV):
        raise SystemExit("no %s — run careers_hosts.py first" % CAND_CSV)
    out = []
    with open(CAND_CSV, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            h = (r.get("host") or "").strip().lower()
            if h:
                out.append((h, dict(r), int(r.get("rows") or 0)))
    out.sort(key=lambda kv: (-kv[2], _structural_rank(kv[0]), kv[0]))
    return [(h, m) for h, m, _ in out]


def flush_sinks(resolved, handoff, quiet=False):
    """Write these resolved boards / handoffs to their sinks.

    CALLED INCREMENTALLY, which is the whole point.  This logic used to run
    once, after the main loop, off an in-memory list -- while STATE was
    checkpointed every 200 hosts and "resolved" is in SETTLED.  Any
    interruption therefore left hosts marked settled (so skipped forever)
    whose boards had never reached a sink: silently lost, with the state file
    asserting they were done.  Measured 2026-08-26, one SIGTERM stranded 442
    slugs, recoverable only by replaying this block out of the state file by
    hand.

    Every writer merges on its own key and returns how many rows were NEW, so
    calling this repeatedly on fresh slices is both safe and cheap.
    """
    slug_pairs, tenant_rows = [], {}
    for r in resolved:
        fam, t = r["family"], r["tenant"]
        if cx.sink_of(fam) == "slugs":
            slug_pairs.append((fam, t))
        elif fam == "workday":
            pass                       # written by write_workday_csv below
        elif cx.sink_of(fam) == "tenant":
            # `url`, not `ex` -- the original name shadowed the
            # ThreadPoolExecutor this ran alongside.
            url = r.get("example_url") or "https://%s/" % r["host"]
            if fam == "eightfold":
                # Keep the file's convention (a board url, not the API call
                # that happened to prove it).  eightfold_fetch does not read
                # this column, but a human comparing rows will.
                url = "https://%s.eightfold.ai/careers" % t
            if fam == "oracle":
                # tenants/oracle.csv keys on the leftmost pod label ("eodr"),
                # but oracle_fetch reads the HOST and the SITE back out of
                # example_url and never reassembles a region -- a guessed one
                # 504s.  So the tenant is trimmed and the url is not.
                t = t.split(".")[0]
            tenant_rows.setdefault(fam, []).append((t, r["n"], url))

    n = write_slug_sidecar(slug_pairs) if slug_pairs else 0
    if n and not quiet:
        print("careers_ats_slugs.json: +%d slugs" % n)
    wd = [r for r in resolved if r["family"] == "workday"]
    n_wd = write_workday_csv(wd) if wd else 0
    if n_wd and not quiet:
        print("tenants/workday.csv: +%d boards" % n_wd)
    for fam, rows in sorted(tenant_rows.items()):
        k = write_tenant_csv(fam, rows)
        if k and not quiet:
            print("tenants/%s.csv: +%d tenants" % (fam, k))

    hrows = {}
    for r in handoff:
        hrows.setdefault(r["family"], []).append(
            (r["host"], r["employer"], 0))
    for fam, rows in sorted(hrows.items()):
        k = write_handoff(fam, rows)
        if k and not quiet:
            print("handed %d host(s) to %s_discover_boards.py (%s)"
                  % (k, fam, os.path.basename(HANDOFF[fam])))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--hosts", default="")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--retry-blocked", action="store_true")
    ap.add_argument("--retry-notaboard", action="store_true",
                    help="re-probe hosts previously judged not-a-board. A "
                         "false negative here is otherwise permanent: "
                         "jobs.netflix.com is an Eightfold board whose API "
                         "lives on a host its root HTML never names.")
    ap.add_argument("--no-guess", action="store_true")
    ap.add_argument("--workers", type=int, default=WORKERS)
    ap.add_argument("--budget", type=float, default=BUDGET,
                    help="seconds; stop and save when reached (0 = no cap). "
                         "The sweep is resumable, so a bounded run inside "
                         "run_all just works through the backlog.")
    a = ap.parse_args()

    st = cx.load_state(STATE)
    if a.hosts:
        todo = [(h.strip().lower(), {})
                for h in a.hosts.split(",") if h.strip()]
    else:
        todo = load_candidates()
        settled = set(SETTLED)
        if a.retry_blocked:
            settled -= {"blocked"}
        if a.retry_notaboard:
            settled -= {"not-a-board"}
        todo = [(h, m) for h, m in todo
                if (st.get(h) or {}).get("verdict") not in settled]
        if a.limit:
            todo = todo[:a.limit]

    print("candidates pending: %d (state has %d settled)"
          % (len(todo), sum(1 for v in st.values()
                            if v.get("verdict") in SETTLED)), flush=True)
    if not todo:
        return 0

    counts = Counter()
    resolved = []
    handoff = []
    t0 = time.time()
    done = 0
    # How much of resolved/handoff has already reached a sink.  Sinks are
    # flushed on the same cadence as the state checkpoint, so the two can
    # never disagree about what is settled -- see flush_sinks().
    flushed = [0, 0]

    def _record(r):
        counts[r["verdict"]] += 1
        if r["verdict"] == "unverified" and r["family"] in HANDOFF:
            handoff.append(r)
        st[r["host"]] = {k: r.get(k, "") for k in
                         ("verdict", "family", "tenant", "n", "employer",
                          "note", "example_url")}
        st[r["host"]]["when"] = date.today().isoformat()
        if r["verdict"] == "resolved":
            resolved.append(r)
    ex = ThreadPoolExecutor(max_workers=a.workers)
    # A bounded window, not one submit per candidate: the pending list is
    # 158k long, and queueing it whole means 158k live futures to hold and
    # then to cancel when the budget fires.
    window = max(a.workers * 4, 64)
    pending = iter(todo)
    futs = {}

    def _fill():
        while len(futs) < window:
            nxt = next(pending, None)
            if nxt is None:
                return
            futs[ex.submit(resolve_one, nxt[0], not a.no_guess, nxt[1])] = \
                nxt[0]

    # WATCHDOG.  The budget below can only be consulted when a future
    # COMPLETES, and on the hosts left in this sweep one resolve_one runs ~100s
    # (the measured tail rate was 0.3/s across 32 workers), so the check has
    # ~100s of granularity at best and the drain after it is unbounded.  This
    # timer is what actually makes --budget a ceiling.
    #
    # It deliberately writes NOTHING: state and both sinks are checkpointed
    # every 200 hosts, and a timer thread racing the main thread's flush is a
    # torn-file bug far worse than losing <=200 hosts of progress -- which cost
    # nothing anyway, since unsettled hosts simply stay pending for next run.
    _grace = float(os.environ.get("CAREERS_BUDGET_GRACE") or 300)
    if a.budget:
        def _watchdog():
            print("\n  [WATCHDOG: %.0fs past the %.0fs budget — hard exit. "
                  "Progress since the last 200-host checkpoint is dropped; "
                  "those hosts stay pending.]" % (_grace, a.budget), flush=True)
            sys.stdout.flush()
            sys.stderr.flush()
            os._exit(0)
        _wd = threading.Timer(a.budget + _grace, _watchdog)
        _wd.daemon = True
        _wd.start()
    else:
        _wd = None

    try:
        _fill()
        while futs:
            ready, _ = wait(list(futs), return_when=FIRST_COMPLETED)
            for fut in ready:
                h = futs.pop(fut)
                try:
                    r = fut.result()
                except Exception as e:                # never lose the sweep
                    r = {"host": h, "verdict": "blocked", "family": "",
                         "tenant": "", "n": 0, "employer": "",
                         "note": "crash-%s" % type(e).__name__,
                         "example_url": ""}
                done += 1
                _record(r)
            if done % 200 < len(ready):
                cx.save_state(STATE, st)
                if not a.dry_run:
                    flush_sinks(resolved[flushed[0]:], handoff[flushed[1]:],
                                quiet=True)
                    flushed[0], flushed[1] = len(resolved), len(handoff)
                print("  %d/%d  %.1f/s  %s"
                      % (done, len(todo), done / max(time.time() - t0, 1),
                         dict(counts.most_common())), flush=True)
            if a.budget and time.time() - t0 > a.budget:
                print("  budget %.0fs reached — draining %d in flight "
                      "(resumable)" % (a.budget, len(futs)), flush=True)
                break
            _fill()
    finally:
        # The watchdog is deliberately NOT cancelled here.  Everything after
        # this point -- the drain, the audit CSV, the final flush -- is the
        # UNBOUNDED part it exists to bound; disarming it on the way in would
        # leave exactly the 4.1h tail this fix is for.  main() ends in
        # os._exit, so a clean finish kills the timer by killing the process.
        # cancel_futures, or a killed run hangs forever waiting on
        # uncancellable work — the manatal_fetch failure mode.
        ex.shutdown(wait=False, cancel_futures=True)
        cx.save_state(STATE, st)
        if not a.dry_run:
            flush_sinks(resolved[flushed[0]:], handoff[flushed[1]:],
                        quiet=True)
            flushed[0], flushed[1] = len(resolved), len(handoff)

    print("\nverdicts: %s" % dict(counts.most_common()), flush=True)

    # audit CSV — every verdict, not just the wins
    with open(AUDIT_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["host", "verdict", "family", "tenant", "n", "employer",
                    "note", "when"])
        for h, v in sorted(st.items()):
            w.writerow([h, v.get("verdict", ""), v.get("family", ""),
                        v.get("tenant", ""), v.get("n", 0),
                        v.get("employer", ""), v.get("note", ""),
                        v.get("when", "")])
    print("audit -> %s (%d hosts)" % (AUDIT_CSV, len(st)))

    if a.dry_run:
        print("dry-run: no sinks written")
    else:
        flush_sinks(resolved[flushed[0]:], handoff[flushed[1]:])
        flushed[0], flushed[1] = len(resolved), len(handoff)
        print("resolved by family: %s"
              % dict(Counter(r["family"] for r in resolved).most_common()))

    # HARD EXIT -- the same reason manatal_fetch does it (see its note at the
    # `stopped` branch).  shutdown(wait=False, cancel_futures=True) drops the
    # QUEUED futures but cannot stop the ones already running, and the pool's
    # worker threads are non-daemon, so a plain `return` hands control to
    # ThreadPoolExecutor's atexit hook and JOINS them.  On 2026-08-26 that put
    # 4.1h on top of an 8h budget: a host is several requests deep, each with
    # its own timeout and redirect chain, so "wait for the in-flight ones" is
    # unbounded in practice.  Every verdict, both sinks and the state file are
    # already on disk above, so the only cost is the hosts still in flight --
    # they stay pending and the next run picks them up.
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(0)


if __name__ == "__main__":
    sys.exit(main())
