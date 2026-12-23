#!/usr/bin/env python3
"""
careers_common.py — the shared company-owned-careers-subdomain detector.

WHY THIS FILE EXISTS.  Every enterprise ATS family in this repo (Workday,
Oracle, iCIMS, Taleo, Eightfold, SuccessFactors) gets its tenant list from one
place: ats_mine_tenants.py mining the finished all_jobs_master.csv.  That is a
closed loop — it can never contain an employer some other source did not
already hand us.  slug_common.APEXES does not help, because these employers do
not live on a vendor hostname.  They live on jobs.<company>.com.

Measured 2026-08-25 over the 4.21M-row master: 2,922 careers-subdomain hosts /
2,909 apexes / 3,978 companies / 422,062 rows = 10% of the corpus.  And 79% of
those rows are a platform we ALREADY FETCH wearing a vanity CNAME — Radancy
164k, Phenom 139k, Teamtailor 24k, Recruitee 6k, Greenhouse 3k.  Verified live:

    careers.datadoghq.com  -> Greenhouse `datadog`   (451 jobs)
    careers.mongodb.com    -> Greenhouse `mongodb`   (406 jobs)
    jobs.cisco.com         -> Phenom
    jobs.disneycareers.com -> Radancy
    jobs.netflix.com       -> Eightfold

So the deliverable is NOT a new fetcher.  It is a resolver: careers hostname ->
(family, tenant) -> the sink the existing fetcher already reads.

WHAT LIVED HERE FIRST.  phenom_discover_boards.py already contained most of a
generic careers-host detector (NAMEY, KNOWN_APEX, board_id, site_name), welded
to a Phenom-only proof.  Those now live here and phenom imports them, because
two copies of KNOWN_APEX that drift apart is a guaranteed future bug.

THE RULE THIS FILE ENCODES.  A fingerprint only ever WIDENS the pool.  What
admits a host is a live payload from the platform's own API carrying real jobs
— the same rule radancy_discover_boards.py (`data-total-results`) and
phenom_discover_boards.py (a `refineSearch` dict) already enforce.  Measured:
jobs.bd.com and jobs.walgreens.com match Phenom's URL fingerprint and are
Radancy.
"""
import html
import json
import os
import re
import threading
import time
from urllib.parse import urlsplit

import requests

BASE = os.path.dirname(os.path.abspath(__file__))
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")

# ---------------------------------------------------------------------------
# 1. Is this host plausibly a company career site?
# ---------------------------------------------------------------------------

# Apexes that are somebody else's platform.  A host under one of these is a
# vendor's own hostname, not a company vanity domain, and the vendor already
# has a pipe.  Lifted from phenom_discover_boards.KNOWN_APEX.
KNOWN_APEX = (
    "myworkdayjobs.com", "workdayjobs.com", "myworkdaysite.com", "icims.com",
    "greenhouse.io", "lever.co", "ashbyhq.com", "smartrecruiters.com",
    "taleo.net", "oraclecloud.com", "eightfold.ai", "getro.com",
    "workable.com", "breezy.hr", "bamboohr.com", "recruitee.com",
    "jobvite.com", "comeet.com", "comeet.co", "personio.de", "personio.com",
    "rippling.com", "rippling-ats.com", "gupy.io", "csod.com",
    "successfactors.com", "successfactors.eu", "sapsf.com", "sapsf.eu",
    "brassring.com", "linkedin.com", "indeed.com", "glassdoor.com",
    "ziprecruiter.com", "monster.com", "dice.com", "careerbuilder.com",
    "simplyhired.com", "usajobs.gov", "governmentjobs.com", "schooljobs.com",
    "careers-page.com", "notion.site", "teamtailor.com", "pinpointhq.com",
    "applytojob.com", "paylocity.com", "adp.com", "dayforcehcm.com",
    "ultipro.com", "ukg.net", "ukgpro.com", "paycomonline.net", "jazzhr.com",
    "clearcompany.com", "hireology.com", "zohorecruit.com", "zoho.com",
    "phenompeople.com", "avature.net", "radancy.com", "tal.net", "jobs.net",
    "peoplefluent.com", "silkroad.com", "hiringthing.com", "crelate.com",
    "bullhorn.com", "bullhornstaffing.com", "jobscore.com", "wellfound.com",
    "builtin.com", "themuse.com", "careerjet.com", "adzuna.com",
    "jobgether.com", "himalayas.app", "remoteok.com", "weworkremotely.com",
    "ycombinator.com", "dover.com", "join.com", "keka.com", "gem.com",
    "welcometothejungle.com", "manatal.com", "neogov.com", "totaljobs.com",
    "reed.co.uk", "seek.com.au", "naukri.com", "jobs2web.com",
    "careerplug.com", "paycor.com", "recruitingbypaycor.com", "trakstar.com",
    "applicantpro.com", "jobviewtrack.com", "jobsoid.com", "jobdiva.com",
    "workforcenow.adp.com", "arbeitsagentur.de", "nofluffjobs.com",
    "wanted.co.kr", "instahyre.com", "hrmdirect.com", "appone.com",
    "talent-soft.com", "smartrecruiters.de", "gusto.com", "hibob.com",
)

# Host labels that plausibly front a career site.  Lifted verbatim from
# phenom_discover_boards.NAMEY — this is the enumeration predicate for both
# the corpus channel and the Common Crawl channel.
NAMEY = re.compile(r"(^|[.\-])(careers?|jobs?|talent|apply|hiring|work|"
                   r"recruit|employment|opportunities)([.\-]|$)", re.I)

# Generic front labels, stripped so a hundred boards are not all named
# "careers".  'careers.pnc.com' -> pnc, 'www.jobs.abbott' -> abbott.
GENERIC_LABEL = {"www", "careers", "career", "jobs", "job", "talent", "apply",
                 "hiring", "work", "recruiting", "recruit", "employment",
                 "search", "my", "us", "global", "en"}
_LABEL = re.compile(r"[^a-z0-9]+")


def host_of(url):
    """URL -> (host, path).  ('', '') when it is not a URL at all."""
    u = (url or "").strip()
    if not u or "://" not in u:
        return "", ""
    try:
        sp = urlsplit(u)
    except ValueError:
        return "", ""
    return (sp.hostname or "").lower(), sp.path or ""


def is_vendor_host(host):
    """True when the host belongs to a platform, not to an employer."""
    h = (host or "").lower()
    return any(h == k or h.endswith("." + k) for k in KNOWN_APEX)


# Kept under the old name so phenom_discover_boards keeps reading naturally.
_skip = is_vendor_host


def is_careers_host(host):
    """The enumeration predicate: a non-vendor host with a careers-ish label.

    Deliberately loose.  It only widens the pool; resolve() is what decides.
    """
    h = (host or "").lower().strip(".")
    if not h or "." not in h or is_vendor_host(h):
        return False
    return bool(NAMEY.search(h))


def apex_of(host):
    """Registrable-ish apex.  Same two-label public-suffix handling as
    host_census.apex_of — duplicated rather than imported because host_census
    is a report script with argv parsing at import-adjacent scope."""
    h = (host or "").lower().split(":")[0].strip(".")
    parts = h.split(".")
    if len(parts) >= 3 and len(parts[-1]) == 2 and parts[-2] in (
            "co", "com", "org", "net", "ac", "gov", "edu"):
        return ".".join(parts[-3:])
    return ".".join(parts[-2:]) if len(parts) >= 2 else h


def board_id(host):
    """A short, stable id for the board — the state-file key.

    Strip the generic front labels rather than taking parts[0], which would
    name a hundred different boards "careers".
    """
    parts = [p for p in (host or "").lower().split(".") if p]
    while len(parts) > 1 and parts[0] in GENERIC_LABEL:
        parts.pop(0)
    if len(parts) > 1:
        parts = parts[:-1]                      # drop the TLD
    return _LABEL.sub("", "".join(parts[:1])) or _LABEL.sub("", host or "")


# ---------------------------------------------------------------------------
# 2. Who does this board belong to?
# ---------------------------------------------------------------------------
# Trailing words a career site appends to its own name.  "Snowflake Careers"
# is the employer "Snowflake"; the suffix is site furniture.
_SITE_SUFFIX = re.compile(
    r"\s*(?:[-|–—:]\s*)?\b(careers?|jobs?|job\s+search|talent|"
    r"career\s+site|opportunities|hiring)\b\s*$", re.I)


def _clean_site_name(v):
    v = re.sub(r"\s+", " ", (v or "")).strip().strip("|-–—: ")
    for _ in range(2):                          # "Foo Careers Jobs" -> "Foo"
        v = _SITE_SUFFIX.sub("", v).strip()
    return v if 1 < len(v) <= 80 else ""


def site_name_from_html(body):
    """The employer name the BOARD publishes about itself, or "".

    NEVER take this from the master's `company` column.  For exactly these
    hosts that column is wrong — measured 2026-08-20:

        careers.usbank.com    -> "Elavon"        (a subsidiary)
        careers.marsh.com     -> "Mercer France" (a sibling)
        careers.snowflake.com -> "TensorStax"
        careers.moodys.com    -> "Passfort"

    and the board's company is stamped on EVERY row it produces, so each bad
    pick mislabels a whole board.  og:site_name gets all of them right.
    """
    body = body or ""
    for pat in (r"<meta[^>]+property=[\"\']og:site_name[\"\'][^>]+"
                r"content=[\"\']([^\"\']+)",
                r"<meta[^>]+name=[\"\']application-name[\"\'][^>]+"
                r"content=[\"\']([^\"\']+)",
                r"<title[^>]*>(.*?)</title>"):
        m = re.search(pat, body, re.I | re.S)
        if not m:
            continue
        v = _clean_site_name(html.unescape(m.group(1)))
        # Separator-joined names are the norm, in og:site_name as much as in
        # <title>: "Datadog Careers | Datadog" is the employer "Datadog", and
        # "Join the Snowflake Team | ..." is "Snowflake".  Take the most
        # name-like segment rather than the whole string.
        if v and (re.search(r"[|–—]", v) or len(v.split()) > 4):
            parts = [_clean_site_name(x) for x in re.split(r"[|–—]", v)]
            parts = [x for x in parts if x and len(x.split()) <= 4]
            if parts:
                v = min(parts, key=len)
            elif len(v.split()) > 4:
                v = ""
        if v:
            return v
    return ""


def site_name(host, sess=None, timeout=20):
    """site_name_from_html over a live fetch of the board root."""
    own = sess is None
    s = sess or requests.Session()
    try:
        r = s.get("https://%s/" % host, timeout=timeout, allow_redirects=True,
                  headers={"User-Agent": UA})
        if r.status_code != 200 or not r.text:
            return ""
        return site_name_from_html(r.text[:400000])
    except requests.RequestException:
        return ""
    finally:
        if own:
            s.close()


# ---------------------------------------------------------------------------
# 3. What platform is behind it?
# ---------------------------------------------------------------------------
# family -> regex over (final URL + response body).  Group `t` is the tenant
# where one can be read straight off the page; families with no `t` group are
# identified here and their tenant is recovered by the token-guess step.
#
# The tenant group shapes mirror ats_mine_tenants.PATTERNS rather than being
# reinvented — that file's regexes are the ones proven against 4.2M URLs.
FINGERPRINTS = [
    ("greenhouse", re.compile(
        r"boards\.greenhouse\.io/embed/job_board\?for=(?P<t>[\w.-]+)"
        r"|boards-api(?:\.eu)?\.greenhouse\.io/v1/boards/(?P<t2>[\w.-]+)"
        r"|job-boards(?:\.eu)?\.greenhouse\.io/(?P<t3>[\w.-]+)"
        r"|boards(?:\.eu)?\.greenhouse\.io/(?P<t4>[\w.-]+)", re.I)),
    ("lever", re.compile(
        r"jobs(?:\.eu)?\.lever\.co/(?P<t>[\w.-]+)"
        r"|api(?:\.eu)?\.lever\.co/v0/postings/(?P<t2>[\w.-]+)", re.I)),
    ("ashby", re.compile(
        r"jobs\.ashbyhq\.com/(?P<t>[\w.-]+)"
        r"|api\.ashbyhq\.com/posting-api/job-board/(?P<t2>[\w.-]+)", re.I)),
    ("workday", re.compile(
        r"(?P<t>[\w-]+)\.(?P<pod>wd\d+)\.(?P<dom>myworkdayjobs\.com|"
        r"myworkdaysite\.com)/(?:(?P<lang>[a-z]{2}-[A-Z]{2})/)?"
        r"(?P<site>[\w-]+)", re.I)),
    ("smartrecruiters", re.compile(
        r"jobs\.smartrecruiters\.com/(?P<t>[\w.-]+)"
        r"|api\.smartrecruiters\.com/v1/companies/(?P<t2>[\w.-]+)", re.I)),
    ("recruitee", re.compile(r"(?P<t>[\w-]+)\.recruitee\.com", re.I)),
    ("teamtailor", re.compile(r"(?P<t>[\w-]+)\.teamtailor\.com", re.I)),
    ("workable", re.compile(
        r"apply\.workable\.com/(?P<t>[\w.-]+)"
        r"|(?P<t2>[\w-]+)\.workable\.com", re.I)),
    ("breezy", re.compile(r"(?P<t>[\w-]+)\.breezy\.hr", re.I)),
    ("bamboohr", re.compile(r"(?P<t>[\w-]+)\.bamboohr\.com", re.I)),
    ("jazzhr", re.compile(r"(?P<t>[\w-]+)\.applytojob\.com", re.I)),
    ("personio", re.compile(r"(?P<t>[\w-]+)\.jobs\.personio\.(?:de|com)", re.I)),
    ("rippling", re.compile(
        r"ats\.rippling\.com/(?P<t>[\w-]+)"
        r"|api\.rippling\.com/platform/api/ats/v1/board/(?P<t2>[\w-]+)", re.I)),
    ("icims", re.compile(r"(?P<t>[\w-]+)\.icims\.com", re.I)),
    # The FULL host, not the leftmost label: oracle_fetch.py reads host and
    # site out of example_url and never assembles a region, because a guessed
    # region does not 404 -- it 504s.  So the region has to survive the
    # capture.
    ("oracle", re.compile(
        r"(?P<t>[\w-]+\.fa\.[\w-]+\.oraclecloud\.com)"
        r"|/hcmUI/CandidateExperience", re.I)),
    ("taleo", re.compile(
        r"(?P<t>[\w-]+)\.taleo\.net"
        r"|TGnewUI/Search/home/HomeWithPreLoad|partnerid=\d+&siteid=\d+",
        re.I)),
    ("successfactors", re.compile(
        r"(?P<t>[\w-]+)\.(?:successfactors|sapsf)\.(?:com|eu)"
        r"|/sf/jobreq|career\?company=(?P<t2>[\w-]+)", re.I)),
    ("eightfold", re.compile(
        r"(?P<t>[\w-]+)\.eightfold\.ai"
        r"|/api/apply/v2/jobs\?domain=(?P<t2>[\w.-]+)", re.I)),
    # Phenom and Radancy live on the employer's OWN domain, so the strongest
    # evidence is the posting-url shape the board emits, not a vendor
    # hostname.  Measured 2026-08-26: careers.axa.com and
    # careers.footlocker.com are Phenom
    # (/jobs/{id}?lang=..&previousLocale=..) and jobs.aus.com and
    # www.commonspirit.careers are Radancy
    # (/job/{city}/{title}/{orgId}/{6+ digit jobId}) -- all four had been
    # misread as iCIMS because a consent asset on the page resolves to
    # cookie-policy-scripts.icims.com and iCIMS sorted earlier in this list.
    ("phenom", re.compile(
        r"phenompeople|phenom\.com|ddoKey|/widgets\b|previousLocale=", re.I)),
    ("radancy", re.compile(
        r"radancy|talentbrew|tbcdn\.|/search-jobs/results"
        r"|/job/[^/\s\"']+/[^/\s\"']+/\d+/\d{6,}", re.I)),
    ("jobvite", re.compile(r"jobs\.jobvite\.com/(?P<t>[\w.-]+)", re.I)),
    ("pinpoint", re.compile(r"(?P<t>[\w-]+)\.pinpointhq\.com", re.I)),
    ("comeet", re.compile(r"(?P<t>[\w-]+)\.comeet\.co", re.I)),
    ("zohorecruit", re.compile(r"(?P<t>[\w-]+\.zohorecruit\.[\w.]+)", re.I)),
    ("cornerstone", re.compile(r"(?P<t>[\w-]+)\.csod\.com", re.I)),
    ("dayforce", re.compile(r"jobs\.dayforcehcm\.com", re.I)),
    ("ukg", re.compile(r"(?P<t>[\w-]+)\.(?:ultipro|ukg)\.(?:com|net)", re.I)),
    ("adp", re.compile(r"workforcenow\.adp\.com", re.I)),
    ("paycom", re.compile(r"paycom(?:online)?\.(?:com|net)", re.I)),
    ("manatal", re.compile(r"careers-page\.com", re.I)),
    ("neogov", re.compile(r"governmentjobs\.com|schooljobs\.com", re.I)),
    ("avature", re.compile(r"(?P<t>[\w-]+)\.avature\.net", re.I)),
]

# The two sinks a resolved board can be written to.
#
# SINK_SLUGS  -> careers_ats_slugs.json, a {platform: {slug: n}} sidecar.
#                ats_fetch.load_slugs() globs *_ats_slugs.json and merges every
#                one it finds, so a slug written here is picked up with no
#                other wiring -- for ats_fetch's OWN eight platforms only.
#                greenhouse/lever/ashby/rippling/personio are fetched off their
#                candidate CSVs; their discover scripts union these keys in via
#                candidates_common.sidecar_slugs() (until 2026-09-16 nothing
#                did, and this comment claimed otherwise).
# SINK_TENANT -> tenants/<family>.csv, schema `tenant,n_rows,example_url,src`
#                (workday has its own 7-column schema).
SINK_SLUGS = {"greenhouse", "lever", "ashby", "smartrecruiters", "recruitee",
              "teamtailor", "workable", "breezy", "bamboohr", "jazzhr",
              "personio", "rippling"}
SINK_TENANT = {"workday", "icims", "oracle", "taleo", "successfactors",
               "eightfold", "phenom", "radancy", "jobvite", "pinpoint",
               "comeet", "zohorecruit", "cornerstone", "dayforce", "ukg",
               "adp", "paycom", "manatal", "neogov", "avature"}
FAMILIES = SINK_SLUGS | SINK_TENANT


# Families this resolver will NOT probe, and why.  A DECLINED family is not a
# gap to be filled later -- somebody already did the work and concluded no.
DECLINED = {
    "successfactors":
        "SAP serves 'Disallow: /*company' on the career{N} hosts -- the exact "
        "query shape every listing route needs -- and successfactors_fetch.py "
        "records the full probe and the decision to fetch nothing. Also: the "
        "tenant is the company= param, NOT the career{N} host, so the ids in "
        "tenants/successfactors.csv are data centres, not employers.",
    "taleo":
        "No taleo_fetch.py exists, so a proved tenant would have no consumer.",
}


def sink_of(family):
    if family in DECLINED:
        return ""
    if family in SINK_SLUGS:
        return "slugs"
    if family in SINK_TENANT:
        return "tenant"
    return ""


# A vendor's own hostname labels, which a page links to constantly.  Measured
# 2026-08-25: career.brav.com fingerprinted as teamtailor tenant "app" because
# the page loads assets from app.teamtailor.com, and a tenant of "app" written
# to a sink is a board that can never be fetched.  A rejected capture is NOT a
# rejected family -- it falls through to the token guess, which usually
# recovers the real one.
BAD_TENANT = {
    "app", "apps", "api", "www", "cdn", "static", "assets", "asset", "media",
    "img", "images", "js", "css", "secure", "my", "go", "get", "help",
    "support", "docs", "doc", "blog", "status", "admin", "embed", "embeds",
    "widget", "widgets", "client", "clients", "partner", "partners",
    "developer", "developers", "public", "test", "demo", "sandbox", "staging",
    "dev", "stage", "preview", "jobs", "job", "careers", "career", "apply",
    "search", "boards", "board", "account", "accounts", "auth", "login",
    "signup", "portal", "home", "index", "main", "global", "en", "us", "eu",
    # Observed leaking out of real pages on the 2026-08-25 pass:
    # vs-errors.eightfold.ai is Eightfold's own error sink, and
    # cookie-policy-scripts.icims.com is a consent asset host -- neither is a
    # customer.  performancemanager{N} / career{N} are SuccessFactors DATA
    # CENTRES, which is the same mistake tenants/successfactors.csv already
    # records: the employer there is the company= query param.
    "vs-errors", "cookie-policy-scripts", "performancemanager",
    "sso", "login-portal", "content", "images-cdn",
    # Observed minting wrong boards on the 2026-09-04 audit.  Each of these
    # was a live, fetched slug pointing at the wrong employer:
    # opportunities.columbia.edu -> greenhouse/"opportunities" (really New
    # Mountain Capital), apply-for-qts-in-england.education.gov.uk ->
    # greenhouse/"education", new.career.threema.com -> greenhouse/"new"
    # (really Sonja Inc.), comap-control.jobs.cz -> recruitee/"jobs" (really
    # Recruitee's own parent Tellent).
    "opportunities", "opportunity", "new", "join", "vacancies", "vacancy",
    "run", "ext", "na", "proxy", "v4", "customer", "education", "talent",
    "people", "team", "about", "info", "hr", "mail", "recruitment",
}

# A host on one of these apexes is a tenant of the PLATFORM, so its apex label
# names the platform, never the employer.  tokens_for() appends the apex label
# as its last-resort guess, which is how 30 unrelated hosts all resolved to
# greenhouse "vercel" and every *.cdn.slate.app admissions CDN resolved to
# lever "slate" -- Slate the podcast company's real board.
PAAS_APEX = {
    "vercel.app", "webflow.io", "netlify.app", "pages.dev", "lovable.app",
    "slate.app", "company.site", "ghost.io", "github.io", "blogspot.com",
    "ampproject.org", "cdn.ampproject.org", "herokuapp.com", "web.app",
    "firebaseapp.com", "squarespace.com", "wixsite.com", "myshopify.com",
}

# An apex label under one of these is a PLACE or an INSTITUTION, not a company:
# www.jobs.virginia.gov -> "virginia", wise.jobs -> "wise" (really Horace
# Mann).  The board_id guess still runs; only the apex fallback is suppressed.
CIVIC_TLD = ("gov", "gov.uk", "edu", "mil", "ac.uk", "edu.au", "gouv.fr")
# career5, performancemanager8, wd3 ... a bare pod label is never a customer.
_POD_LABEL = re.compile(r"^(career|performancemanager|wd|impl-wd)\d*$", re.I)


def clean_tenant(t):
    """'' when the capture is a vendor label rather than a customer id."""
    t = (t or "").strip().strip(".-/").lower()
    if len(t) < 2 or t in BAD_TENANT or t.isdigit():
        return ""
    if _POD_LABEL.match(t):
        return ""
    return t


def fingerprint(blob):
    """(family, tenant) for the first fingerprint that matches, else ('', '').

    `blob` is the final URL plus the response body.  A match here is a
    CANDIDATE, never a verdict — verify_* has to confirm it with a live
    payload before anything is written.
    """
    weak = None
    for fam, rx in FINGERPRINTS:
        m = rx.search(blob)
        if not m:
            continue
        gd = m.groupdict()
        if fam == "workday":
            return fam, (gd.get("t", ""), gd.get("pod", ""),
                         gd.get("site", ""), (gd.get("dom") or "").lower())
        t = ""
        for key in ("t", "t2", "t3", "t4"):
            t = clean_tenant(gd.get(key))
            if t:
                break
        if t:
            return fam, t
        if not rx.groupindex:
            # A SHAPE-ONLY family (phenom, radancy, dayforce, adp ...) has no
            # tenant group by design: it lives on the employer's own domain and
            # is identified by url shape alone.  A match is therefore definitive.
            return fam, ""
        # A family that CAN name a tenant but did not is WEAK evidence --
        # typically an asset host that merely mentions the vendor.  Keep
        # looking; a later family with real evidence beats it.  Returning the
        # first match regardless is what read four Phenom and Radancy boards as
        # iCIMS, off a consent asset on cookie-policy-scripts.icims.com.
        if weak is None:
            weak = (fam, "")
    return weak or ("", "")


# ---------------------------------------------------------------------------
# 4. Is it an employer board, or somebody's classifieds?
# ---------------------------------------------------------------------------
# A careers hostname is NOT a job board.  Measured on a random sample of 60
# such hosts drawn from Common Crawl, 7 were WordPress job-board plugins
# listing OTHER companies' jobs, and the corpus channel surfaces newspaper
# classifieds under exactly the same NAMEY match:
#
#     jobs.bozemandailychronicle.com   a newspaper's job classifieds
#     jobs.bradenton.com               ditto
#
# Admitting them injects aggregator rows into a corpus whose dedupe
# (all_jobs_build.AGGREGATOR_URL_HOSTS) exists specifically to keep them out.
# Same rule as the Notion board gate, where reading lists and OKR databases
# all faked a job board.
AGGREGATOR_MARKERS = re.compile(
    r"wp-content/plugins/(?:wp-job-manager|simple-job-board)"
    r"|/wp-json/wp/v2/job"
    r"|\bpost\s+a\s+job\b|\bemployers?\s+(?:login|sign\s*up|post)\b"
    r"|\bpricing\b[^<]{0,40}\bjob\s+post|\bjob\s+board\s+for\b"
    r"|\bbrowse\s+(?:companies|employers)\b", re.I)


# How many distinct employers a single host may serve before it stops being
# one company's board.  Measured on the corpus 2026-08-25: web3.career 250,
# careers.kula.ai 57, jobs.quickin.io 38, careers.flatchr.io 22,
# recruit.hirebridge.com 18 — all multi-employer platforms.  Real employer
# boards sit far lower but are NOT at 1: careers.unitedhealthgroup.com shows
# 10 and amazon.jobs 5, because subsidiaries and aggregator mislabelling both
# inflate the count.  So the count alone cannot decide it.
AGG_MIN_EMPLOYERS = 12


def looks_like_aggregator(host, body, employer="", employers=0,
                          top_employers=""):
    """(True, reason) when this host serves many employers rather than one.

    Two independent tells, either sufficient:

      1. a job-board product's own furniture ("post a job", employer signup, a
         WP job-board plugin) — it is selling listings, not hiring.  Catches
         the newspaper classifieds (jobs.bozemandailychronicle.com).

      2. many distinct employers in the corpus AND none of them corroborates
         the host's own name.  The corroboration half is what keeps
         careers.unitedhealthgroup.com (10 employers, all UnitedHealth
         entities) while dropping web3.career (250, none of them "web3").
         A bare count would misjudge both.
    """
    body = body or ""
    m = AGGREGATOR_MARKERS.search(body)
    if m:
        return True, "marker:%s" % m.group(0)[:40].strip().lower()
    if employers >= AGG_MIN_EMPLOYERS:
        key = board_id(host)
        names = [n for n in (top_employers or "").split("|") if n]
        if employer:
            names.append(employer)
        for n in names:
            flat = _LABEL.sub("", n.lower())
            if flat and key and (flat == key or flat.startswith(key)
                                 or key.startswith(flat)):
                return False, ""
        return True, "employers:%d-uncorroborated" % employers
    return False, ""


# ---------------------------------------------------------------------------
# 5. Throttle — decaying, because a one-way ratchet is permanent
# ---------------------------------------------------------------------------
class Throttle:
    """The ats_fetch speed_up/slow_down pair, as an object.

    A 429 penalty with NO DECAY is permanent: measured elsewhere in this repo,
    raising 1.5 -> 3.0 rps HALVED throughput (39 -> 21 boards/min) because the
    ratchet never released.  Recovery here is slower than the backoff, so a
    host that is genuinely refusing still wins the argument.
    """

    def __init__(self, rps=8.0, pause=10.0, ceiling=0.5, streak=30):
        self.floor = 1.0 / max(rps, 0.01)
        self.pause = pause
        self.ceiling = ceiling
        self.streak = streak
        self._lock = threading.Lock()
        self._next = 0.0
        self._interval = self.floor
        self._until = 0.0
        self._ok = 0

    def wait(self):
        while True:
            with self._lock:
                now = time.time()
                if now < self._until:
                    delay = self._until - now
                else:
                    delay = self._next - now
                    if delay <= 0:
                        self._next = max(self._next + self._interval, now)
                        return
            time.sleep(min(delay, 5) if delay > 0 else 0)

    def slow_down(self):
        with self._lock:
            self._until = time.time() + self.pause
            self._interval = min(self._interval * 1.5, self.ceiling)

    def speed_up(self):
        with self._lock:
            self._ok += 1
            if self._ok < self.streak:
                return
            self._ok = 0
            if self._interval > self.floor:
                self._interval = max(self._interval * 0.9, self.floor)


# ---------------------------------------------------------------------------
# 6. Atomic resumable state (the slug_common contract)
# ---------------------------------------------------------------------------
def load_state(path):
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def save_state(path, st):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f)
    os.replace(tmp, path)
