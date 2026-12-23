#!/usr/bin/env python3
"""
contract_common.py — shared helpers for the contract-gig pipeline.

Canonical normalized row (dict) every harvester emits, one JSON per line, into
contract_norm/<source>.jsonl:

  source          short source id            e.g. "ashby", "phenom", "bullhorn"
  source_type     family                     "staffing_ats" | "marketplace" |
                                             "remote_board" | "vc_board" |
                                             "agency" | "ats"
  company         employer / agency          str
  title           role title                 str
  employment_type normalized contingent tag  Contract|Temp|Freelance|
                                             Contract-to-Hire|Interim|Seasonal|
                                             Per Diem|Fractional|Contract(?)
  work_mode       Remote|Hybrid|On-site|""
  location        freeform location string
  city, state, country
  remote          bool
  salary_min, salary_max (numbers or "")
  salary_currency, salary_period
  posted          YYYY-MM-DD or ""
  apply_url, job_id, board, board_url
"""
import functools
import json
import os
import re
import socket
import threading
import time
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from urllib import robotparser

import requests
from urllib.parse import urljoin, urlsplit

import us_geo

BASE = os.path.dirname(os.path.abspath(__file__))
NORM_DIR = os.path.join(BASE, "contract_norm")
os.makedirs(NORM_DIR, exist_ok=True)

# ---- which files in contract_norm/ to read --------------------------------
# The Jul-19 contract-only harvests.  Each has a KEEP_ALL successor covering
# the same boards plus every other employment type, so reading both merges a
# fortnight-dead posting into a live one and hands it the fresh row's date.
SUPERSEDED = {
    "ats_ashby": "ats_all_ashby",
    "ats_smartrecruiters": "ats_all_smartrecruiters",
    "ats_recruitee": "ats_all_recruitee",
    "ats_breezy": "ats_all_breezy",
    "ats_bamboohr": "ats_all_bamboohr",
    "bullhorn": "bullhorn_all",
    "phenom": "phenom_all",
    "boards": "boards_all",
}


def norm_files(norm_dir=None):
    """The newest generation of every normalized source, one file per source.

    Generation is a SEPARATE question from employment type.  Nothing here
    decides what is contingent -- callers do that per row with classify(),
    because filenames stopped carrying that meaning on 2026-07-29 when ~25 new
    pipes began writing full-employment-type dumps under names with no `_all`
    suffix (workday, careerjet, oracle, icims, jobgether, themuse, adzuna...).
    """
    import glob

    norm_dir = norm_dir or NORM_DIR
    stems = {}
    for path in sorted(glob.glob(os.path.join(norm_dir, "*.jsonl"))):
        stem = os.path.basename(path)[:-len(".jsonl")]
        if stem.endswith(".prev"):
            continue
        stems[stem] = path
    retired = retired_files(norm_dir)
    return [p for stem, p in sorted(stems.items())
            if SUPERSEDED.get(stem) not in stems
            and stem + ".jsonl" not in retired]


# ---- sources whose fetch has stopped working ------------------------------
# run_all keeps <norm_dir>/_fetch_ok.json, {jsonl: {last_ok, last_status, at}}.
# A source that has not fetched ok for RETIRE_DAYS is left out of every build
# (norm_files above, and bh_build_combined's INCLUDE loop).  Its file stays on
# disk and the first ok fetch brings it back -- nothing to re-list by hand.
# Added 2026-11-24 for themuse: Cloudflare has challenged every route since
# 11-09, and its 246,815 rows from 11-06 (113k still inside the 90-day posted
# window) were being served as live until they aged out in February.
FETCH_OK_NAME = "_fetch_ok.json"
RETIRE_DAYS = 14
# Per-file overrides of RETIRE_DAYS (2026-12-20).  icims: iCIMS has answered
# HTTP 504 platform-wide since 12-18 (last ok 12-16), and at 14 days its
# 11,063 main rows would leave every build on 12-31 -- rows the 90-day posted
# window still holds and that come straight back with the first ok fetch.  A
# vendor outage of 2-4 weeks is not a dead source; a bot wall (themuse,
# jobgether) is, and keeps the default.
RETIRE_DAYS_BY_FILE = {"icims.jsonl": 30}


def retired_files(norm_dir=None, today=None):
    """{jsonl basename: last good date} for the ledgered files to leave out.

    Retired = the latest ledgered fetch was NOT ok and the last good data is
    older than RETIRE_DAYS (RETIRE_DAYS_BY_FILE for the files it names).
    "Older than" is strict: a last ok of 12-10 is still built on 12-24 (14
    days old) and is out from 12-25 -- ISO dates compare correctly as
    strings, and the boundary is the documented rule, not an off-by-one
    (norm_retire_selftest pins it).  "Last good" is last_ok, or the file's mtime when
    the ledger has none (the ledger began after themuse was walled, so themuse
    never got a last_ok).  A file absent from the ledger, or whose latest fetch
    was ok, is never retired; a missing or unreadable ledger retires nothing.

    Only contract_norm sources: since 2026-11-25 run_all also ledgers the
    rotated family dumps that live in BASE (personio_all_jobs.jsonl,
    getro_all_jobs.jsonl, ... -- "restored" after a row-check FALLBACK), so a
    ledger name with no file in norm_dir is not a source here and is never
    retired."""
    norm_dir = norm_dir or NORM_DIR
    try:
        with open(os.path.join(norm_dir, FETCH_OK_NAME), encoding="utf-8") as f:
            led = json.load(f)
    except (OSError, ValueError):
        return {}
    if not isinstance(led, dict):
        return {}
    today = today or date.today()
    out = {}
    for name, e in led.items():
        if not isinstance(e, dict) or e.get("last_status") == "ok":
            continue
        cutoff = (today - timedelta(
            days=RETIRE_DAYS_BY_FILE.get(name, RETIRE_DAYS))).isoformat()
        path = os.path.join(norm_dir, name)
        if not os.path.isfile(path):
            continue
        good = str(e.get("last_ok") or "")[:10]
        if not good:
            try:
                good = date.fromtimestamp(os.path.getmtime(path)).isoformat()
            except OSError:
                continue
        if good < cutoff:
            out[name] = good
    return out

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")

COLUMNS = [
    "source", "source_type", "company", "title", "employment_type",
    "work_mode", "location", "city", "state", "country", "remote",
    "salary_min", "salary_max", "salary_currency", "salary_period",
    "posted", "apply_url", "job_id", "board", "board_url",
    # Set by ats_fetch's ATS_DELIST_MODE=flag merge: the date a posting stopped
    # appearing on a board that was authoritatively re-fetched.  Empty means
    # live.  Appended LAST so every positional reader of this list is unmoved.
    "delisted_on",
    # The posting on the ATS's OWN host, when that differs from apply_url.
    # A tenant's custom careers domain can 404 while the board stays published
    # -- EWOR GmbH pulled ewor.com/o/* and left 524 live reqs unreachable --
    # and apply_url has no fallback because it holds exactly one URL.  Also
    # promotes such a row to a tier-1 canon_key, which a custom domain can
    # never produce.  Appended LAST for the same reason delisted_on was.
    "job_url",
    # The date a fetcher last listed this posting (stamped at write time by
    # stamp_seen).  Unlike `posted`, it exists on every row.  Appended LAST.
    "seen_on",
]

# ---- contract/temp classification -----------------------------------------
# Map any raw employment-type / commitment string to a normalized contingent
# label, or None if it is not contingent work.
_TYPE_MAP = [
    (re.compile(r"contract[\s_-]*to[\s_-]*hire|c2h|temp[\s_-]*to[\s_-]*perm|"
                r"temp[\s_-]*to[\s_-]*hire", re.I), "Contract-to-Hire"),
    (re.compile(r"fractional", re.I), "Fractional"),
    (re.compile(r"freelance|freelancer|independent contractor|self[\s-]*employed",
                re.I), "Freelance"),
    (re.compile(r"per[\s_-]*diem|locum", re.I), "Per Diem"),
    (re.compile(r"interim", re.I), "Interim"),
    (re.compile(r"season", re.I), "Seasonal"),
    (re.compile(r"temp\b|temporary|fixed[\s_-]*term|fixed term|befristet|"
                r"\bcdd\b|interim|casual|\bzzp\b", re.I), "Temp"),
    (re.compile(r"contract|contractor|contractual|contingent|1099|c2c|"
                r"corp[\s_-]*to[\s_-]*corp|day[\s_-]*rate|\bgig\b|consult",
                re.I), "Contract"),
]
# permanent-contract traps: a "contract" token that means a permanent
# employment contract, never contingent work.
_PERM_TRAP = re.compile(
    r"\bcdi\b|permanent contract|contrat permanent|unbefristet|"
    r"vast contract|vaste overeenkomst|festanstellung|contrato indefinido|"
    r"contrato permanente|permanent employment|regular full[\s-]*time|"
    r"fulltime_permanent|full[\s-]*time permanent|permanent full[\s-]*time",
    re.I)


def norm_employment_type(raw):
    """Normalize a raw type/commitment string -> contingent label or None."""
    if not raw:
        return None
    s = str(raw).strip()
    if not s:
        return None
    if _PERM_TRAP.search(s):
        return None
    for rx, label in _TYPE_MAP:
        if rx.search(s):
            return label
    return None


# Title-based detection (fallback when a source has no type field).
_TITLE = re.compile(
    r"\b(freelance|freelancer|contractor|temporary|temp|interim|"
    r"seasonal|locum|per[\s-]*diem|fixed[\s-]*term|fractional|"
    r"contract[\s-]*to[\s-]*hire|1099|c2c)\b"
    r"|\(contract\)|\bcontract\s*[:-]|\bon contract\b|contract role|"
    r"contract position|contract opportunity|- contract\b|, contract\b",
    re.I)
_TITLE_FP = re.compile(
    r"contract manager|contract managers|contract administ|contract analyst|"
    r"contract specialist|contract coordinat|contract negotiat|"
    r"contract attorney|contract counsel|contract lawyer|contract law|"
    r"contracts? engineer|contract review|contract lifecycle|"
    r"smart contract|contract logistics|government contract",
    re.I)
_TITLE_STRONG = re.compile(
    r"\bfreelance|\bcontractor\b|\btemporary\b|\binterim\b|\bseasonal\b|"
    r"\blocum\b|\bfractional\b|\(contract\)|contract[\s-]*to[\s-]*hire",
    re.I)


def title_type(title):
    """Return a contingent label inferred from the title, or None."""
    t = title or ""
    if _TITLE_FP.search(t) and not _TITLE_STRONG.search(t):
        return None
    if _TITLE.search(t):
        return norm_employment_type(t) or "Contract"
    return None


def classify(raw_type, title):
    """Best contingent label from an explicit type first, then the title."""
    return norm_employment_type(raw_type) or title_type(title)


# ---- full employment classification (INCLUDES full-time) -------------------
# For the FT+contract crawl: never returns None; falls back to "Full-time".
_FT_RX = re.compile(r"full[\s_-]*time|permanent|\bregular\b|\bfte\b|\bcdi\b|"
                    r"festanstellung|unbefristet", re.I)
_PT_RX = re.compile(r"part[\s_-]*time", re.I)
_INTERN_RX = re.compile(r"\bintern\b|internship|apprentic|werkstudent|praktik",
                        re.I)
_VOL_RX = re.compile(r"volunteer|voluntary", re.I)


def classify_any(raw_type, title):
    """Employment label including full-time roles. Contingent types keep their
    fine-grained label; everything else resolves to Full-time / Part-time /
    Internship / Volunteer, defaulting to Full-time when there is no signal."""
    c = classify(raw_type, title)
    if c:
        return c
    s = str(raw_type or "")
    if _INTERN_RX.search(s):
        return "Internship"
    if _PT_RX.search(s):
        return "Part-time"
    if _VOL_RX.search(s):
        return "Volunteer"
    if _FT_RX.search(s):
        return "Full-time"
    t = str(title or "")
    if _INTERN_RX.search(t):
        return "Internship"
    if _PT_RX.search(t):
        return "Part-time"
    return "Full-time"


# ---- work mode -------------------------------------------------------------
def work_mode(remote=None, hybrid=None, text=""):
    if remote is True:
        return "Remote"
    if hybrid is True:
        return "Hybrid"
    # Literal substrings, remote before hybrid, exactly as before Plan 2: the
    # text here is often a TITLE ("(Hybrid Telework)", "Virtual Sitter"), so the
    # wider remote vocabulary stays at build time, on LOCATION text only
    # (all_jobs_build.is_remote / ma_remote_build.is_remote).
    t = (text or "").lower()
    if "remote" in t:
        return "Remote"
    if "hybrid" in t:
        return "Hybrid"
    return ""


def ashby_work_mode(job):
    """(work_mode, remote) for an Ashby posting.

    Ashby sets isRemote True for Hybrid jobs, so an explicit workplaceType
    wins; isRemote and "remote" in the location are consulted only when
    workplaceType is missing or blank.
    """
    wt = str(job.get("workplaceType") or "").strip().lower()
    if wt:
        if wt == "remote":
            return "Remote", True
        if wt == "hybrid":
            return "Hybrid", False
        return "On-site", False
    if job.get("isRemote") is True:
        return "Remote", True
    if "remote" in str(job.get("location") or "").lower():
        return "Remote", True
    return "", False


def ymd(ts=None, iso=None, rel=None):
    """YYYY-MM-DD from a unix ts (s or ms), an ISO / RFC-822 string, or a
    relative phrase (rel="Posted 3 days ago", measured from date.today()).

    A trailing alphabetic timezone name is stripped before parsing.  This is
    not cosmetic: Python 3.9's datetime.fromisoformat is strict, and Recruitee
    publishes "2026-07-23 19:13:42 UTC", which it refuses outright.  Every one
    of the 64,906 rows in contract_norm/ats_all_recruitee.jsonl came back
    undated because of those four characters — and all_jobs_build keeps undated
    rows UNCONDITIONALLY past its posted cutoff, so they could never age out.
    The failure was invisible because ymd() returns "" on error, which is
    indistinguishable from a source that publishes no date at all.
    """
    try:
        if ts:
            ts = float(ts)
            if ts > 1e12:
                ts /= 1000.0
            return datetime.fromtimestamp(ts, tz=timezone.utc).strftime(
                "%Y-%m-%d")
        if iso:
            s = str(iso).strip().replace("Z", "+00:00")
            # " UTC" / " GMT" / " EST" ... but never a numeric offset such as
            # "+00:00", which fromisoformat handles itself.
            m = re.search(r"\s+([A-Za-z]{2,5})$", s)
            if m:
                s = s[:m.start()]
            try:
                return datetime.fromisoformat(s).strftime("%Y-%m-%d")
            except ValueError:
                pass
            try:  # RFC-822 / RFC-2822 ("Tue, 17 Nov 2026 14:05:00 +0000")
                return parsedate_to_datetime(str(iso).strip()).strftime(
                    "%Y-%m-%d")
            except (TypeError, ValueError, IndexError):
                return ""
        if rel:
            m = _REL_RE.match(str(rel))
            if m:
                g = m.groups()
                if g[0] is None:
                    g = g[3:]
                today = date.today()
                if g[0].lower() == "today":
                    return today.isoformat()
                if g[0].lower() == "yesterday":
                    return (today - timedelta(days=1)).isoformat()
                n, unit = int(g[1]), g[2].lower()
                days = {"minute": 0, "hour": 0, "day": n, "week": 7 * n,
                        "month": 30 * n}[unit]
                return (today - timedelta(days=days)).isoformat()
    except (ValueError, OSError, OverflowError):
        return ""
    return ""


_REL_RE = re.compile(
    r"^\s*(?:re)?posted\s+(today|yesterday|(\d+)\s+(minute|hour|day|week|month)s?\s+ago)\s*[.,;:!)]*\s*$"
    r"|^\s*(today|yesterday|(\d+)\s+(minute|hour|day|week|month)s?\s+ago)\s*[.,;:!)]*\s*$",
    re.I)


def safe_url(u):
    """u stripped when it is an absolute http(s) URL with a host, else "" (a third-party
    "javascript:" / "data:" / protocol-relative value must never reach an href)."""
    if not isinstance(u, str):
        return ""
    u = u.strip()
    try:
        sp = urlsplit(u)
    except ValueError:
        return ""
    return u if sp.scheme in ("http", "https") and sp.netloc else ""


def safe_row(r):
    """r with apply_url / job_url / board_url passed through safe_url; None when both
    apply_url and job_url are unsafe (the row has no usable link).  An unsafe apply_url
    falls back to a safe job_url."""
    for k in ("apply_url", "job_url", "board_url"):
        r[k] = safe_url(r.get(k))
    if not r["apply_url"]:
        r["apply_url"] = r["job_url"]
    return r if r["apply_url"] else None


_URL_JUNK = re.compile(r"[\x00-\x20\x7f]")       # a browser drops these inside a scheme
_URL_SCHEME = re.compile(r"(?i)([a-z][a-z0-9+.-]*):")


def link_ok(u):
    """False for a value whose scheme is not http, https or mailto.  A posting's
    link is third-party text that ends up in an href, so "javascript:" and
    "data:" (also spelled "java\\tscript:") must not survive to a row."""
    m = _URL_SCHEME.match(_URL_JUNK.sub("", str(u)))
    return not m or m.group(1).lower() in ("http", "https", "mailto")


def get_on_host(get, url, host, hops=3, **kw):
    """get(url) that never leaves https://`host` (or its www.), redirects
    included; None when the URL or any hop would.  A sitemap is third-party
    input: without this, a <loc> naming localhost or a LAN address is fetched."""
    from sitemap_jobs_fetch import canon_url       # lazy: that module imports this one
    home = host.lower()
    home = home[4:] if home.startswith("www.") else home
    for _ in range(hops + 1):
        u = canon_url(url)
        sp = urlsplit(u) if u else None
        if not sp or sp.scheme != "https" or sp.port or sp.hostname not in (home, "www." + home):
            return None
        r = get(u, allow_redirects=False, **kw)
        if r.status_code not in (301, 302, 303, 307, 308):
            return r
        url = urljoin(u, r.headers.get("Location") or "")
    return None


def get_public(get, url, hops=5, resolver=socket.getaddrinfo, **kw):
    """get(url) for a host the caller cannot name in advance: every hop must be
    http(s) on a default port at a host that resolves only to public addresses,
    else None.  (The connection resolves the name again, so this stops a stored
    or redirected internal address, not a DNS server that lies on purpose.)"""
    from sitemap_jobs_fetch import _public_ip, canon_url       # lazy, as above
    for _ in range(hops + 1):
        u = canon_url(url)
        if not u:
            return None
        ips = {a[4][0] for a in _resolve(urlsplit(u).hostname, resolver)}
        if not ips or not all(_public_ip(i) for i in ips):
            return None
        r = get(u, allow_redirects=False, **kw)
        if r.status_code not in (301, 302, 303, 307, 308):
            return r
        url = urljoin(u, r.headers.get("Location") or "")
    return None


@functools.lru_cache(maxsize=4096)
def _resolve(host, resolver):
    try:
        return tuple(resolver(host, None))
    except (OSError, UnicodeError):
        return ()


def row(**kw):
    r = {c: kw.get(c, "") for c in COLUMNS}
    for c in ("apply_url", "job_url", "board_url"):
        if r[c] and not link_ok(r[c]):
            r[c] = ""
    r["remote"] = bool(kw.get("remote"))
    return canon_country(r)


_US_SPELL = us_geo._US_COUNTRY_OK
_CITY_ST_COUNTRY = re.compile(r"^(.+?),\s*([A-Za-z]{2})\s*$")
_CITY_NAME_COUNTRY = re.compile(r"^(.+?),\s*([A-Za-z][A-Za-z .]+?)\s*$")
# What a fetcher parks in `country` when the ATS has no country: hours, shifts,
# employment types, on-site/hybrid, n/a.  Blanked.  "Remote" / "Worldwide" /
# "Global" / "Anywhere" are NOT placeholders here: the build reads them as "a
# country was stated and it is not the US" (infer_candidate, F5), so they stay.
_CC_PLACEHOLDER = re.compile(
    r"\d+\s*(?:hours?|hrs?)(?:\s*(?:per|/)\s*week)?"
    r"|(?:(?:day|night|evening|swing|rotating|weekend|overnight|1st|2nd|3rd|first|second|third)\s+)?shifts?"
    r"|full[- ]?time|part[- ]?time|regular|temporary|temp|per diem|on-?site|in[- ]office|hybrid"
    r"|n/a|none|-?\s*none specified\s*-?", re.I)     # "NA" without the slash is Namibia
_US_MARK = re.compile(r"\b(?:US|USA)\b|(?i:united\s+states)")


def _cc_code_proof(code, loc, state):
    """Strong proof that a two-letter US code that is also an ISO country code
    ("CA", "MA", "DE", "IN", "GA" ...) means the state: the state field IS the
    code, or the location carries an explicit US marker and names the code, or
    (not GA: Georgia is a country) the location spells the state's full name.
    The bare US-form shape "<Town>, CA" is never proof on its own: "Kitchener,
    CA" and "Malsch, DE" have exactly that shape."""
    if state.strip().upper() == code:
        return not us_geo.FOREIGN_RE.search(loc)
    if us_geo.FOREIGN_RE.search(loc):
        return False
    if _US_MARK.search(loc) and code in us_geo.states_in(loc):
        return True
    if code != "GA" and re.search(r"\b" + us_geo.STATE_CODES[code] + r"\b", loc, re.I):
        return True
    return False


def _cc_state_of(value, loc, state):
    """The state CODE a country value proves, else "" (no rewrite)."""
    raw = value.strip()
    low = raw.lower()
    code = us_geo.STATE_BY_NAME.get(low)
    if code:                                            # a full state name
        return code if code != "GA" or _cc_code_proof("GA", loc, state) else ""
    up = raw.upper()
    if len(raw) == 2 and up in us_geo.STATE_CODES:      # a bare code
        if up not in us_geo.ISO2_COLLIDE:
            return up
        return up if _cc_code_proof(up, loc, state) else ""
    return ""


def canon_country(d):
    """Clean d["country"] in place, never raising.

      placeholder ("40 hours", "Day shift", "Hybrid", "N/A") -> ""
      a US state parked in the column, on STRONG proof only -> "United States",
        with the state CODE (and city) filled in when those are blank:
          a full state name ("Pennsylvania"; Georgia only with GA proof),
          "<City>, <ST>" with ST a non-collide code, or a collide code with
            _cc_code_proof (ST == the state field, or the location proves it),
          "<City>, <state name>" (Georgia only with GA proof),
          a bare non-collide code ("TX"),
          a collide code ("CA", "MA") with _cc_code_proof.
      anything else (foreign, "Remote", "Worldwide", "Kitchener, CA") untouched.
    """
    try:
        c = d.get("country")
        if c is None or c == "":
            return d
        c = str(c)
        if not c.strip():
            return d
        if c.lower().replace(".", "").strip() in _US_SPELL:
            return d
        if _CC_PLACEHOLDER.fullmatch(c.strip()):
            d["country"] = ""
            return d
        loc = str(d.get("location") or "")
        state = str(d.get("state") or "")
        city = ""
        code = _cc_state_of(c, loc, state)
        if not code:
            m = _CITY_ST_COUNTRY.match(c.strip())
            if m and m.group(2).upper() in us_geo.STATE_CODES:
                st = m.group(2).upper()
                if st not in us_geo.ISO2_COLLIDE or _cc_code_proof(st, loc, state):
                    code, city = st, m.group(1).strip()
            else:
                m = _CITY_NAME_COUNTRY.match(c.strip())
                if m:
                    named = us_geo.STATE_BY_NAME.get(m.group(2).strip().lower())
                    if named and (named != "GA" or _cc_code_proof("GA", loc, state)):
                        code, city = named, m.group(1).strip()
        if not code:
            return d
        if city and not d.get("city"):
            d["city"] = city
        if not state.strip():
            d["state"] = code
        d["country"] = "United States"
    except Exception:
        pass
    return d


_PLACEHOLDER_LOC = re.compile(
    r"^(?:\d+\s+locations?|multiple\s+locations|various\s+locations|hybrid|on-?site)$", re.I)


PH_FIRST = frozenset("0123456789MmVvHhOo")


def placeholder_location(s):
    """True when a location string names no place: blank, "3 Locations",
    "Multiple/Various Locations", "Hybrid", "On-site"."""
    if not s:
        return True
    if type(s) is not str:
        s = str(s)
    s = s.strip()
    if not s:
        return True
    if s[0] not in PH_FIRST:        # hot path: "Boston, MA" is not a placeholder
        return False
    return bool(_PLACEHOLDER_LOC.match(s))


def _addr_country(c):
    if isinstance(c, dict):
        c = c.get("name")
    return str(c).strip() if isinstance(c, str) else ""


def jobposting_geo(ld):
    """{"city","state","country","location","remote"} from a schema.org
    JobPosting dict.  jobLocation may be a dict or list; every address joins
    into location with "; ".  The first address supplies city/state/country;
    applicantLocationRequirements fills the country when it has none."""
    out = {"city": "", "state": "", "country": "", "location": "",
           "remote": False}
    if not isinstance(ld, dict):
        return out
    locs = ld.get("jobLocation") or []
    if isinstance(locs, dict):
        locs = [locs]
    parts, first = [], True
    for loc in locs if isinstance(locs, list) else []:
        a = loc.get("address") if isinstance(loc, dict) else None
        if isinstance(a, str):
            parts.append(a.strip())
            continue
        if not isinstance(a, dict):
            continue
        city = str(a.get("addressLocality") or "").strip()
        st = str(a.get("addressRegion") or "").strip()
        co = _addr_country(a.get("addressCountry"))
        if first:
            out["city"], out["state"], out["country"] = city, st, co
            first = False
        j = ", ".join(x for x in (city, st, co) if x)
        if j:
            parts.append(j)
    out["location"] = "; ".join(parts)
    if not out["country"]:
        req = ld.get("applicantLocationRequirements") or []
        if isinstance(req, (dict, str)):
            req = [req]
        for r in req if isinstance(req, list) else []:
            c = _addr_country(r)
            if c:
                out["country"] = c
                break
    out["remote"] = ld.get("jobLocationType") == "TELECOMMUTE"
    return out


_CHALLENGE_TITLE = re.compile(
    r"<title[^>]*>[^<]*(Just a moment|Attention Required|Access Denied)",
    re.I)
_CHALLENGE_MARKS = ("cf-chl", "px-captcha", "_jr/security/challenge",
                    "Incapsula")


def star_rules(text):
    """(directive, value) lines of every group that names User-agent *.

    Consecutive User-agent lines form ONE group (RFC 9309 2.1): in
    "User-agent: *\\nUser-agent: Googlebot\\nDisallow: /x" the Disallow binds
    BOTH agents, whichever of them comes first.  A rule line (allow, disallow,
    crawl-delay) closes the run of User-agent lines, so the next User-agent
    starts a new group.  (Ported from bigtech_fetch.robots_ok, 2026-11-18: the
    old per-line `star = (v == "*")` dropped a grouped "*"'s rules whenever
    another agent was named after it.)"""
    out, star, after_rule = [], False, True
    for line in (text or "").splitlines():
        line = line.split("#", 1)[0].strip()
        if ":" not in line:
            continue
        k, v = [x.strip() for x in line.split(":", 1)]
        k = k.lower()
        if k == "user-agent":
            star = (v == "*") if after_rule else (star or v == "*")
            after_rule = False
        elif k in ("allow", "disallow", "crawl-delay"):
            after_rule = True
            if star:
                out.append((k, v))
    return out


# robots rules a robots.txt may hand robots_checker (2026-12-20).  The rest
# are skipped; a skipped Disallow refuses the whole host (robots_checker).
ROBOTS_MAX_RULES = 2000
ROBOTS_MAX_RULE_LEN = 512
_STARS = re.compile(r"\*{2,}")


def _robots_rule(v):
    """A robots rule value -> (literal segments between '*', anchored).  A
    trailing '$' anchors the end (one is consumed, as the old regex did);
    any other '$' is literal.  Runs of '*' collapse to one."""
    anchored = v.endswith("$")
    if anchored:
        v = v[:-1]
    return tuple(_STARS.sub("*", v).split("*")), anchored


def _robots_match(rule, path):
    """Does `path` match `rule` (_robots_rule): '*' = any run of characters,
    a prefix match unless anchored by '$'.

    Linear-time (2026-12-20).  The old re.escape -> '.*' regex backtracked:
    one '/a*a*a*...b' rule against a long path ran for minutes.  This is the
    classic two-pointer glob with single-star backtracking done a segment at
    a time: each literal segment is matched at its LEFTMOST place after the
    previous one (str.find), which is always safe for '*'-only patterns, so
    nothing is ever retried -- O(len(path) * len(pattern)) at worst."""
    segs, anchored = rule
    first = segs[0]
    if len(segs) == 1:
        return path == first if anchored else path.startswith(first)
    if not path.startswith(first):
        return False
    pos, end = len(first), len(path)
    mids = segs[1:]
    if anchored:
        last = segs[-1]
        end -= len(last)
        if end < pos or not path.endswith(last):
            return False
        mids = segs[1:-1]
    for seg in mids:
        if seg:
            i = path.find(seg, pos, end)
            if i < 0:
                return False
            pos = i + len(seg)
    return True


def robots_checker(text):
    """Return allowed(path_with_query) for User-agent *, honouring '*' and '$'
    wildcards with longest-match precedence (Allow wins a tie) over every group
    that names * (grouped User-agent lines included, see star_rules), AND
    urllib's parser.

    Bounded since 2026-12-20 (feed_probe reads hundreds of arbitrary employer
    robots files a night): the first ROBOTS_MAX_RULES allow/disallow rules of
    at most ROBOTS_MAX_RULE_LEN chars are kept, and matched in linear time
    (_robots_match).  If a DISALLOW had to be skipped, every path is refused:
    that host's rules cannot be fully read.  (Falling back to urllib alone
    would be the opposite of conservative -- it never knew '*', and the
    result here is already ANDed with it.)  A skipped Allow only makes the
    answer stricter, so the file is read as usual."""
    rp = robotparser.RobotFileParser()
    rp.parse((text or "").splitlines())
    rules, dropped_disallow = [], False
    for k, v in star_rules(text):
        if k in ("allow", "disallow") and v:
            if len(rules) >= ROBOTS_MAX_RULES or len(v) > ROBOTS_MAX_RULE_LEN:
                dropped_disallow |= k == "disallow"
                continue
            rules.append((len(v), k == "allow", _robots_rule(v)))
    if dropped_disallow:
        return lambda path: False

    def allowed(path):
        best = None
        for n, allow, rule in rules:
            if (best is None or (n, allow) > best) \
                    and _robots_match(rule, path):
                best = (n, allow)
        mine = True if best is None else best[1]
        return mine and rp.can_fetch("*", "https://robots.invalid" + path)
    return allowed


_dns_cache = {}
_dns_lock = threading.Lock()
DNS_CONTROL = ("example.com", "www.iana.org")


def dns_control_ok(ttl=120, ok_ttl=5):
    """True when the resolver answers for names that certainly exist.  A
    FAILURE is cached `ttl` s (do not hammer a dead resolver); a success only
    `ok_ttl` s, so a Wi-Fi drop right after a good check is noticed.  macOS reports a dead network with the same NameResolution error
    a retired host gets, so an NXDOMAIN-shaped failure proves a host is gone
    ONLY while this is True."""
    now = time.time()
    with _dns_lock:
        if _dns_cache and now - _dns_cache["t"] < (ok_ttl if _dns_cache["ok"] else ttl):
            return _dns_cache["ok"]
    ok = False
    for name in DNS_CONTROL:
        try:
            socket.getaddrinfo(name, 443)
            ok = True
            break
        except (socket.gaierror, OSError, UnicodeError):
            continue
    with _dns_lock:
        _dns_cache.update(t=now, ok=ok)
    return ok


def is_challenge(status, body):
    """True when a response is a bot wall: 403/429/503, or a 200 HTML page
    whose first 4 KB carries a page-level challenge marker (a challenge
    <title>, cf-chl, px-captcha, _jr/security/challenge, Incapsula).  A JSON
    body (starts with { or [) is never a challenge on a 200."""
    if status in (403, 429, 503):
        return True
    if isinstance(body, bytes):
        body = body.decode("utf-8", "ignore")
    elif not isinstance(body, str):
        body = "" if body is None else str(body)
    head = body[:4096]
    if head.lstrip()[:1] in ("{", "["):
        return False
    return bool(_CHALLENGE_TITLE.search(head)) or any(
        m in head for m in _CHALLENGE_MARKS)


def _rank(r):
    """Newest-first rank for the keep_window_merge ceiling: posted (seen_on when
    undated), then seen_on."""
    so = str(r.get("seen_on") or "")
    return (str(r.get("posted") or "") or so, so)


def keep_window_merge(out_path, new_rows, key=("source", "job_id"),
                      keep_days=45, today=None, drop=None, max_rows=None):
    """Merge new_rows into the JSONL at out_path.  New rows replace old rows
    with the same key; old rows not re-seen are kept while seen_on (posted
    when seen_on is blank) >= today - keep_days.  Written to out_path + ".tmp"
    then os.replace'd.  Returns (n_new, n_kept_old, n_dropped_old).
    today defaults to the UTC date; a malformed today raises ValueError.

    STREAMED (2026-11-18): only new_rows (plus a compact hash of each old key,
    for the dedupe) are held in memory.  Each old line is parsed for its key and
    dates and, when kept, copied to the output BYTE FOR BYTE -- the whole-file
    load this replaced cost 5-10 GB per merge at NLx volume (1.5-3M rows).
    Undecodable / non-JSON / non-object lines are skipped; of two old lines with
    one key the FIRST wins.

    drop(row) -> True drops an old row that was not re-seen regardless of the
    window (a source re-read whole, an employer now piped direct).
    max_rows caps the result at the newest max_rows rows by (posted, else
    seen_on; then seen_on) -- a second streamed pass; capped new rows leave
    n_new and capped old rows count as dropped."""
    if today is None:
        today = datetime.now(timezone.utc).date().isoformat()
    else:
        today = date.fromisoformat(str(today)).isoformat()  # ValueError
    cut = (date.fromisoformat(today) - timedelta(days=keep_days)).isoformat()

    def kf(r):
        return tuple(r.get(k) for k in key)
    new = {}
    for r in new_rows:
        new[kf(r)] = stamp_seen(r, today)
    seen, hist = set(), {}
    kept = dropped = 0
    tmp = out_path + ".tmp"
    with open(tmp, "wb") as fo:
        if os.path.exists(out_path):
            with open(out_path, "rb") as fi:
                for line in fi:
                    try:
                        r = json.loads(line)
                        if not isinstance(r, dict):
                            continue
                        k = kf(r)
                        if k in new:
                            continue
                        h = hash(k)
                    except (ValueError, TypeError):   # incl. UnicodeDecodeError
                        continue
                    if h in seen:
                        continue
                    seen.add(h)
                    d = str(r.get("seen_on") or r.get("posted") or "")
                    if (drop is not None and drop(r)) or (d and d < cut):
                        dropped += 1
                        continue
                    fo.write(line if line.endswith(b"\n") else line + b"\n")
                    kept += 1
                    if max_rows:
                        rk = _rank(r)
                        hist[rk] = hist.get(rk, 0) + 1
        for r in new.values():
            fo.write((json.dumps(r) + "\n").encode("utf-8"))
            if max_rows:
                rk = _rank(r)
                hist[rk] = hist.get(rk, 0) + 1
    n_new = len(new)
    if max_rows and kept + n_new > max_rows:
        room, take = max_rows, {}
        for rk in sorted(hist, reverse=True):         # newest ranks first
            take[rk] = min(hist[rk], room)
            room -= take[rk]
            if room <= 0:
                break
        tmp2, n_old = out_path + ".tmp2", kept       # old lines come first
        with open(tmp, "rb") as fi, open(tmp2, "wb") as fo:
            for i, line in enumerate(fi):
                rk = _rank(json.loads(line))
                if take.get(rk, 0) > 0:
                    take[rk] -= 1
                    fo.write(line)
                elif i < n_old:
                    kept -= 1
                    dropped += 1
                else:
                    n_new -= 1
        os.replace(tmp2, tmp)
    os.replace(tmp, out_path)
    return n_new, kept, dropped


def stamp_seen(d, today=None):
    """Set d["seen_on"] to today (ISO) when blank or missing; return d."""
    if not d.get("seen_on"):
        d["seen_on"] = today or datetime.now().date().isoformat()
    return d


# ---- http ------------------------------------------------------------------
def session():
    s = requests.Session()
    s.headers.update({"User-Agent": UA, "Accept": "application/json"})
    return s


def get_json(s, url, tries=3, timeout=25, **kw):
    last = None
    for i in range(tries):
        try:
            r = s.get(url, timeout=timeout, **kw)
            if r.status_code == 200:
                return r.json()
            if r.status_code in (404, 401, 403, 400):
                return {"__status__": r.status_code}
            last = r.status_code
        except (requests.RequestException, ValueError) as e:
            last = str(e)
        time.sleep(0.5 * (i + 1))
    return {"__error__": last}


def post_json(s, url, payload, tries=3, timeout=25):
    last = None
    for i in range(tries):
        try:
            r = s.post(url, json=payload, timeout=timeout)
            if r.status_code == 200:
                return r.json()
            last = r.status_code
        except (requests.RequestException, ValueError) as e:
            last = str(e)
        time.sleep(0.5 * (i + 1))
    return {"__error__": last}


class Writer:
    """Append-only JSONL writer with a periodic flush counter."""
    def __init__(self, path):
        self.f = open(path, "a", encoding="utf-8")
        self.n = 0

    def write(self, d):
        self.f.write(json.dumps(stamp_seen(d)) + "\n")
        self.n += 1
        if self.n % 500 == 0:
            self.f.flush()

    def close(self):
        self.f.flush()
        self.f.close()


def merge_board_scoped(out, part):
    """Fold a run's rows from `part` into `out`, scoped by the "board" field.

    Contract: `out` becomes THIS run's rows for every board `part` covers, plus
    every pre-existing row whose board it does not.  A refreshed board replaces
    its own rows and no other board is touched, so a posting deleted upstream
    actually dies instead of being resurrected for ever by an append.

    WHY THIS EXISTS.  run_all's rotate_family refuses to refresh the state of an
    append-only family (run_all.py:958-1010): dropping the done-keys would
    re-fetch every board and append a second copy of every row, and norm_dedupe
    bounds that growth without being able to retire a vanished posting.  So six
    families sat frozen -- "0 to fetch (N already recorded)", 0.1 min, exit 0 --
    while their rows aged out of every date window.  A family that calls this
    can be refreshed; one that does not, cannot.  It is the entry fee.

    CALLER CONTRACT, and it is load-bearing: write a board's rows in ONE block
    only after the whole board came back clean.  Every fetcher here already does
    (`for r in rows: w.write(r)` then mark state).  Stream rows as they arrive
    and a crash mid-board puts half a board in the part file, whereupon this
    deletes the board's good rows and installs the fragment.

    Call it on the way IN as well as out, before opening the writer.  That folds
    in a part left behind by a hard exit and keeps the part exactly one
    generation; radancy_fetch._merge, the original, merges only on the way out
    and so can carry two and emit a duplicate copy of every board a killed run
    had reached.

    Returns (kept, added).  Refuses rather than truncates when the volume is too
    full for a second copy of `out`.
    """
    if not os.path.exists(part):
        return 0, 0
    if not os.path.getsize(part):
        os.remove(part)
        return 0, 0

    boards, added = set(), 0
    with open(part, encoding="utf-8", errors="replace") as f:
        for line in f:
            try:
                d = json.loads(line)
            except ValueError:
                continue
            b = d.get("board") or ""
            if b:
                boards.add(b)
            added += 1
    if not boards:
        os.remove(part)
        return 0, 0

    need = (os.path.getsize(out) if os.path.exists(out) else 0) + \
        os.path.getsize(part)
    try:
        v = os.statvfs(os.path.dirname(out) or ".")
        free = v.f_bavail * v.f_frsize
    except OSError:
        free = need + 1
    if free < need:
        print("  !! REFUSED merge: need %.0fMB, %.0fMB free -- %s kept for the "
              "next run" % (need / 1e6, free / 1e6, os.path.basename(part)),
              flush=True)
        return 0, 0

    tmp = out + ".tmp"
    kept = 0
    with open(tmp, "w", encoding="utf-8") as dst:
        if os.path.exists(out):
            with open(out, encoding="utf-8", errors="replace") as f:
                for line in f:
                    try:
                        b = json.loads(line).get("board") or ""
                    except ValueError:
                        # never lose a row we cannot read
                        dst.write(line if line.endswith("\n") else line + "\n")
                        kept += 1
                        continue
                    if b in boards:
                        continue
                    dst.write(line if line.endswith("\n") else line + "\n")
                    kept += 1
        with open(part, encoding="utf-8", errors="replace") as f:
            for line in f:
                # Unlike `out` above, an unreadable line here is DROPPED.  The
                # part file is written by a process that can be hard-killed --
                # manatal's watchdog calls os._exit(1) past its budget, which
                # skips Writer.close() -- so a torn final line is a fragment of
                # an interrupted write, not a banked row.  Copying it verbatim
                # would install corruption into the live file permanently.
                # (Checked on the 159MB part left by the 2026-09-16 run: 255,255
                # lines, 0 unparseable, so this has not bitten yet.  It is one
                # unlucky kill away from doing so.)
                try:
                    json.loads(line)
                except ValueError:
                    continue
                dst.write(line if line.endswith("\n") else line + "\n")
    os.replace(tmp, out)
    os.remove(part)
    return kept, added


def load_state(path):
    if os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except json.JSONDecodeError:
            return {}
    return {}


def save_state(path, st):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f)
    os.replace(tmp, path)
