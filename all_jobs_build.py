#!/usr/bin/env python3
"""
all_jobs_build.py — merge every pipeline's master into ONE deduplicated
all-jobs master + ONE monolithic workbook.

Inputs (produced by the per-family builders; missing ones are skipped with a
warning so a partial refresh still builds):

  getro_jobs_master.csv        full Getro universe    (~1.54M deduped)
  lever_jobs_master.csv        full Lever universe    (~76k)
  portals_combined_master.csv  FT+contract portals    (~150k: Bullhorn OSCP,
                               Ashby/SmartRecruiters/Recruitee/Breezy/BambooHR,
                               Phenom, marketplaces, Getro/Lever contract slices)

Cross-source dedupe, strongest key available wins:

  1. canonical ATS key parsed from the apply/job URL — (platform, org, job id).
     The same job's URL differs cosmetically between sources (/apply vs
     /application suffixes, boards. vs job-boards.greenhouse.io, www. vs
     jobs.smartrecruiters.com, -title-slug tails); the parsed tuple does not.
  2. (company, title, apply_url) when the URL matches no known platform
  3. (company, title, location) when there is no URL at all (Bullhorn portals)

Merge keeps the first-seen record's identity (ingest order getro -> lever ->
portals), unions sources/boards, keeps the earliest posted date, fills empty
fields from later copies. The key is written to the job_key column — it is
stable across snapshots, so flags can be carried to the next monolith.

Outputs:
  all_jobs_master.csv     complete deduped table (30 cols, always full)
  All_Jobs_<date>.xlsx    Pipeline / README / All Jobs / PDL Jobs / Summary /
                          Sources / Boards.  "All Jobs" holds everything except
                          jobs seen ONLY on the People Data Labs firehose,
                          which get their own tab — that split (plus automatic
                          "<name> 2" spill tabs) keeps every tab under Excel's
                          1,048,576-row limit while the workbook holds ALL jobs.

Posted-date cutoff (see in_window): a job is cut everywhere — master CSV and
workbook — when the later of seen_on (the date a fetcher last listed it) and
its newest posted date is before today minus ALL_JOBS_WINDOW_DAYS (90), or when
its newest posted date is before today minus ALL_JOBS_POSTED_CEILING_DAYS (365)
-- or ALL_JOBS_SEEN_CEILING_DAYS (730) when a fetcher listed it in the last 7
days. Approved/applied jobs are always kept. Rows with NO date are kept and exempt
from the ceiling: their sources (Phenom, Bullhorn, some BambooHR/Recruitee
feeds) never publish dates, so blank means unknown, not old. When the cut set
fits one Excel tab there is no PDL split — a single "All Jobs" tab holds
everything.

Flags:  --csv-only         write the master CSV and stop (fast iteration)
        --no-pdl           omit the PDL Jobs tab if the split is needed
        --since YYYY-MM-DD change the window start (default today - 90 days)
        --all-dates        no cutoff: keep every job ever seen
"""

import csv
import json
import os
import sqlite3
import re
import sys
import zipfile
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit, parse_qs, unquote

from openpyxl import Workbook
from openpyxl.styles import Font, Alignment, PatternFill
from openpyxl.cell import WriteOnlyCell
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from openpyxl.formatting.rule import FormulaRule
from openpyxl.utils import get_column_letter

import contract_common as cc
import us_geo as US_GEO
import date_basis
import republisher
import build_sources

BASE = os.path.dirname(os.path.abspath(__file__))
GETRO_CSV = os.path.join(BASE, "getro_jobs_master.csv")
LEVER_CSV = os.path.join(BASE, "lever_jobs_master.csv")
GREENHOUSE_CSV = os.path.join(BASE, "greenhouse_jobs_master.csv")
ASHBY_CSV = os.path.join(BASE, "ashby_jobs_master.csv")
RIPPLING_CSV = os.path.join(BASE, "rippling_jobs_master.csv")
PERSONIO_CSV = os.path.join(BASE, "personio_jobs_master.csv")
YC_CSV = os.path.join(BASE, "yc_jobs_master.csv")
DOVER_CSV = os.path.join(BASE, "dover_jobs_master.csv")
NOTION_CSV = os.path.join(BASE, "notion_jobs_master.csv")
PORTALS_CSV = os.path.join(BASE, "portals_combined_master.csv")
OUT_CSV = os.path.join(BASE, "all_jobs_master.csv")
SNAP = datetime.now(timezone.utc).strftime("%Y-%m-%d")
OUT_XLSX = os.path.join(BASE, f"All_Jobs_{SNAP}.xlsx")

CSV_ONLY = "--csv-only" in sys.argv
NO_PDL = "--no-pdl" in sys.argv


def _argval(flag, default):
    if flag in sys.argv:
        j = sys.argv.index(flag)
        if j + 1 < len(sys.argv):
            return sys.argv[j + 1]
    return default


# ROLLING, since 2026-11-10.  The default was the fixed literal
# "2026-05-01", so the window only ever widened: by November it held six months
# of postings, ~2.4M of them older than 90 days by their newest sighting
# (workday 899k, getro 302k, careerjet 196k, smartrecruiters 147k, oracle
# 116k), mostly closed reqs that append-only fetchers never drop.  Now: today
# minus ALL_JOBS_WINDOW_DAYS (90).  --since / --all-dates still override, and
# ALL_JOBS_WINDOW_DAYS=0 turns the window off.
#
# What this does NOT fix: a closed req whose newest posted date is inside the
# window stays until it ages out.  LASTSEEN is the newest POSTED date any
# source reported, not a crawl date, so retiring by last sighting needs a
# board-scoped merge in each append-only family -- a separate change.
WINDOW_DAYS = int(os.environ.get("ALL_JOBS_WINDOW_DAYS") or 90)


def _default_since():
    if WINDOW_DAYS <= 0:
        return ""
    return (datetime.now(timezone.utc).date()
            - timedelta(days=WINDOW_DAYS)).isoformat()


POSTED_SINCE = "" if "--all-dates" in sys.argv \
    else _argval("--since", _default_since())

# POSTED CEILING (spec DW1/LR1), applied with the window above and off with it
# (--all-dates, ALL_JOBS_WINDOW_DAYS=0).  seen_on keeps a row whose fetcher
# still lists it, but an append-and-refetch family or a snapshot board re-lists
# zombie reqs for years, so a row whose NEWEST posted date is older than
# CEILING_DAYS is cut even when it was seen this week.  Undated rows are
# exempt; protected keys are always kept.  ALL_JOBS_POSTED_CEILING_DAYS=0
# turns the ceiling off.
CEILING_DAYS = int(os.environ.get("ALL_JOBS_POSTED_CEILING_DAYS") or 365)


def _posted_ceiling():
    if CEILING_DAYS <= 0:
        return ""
    return (datetime.now(timezone.utc).date()
            - timedelta(days=CEILING_DAYS)).isoformat()


# SEEN-RECENTLY CEILING, 2026-12-20.  A row a fetcher
# listed within SEEN_RECENT_DAYS (7) is judged against a SEEN_CEILING_DAYS
# (730) posted ceiling instead of CEILING_DAYS: the 365-day cut was dropping
# postings employers still list -- 213 distinct target roles (Vantaca FDE,
# Nabla Bio AI Platform Engineer in Boston), 117 of them posted within 730
# days.  Rows not seen this week keep the 365-day ceiling, so zombie reqs that
# an append-only family stopped listing still go.  Never tighter than
# CEILING_DAYS; off whenever the ceiling is off.
SEEN_CEILING_DAYS = int(os.environ.get("ALL_JOBS_SEEN_CEILING_DAYS") or 730)
SEEN_RECENT_DAYS = 7


def _seen_ceiling():
    """(seen_since, ceiling) for in_window: a row with seen_on >= seen_since
    is held to `ceiling` instead of the posted ceiling.  ("", "") when off."""
    if CEILING_DAYS <= 0:
        return ("", "")
    today = datetime.now(timezone.utc).date()
    return ((today - timedelta(days=SEEN_RECENT_DAYS)).isoformat(),
            (today - timedelta(days=max(SEEN_CEILING_DAYS, CEILING_DAYS))).isoformat())


def protected_keys():
    """job_keys he has acted on, which the posted-date cutoff must never drop.

    Measured 2026-11-10: 683 of his 1,601 live approved jobs had a first-seen
    date older than the 90-day window.  Cutting them would retire them from
    triage and silently empty /apply (it filters live = 1).  Approved, applying
    and applied rows stay whatever their age; read-only, and a missing or busy
    triage.db just means nothing is protected this run (logged).
    """
    db = os.path.join(BASE, "triage.db")
    if not os.path.exists(db):
        return set()
    try:
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=60)
        try:
            got = con.execute(
                "SELECT job_key FROM decisions WHERE verdict = 'approve' "
                "AND reason = 'manual' UNION SELECT job_key FROM applications "
                "WHERE status IN ('applied', 'applying')").fetchall()
        finally:
            con.close()
    except sqlite3.Error as e:
        print(f"  (protected keys unavailable: {e} -- cutoff applies to all)",
              flush=True)
        return set()
    return {k for (k,) in got if k}

XLSX_CAP = 1_048_000
PDL_BOARD = "People Data Labs"
FLAG_CHOICES = "Interested,Maybe,No"

COLUMNS = [
    "company", "title", "employment_type", "seniority", "department",
    "work_mode", "remote", "location", "city", "state", "country",
    "posted", "salary_min", "salary_max", "salary_currency", "salary_period",
    "equity", "skills", "company_stage", "company_size", "company_industry",
    "apply_url", "job_url", "boards", "board_count",
    "source", "source_type", "sources", "n_sources", "job_key",
    # Empty = live.  APPENDED LAST on purpose: IDX/N are positional and WIDTHS
    # is parallel to this list, so inserting anywhere else silently shifts
    # every column in the workbook.
    "delisted_on",
    # Newest date a fetcher saw this job on an employer board.  Unlike
    # `posted` it moves every run; the window cut judges it.  Appended after
    # delisted_on for the same positional reason.
    "seen_on",
    # Which copy's source supplied the kept `posted`.  `source` is the FIRST
    # writer (often getro or a republisher); this is the copy whose date
    # survived merge(), so triage_load can judge the date by its real origin.
    "posted_source",
]
IDX = {c: i for i, c in enumerate(COLUMNS)}
N = len(COLUMNS)
# Trailing columns a master written by an OLDER build may legitimately lack.
# Everything here must be appended at the END of COLUMNS and optional to every
# reader, which is what makes a short header safe: a prefix match guarantees
# every column that IS present sits at the same index, so positional reads stay
# correct.  Bump this when appending another optional column.
OPTIONAL_TAIL = ("delisted_on", "seen_on", "posted_source")


def check_header(hdr, path=""):
    """Validate a master's header and return how many columns it really has.

    Exits on genuine schema drift -- a reordered or renamed column would make
    every positional read silently wrong, which is the failure this guards.
    A master that merely predates an appended optional column is accepted, so
    a schema addition does not brick the downstream lane builders until the
    next full rebuild.
    """
    if hdr == COLUMNS:
        return len(hdr)
    if len(hdr) >= N - len(OPTIONAL_TAIL) and hdr == COLUMNS[:len(hdr)]:
        import sys as _s
        print(f"  note: {path or 'master'} predates "
              f"{', '.join(COLUMNS[len(hdr):])} — reading {len(hdr)} columns",
              file=_s.stderr)
        return len(hdr)
    import sys as _s
    _s.exit(f"master schema changed; expected {N} cols {COLUMNS[:3]}..., "
            f"got {len(hdr)} {hdr[:3]}...")
SRCS, BRDS, PIPES, BASECNT, LASTSEEN = N, N + 1, N + 2, N + 3, N + 4
# aux tail slots -- internal only, never written to the CSV.  LASTSEEN is
# the NEWEST posted date any source reported for this job, alongside
# `posted`, which merge() keeps as the OLDEST (first-seen, as documented
# at the schema line for `posted`).  The cutoff needs the newest; see the
# note where it is applied.

WIDTHS = [26, 44, 14, 12, 18, 9, 7, 30, 14, 10, 12, 11, 10, 10, 8, 9, 7, 40,
          13, 11, 30, 46, 46, 36, 8, 13, 12, 22, 9, 42, 12, 12, 14]

_MEMO = {}


def I(s):  # intern repeated strings; ~1.7M rows fit 16GB this way
    return _MEMO.setdefault(s, s)


def safe(v):
    return ILLEGAL_CHARACTERS_RE.sub("", v) if isinstance(v, str) else v


def num(v):
    s = str(v or "").strip()
    if not s:
        return ""
    try:
        f = float(s)
    except ValueError:
        return s
    return int(f) if f == int(f) else f


# ---- canonical ATS key ------------------------------------------------------
_DIGITS = re.compile(r"^(\d{4,})")


def _lead_digits(seg):
    m = _DIGITS.match(seg)
    return m.group(1) if m else ""


def canon_key(url):
    """'ats|platform|org|id' parsed from a job URL, or None."""
    u = (url or "").strip()
    if not u:
        return None
    if "://" not in u:
        u = "https://" + u.lstrip("/")
    try:
        sp = urlsplit(u)
    except ValueError:
        return None
    host = (sp.hostname or "").lower()
    if host.startswith("www."):
        host = host[4:]
    parts = [p.lower() for p in sp.path.split("/") if p]
    plat = org = jid = ""

    if host in ("jobs.lever.co", "jobs.eu.lever.co") and len(parts) >= 2:
        plat, org, jid = "lever", parts[0], parts[1]
    elif host == "jobs.ashbyhq.com" and len(parts) >= 2:
        plat, org, jid = "ashby", parts[0], parts[1]
    elif host in ("boards.greenhouse.io", "job-boards.greenhouse.io",
                  "boards.eu.greenhouse.io", "job-boards.eu.greenhouse.io"):
        if parts[:2] == ["embed", "job_app"]:
            q = parse_qs(sp.query)
            org = (q.get("for") or [""])[0].lower()
            jid = (q.get("token") or [""])[0]
            plat = "greenhouse"
        elif len(parts) >= 3 and parts[1] == "jobs":
            plat, org, jid = "greenhouse", parts[0], parts[2]
    elif host.endswith("smartrecruiters.com"):
        if "company" in parts and "publication" in parts:
            ci, pi = parts.index("company"), parts.index("publication")
            if ci + 1 < len(parts) and pi + 1 < len(parts):
                plat, org, jid = "smartrecruiters", parts[ci + 1], parts[pi + 1]
        elif len(parts) >= 2:
            d = _lead_digits(parts[1])
            if d:
                plat, org, jid = "smartrecruiters", parts[0], d
    elif host == "apply.workable.com" and len(parts) >= 3 and parts[1] == "j":
        plat, org, jid = "workable", parts[0], parts[2]
    elif host == "apply.workable.com" and len(parts) >= 2 and parts[0] == "j":
        # The account-less short link the XML feed (workable_feed_fetch.py)
        # carries.  The fetcher rewrites it to /{slug}/j/{code} whenever
        # ats-workable knows the slug, so only employers that chain does not
        # reach arrive here -- keyed on the shortcode, which is global.
        plat, org, jid = "workable", "j", parts[1]
    elif host == "jobs.workable.com" and len(parts) >= 2 and parts[0] == "view":
        plat, org, jid = "workable", "view", parts[1]
    elif host.endswith(".recruitee.com") and len(parts) >= 2 and parts[0] == "o":
        plat, org, jid = "recruitee", host[:-len(".recruitee.com")], parts[1]
    elif host.endswith(".breezy.hr") and len(parts) >= 2 and parts[0] == "p":
        plat = "breezy"
        org, jid = host[:-len(".breezy.hr")], parts[1].split("-")[0]
    elif host.endswith(".bamboohr.com"):
        org = host[:-len(".bamboohr.com")]
        if len(parts) >= 2 and parts[0] == "careers":
            plat, jid = "bamboohr", parts[1]
        elif "view.php" in (parts[-1] if parts else ""):
            jid = (parse_qs(sp.query).get("id") or [""])[0]
            plat = "bamboohr" if jid else ""
    elif host.endswith(".applytojob.com") and len(parts) >= 2 \
            and parts[0] == "apply":
        plat, org, jid = "jazzhr", host.split(".")[0], parts[1]
    elif (".jobs.personio.de" in host or ".jobs.personio.com" in host) \
            and len(parts) >= 2 and parts[0] == "job":
        plat, org, jid = "personio", host.split(".")[0], parts[1]
    elif host.endswith(".teamtailor.com") and len(parts) >= 2 \
            and parts[0] == "jobs":
        d = _lead_digits(parts[1])
        if d:
            plat, org, jid = "teamtailor", host[:-len(".teamtailor.com")], d
    elif host == "ats.rippling.com" and len(parts) >= 3:
        # {org}/jobs/{uuid}, and a minority carry a locale prefix
        # ({locale}/{org}/jobs/{uuid}).  Locate the org by the "jobs" segment
        # rather than a fixed index, or the locale form is silently dropped.
        if parts[1] == "jobs":
            plat, org, jid = "rippling", parts[0], parts[2]
        elif len(parts) >= 4 and parts[2] == "jobs":
            plat, org, jid = "rippling", parts[1], parts[3]
    elif host.endswith(".rippling-ats.com") and len(parts) >= 3 \
            and parts[0] == "job":
        # Per-tenant host: {tenant}.rippling-ats.com/job/{numeric}/{slug}.
        # Disjoint from the path form above (different tenants, and integer
        # vs UUID ids), so this cannot collide with it — it just lifts ~98
        # rows out of tier 2.
        plat, org = "rippling", host[:-len(".rippling-ats.com")]
        jid = parts[1]
    elif ".myworkdayjobs.com" in host and "job" in parts:
        tail = parts[-1]
        if tail == "apply" and len(parts) >= 2:
            tail = parts[-2]
        jid = tail.rsplit("_", 1)[-1] if "_" in tail else tail
        plat, org = "workday", host.split(".")[0]
    elif (".myworkdaysite.com" in host and "job" in parts
            and len(parts) >= 3 and parts[0] == "recruiting"):
        # Workday's SECOND host shape: wd{N}.myworkdaysite.com/recruiting/
        # {tenant}/{site}/job/...  The tenant is a PATH segment here, not the
        # leftmost host label -- the leftmost label is the pod.  Reusing the
        # branch above would key every tenant on a pod as org="wd1", so two
        # unrelated employers sharing a requisition id like JR00925 would
        # merge into one row.  Same platform id ("workday") on purpose: a
        # board reachable on both hosts must still collapse to one job.
        tail = parts[-1]
        if tail == "apply" and len(parts) >= 2:
            tail = parts[-2]
        jid = tail.rsplit("_", 1)[-1] if "_" in tail else tail
        plat, org = "workday", parts[1]
    elif host.endswith(".csod.com") and "requisition" in parts:
        # Cornerstone: {tenant}.csod.com/ux/ats/careersite/{n}/home/
        # requisition/{id}[?c=tenant][#].  The careersite number and the ?c=
        # echo of the tenant are not identity, and the master's copies carry a
        # trailing '#' that defeats string equality outright -- so key on the
        # host label plus the requisition id, which is unique per tenant.
        i = parts.index("requisition")
        if i + 1 < len(parts):
            plat = "cornerstone"
            org = host[:-len(".csod.com")]
            jid = parts[i + 1]
    elif host == "governmentjobs.com" and len(parts) >= 4 \
            and parts[0] == "careers" and "jobs" in parts:
        # NEOGOV emits TWO url shapes for the same posting:
        #   /careers/{agency}/jobs/{id}/{slug}
        #   /careers/{agency}/index/jobs/{id}/{slug}
        # Measured 2026-08-20 in the master: 2,059 plain and 820 with /index/.
        # Url equality therefore splits one job in two, so the key is
        # (agency, numeric id) and the /index/ segment is ignored.
        i = parts.index("jobs")
        if i + 1 < len(parts):
            plat, org, jid = "neogov", parts[1], parts[i + 1]
    elif "dayforcehcm.com" in host and "jobs" in parts:
        # Dayforce: /[{locale}/]{client}/{site}/jobs/{id}.  The locale segment
        # is optional, which is exactly the shift that made this look like two
        # different corpora: 3,137 postings matched the master by id while only
        # 117 matched by URL -- 3,020 false uniques.  Locate by the "jobs"
        # segment rather than a fixed index, the same fix rippling needed.
        i = parts.index("jobs")
        if i >= 2 and i + 1 < len(parts):
            plat = "dayforce"
            org = "%s/%s" % (parts[i - 2], parts[i - 1])
            jid = parts[i + 1]
    elif host.endswith("careers-page.com"):
        # Manatal, two host shapes:
        #   www.careers-page.com/{slug}/job/{ID}      (www. already stripped)
        #   {slug}.careers-page.com/jobs/{uuid}
        # The two id spaces are disjoint (short code vs uuid), so keying each
        # on its own id cannot collide.
        if host == "careers-page.com" and len(parts) >= 3 and parts[1] == "job":
            plat, org, jid = "manatal", parts[0], parts[2]
        elif len(parts) >= 2 and parts[0] == "jobs":
            plat = "manatal"
            org = host[:-len(".careers-page.com")]
            jid = parts[1]
    elif (("ultipro.com" in host or host.endswith(".rec.pro.ukg.net"))
            and len(parts) >= 1):
        # UKG Pro.  The identity is opportunityId, NOT the URL: UKG serves the
        # same posting from numbered pods (recruiting.ultipro.com and
        # recruiting2.ultipro.com) and from per-tenant rec.pro.ukg.net hosts,
        # so url-equality makes one job look like two.  Measured 2026-08-20
        # against the new ukg pipe: 8,985 postings matched the master by
        # opportunityId but only 6,748 by URL -- 2,237 false uniques without
        # this branch.  org is the tenant CODE (path segment 0), which is
        # stable across pods; the JobBoard uuid is not part of identity.
        q = parse_qs(sp.query)
        oid = (q.get("opportunityId") or [""])[0].lower()
        if oid:
            plat, org, jid = "ukg", parts[0], oid
    elif host.endswith(".icims.com") and len(parts) >= 2 and parts[0] == "jobs":
        org = host.split(".")[0]
        for pre in ("careers-", "jobs-"):
            if org.startswith(pre):
                org = org[len(pre):]
        plat, jid = "icims", parts[1]
    # Zoho Recruit: {tenant}.zohorecruit.{dc}/jobs/{portal}/{id}/{slug}, and
    # the SAME shape on a CNAME'd customer domain (careers.abra.io,
    # jobs.simplesolutions.us) — 221 of 2,641 fetched rows, 8%, which a
    # host-anchored pattern misses entirely.
    #
    # Keyed on the id ALONE, with no org, because everything else about a Zoho
    # URL varies: the ?source= marker (CareerSite or RSS, depending which
    # route found it), the portal segment's case, which of eight data-centre
    # TLDs the customer sits on, and whether the link came via the vendor host
    # or the customer's own domain.  Two host forms of one job have to collapse
    # or the same posting is banked twice.
    #
    # Dropping the org is safe here specifically: Zoho record ids are 17-18
    # digits and encode the org, and across 86 boards and 2,641 rows there
    # were 0 ids shared by two boards.  The 15-digit floor plus the "jobs"
    # segment is what keeps the custom-domain arm from matching unrelated
    # sites that happen to share a /jobs/ path.
    elif (len(parts) >= 3 and parts[0] == "jobs"
            and parts[2].isdigit() and len(parts[2]) >= 15
            and (".zohorecruit." in host
                 or "source=careersite" in sp.query.lower())):
        plat, org, jid = "zoho", "", parts[2]
    elif host.endswith("linkedin.com") and len(parts) >= 3 \
            and parts[:2] == ["jobs", "view"]:
        d = _lead_digits(parts[2]) or parts[2]
        plat, org, jid = "linkedin", "", d
    elif host.endswith("indeed.com"):
        jk = (parse_qs(sp.query).get("jk") or [""])[0]
        if jk:
            plat, org, jid = "indeed", "", jk
    elif host in ("wellfound.com", "angel.co") and "company" in parts:
        ci = parts.index("company")
        if len(parts) > ci + 3 and parts[ci + 2] == "jobs":
            d = _lead_digits(parts[ci + 3])
            if d:
                plat, org, jid = "wellfound", parts[ci + 1], d
    elif host == "ycombinator.com" and len(parts) >= 4 \
            and parts[0] == "companies" and parts[2] == "jobs":
        # /companies/{slug}/jobs/{hashid}-{title-slug}
        # ONLY this form.  A posting also carries a numeric id, exposed as
        # account.ycombinator.com/...?signup_job_id=N, and the two namespaces
        # do not map to each other.  Keying on both would give one posting two
        # tier-1 keys, and tiers never cross-match — strictly worse than
        # leaving the account.* URL unparsed, which is what happens now.
        plat, org, jid = "ycwaas", parts[1], parts[3].split("-")[0]
    elif host in ("app.dover.com", "app.dover.io") and len(parts) >= 3 \
            and parts[0] == "apply":
        # /apply/{org}/{job_uuid}, where {org} is the company slug on some
        # links and the careers-page UUID on others — verified: the same job
        # UUID appears under both.  So the segment is deliberately EXCLUDED
        # from the key; the job UUID is globally unique on its own.
        plat, org, jid = "dover", "", parts[2]
    elif host.endswith(".notion.site") and parts:
        # {sub}.notion.site/{Some-Title-}{32hex}.  Keyed on the row page id
        # ALONE, like Dover: one posting is reachable both as a bare slug
        # (/sdr) and as Title-<hex>, and the id is globally unique.
        #
        # The query and fragment are already gone by the time we see `parts`,
        # which matters more here than anywhere else: vet_seen_keys.txt shows
        # ONE atlaskitchen.notion.site page exploded into 30 fabricated job
        # keys via #anchor fragments.  Lowercasing (parts is lowered above)
        # also collapses the corpus's case-variant duplicates
        # (/Head-of-Growth-... vs /head-of-growth-...).
        m = re.search(r"([0-9a-f]{32})$", parts[-1])
        if m:
            plat, org, jid = "notion", "", m.group(1)

    if plat and jid:
        return I(f"ats|{plat}|{org}|{jid}")
    return None


# Hosts whose job URLs are per-aggregator REDIRECTS, not employer identity.
# Tier 2 keys on the apply_url, which is right when the URL identifies the
# posting — but an aggregator mints its own id for a job it re-listed from
# somewhere else, so keying on it makes every row unique and guarantees the
# job never merges with the copy already held from its real ATS.  Measured
# 2026-07-29 on Adzuna: 12/12 sampled redirect_urls resolve back to
# adzuna.com itself (their T&Cs require the redirect and no employer URL is
# exposed anywhere in the schema), so 100% of its rows would have landed as
# re-labelled duplicates.  Dropping these hosts to tier 3 keys them on
# (company, title, location) instead, which DOES match the existing copy —
# while the URL itself is still kept in the row so it stays clickable.
AGGREGATOR_URL_HOSTS = (
    "adzuna.com", "jobviewtrack.com", "careerjet.com", "jooble.org",
    "neuvoo.com", "talent.com", "whatjobs.com", "jobrapido.com",
    "trovit.com", "mitula.com", "jobisjob.com", "careerbuilder.com",
    # The npo feed's seven re-listing boards, added 2026-09-05 alongside their
    # entry in bh_build_combined.INCLUDE.  Measured before wiring: each serves
    # exactly ONE distinct apply_url host across its whole file (idealist
    # 2,383 rows / 1 host, impactpool 3,330 / 1, chronicle 800 / 1 ...), i.e.
    # 100% self-redirect -- the Adzuna shape above, and 7,665 rows of it.
    # npo_80000hours is deliberately absent: 274 distinct hosts led by
    # anthropic.com and openai.com, so it is employer-direct and tier 2 is
    # correct for it.
    "idealist.org", "impactpool.org", "chronicle.com", "insidehighered.com",
    "philanthropy.com", "workforgood.org", "foundationlist.org",
    # Dice, added 2026-11-10 with staffing.jsonl in bh_build_combined.INCLUDE:
    # 5,336 of its 5,426 rows apply at www.dice.com/job-detail/<dice id>, an
    # id Dice mints for a posting it often re-lists from the employer's ATS.
    "dice.com",
    # Plan 3 (2026-11-18): NLX's apply links run through rr.jobsyn.org, Built In
    # and Wellfound re-list employer postings.  NOT *.dejobs.org: those
    # microsites are the employer's only copy.
    "rr.jobsyn.org", "builtin.com", "wellfound.com",
)


def _is_aggregator_url(u):
    host = (urlsplit(u if "://" in u else "https://" + u.lstrip("/"))
            .hostname or "").lower()
    return any(host == h or host.endswith("." + h)
               for h in AGGREGATOR_URL_HOSTS)


def job_key(r):
    k = canon_key(r[IDX["apply_url"]]) or canon_key(r[IDX["job_url"]])
    if k:
        return k, 1
    comp = r[IDX["company"]].strip().lower()
    title = r[IDX["title"]].strip().lower()
    au = r[IDX["apply_url"]].strip().lower()
    if au and not _is_aggregator_url(au):
        return f"ct|{comp}|{title}|{au}", 2
    return I(f"cl|{comp}|{title}|{r[IDX['location']].strip().lower()}"), 3


# ---- loaders (one fixed-index row list per job) -----------------------------
def blank_row():
    r = [""] * (N + 5)
    r[SRCS], r[BRDS], r[PIPES], r[BASECNT] = set(), set(), set(), 0
    r[LASTSEEN] = ""
    return r


_MORE = re.compile(r"\s*\(\+\d+ more\)$")


def load_getro(path):
    with open(path, newline="", encoding="utf-8") as f:
        rd = csv.reader(f)
        i = {c: n for n, c in enumerate(next(rd))}
        for row in rd:
            title = row[i["title"]].strip()
            if not title:
                continue
            r = blank_row()
            r[IDX["company"]] = I(row[i["company"]])
            r[IDX["title"]] = title
            r[IDX["employment_type"]] = I(cc.title_type(title) or "")
            r[IDX["seniority"]] = I(row[i["seniority"]])
            wm = I(row[i["work_mode"]])
            r[IDX["work_mode"]] = wm
            r[IDX["remote"]] = "True" if wm == "Remote" else ""
            r[IDX["location"]] = I(row[i["location"]])
            r[IDX["posted"]] = I(row[i["posted"]])
            r[IDX["salary_min"]] = num(row[i["salary_min"]])
            r[IDX["salary_max"]] = num(row[i["salary_max"]])
            r[IDX["salary_currency"]] = I(row[i["salary_currency"]])
            r[IDX["salary_period"]] = I(row[i["salary_period"]])
            r[IDX["equity"]] = I(row[i["equity"]])
            r[IDX["skills"]] = I(row[i["skills"]])
            r[IDX["company_stage"]] = I(row[i["company_stage"]])
            r[IDX["company_size"]] = I(row[i["company_size"]])
            r[IDX["company_industry"]] = I(row[i["company_industry"]])
            r[IDX["apply_url"]] = row[i["apply_url"]]
            r[IDX["job_url"]] = row[i["board_job_url"]]
            r[IDX["source"]] = "getro"
            r[IDX["source_type"]] = "vc_board"
            r[SRCS] = {"getro"}
            r[BRDS] = {I(_MORE.sub("", b)) for b in
                       row[i["boards"]].split("; ") if b and "(+" not in b}
            r[PIPES] = {"getro"}
            try:
                r[BASECNT] = int(row[i["board_count"]] or 0)
            except ValueError:
                pass
            yield r


def load_lever(path):
    with open(path, newline="", encoding="utf-8") as f:
        rd = csv.reader(f)
        i = {c: n for n, c in enumerate(next(rd))}
        for row in rd:
            title = row[i["title"]].strip()
            if not title:
                continue
            r = blank_row()
            commit = row[i["commitment"]].strip()
            dept = row[i["department"]].strip()
            team = row[i["team"]].strip()
            r[IDX["company"]] = I(row[i["company"]])
            r[IDX["title"]] = title
            r[IDX["employment_type"]] = I(
                cc.classify_any(commit, title) if commit
                else (cc.title_type(title) or ""))
            r[IDX["department"]] = I(dept + (" / " + team if team else ""))
            wm = I(row[i["work_mode"]])
            r[IDX["work_mode"]] = wm
            r[IDX["remote"]] = "True" if wm == "Remote" else ""
            r[IDX["location"]] = I(row[i["location"]])
            r[IDX["country"]] = I(row[i["country"]])
            r[IDX["posted"]] = I(row[i["posted"]])
            r[IDX["salary_min"]] = num(row[i["salary_min"]])
            r[IDX["salary_max"]] = num(row[i["salary_max"]])
            r[IDX["salary_currency"]] = I(row[i["salary_currency"]])
            r[IDX["salary_period"]] = I(row[i["salary_period"]])
            r[IDX["apply_url"]] = row[i["apply_url"]]
            r[IDX["job_url"]] = row[i["posting_url"]]
            r[IDX["source"]] = "lever"
            r[IDX["source_type"]] = "ats"
            r[SRCS] = {"lever"}
            r[BRDS] = {I(row[i["board"]])} if row[i["board"]] else set()
            r[PIPES] = {"lever"}
            r[BASECNT] = 1
            yield r


def load_ashby(path):
    """ashby_jobs_master.csv (ashby_build_sheet.py). The only ATS pipe with
    structured pay — Ashby's compensation API gives real min/max/currency/
    period, so the salary columns are not parsed from prose. company is the
    board slug (Ashby exposes no org display name); canon_key merges these
    with other pipelines' copies on the ats|ashby|org|id job_url key."""
    with open(path, newline="", encoding="utf-8") as f:
        rd = csv.reader(f)
        i = {c: n for n, c in enumerate(next(rd))}
        for row in rd:
            title = row[i["title"]].strip()
            if not title:
                continue
            r = blank_row()
            et = row[i["employment_type"]].strip()
            dept = row[i["department"]].strip()
            team = row[i["team"]].strip()
            r[IDX["company"]] = I(row[i["company"]])
            r[IDX["title"]] = title
            r[IDX["employment_type"]] = I(et or cc.title_type(title) or "")
            r[IDX["department"]] = I(dept + (" / " + team if team else ""))
            wm = I(row[i["work_mode"]])
            r[IDX["work_mode"]] = wm
            r[IDX["remote"]] = "True" if wm == "Remote" else ""
            r[IDX["location"]] = I(row[i["location"]])
            r[IDX["city"]] = I(row[i["city"]])
            r[IDX["state"]] = I(row[i["state"]])
            r[IDX["country"]] = I(row[i["country"]])
            r[IDX["posted"]] = I(row[i["posted"]])
            r[IDX["salary_min"]] = num(row[i["salary_min"]])
            r[IDX["salary_max"]] = num(row[i["salary_max"]])
            r[IDX["salary_currency"]] = I(row[i["salary_currency"]])
            r[IDX["salary_period"]] = I(row[i["salary_period"]])
            r[IDX["apply_url"]] = row[i["apply_url"]]
            r[IDX["job_url"]] = row[i["job_url"]]
            r[IDX["source"]] = "ashby"
            r[IDX["source_type"]] = "ats"
            r[SRCS] = {"ashby"}
            r[BRDS] = {I(row[i["board"]])} if row[i["board"]] else set()
            r[PIPES] = {"ashby"}
            r[BASECNT] = 1
            yield r


def load_greenhouse(path):
    """greenhouse_jobs_master.csv (greenhouse_build_sheet.py). No structured
    salary/commitment/skills in Greenhouse's public API. job_url is the
    hosted board page — canon_key parses it into the same ats|greenhouse|…
    key as Getro's copies of the posting, even when apply_url is a custom
    company domain."""
    with open(path, newline="", encoding="utf-8") as f:
        rd = csv.reader(f)
        i = {c: n for n, c in enumerate(next(rd))}
        for row in rd:
            title = row[i["title"]].strip()
            if not title:
                continue
            r = blank_row()
            r[IDX["company"]] = I(row[i["company"]])
            r[IDX["title"]] = title
            r[IDX["employment_type"]] = I(cc.title_type(title) or "")
            dept = row[i["department"]].strip()
            r[IDX["department"]] = I(dept)
            wm = I(row[i["work_mode"]])
            r[IDX["work_mode"]] = wm
            r[IDX["remote"]] = "True" if wm == "Remote" else ""
            r[IDX["location"]] = I(row[i["location"]].strip()
                                   or row[i["office"]].strip())
            r[IDX["posted"]] = I(row[i["posted"]])
            r[IDX["apply_url"]] = row[i["apply_url"]]
            jid = row[i["gh_job_id"]].strip()
            bu = row[i["board_url"]].strip()
            r[IDX["job_url"]] = f"{bu}/jobs/{jid}" if bu and jid else ""
            r[IDX["source"]] = "greenhouse"
            r[IDX["source_type"]] = "ats"
            r[SRCS] = {"greenhouse"}
            r[BRDS] = {I(row[i["board"]])} if row[i["board"]] else set()
            r[PIPES] = {"greenhouse"}
            r[BASECNT] = 1
            yield r


def _simple_loader(name, source_type, extra=()):
    """Reader factory for the four families whose master CSVs already use this
    schema's column names (rippling / personio / yc / dover).

    They differ only in which optional columns exist, so `extra` lists the
    (csv_column, schema_column) pairs to copy when present.  Each writes its
    own canonical job_url, so canon_key merges its rows with the copies Getro
    syndicates without any per-family logic here.
    """
    def loader(path):
        with open(path, newline="", encoding="utf-8") as f:
            rd = csv.reader(f)
            i = {c: n for n, c in enumerate(next(rd))}

            def cell(row, col):
                j = i.get(col)
                return row[j].strip() if j is not None and j < len(row) else ""

            for row in rd:
                title = cell(row, "title")
                if not title:
                    continue
                r = blank_row()
                r[IDX["company"]] = I(cell(row, "company"))
                r[IDX["title"]] = title
                r[IDX["employment_type"]] = I(cell(row, "employment_type")
                                              or cc.title_type(title) or "")
                wm = I(cell(row, "work_mode"))
                r[IDX["work_mode"]] = wm
                r[IDX["remote"]] = "True" if wm == "Remote" else ""
                r[IDX["location"]] = I(cell(row, "location"))
                r[IDX["city"]] = I(cell(row, "city"))
                r[IDX["state"]] = I(cell(row, "state"))
                r[IDX["country"]] = I(cell(row, "country"))
                r[IDX["department"]] = I(cell(row, "department"))
                r[IDX["posted"]] = I(cell(row, "posted"))
                r[IDX["salary_min"]] = num(cell(row, "salary_min"))
                r[IDX["salary_max"]] = num(cell(row, "salary_max"))
                r[IDX["salary_currency"]] = I(cell(row, "salary_currency"))
                r[IDX["salary_period"]] = I(cell(row, "salary_period"))
                for src_col, dst_col in extra:
                    v = cell(row, src_col)
                    if v:
                        r[IDX[dst_col]] = I(v)
                r[IDX["apply_url"]] = cell(row, "apply_url")
                r[IDX["job_url"]] = cell(row, "job_url") or cell(row,
                                                                 "apply_url")
                r[IDX["source"]] = name
                r[IDX["source_type"]] = source_type
                r[SRCS] = {name}
                board = cell(row, "board")
                r[BRDS] = {I(board)} if board else set()
                r[PIPES] = {name}
                r[BASECNT] = 1
                yield r
    loader.__name__ = "load_" + name
    return loader


load_rippling = _simple_loader("rippling", "ats")
# seen_on: set only on rows personio_fetch_jobs carried from the previous
# generation; blank ones get the file's date from SNAPSHOT_SOURCES below.
load_personio = _simple_loader("personio", "ats",
                               extra=(("seniority", "seniority"),
                                      ("seen_on", "seen_on")))
# seen_on: as personio -- set only on rows yc_fetch_jobs carried from the
# previous generation (spec 2026-11-25 E); blank ones get the file's date.
load_yc = _simple_loader(
    "yc", "startup_board",
    extra=(("equity", "equity"), ("company_stage", "company_stage"),
           ("company_size", "company_size"),
           ("company_industry", "company_industry"),
           ("seen_on", "seen_on")))
load_dover = _simple_loader("dover", "ats", extra=(("equity_min", "equity"),))
load_notion = _simple_loader("notion", "ats")


# WORKDAY "N Locations" PLACEHOLDERS (2026-12-20, geo-funnel F1).  A multi-
# location Workday posting says "2 Locations" in locationsText, but its URL's
# /job/<seg>/ segment names the primary location.  workday_fetch.norm_row has
# used it since a3f50af (2026-11-18), but only for postings first written after
# that: norm_dedupe keeps the FIRST copy's fields and carries only posted and
# seen_on forward, so the older placeholder copy wins over every fresh refetch.
# The geo-funnel audit put ~92k master rows in that state, none of which the
# MA/US-remote gate could place.  Same rule as norm_row (blank included), applied
# here so every master consumer sees it.  Reimplemented rather than imported:
# workday_fetch loads its posted-date ledger at import.  Key-neutral: workday
# rows key on the canonical ats|workday|tenant|id from the URL.
_WD_JOB_SEG = re.compile(r"/job/([^/]+)/")


def workday_slug_location(url):
    """Primary location from a Workday job URL (workday_fetch.slug_location):
    the first /job/<seg>/ segment, unquoted, hyphen runs as one space."""
    m = _WD_JOB_SEG.search(url or "")
    if not m:
        return ""
    return re.sub(r"[-\s]+", " ", unquote(m.group(1))).strip()


def workday_location(loc, url):
    """`loc`, or "<slug> (<loc>)" when it is a placeholder and the URL names a
    place -- the bare slug when `loc` is blank, exactly as norm_row writes."""
    if not cc.placeholder_location(loc):
        return loc
    slug = workday_slug_location(url)
    if not slug:
        return loc
    loc = (loc or "").strip()
    return slug + (" (%s)" % loc if loc else "")


def load_portals(path):
    with open(path, newline="", encoding="utf-8") as f:
        rd = csv.reader(f)
        i = {c: n for n, c in enumerate(next(rd))}
        for row in rd:
            title = row[i["title"]].strip()
            if not title:
                continue
            r = blank_row()
            src = I(row[i["source"]])
            r[IDX["company"]] = I(row[i["company"]])
            r[IDX["title"]] = title
            r[IDX["employment_type"]] = I(row[i["employment_type"]])
            wm = I(row[i["work_mode"]])
            r[IDX["work_mode"]] = wm
            r[IDX["remote"]] = "True" if (row[i["remote"]] == "True"
                                          or wm == "Remote") else ""
            loc = row[i["location"]]
            if src == "workday":        # F1: see workday_location
                loc = workday_location(loc, row[i["apply_url"]])
            r[IDX["location"]] = I(loc)
            r[IDX["city"]] = I(row[i["city"]])
            r[IDX["state"]] = I(row[i["state"]])
            r[IDX["country"]] = I(row[i["country"]])
            r[IDX["posted"]] = I(row[i["posted"]])
            r[IDX["salary_min"]] = num(row[i["salary_min"]])
            r[IDX["salary_max"]] = num(row[i["salary_max"]])
            r[IDX["salary_currency"]] = I(row[i["salary_currency"]])
            r[IDX["salary_period"]] = I(row[i["salary_period"]])
            r[IDX["apply_url"]] = row[i["apply_url"]]
            r[IDX["source"]] = src
            r[IDX["source_type"]] = I(row[i["source_type"]])
            # .get on the header map, not row[i[...]]: a portals CSV built
            # before this column existed has no such key, and a KeyError here
            # would take down the whole build over an optional field.
            if "delisted_on" in i and i["delisted_on"] < len(row):
                r[IDX["delisted_on"]] = I(row[i["delisted_on"]])
            if "seen_on" in i and i["seen_on"] < len(row):
                r[IDX["seen_on"]] = I(row[i["seen_on"]])
            # Same optional-column treatment, and deliberately NOT the
            # `job_url or apply_url` fallback _simple_loader uses: only a
            # fetcher that actually knows the ATS-hosted URL writes this, so
            # copying apply_url in here would fill 150k portals rows with a
            # duplicate that says nothing and can never key any better.
            if "job_url" in i and i["job_url"] < len(row):
                r[IDX["job_url"]] = I(row[i["job_url"]])
            srcs = row[i["sources"]]
            r[SRCS] = ({I(s) for s in srcs.split(", ") if s} if srcs
                       else {src})
            b = row[i["board"]]
            r[BRDS] = {I(f"{src}:{b}")} if b else set()
            r[PIPES] = {"portals"}
            r[BASECNT] = 1
            yield r


# ---- merge ------------------------------------------------------------------
FILL_IF_EMPTY = [IDX[k] for k in (
    "company", "employment_type", "seniority", "department", "work_mode",
    "remote", "location", "city", "state", "country", "salary_min",
    "salary_max", "salary_currency", "salary_period", "equity", "skills",
    "company_stage", "company_size", "company_industry", "apply_url",
    "job_url", "source_type")]


IDENTITY_FIELDS = ("source", "source_type", "company", "title", "apply_url", "job_url")
GEO_FIELDS = ("location", "city", "state", "country", "work_mode", "remote")
_IDENT_I = tuple(IDX[c] for c in IDENTITY_FIELDS)
_GEO_I = tuple(IDX[c] for c in GEO_FIELDS)


_GEO_BLOCK_I = _GEO_I[:4]    # location, city, state, country
_GEO_MODE_I = _GEO_I[4:]     # work_mode, remote
_IDL, _ISEEN = IDX["delisted_on"], IDX["seen_on"]

# Rule 1 below hands a republisher row the employer copy's identity only when
# that copy is LIVE and was listed within ALL_JOBS_SWAP_FRESH_DAYS (7): a dead
# or stale direct copy would otherwise relabel a live republisher row with an
# apply URL that no longer opens (AGG-1).  Blank seen_on counts as stale.
SWAP_FRESH_DAYS = int(os.environ.get("ALL_JOBS_SWAP_FRESH_DAYS") or 7)
FRESH_SINCE = (datetime.now(timezone.utc).date()
               - timedelta(days=SWAP_FRESH_DAYS)).isoformat()


def merge(a, b):
    # The employer's own copy wins identity and geography.  This runs FIRST and
    # never touches posted, seen_on, posted_source, delisted_on, job_key or the
    # aux slots, so the rules below judge those as before (they do read a's
    # source, which the swap may have just replaced -- intended for the
    # posted_source credit).  A blank value in b never overwrites a non-blank
    # one in a, except source/source_type, which always move together, and
    # rule 1's work_mode/remote, which move together as a pair.
    isrc, iau, iju, iloc = IDX["source"], IDX["apply_url"], IDX["job_url"], IDX["location"]
    a_rep = republisher.is_republished(a[isrc], a[iau], a[iju])
    b_rep = republisher.is_republished(b[isrc], b[iau], b[iju]) if a_rep else True
    if a_rep and not b_rep and not b[_IDL] and b[_ISEEN] >= FRESH_SINCE:
        for n, i in enumerate(_IDENT_I):
            if n < 2 or b[i]:
                a[i] = b[i]
        if not cc.placeholder_location(b[iloc]):   # implies b has a location
            for i in _GEO_BLOCK_I:
                if b[i]:
                    a[i] = b[i]
            # The republisher's mode is a blanket label (jobgether tags most
            # rows Remote); the employer copy is authoritative, so its
            # work_mode and remote replace a's as a pair, blanks included --
            # never an On-site card that still says remote=True.
            for i in _GEO_MODE_I:
                a[i] = b[i]
    elif ((not a[iloc] or a[iloc].strip()[:1] in cc.PH_FIRST)   # cheap guard
            and cc.placeholder_location(a[iloc])
            and not cc.placeholder_location(b[iloc])
            and (a_rep or not republisher.is_republished(b[isrc], b[iau], b[iju]))):
        for i in _GEO_BLOCK_I:
            if b[i]:
                a[i] = b[i]
        for i in _GEO_MODE_I:
            if not a[i] and b[i]:
                a[i] = b[i]
    # LIVE WINS, and it is deliberately not in FILL_IF_EMPTY.  "Live" is
    # encoded as the EMPTY string, so fill-if-empty would do exactly the wrong
    # thing: a delisted copy would fill a live row's blank and bury a job that
    # is still open on another board.  A job seen live anywhere is live.
    if not b[IDX["delisted_on"]]:
        a[IDX["delisted_on"]] = ""
    elif a[IDX["delisted_on"]] and b[IDX["delisted_on"]] > a[IDX["delisted_on"]]:
        # Both delisted: keep the LATEST sighting-of-absence, which is the
        # most recent evidence.
        a[IDX["delisted_on"]] = b[IDX["delisted_on"]]
    sb = b[IDX["seen_on"]]
    if sb and sb > a[IDX["seen_on"]]:
        a[IDX["seen_on"]] = sb
    a[SRCS] |= b[SRCS]
    a[BRDS] |= b[BRDS]
    a[PIPES] |= b[PIPES]
    if b[BASECNT] > a[BASECNT]:
        a[BASECNT] = b[BASECNT]
    pa, pb = a[IDX["posted"]], b[IDX["posted"]]
    ips = IDX["posted_source"]
    a_ps = a[ips] or a[IDX["source"]]
    b_ps = b[ips] or b[IDX["source"]]
    if pb and (not pa or pb < pa):
        a[IDX["posted"]] = pb
        a[ips] = b_ps
    elif pb and pb == pa and (
            date_basis.is_weak(date_basis.basis_of(a_ps))
            and not date_basis.is_weak(date_basis.basis_of(b_ps))):
        # Same date from two copies: credit the one whose date is the
        # employer's, so a getro/republisher first-writer does not bury it.
        a[ips] = b_ps
    # ...and the NEWEST sighting, which is what the cutoff must judge.  Keeping
    # only the oldest deleted live jobs: a fresh row merging into a stale copy
    # inherited the stale date and was then cut by POSTED_SINCE.  delisted_on
    # gets careful "live wins" handling a few lines above and the date cutoff
    # killed the live job anyway.  Measured 2026-09-16: 4,033 rows from the
    # first-party ATS feeds alone (ashby 3,415, personio 594, rippling 20).
    for p_ in (pa, pb, a[LASTSEEN]):
        if p_ and p_ > a[LASTSEEN]:
            a[LASTSEEN] = p_
    for i in FILL_IF_EMPTY:
        if a[i] == "" and b[i] != "":
            a[i] = b[i]


def fold_workable_short_links(by_key):
    """Merge each ats|workable|j|{code} row into the ats|workable|{slug}|{code}
    row for the same shortcode, in place; returns the number folded.

    apply.workable.com/j/{code} carries no account slug, so canon_key can only
    key it on the shortcode, while the board chain's copy of the same posting
    keys on slug + shortcode -- and tiers never cross-match, so the two sat
    side by side.  Measured 2026-10-27: 4,992 doubled postings, almost all
    jobgether (4,359) and getro (463) short links, often under a different
    company name (getro labels by portfolio company) so tier 3 could not catch
    them either.  The shortcode is global (the short link resolves without a
    slug), so this is the same posting.  The SLUG row is the one kept: its key
    is what apply.db and every earlier master hold, so nothing is re-keyed.
    """
    slug_key, short = {}, []
    for k in by_key:
        if k.startswith("ats|workable|"):
            org, code = k.split("|", 3)[2:]
            if org == "j":
                short.append(k)
            elif org != "view":     # jobs.workable.com/view: other ids
                slug_key.setdefault(code, k)
    n = 0
    for k in short:
        tgt = slug_key.get(k.split("|", 3)[3])
        if tgt is not None:
            merge(by_key[tgt], by_key.pop(k))
            n += 1
    return n


# ---- pipeline (Remote + MA/RI/South-FL) region logic ------------------------
SFL_BARE = [
    "miami", "fort lauderdale", "boca raton", "coral gables", "delray beach",
    "boynton beach", "pompano beach", "deerfield beach", "hialeah", "doral",
    "aventura", "coral springs", "pembroke pines", "hallandale beach",
    "dania beach", "lauderhill", "tamarac", "opa-locka", "cutler bay",
    "palmetto bay", "sunny isles", "key biscayne", "wilton manors",
    "palm beach", "coconut creek", "cooper city", "juno beach", "tequesta",
    "miami-dade", "broward", "south florida",
]
SFL_NEED_FL = [
    "hollywood", "plantation", "sunrise", "davie", "weston", "miramar",
    "margate", "parkland", "homestead", "kendall", "jupiter", "wellington",
    "lake worth", "greenacres", "lantana", "riviera beach", "oakland park",
]
SFL_BARE_RE = re.compile(r"\b(" + "|".join(re.escape(c) for c in SFL_BARE)
                         + r")\b")
SFL_FL_RE = re.compile(r"\b(" + "|".join(re.escape(c) for c in SFL_NEED_FL)
                       + r"),?\s+(fl|florida)\b")
MA_RE = re.compile(r"massachusetts|,\s*ma\b|\bboston\b|greater boston")
# The MA spellings MA_RE never read, added 2026-11-10 after measuring every
# master location (8.8M rows) that matched one and not MA_RE: 9,813 rows,
# precision checked by hand on the head and a random tail of each form.
#   "Somerville-MA", "Devens - MA - US", "US-MA-ANDOVER-AN1 ~ 350 Lowell St"
#   "Wellesley MA", "Andover MA 01810", "Store 44207 WALTHAM MA"
#   "MA, United States", "MA - Worcester", "MA-Somerville"
# The only false positives found were Morocco (ISO "MA": "MA-Casablanca,
# Morocco", 85 rows) and "CG - MA - Mexico" (7), hence MA_EXTRA_NOT.  A bare
# town with no state stays out: measured, those are mostly other states
# (Arlington VA, Springfield IL).
MA_EXTRA_RE = re.compile(
    r"[a-z][a-z.' ]*[a-z]\s*-\s*ma\b"
    r"|\b[a-z]{3,}\s+ma\b(?=\s*(?:$|[,;|)/]|\d{5}|-\s*(?:us|usa|united states)"
    r"\b|united states|usa\b|us\b))"
    r"|^\s*ma\s*[,;-]"
    r"|\bus\s*-\s*ma\b"
    r"|\bma\s*-\s*us\b")
MA_EXTRA_NOT = re.compile(
    r"morocco|maroc|casablanca|rabat|tang(?:i)?er|marrakech|agadir|\bfe[sz]\b|"
    r"meknes|oujda|kenitra|tetouan|"
    # "MA" is also Maranhao, Brazil ("Imperatriz - MA", "Sao Luis - MA").
    r"brazil|brasil|maranh[aã]o|imperatriz|s[aã]o\s+lu[ií]s|"
    r"mexico|ma'anshan")


def is_ma_text(l):
    """Does this lowercased location text say Massachusetts?"""
    return bool(MA_RE.search(l)
                or (MA_EXTRA_RE.search(l) and not MA_EXTRA_NOT.search(l)))


# Country spellings that mean the US.  regions_of/nearby_of compared the raw
# upper-cased value against ("US", "USA", "UNITED STATES"), so a row whose
# country said "United States of America" (Phenom, Workday style) was refused
# as FOREIGN -- 3,185 MA rows on 2026-11-10 (Boston, Bedford, Lowell, Andover,
# Woburn, Waltham).  Dots are dropped so "U.S." and "U.S.A." count too.
_US_COUNTRY_OK = {"us", "usa", "united states", "united states of america",
                  "america", "united-states"}


def us_or_blank_country(country, location="", state=""):
    """True unless the country field names a foreign country.  The optional
    location/state let us_geo.country_class read a country field that holds a
    state ("MA" with Boston, MA) instead of refusing it as ISO Morocco."""
    return US_GEO.country_class(country, location, state) != "FOREIGN"
RI_RE = re.compile(r"rhode island|,\s*ri\b|\bprovidence\b")
# The two other New England states inside a commute of the MA home market.
# Same idiom as RI_RE and for the same reason: the two-letter code is matched
# ONLY after a comma.  A bare \bct\b hits "CT scan" on every radiology req and
# a bare \bnh\b is noise, which is the `[A-Z]{2}` inside `(?i)` trap that made
# ", on" (Ontario) read as US in ai_ma_remote's US_HINT.
NH_RE = re.compile(r"new hampshire|,\s*nh\b|\bnashua\b|\bmanchester,\s*nh\b")
CT_RE = re.compile(r"connecticut|,\s*ct\b|\bhartford\b|\bstamford\b")
REGION_RANK = {"MA": 1, "RI": 2, "South FL": 3, "FL (statewide tag)": 4}


def statewide_fl(l):
    for seg in l.split(";"):
        first = seg.split(",", 1)[0].strip()
        if first in ("florida", "fl") or first.endswith("- florida") \
                or first.endswith("- fl"):
            return True
    return False


def regions_of(loc, state, country):
    if not us_or_blank_country(country, loc, state):
        return []
    l = (loc + " " + (state or "")).lower()
    out = []
    st = (state or "").strip().lower()
    # states_in reads shapes the regexes miss ("US - Amesbury (MA)", "US RI
    # Providence"); >=5 states is an enumeration, not a place.
    # states_in only when the text could name MA or RI at all (it runs per row).
    if "MA" in loc or "RI" in loc or "achus" in l or "rhode" in l:
        sts = US_GEO.states_in(loc)
    else:
        sts = ()
    few = len(sts) < 5
    if is_ma_text(l) or st in ("ma", "massachusetts") or ("MA" in sts and few):
        out.append("MA")
    if RI_RE.search(l) or st in ("ri", "rhode island") or ("RI" in sts and few):
        out.append("RI")
    if SFL_BARE_RE.search(l) or SFL_FL_RE.search(l):
        out.append("South FL")
    elif "florida" in l and statewide_fl(l):
        out.append("FL (statewide tag)")
    return out


# Out-of-state towns inside a real commute of the example metro (Boston).
# A TOWN list, not a state list, and that distinction is the whole design.
#
# The first cut of this gate admitted the neighbouring states wholesale and
# produced 30,736 rows, more than half of them hours away.  A lane like that
# does not surface missing jobs, it buries the real ones.  Proximity is a
# radius, not a border -- the same rule geo_lane's rings use.  Swap in your own.
NEARBY_TOWNS = {
    # Southern NH -- US-3 and I-93.
    "nashua": "NH", "hudson": "NH", "merrimack": "NH", "hollis": "NH",
    "pelham": "NH", "salem": "NH", "windham": "NH", "derry": "NH",
    "londonderry": "NH", "manchester": "NH", "bedford": "NH",
    # Providence and northern RI -- I-95.
    "pawtucket": "RI", "providence": "RI", "north providence": "RI",
    "east providence": "RI", "cranston": "RI", "warwick": "RI",
}
# Same-segment state marker, for the same reason geo_lane.MA_MARK exists:
# measured bare across the corpus these town names are overwhelmingly somewhere
# else.  Manchester is England, Milford is Michigan and Connecticut, Lincoln is
# Nebraska, Brooklyn is New York, Warwick is Warwickshire, Windsor/Windham and
# Salem are Oregon.  The town alone means nothing; town + its own state marker
# in ONE segment is the signal.
_NEARBY_MARK = {
    "NH": re.compile(r"\b(?:nh|new hampshire)\b", re.I),
    "RI": re.compile(r"\b(?:ri|rhode island)\b", re.I),
    "CT": re.compile(r"\b(?:ct|connecticut)\b", re.I),
}
_NEARBY_PAT = {t: re.compile(r"\b" + re.escape(t) + r"\b", re.I)
               for t in NEARBY_TOWNS}


def nearby_of(loc, state, country):
    """"RI" / "NH" / "CT" for a posting inside commuting range of the example metro.

    ONE definition, called by both the gate (ma_remote_build.geo_of, which
    buckets these rows into triage) and the score (score_features.geo.nearby,
    which weights them in scout).  It was two: score_features carried its own
    inline predicate while the gate had none at all, so the corpus SCORED a
    population it could never ADMIT — rows sitting in corpus.db as "US other"
    with a proximity weight nothing could surface.

    A town must appear with its OWN state's marker in the SAME comma segment.
    Segments split on [;|] like geo_lane.where_fit, so "Nashua, NH" is one
    segment and matches, while "Manchester, UK; Nashua" is two and does not
    lend NH to Manchester.

    The `state` FIELD alone is deliberately NOT enough.  "New Hampshire" with no
    town is unprovable as commutable, and state is blank on 376,096 of the
    US-other corpus rows anyway, so trusting it would admit the far half of each
    state to buy back rows it cannot actually reach.
    """
    if not us_or_blank_country(country, loc, state):
        return ""
    st = (state or "").strip().upper()
    if st in ("MA", "MASSACHUSETTS"):
        return ""                      # the home market, not a nearby one
    for seg in re.split(r"[;|]", loc or ""):
        if not seg.strip():
            continue
        blob = seg + " " + (state or "")
        for town, tst in NEARBY_TOWNS.items():
            if _NEARBY_PAT[town].search(seg) and _NEARBY_MARK[tst].search(blob):
                return tst
    return ""


def is_remote(r):
    return (r[IDX["remote"]] == "True" or r[IDX["work_mode"]] == "Remote"
            or US_GEO.has_remote_word(r[IDX["location"]]))


# ---- workbook helpers -------------------------------------------------------
def hdr(ws, names, bold):
    out = []
    for nm in names:
        c = WriteOnlyCell(ws, value=nm)
        c.font = bold
        out.append(c)
    return out


def data_tabs(wb, base_name, columns, widths, table, bold, cap=XLSX_CAP):
    """Write `table` (list of value-lists) across '<name>', '<name> 2', ...
    so no tab exceeds the Excel row cap. Returns the tab names written."""
    names = []
    total = len(table)
    chunks = max(1, -(-total // cap)) if total else 1
    for ci in range(chunks):
        name = base_name if ci == 0 else f"{base_name} {ci + 1}"
        ws = wb.create_sheet(name)
        for j, wd in enumerate(widths[:len(columns)], 1):
            ws.column_dimensions[get_column_letter(j)].width = wd
        ws.freeze_panes = "A2"
        chunk = table[ci * cap:(ci + 1) * cap]
        ws.auto_filter.ref = (f"A1:{get_column_letter(len(columns))}"
                              f"{len(chunk) + 1}")
        ws.append(hdr(ws, columns, bold))
        for vals in chunk:
            ws.append(vals)
        names.append(name)
    return names


def readme_tab(wb, bold, lines):
    ws = wb.create_sheet("README")
    ws.column_dimensions["A"].width = 30
    ws.column_dimensions["B"].width = 116
    for a, b in lines:
        ca = WriteOnlyCell(ws, value=a)
        ca.font = bold
        cb = WriteOnlyCell(ws, value=b)
        cb.alignment = Alignment(wrap_text=True, vertical="top")
        ws.append([ca, cb])


# Inputs whose CSV is rebuilt whole from this run's rotated JSONL, so the file's
# mtime date is the date every row in it was last fetched.  Rows from these get
# seen_on stamped at load.  Left out:
#   notion -- DEFAULT_OFF in run_all, so its JSONL is stale yet the build
#             stage still rewrites the CSV (fresh mtime, old data).
#   portals -- not a snapshot; carries per-row seen_on from the fetchers.
SNAPSHOT_INPUTS = frozenset({"getro", "lever", "greenhouse", "ashby",
                             "rippling", "personio", "yc", "dover"})

# The JSONL each snapshot's *_build_sheet.py reads.  seen_on is the older of
# the CSV and this file: the build stage rewrites every CSV each run, even for
# a family that was not refetched, so the CSV mtime alone would call stale data
# fresh.  Rippling also reads rippling_tenant_all_jobs.jsonl; only the main
# file is judged here.  If run_all's row check falls back to a .prev, the build
# reads the restored live path (this one); run_all restores with os.replace,
# which keeps the original mtime, so the date is the previous fetch's.
SNAPSHOT_SOURCES = {n: os.path.join(BASE, f"{n}_all_jobs.jsonl")
                    for n in SNAPSHOT_INPUTS}


def snapshot_seen(csv_path, src_path):
    """YYYY-MM-DD of the older of the CSV and its source JSONL; the CSV's
    alone when the JSONL is missing."""
    m = os.path.getmtime(csv_path)
    if src_path and os.path.exists(src_path):
        m = min(m, os.path.getmtime(src_path))
    return datetime.fromtimestamp(m).strftime("%Y-%m-%d")


# run_all._log_grep and discover_full_chain.sh grep the log for the literal
# "posted-date cutoff"; keep that substring in the line.  magap/measure_window
# parses everything up to "kept {kept}" and the "posted ceiling" tail.
CUTOFF_FMT = ("posted-date cutoff {since} (seen-or-posted): cut {cut} older "
              "jobs, kept {kept} ({undated} undated kept; {saved} older kept "
              "because they were approved or applied to); posted ceiling {ceiling}: "
              "{ceiling_cut} of the cut were seen inside the window but last "
              "posted before the ceiling")


def in_window(r, since, keep, ceiling="", seen=("", "")):
    """True when the row should stay in the master.

    Protected keys (approved/applied) are always kept.  Otherwise:
      * window: the NEWEST of seen_on and the newest posted (LASTSEEN, else
        posted) must be blank or >= since -- a seen_on stamped long ago must
        not hide a fresher posted date from another copy, and vice versa;
      * ceiling: the newest posted must be blank or >= ceiling, so a req that
        is still listed but was last posted over a year ago is cut.  A blank
        ceiling means no ceiling; undated rows are exempt.  `seen` is
        _seen_ceiling()'s (seen_since, older ceiling): a row seen on or after
        seen_since is held to the older one instead (F4)."""
    if r[IDX["job_key"]] in keep:
        return True
    p = r[LASTSEEN] or r[IDX["posted"]]
    d = max(r[IDX["seen_on"]], p)       # "" sorts below any date
    if d and d < since:
        return False
    if ceiling and seen[0] and seen[1] and r[IDX["seen_on"]] >= seen[0]:
        ceiling = min(ceiling, seen[1])
    return not (ceiling and p and p < ceiling)


# ---- main -------------------------------------------------------------------
def main():
    csv.field_size_limit(10 ** 7)
    inputs = [("getro", GETRO_CSV, load_getro),
              ("lever", LEVER_CSV, load_lever),
              ("greenhouse", GREENHOUSE_CSV, load_greenhouse),
              ("ashby", ASHBY_CSV, load_ashby),
              # First-party ATS feeds sit ahead of the heterogeneous portals
              # crawl for the same reason greenhouse/ashby do: where both see
              # a posting, the richer first-party record should own its
              # identity.  They stay AFTER getro deliberately — reordering
              # would hand them first-writer rights over title/source on
              # 1.1M rows to reclaim attribution on ~5k.
              ("rippling", RIPPLING_CSV, load_rippling),
              ("personio", PERSONIO_CSV, load_personio),
              ("yc", YC_CSV, load_yc),
              ("dover", DOVER_CSV, load_dover),
              # notion sits here for the same reason, and the gap is unusually
              # wide: Getro carries ~1,063 notion.site rows as bare apply-URL
              # residue — including 340 from a VC READING LIST it mislabelled
              # as jobs — while the notion pipe reads the posting itself and
              # brings a REAL created date with it.
              ("notion", NOTION_CSV, load_notion),
              ("portals", PORTALS_CSV, load_portals)]

    by_key = {}
    raw_per = {}
    tier_hits = {1: 0, 2: 0, 3: 0}
    tier_merges = {1: 0, 2: 0, 3: 0}
    for pname, path, loader in inputs:
        if not os.path.exists(path):
            print(f"WARNING: {os.path.basename(path)} missing — "
                  f"{pname} not included", flush=True)
            continue
        n = 0
        file_seen = (snapshot_seen(path, SNAPSHOT_SOURCES[pname])
                     if pname in SNAPSHOT_INPUTS else "")
        for r in loader(path):
            if file_seen and not r[IDX["seen_on"]]:
                r[IDX["seen_on"]] = file_seen
            n += 1
            if n % 250_000 == 0:
                print(f"  ...{pname} {n} rows", flush=True)
            k, tier = job_key(r)
            tier_hits[tier] += 1
            prev = by_key.get(k)
            if prev is not None:
                merge(prev, r)
                tier_merges[tier] += 1
            else:
                r[IDX["job_key"]] = k
                if r[IDX["posted"]] and not r[IDX["posted_source"]]:
                    r[IDX["posted_source"]] = r[IDX["source"]]
                if not r[LASTSEEN]:
                    r[LASTSEEN] = r[IDX["posted"]]
                by_key[k] = r
        raw_per[pname] = n
        print(f"loaded {pname}: {n} rows (unified so far {len(by_key)})",
              flush=True)
    n_fold = fold_workable_short_links(by_key)
    tier_merges[1] += n_fold
    print(f"workable short links folded into their board row: {n_fold}",
          flush=True)

    rows = list(by_key.values())
    by_key = None
    for r in rows:
        names = sorted(r[BRDS])
        r[IDX["board_count"]] = max(r[BASECNT], len(names))
        r[IDX["boards"]] = "; ".join(names[:6]) + (
            f" (+{len(names) - 6} more)" if len(names) > 6 else "")
        srcs = sorted(r[SRCS])
        r[IDX["sources"]] = ", ".join(srcs)
        r[IDX["n_sources"]] = len(srcs)
    n_cut = n_undated = n_ceiling = 0
    ceiling = ""
    if POSTED_SINCE:
        pre = len(rows)
        # Judge the NEWEST sighting, not the first-seen date.  `posted` is
        # deliberately the oldest (first-seen) and that is what the workbook
        # should show; but a job still being advertised today is not an old job
        # because we happened to see it in May.
        keep = protected_keys()
        ceiling = _posted_ceiling()
        seen_ceiling = _seen_ceiling()
        n_saved = 0
        no_keep = frozenset()

        def _in_window(r):
            nonlocal n_saved, n_ceiling
            if in_window(r, POSTED_SINCE, no_keep, ceiling, seen_ceiling):
                return True
            if r[IDX["job_key"]] in keep:
                n_saved += 1
                return True
            if ceiling and in_window(r, POSTED_SINCE, no_keep):
                n_ceiling += 1          # inside the window, cut by the ceiling alone
            return False
        rows = [r for r in rows if _in_window(r)]
        n_cut = pre - len(rows)
        n_undated = sum(1 for r in rows if not r[IDX["posted"]])
        print(CUTOFF_FMT.format(since=POSTED_SINCE, cut=n_cut, kept=len(rows),
                                undated=n_undated, saved=n_saved,
                                ceiling=ceiling or "off",
                                ceiling_cut=n_ceiling), flush=True)
    rows.sort(key=lambda r: (r[IDX["posted"]] or "", r[IDX["n_sources"]]),
              reverse=True)
    total_raw = sum(raw_per.values())
    cross = sum(1 for r in rows if len(r[PIPES]) > 1)
    print(f"raw {total_raw} -> unified {len(rows)} "
          f"(merges: canonical-ats {tier_merges[1]}, company+title+url "
          f"{tier_merges[2]}, company+title+location {tier_merges[3]}; "
          f"{cross} rows span 2+ pipelines)", flush=True)

    # ATOMIC, exactly like the workbook write below.  `open(OUT_CSV, "w")`
    # truncates in place and takes ~3 minutes to refill 1.8 GB, so anything that
    # kills the process inside that window — an OOM on a 16 GB box holding 4.2M
    # rows, a Ctrl-C, a reboot — leaves a HALF MASTER on disk that still parses.
    # That is the dangerous part: a truncated CSV is not a corrupt file anyone
    # notices, it is a smaller one, and every builder downstream would happily
    # rebuild triage from it and report a plausible, wrong number.
    # 2026-08-25: killed at 600 MB of 1.8 GB, and only an out-of-band backup
    # made it recoverable.  tmp + os.replace makes the swap a rename, so the
    # old master stands untouched until the new one is complete on disk.
    tmp_csv = OUT_CSV + ".tmp"
    with open(tmp_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(COLUMNS)
        for r in rows:
            w.writerow(r[:N])
    os.replace(tmp_csv, OUT_CSV)
    print(f"wrote {OUT_CSV}", flush=True)
    if CSV_ONLY:
        print("--csv-only: skipping workbook", flush=True)
        return

    # ---- split: only when one tab can't hold everything do the
    # PDL-firehose-only rows move to their own tab
    split = len(rows) > XLSX_CAP
    if split:
        eco, pdl = [], []
        for r in rows:
            (pdl if (r[SRCS] == {"getro"} and r[BRDS] == {PDL_BOARD})
             else eco).append(r)
        print(f"split: {len(eco)} ecosystem rows, {len(pdl)} PDL-only rows",
              flush=True)
    else:
        eco, pdl = rows, []
        print(f"no split needed: {len(rows)} rows fit one tab", flush=True)

    # ---- pipeline selection (Remote + MA/RI/South-FL)
    pipe_rows = []
    n_rem = n_loc = 0
    for r in rows:
        regs = regions_of(r[IDX["location"]], r[IDX["state"]],
                          r[IDX["country"]])
        if is_remote(r):
            pipe_rows.append((0, REGION_RANK.get(regs[0], 9) if regs else 9,
                              r[IDX["posted"]], "Remote", "; ".join(regs), r))
            n_rem += 1
        elif r[IDX["work_mode"]] in ("On-site", "", "Hybrid") and regs:
            pipe_rows.append((1, REGION_RANK.get(regs[0], 9),
                              r[IDX["posted"]], "Local", "; ".join(regs), r))
            n_loc += 1
    pipe_rows.sort(key=lambda t: t[2], reverse=True)
    pipe_rows.sort(key=lambda t: (t[0], t[1]))
    print(f"pipeline rows: {len(pipe_rows)} ({n_rem} remote, {n_loc} local)",
          flush=True)

    # ---- summaries
    by_pipe, by_source, by_type, by_wm = {}, {}, {}, {}
    by_feed = {}
    for r in rows:
        pk = " + ".join(sorted(r[PIPES]))
        by_pipe[pk] = by_pipe.get(pk, 0) + 1
        s = r[IDX["source"]] or "(none)"
        by_source[s] = by_source.get(s, 0) + 1
        # "by source" credits only the FIRST loader that produced a row, and
        # getro runs first, so a later family looks
        # ~88% WAS TRUE at 1.1M rows (2026-07-27) and is now WRONG: measured
        # 2026-09-05 over all 5,050,340 rows, getro is 21.5% and workday is
        # 25.0%.  Left here because the ORDERING point below still holds
        # regardless of the share -- but do not reuse the number.  Ranking
        # sources by rows is itself the mistake: workday buys 2.53 exclusive
        # employers per 1k rows against personio's 176.
        # far smaller than the work it actually did.  by_feed counts a job
        # once per feed that carried it, which is the honest figure.
        for s2 in r[SRCS]:
            by_feed[s2] = by_feed.get(s2, 0) + 1
        et = r[IDX["employment_type"]] or "(not stated)"
        by_type[et] = by_type.get(et, 0) + 1
        wm = r[IDX["work_mode"]] or "(not stated)"
        by_wm[wm] = by_wm.get(wm, 0) + 1
    board_stats = {}
    for r in rows:
        for bn in r[BRDS]:
            st = board_stats.setdefault(bn, [0, ""])
            st[0] += 1
            if (r[IDX["posted"]] or "") > st[1]:
                st[1] = r[IDX["posted"]] or ""

    # ---- workbook (Pipeline FIRST: the dropdown splice targets sheet1.xml)
    wb = Workbook(write_only=True)
    bold = Font(bold=True)

    pcols = ["flag", "notes", "bucket", "region"] + COLUMNS
    ws = wb.create_sheet("Pipeline")
    for j, wd in enumerate([11, 24, 9, 18] + WIDTHS, 1):
        ws.column_dimensions[get_column_letter(j)].width = wd
    ws.freeze_panes = "E2"
    n_pipe = len(pipe_rows)
    ws.auto_filter.ref = f"A1:{get_column_letter(len(pcols))}{n_pipe + 1}"
    green = PatternFill(start_color="C6EFCE", end_color="C6EFCE",
                        fill_type="solid")
    ws.conditional_formatting.add(
        f"A2:{get_column_letter(len(pcols))}{n_pipe + 1}",
        FormulaRule(formula=['$A2="Interested"'], fill=green,
                    stopIfTrue=False))
    ws.append(hdr(ws, pcols, bold))
    for _, _, _, bucket, region, r in pipe_rows:
        ws.append(["", "", bucket, region] + [safe(v) for v in r[:N]])

    n_remote_all = sum(1 for r in rows if r[IDX["remote"]] == "True")
    lines = [
        ("ALL JOBS — every pipeline, one workbook", ""),
        ("Snapshot (UTC)", SNAP),
        ("", ""),
        ("Unique jobs (deduped)", len(rows)),
        ("Raw rows merged", total_raw),
        ("  from Getro master", raw_per.get("getro", 0)),
        ("  from Lever master", raw_per.get("lever", 0)),
        # greenhouse/ashby were missing here, so the sub-lines never summed to
        # "Raw rows merged"; the four new families are added for the same
        # reason.
        ("  from Greenhouse master", raw_per.get("greenhouse", 0)),
        ("  from Ashby master", raw_per.get("ashby", 0)),
        ("  from Rippling master", raw_per.get("rippling", 0)),
        ("  from Personio master", raw_per.get("personio", 0)),
        ("  from YC (Work at a Startup) master", raw_per.get("yc", 0)),
        ("  from Dover master", raw_per.get("dover", 0)),
        ("  from Notion (notion.site) master", raw_per.get("notion", 0)),
        ("  from FT+contract portals master", raw_per.get("portals", 0)),
        ("Seen in 2+ pipelines", cross),
        ("Remote", n_remote_all),
        ("", ""),
        ("Posted-date cutoff", ("A job is kept while its newest sighting — "
         "the later of the date a fetcher last listed it (seen_on) and its "
         f"newest posted date — is on or after {POSTED_SINCE}, and its newest "
         "posted date is on or after "
         + (f"{ceiling} (the {CEILING_DAYS}-day posted ceiling: a req still "
            f"listed but last posted more than {CEILING_DAYS} days ago is "
            f"cut, unless a fetcher listed it in the last {SEEN_RECENT_DAYS} "
            f"days, when the ceiling is {max(SEEN_CEILING_DAYS, CEILING_DAYS)} "
            f"days; {n_ceiling} of the cut were cut by the ceiling alone)"
            if ceiling else "any date (posted ceiling off)")
         + f". {n_cut} cut this snapshot. Jobs approved or applied to are "
         f"always kept. {n_undated} rows with no posted date are kept and "
         "exempt from the ceiling — their sources (Phenom, Bullhorn, some "
         "BambooHR/Recruitee feeds) never publish dates, so blank means "
         "unknown, not old. Rebuild with --since YYYY-MM-DD to move the "
         "window, ALL_JOBS_POSTED_CEILING_DAYS=N to move the ceiling (0 = "
         "off), or --all-dates for everything ever seen.") if POSTED_SINCE
         else "None — every job ever seen is included (--all-dates)."),
        ("", ""),
        ("What this is", "Every job from every crawl, merged and deduplicated: "
         "the full Getro VC/network-board universe, every live public Lever "
         "board, and the FT+contract portal crawl (Bullhorn staffing agencies, "
         "Ashby/SmartRecruiters/Recruitee/Breezy/BambooHR first-party boards, "
         "Allegis brands on Phenom, freelance marketplaces and remote boards)."),
        ("Pipeline tab", "The actionable slice: every Remote role plus every "
         "on-site/hybrid role in MA, RI, or the Miami / Fort Lauderdale / "
         "West Palm Beach metros. Pick Interested / Maybe / No in the flag "
         "column (dropdown); Interested rows turn green. Sorted Remote first, "
         "then Local, newest first."),
        ("All Jobs tab", "Every job in one tab." if not split else
         "Excel caps a tab at 1,048,576 rows, so the workbook is split to "
         "still hold everything: 'All Jobs' = every job except those seen "
         "ONLY on Getro's People Data Labs firehose board (a LinkedIn-scale "
         "aggregator); 'PDL Jobs' = that firehose. A job on PDL *and* any "
         "real board counts as ecosystem and sits in All Jobs."),
        ("How deduping works", "The same posting is one row even when it "
         "appears in several crawls. Match order: (1) canonical ATS identity "
         "parsed from the apply URL — platform + org + job id, which survives "
         "cosmetic URL differences like /apply suffixes or boards. vs "
         "job-boards.greenhouse.io; (2) company + title + apply URL; "
         "(3) company + title + location when there is no URL. 'sources' / "
         "'n_sources' list every feed that carried the job."),
        ("job_key", "The dedupe key. It is stable across snapshots — match on "
         "it to carry your flags/notes into the next refresh."),
        ("employment_type", "Full-time / Part-time / Internship or a "
         "contingent label (Contract, Temp, Freelance, ...). Blank = the "
         "source stated nothing and the title gave no signal (most Getro "
         "rows: Getro has no employment-type field)."),
        ("posted", "Earliest date any source saw the job (first-seen)."),
        ("boards / board_count", "Every board carrying the job. Getro board "
         "names are plain; portal boards are prefixed 'source:board'."),
        ("Master CSV", "all_jobs_master.csv holds the complete table (this "
         "workbook's tabs are views of it)."),
        ("Refresh", "python3 run_all.py  (full re-fetch + rebuild; hours). "
         "python3 run_all.py --build-only rebuilds sheets from data on disk. "
         "See run_all.py --help for --discover / --resume / --only / --skip."),
    ]
    readme_tab(wb, bold, lines)

    eco_table = [[safe(v) for v in r[:N]] for r in eco]
    data_tabs(wb, "All Jobs", COLUMNS, WIDTHS, eco_table, bold)
    eco_table = None
    if split and not NO_PDL:
        pdl_table = [[safe(v) for v in r[:N]] for r in pdl]
        data_tabs(wb, "PDL Jobs", COLUMNS, WIDTHS, pdl_table, bold)
        pdl_table = None

    ws = wb.create_sheet("Summary")
    for col, wd in zip("AB", (34, 14)):
        ws.column_dimensions[col].width = wd
    ws.append(hdr(ws, ["jobs by pipeline overlap", "jobs"], bold))
    for k, v in sorted(by_pipe.items(), key=lambda kv: -kv[1]):
        ws.append([k, v])
    ws.append([])
    ws.append(hdr(ws, ["by source (first pipeline to claim the row)", "jobs"],
                  bold))
    for k, v in sorted(by_source.items(), key=lambda kv: -kv[1]):
        ws.append([k, v])
    ws.append([])
    ws.append(hdr(ws, ["by feed (a job counts once per feed that carried it)",
                       "jobs"], bold))
    for k, v in sorted(by_feed.items(), key=lambda kv: -kv[1]):
        ws.append([k, v])
    ws.append([])
    ws.append(hdr(ws, ["by employment_type", "jobs"], bold))
    for k, v in sorted(by_type.items(), key=lambda kv: -kv[1]):
        ws.append([k, v])
    ws.append([])
    ws.append(hdr(ws, ["by work_mode", "jobs"], bold))
    for k, v in sorted(by_wm.items(), key=lambda kv: -kv[1]):
        ws.append([k, v])
    ws.append([])
    ws.append([WriteOnlyCell(ws, value="TOTAL unique"), len(rows)])

    ws = wb.create_sheet("Sources")
    for col, wd in zip("ABCDEFG", (22, 16, 26, 30, 12, 60, 60)):
        ws.column_dimensions[col].width = wd
    ws.freeze_panes = "A2"
    ws.append(hdr(ws, build_sources.COLS, bold))
    ws.append(["getro", "vc_board", "open API",
               "title keywords only (no type field)", "harvested",
               "api.getro.com/api/v2/collections/{id}/search/jobs",
               "~768 live VC/accelerator network boards; full universe here "
               "and in getro_jobs_master.csv"])
    ws.append(["lever", "ats", "open API", "commitment field + title",
               "harvested", "api.lever.co/v0/postings/{slug}",
               "~2,842 live public boards; full universe here and in "
               "lever_jobs_master.csv"])
    for sr in build_sources.rows():
        ws.append([safe(sr[c]) for c in build_sources.COLS])

    ws = wb.create_sheet("Boards")
    for col, wd in zip("ABC", (52, 10, 12)):
        ws.column_dimensions[col].width = wd
    ws.freeze_panes = "A2"
    top = sorted(board_stats.items(), key=lambda kv: -kv[1][0])[:20000]
    ws.auto_filter.ref = f"A1:C{len(top) + 1}"
    ws.append(hdr(ws, ["board", "jobs", "newest_post"], bold))
    for bn, (n_, newest) in top:
        ws.append([safe(bn), n_, newest])

    wb.save(OUT_XLSX)
    print(f"wrote {OUT_XLSX}", flush=True)

    # ---- splice the flag dropdown into the Pipeline sheet XML
    dv_xml = (f'<dataValidations count="1">'
              f'<dataValidation type="list" allowBlank="1" '
              f'showErrorMessage="0" sqref="A2:A{n_pipe + 1}">'
              f'<formula1>"{FLAG_CHOICES}"</formula1>'
              f'</dataValidation></dataValidations>')
    tmp = OUT_XLSX + ".tmp"
    with zipfile.ZipFile(OUT_XLSX) as zin, \
            zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            data = zin.read(item.filename)
            if item.filename == "xl/worksheets/sheet1.xml":
                xml = data.decode("utf-8")
                anchor = xml.rfind("</conditionalFormatting>")
                if anchor == -1:
                    raise SystemExit("conditionalFormatting anchor missing")
                pos = anchor + len("</conditionalFormatting>")
                xml = xml[:pos] + dv_xml + xml[pos:]
                data = xml.encode("utf-8")
                print("dropdown spliced into sheet1", flush=True)
            zout.writestr(item, data)
    os.replace(tmp, OUT_XLSX)

    with zipfile.ZipFile(OUT_XLSX) as z:
        xml = z.read("xl/worksheets/sheet1.xml").decode("utf-8")
    i_dv = xml.find("<dataValidations")
    i_cf = xml.rfind("</conditionalFormatting>")
    i_pm = xml.find("<pageMargins")
    ok = (i_dv != -1 and i_cf != -1 and i_dv > i_cf
          and (i_pm == -1 or i_dv < i_pm)
          and xml.count("<dataValidations") == 1)
    print(f"verify: dropdown present and schema-ordered: {ok}", flush=True)
    if not ok:
        raise SystemExit("dataValidations splice verification failed")


if __name__ == "__main__":
    main()
