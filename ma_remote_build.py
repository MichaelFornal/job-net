#!/usr/bin/env python3
"""
ma_remote_build.py — EVERY Massachusetts, US-remote and South Florida job in
the master, on one sheet, with the startup and AI classifications as columns
beside them.

  python3 ma_remote_build.py [--worldwide-remote] [--since YYYY-MM-DD]
                             [--all-dates] [--no-dedupe] [--strict-us]

This is the whole-corpus counterpart to the "US Remote + MA" tab in
new_jobs_build.py, which only ever shows rows that are new since the previous
snapshot.  Same geo predicate, same classifiers — applied to all of
all_jobs_master.csv instead of the diff.

The startup and AI data are COLUMNS here, not a separate tab.  A row that is
neither still appears; it simply has blanks in `startup_tier` and `ai_band`.
That keeps one sheet you can filter, rather than three you have to reconcile:

  startup_tier non-blank            -> startup-shaped employer, evidence in
                                       `startup_evidence`
  ai_band non-blank                 -> an AI role, 1 is the strongest signal
  both non-blank                    -> highlighted green

Outputs MA_US_Remote_<date>.xlsx (Jobs [+ spill] / Summary) and .csv.
"""

import csv
import os
import re
import sys
from datetime import datetime, timezone

from openpyxl import Workbook
from openpyxl.cell import WriteOnlyCell
from openpyxl.styles import Font, PatternFill
from openpyxl.formatting.rule import FormulaRule
from openpyxl.utils import get_column_letter

import all_jobs_build as ajb
import startup_boards as sb
import startup_build as sbd
from ai_ma_remote import band_of, tier_of
from remote_us_classify import us_basis
from us_geo import ISO2_COLLIDE, has_remote_word
import geo_infer
import company_alias

BASE = os.path.dirname(os.path.abspath(__file__))
SNAP = datetime.now(timezone.utc).strftime("%Y-%m-%d")
MASTER = os.path.join(BASE, "all_jobs_master.csv")


def _argval(flag, default):
    if flag in sys.argv:
        j = sys.argv.index(flag)
        if j + 1 < len(sys.argv):
            return sys.argv[j + 1]
    return default


# The master already carries all_jobs_build's own posted-date cutoff
# (2026-05-01 by default), so "all dates" here means all dates IT kept.
POSTED_SINCE = "" if "--all-dates" in sys.argv else _argval("--since", "")
WORLDWIDE = "--worldwide-remote" in sys.argv
DEDUPE = "--no-dedupe" not in sys.argv
STRICT = "--strict-us" in sys.argv
# --out-dir / --no-xlsx (2026-11-10): replay the build into a scratch directory
# without touching the MA_US_Remote_<date>.csv that triage_load picks up.
OUT_DIR = _argval("--out-dir", "") or None
NO_XLSX = "--no-xlsx" in sys.argv
# --master PATH / --max-rows N (2026-11-18): read a master other than BASE's
# (a worktree replaying the main tree's master) and stop after N data rows
# (smoke runs).  Both default to the nightly behaviour.
MASTER = _argval("--master", "") or MASTER
MAX_ROWS = int(_argval("--max-rows", "0") or 0)

# A remote row with a BLANK `country` fails us_basis() on absent evidence, not
# on foreign evidence, and the strict rule dropped every one of them: 23,873
# rows, 269 of them AI band 1-2 including three literal "Forward Deployed
# Engineer" postings (measured against the 2026-08-08 master).  Humana and
# GitLab were in there next to genuinely foreign rows, so neither trusting nor
# discarding the whole set is right.
#
# Admit the ones carrying indirect US evidence:
#   * the location names no country the master itself has ever called non-US
#     (and is not a multi-country list), AND
#   * the company posts US-located jobs elsewhere in the master, OR the salary
#     is quoted in USD.
#
# The LABEL is as load-bearing as the rule.  `us_basis` rides into triage as a
# column, so an inferred row stays sortable and auditable instead of becoming
# indistinguishable from one that said "Boston, MA" — triage/lanes.py sorts on
# it (basis_weak) to keep inferred rows behind proven ones.  `--strict-us`
# restores the old behaviour.
INFERRED_BASIS = "inferred (company/USD)"

# TWO WIDENINGS WERE TRIED AGAINST THIS RULE ON 2026-08-25 AND BOTH WERE
# REJECTED BY MEASUREMENT.  Recorded here because both look obviously right on
# paper and the whole point of the numbers is to stop them being re-attempted.
#
#   1. Board-level US evidence — "admit a blank-country remote row if its board
#      carries US-located rows elsewhere, and the board is single-employer".
#      Rescues EXACTLY ZERO rows.  On a single-employer board every row shares
#      one company string, so `us_co` has already admitted everything the board
#      test could reach; it is not a weaker version of the company rule, it is
#      the same rule spelled differently.  (Scoping it to single-employer
#      boards is not optional either: getro boards carry up to 2,419 distinct
#      companies and himalayas is ONE board with 1,588.)
#
#   2. Dropping the us_plausible_location allowlist.  Of the 75,025 candidates
#      this rule rejects, 71,144 are rejected because the location NAMES A
#      FOREIGN COUNTRY — Canada 3,717, India 3,222, United Kingdom 3,188,
#      Germany 2,952, Philippines 2,295.  Only 3,881 are rejected for want of
#      evidence, and those skew to nofluffjobs (903, Poland), web3career (275)
#      and getonbrd (133, LatAm).  Widening re-imports precisely the offshore
#      population the allowlist replaced the blocklist to keep out.
#
# triage_gap.py reports the split as EXCL:not-us vs EXCL:us-plausible-no-evidence
# so the 3,881 never again gets read as the 75,025.

# Gig marketplaces republish one-off client projects with no employer and no
# geography ("Remote / Online").  They have their own feed via contract_pool.py
# and would otherwise dominate the inferred set.
GIG_SRC = {"freelancer", "upwork"}

IDX = ajb.IDX
CTX = ["bucket", "us_basis", "startup_tier", "startup_evidence",
       "ai_band", "ai_tier"]
# Optional tail columns, appended AFTER the master columns so every positional
# index (IDX[...] + len(CTX)) is unchanged and readers of older CSVs that lack
# them keep working (triage_load / triage_export read by header name).
TAIL = ["n_reqs", "alt_locations", "alt_job_keys", "any_remote"]
ALT_LOC_CAP, ALT_KEY_CAP = 6, 10
COLUMNS = CTX + ajb.COLUMNS + TAIL
WIDTHS = [12, 15, 14, 42, 26, 17] + ajb.WIDTHS + [8, 30, 30, 10]
# Also the dedupe preference: this sort runs immediately before the
# (company, title) dedupe below, so the lowest-ranked bucket is the copy that
# survives when one job reaches us from two sources that disagree about where
# it is -- among copies equally live and equally employer-direct, since
# 2026-12-20 (sort_for_collapse).  South FL sits LAST so that adding it moved no existing row out of
# Remote.  Measured cost of that choice on the 2026-08-12 master: 11,529
# distinct South FL (company, title) keys, 703 of which also exist elsewhere —
# but 574 of those collide with MA local, which outranks Remote anyway, so
# ranking South FL ahead of Remote would have recovered only 129 rows.  Not
# worth making the change stop being purely additive.
# Nearby ranks LAST, which is not cosmetic: the dedupe below sorts on this and
# keeps the first copy, so a job reachable as both Remote and Nearby survives as
# the Remote one.  Adding it anywhere else would silently re-bucket existing
# rows, which is the opposite of the additive guarantee geo_of's Nearby leg is
# built on.
BUCKET_RANK = {"MA local": 0, "Remote": 1, "South FL": 2, "Nearby": 3}


# A location that is ONLY a two-letter code which is also an ISO country code
# ("MA", "CA", "DE" alone, blank country and state) proves the state no better
# than the code itself: Morocco, Canada, Germany read the same.  geo_of still
# buckets it, but on this weak basis (triage basis_weak=1, sorted behind proven).
BARE_CODE_BASIS = "inferred (bare state code)"


def _basis(country, state, loc, fallback=""):
    """us_basis, demoted to BARE_CODE_BASIS when its only evidence is a bare
    collide code in the location."""
    b = us_basis(country, state, loc)
    if b == "location" and loc.strip(" \t.,;()").upper() in ISO2_COLLIDE:
        return BARE_CODE_BASIS
    return b or fallback


_US_ONLY = {"united states", "usa", "us", "u.s.", "united states of america"}
_US_ONLY_NODOT = {p.replace(".", "") for p in _US_ONLY}


def location_names_place(loc):
    """True when `loc` names a place: not empty, no "remote", and not only a
    US country name ("United States", "USA", "US", "U.S.", ';'-joined)."""
    low = (loc or "").lower()
    if "remote" in low:
        return False
    parts = [p.strip(" .,") if p.strip() not in ("U.S.", "u.s.") else p.strip()
             for p in low.split(";")]
    return any(p and p not in _US_ONLY for p in parts)


def is_remote(r):
    # An explicit Hybrid / On-site label beats the remote flag and the
    # location text, but only when the location names a place: getro labels
    # country-only / "Remote" rows unreliably.
    if (r[IDX["work_mode"]] in ("Hybrid", "On-site")
            and location_names_place(r[IDX["location"]])):
        return False
    # Case-insensitive (2026-12-20, geo-funnel F7): npo-idealist writes
    # "remote" lowercase, often with a blank location -- 222 US rows missed.
    return (r[IDX["remote"]] == "True"
            or (r[IDX["work_mode"]] or "").strip().lower() == "remote"
            or has_remote_word(r[IDX["location"]]))


def geo_of(r):
    """(bucket, us_basis) or None.  Raw master row — no context prefix.

    MA is taken from all_jobs_build.regions_of, which already refuses any
    non-US country, so an MA hit is US by construction.  The remote leg is
    gated on remote_us_classify.us_basis rather than the US_HINT regex that
    ai_ma_remote/startup_build carry: US_HINT puts [A-Z]{2} inside a (?i)
    group, so ", on" (Ontario) and ", bc" read as US.

    South FL is the third market and comes LAST on purpose, so adding it was
    purely additive: every row that bucketed MA local or Remote before it
    existed still does.  A "Miami, FL — Remote" posting therefore stays Remote,
    which is right twice over — it is already reachable from the AI/startup
    lanes, and it leaves `South FL` meaning what the lane label promises, a job
    you have to be in South Florida to take.

    The `not is_remote(r)` is doing real work and is not a restatement of the
    leg above it.  A remote row whose us_basis cannot be proved falls THROUGH
    that leg rather than returning from it, and without this guard it would land
    in South FL by the back door.  Measured on the 2026-08-12 master that was 6
    rows, and they are the argument for the guard rather than against it: three
    were "Miami-Dade, Broward and Palm Beach counties" region-remote roles, and
    two were Philippines virtual-assistant gigs quoting a Miami client address.

    It also matches the PRIMARY location segment only, where the MA leg matches
    the whole string.  MA is the home market and a multi-city req there is still
    worth seeing; South FL is a secondary market where those reqs are noise.
    Measured on the 2026-08-12 master: matching any segment gives 18,179 rows,
    the primary segment 16,030, and the 2,149 difference is enterprise reqs
    enumerating 100+ cities (Scholastic, Elevance, DoorDash) that are no more a
    Miami job than they are any other.
    """
    loc = r[IDX["location"]] or ""
    state = r[IDX["state"]] or ""
    country = r[IDX["country"]] or ""
    if "MA" in ajb.regions_of(loc, state, country):
        return "MA local", _basis(country, state, loc, "state")
    if is_remote(r):
        basis = _basis(country, state, loc)
        if basis:
            return "Remote", basis
        if WORLDWIDE:
            return "Remote", "(non-US)"
    if not is_remote(r) and "South FL" in ajb.regions_of(loc.split(";")[0],
                                                         state, country):
        return "South FL", _basis(country, state, loc, "state")
    # Nearby New England — RI/NH/CT, the fourth market, and LAST for exactly the
    # reason South FL is third: every row that bucketed MA local, Remote or
    # South FL before this leg existed still does, so adding it is purely
    # additive and no existing lane changes size.
    #
    # These rows were scored but unreachable.  score_features has weighted
    # geo.nearby since it was written, while geo_of had no such bucket, so
    # 14,297 corpus rows carried a proximity weight in a market triage could
    # not admit them to.  Providence and southern NH are commutable from the
    # example metro, so this is not a courtesy.
    #
    # Primary segment only, and `not is_remote`, both copied from the South FL
    # leg rather than re-derived: a multi-state enterprise req enumerating
    # Hartford among thirty cities is no more a Connecticut job than the
    # Scholastic/Elevance/DoorDash reqs were Miami ones.
    if not is_remote(r):
        near = ajb.nearby_of(loc.split(";")[0], state, country)
        if near:
            return "Nearby", _basis(country, state, loc, "state")
    # LOCATION IS ONLY THE COUNTRY, added 2026-11-10 as
    # weak-basis Remote.  "United States" / "USA" / "US" with no state, no
    # city and no remote flag had no branch at all: 33,574 master rows, 2,084
    # of them target titles.  Many are remote-US reqs whose ATS only exports
    # the country; some are on-site somewhere unstated.  So they come in as
    # Remote with an INFERRED basis -- basis_weak=1 in triage, sorted behind
    # every row with real US evidence -- and an explicit On-site/Hybrid label
    # keeps a row out, since that one does say it is not remote.
    #
    # The test is "every ;-segment IS a US country name", not "names no
    # place": location_names_place() is also False for anything containing
    # "remote", and the first cut of this leg used it -- which swallowed every
    # unproven "Remote" row (worldwide reqs the company-evidence second chance
    # had correctly refused) and grew US remote by ~44k overnight.
    if not STRICT and not is_remote(r) and _country_only(loc) \
            and r[IDX["work_mode"]] not in ("On-site", "Hybrid") \
            and ajb.us_or_blank_country(country) \
            and not (state or "").strip():
        return "Remote", "inferred-us-only-location"
    return None


def _country_only(loc):
    """True when every ';'-segment of `loc` is just a US country name."""
    parts = [p.strip().strip(" .,").replace(".", "")
             for p in (loc or "").lower().split(";")]
    parts = [p for p in parts if p]
    return bool(parts) and all(p in _US_ONLY_NODOT for p in parts)


def infer_candidate(r):
    """Is this row eligible for the inferred-US second chance?

    Only ever consulted for rows geo_of() already rejected, so "not MA" and
    "no hard US basis" are established by the time we get here.
    """
    if STRICT or WORLDWIDE:
        return False                      # nothing to infer: off, or already in
    if (r[IDX["country"]] or "").strip():
        return False                      # F5 (R23): a literally blank country only; "Worldwide"/"Remote" garbage does not open the company/USD chance
    if r[IDX["source"]] in GIG_SRC:
        return False
    return is_remote(r)


# Words a location may contain and still be US-plausible: they say "remote" or
# they say "US", and nothing else.  ANY other token disqualifies the row.
#
# This is an allowlist because the blocklist version of it failed.  Rejecting
# locations that name a foreign COUNTRY leaves every row whose location names a
# foreign city or region — "Gurugram", "Nairobi", "APAC", "EMEA", "3 Locations"
# — looking clean, because none of those strings is a country name.  Measured
# on the 2026-08-08 master, that let 4,029 rows in and the AI ones among them
# were almost all offshore.  An allowlist cannot fail that way: an unrecognised
# token is a reason to reject, not a gap in a list someone has to maintain.
_OK_TOK = {
    "remote", "remotely", "work", "from", "home", "wfh", "telecommute",
    "virtual", "virtually", "anywhere", "distributed", "based", "office",
    "fully", "full", "time", "100", "online", "job", "jobs", "position",
    "opportunity", "location", "flexible",
    "us", "usa", "u.s", "u.s.", "united", "states", "america", "american",
    "nationwide", "national", "domestic",
    # "Remote (North America)" / "Remote; North America", added 2026-11-10:
    # 673 rows/run, 84 of them target titles (hightouch Solutions Engineer,
    # Supabase Partner Solutions Architect - AI Builder).  A US resident is
    # eligible for a North-America-remote req.  Safe for the same reason the
    # state abbreviations are: the allowlist is CLOSED, so "North Macedonia"
    # still fails on `macedonia`, and "North Carolina" is consumed whole as a
    # phrase before tokenising.  "NOAM"/"NAMER" are the same region in sales-
    # territory shorthand ("Remote - NOAM").
    "north", "noam", "namer",
    # US time zones, US regions and plain connective phrasing, added
    # 2026-12-20 (geo-funnel F3): "US Only", "Remote in the US", "Remote - EST",
    # "Pacific Time Zone", "East Coast", "Remote Eligible, US", "Remote -
    # Northeast" all failed on one word.  Same closed-allowlist safety:
    # "Middle East" still fails on `middle`, "Asia Pacific" on `asia`, "Gold
    # Coast" on `gold`, "Central Europe" on `europe`.  "Central America" and
    # the two-word English regions "North East" / "North West" are phrases
    # every token of which passes, so _NON_US_PHRASE_RX refuses them before
    # tokenising (US postings write "Northeast").  Not added: "pt"/"et"
    # (Portugal/Ethiopia codes).
    "only", "eligible", "the", "within", "est", "cst", "pst", "mst", "edt",
    "cdt", "pdt", "mdt", "eastern", "central", "pacific", "mountain", "zone",
    "zones", "timezone", "timezones", "coast", "east", "west", "northeast",
    "northwest", "southeast", "southwest", "midwest",
}
_NON_US_PHRASE_RX = re.compile(r"\bcentral\s+america\b|\bnorth\s+(?:east|west)\b")
_TOK = re.compile(r"[a-z0-9\.]+")

# US STATES, added 2026-09-16.  The allowlist above says "remote" or "US" and
# nothing else, which rejected a large population that states a US PLACE and is
# therefore more certainly US than a bare "Remote" ever was: "New York, NY,
# USA", "North Carolina, USA", "Remote - Texas", "Washington, DC, USA".
# Measured on the 2026-09-16 master: 21,358 rows/run, of 268,555 blank-country
# remote candidates.
#
# PHRASES ARE MATCHED AND CONSUMED BEFORE TOKENISING, and that is not tidiness.
# The first version of this change simply added the state words to _OK_TOK, so
# "New Mexico" contributed a bare `mexico` token -- which then admitted 1,467
# rows located in MEXICO, plus "Georgia" the country and "North America".  That
# is exactly the failure the docstring above warns about, reintroduced through
# the back door.  Multi-word states are stripped as units first; `georgia` and
# `mexico` are then deliberately ABSENT from SINGLE, because bare they are
# countries and the state reading cannot be distinguished.
#
# The two-letter abbreviations are safe despite colliding with country codes
# (ca/Canada, de/Germany, in/India) because the allowlist is CLOSED: every
# token must pass, so "Toronto, CA" still fails on `toronto` and "Berlin, DE"
# on `berlin`.  An abbreviation can only admit a string whose every other token
# is already a remote-word or US-word.
_US_PHRASES = ("district of columbia", "puerto rico", "new hampshire",
               "new jersey", "new mexico", "new york", "north carolina",
               "north dakota", "rhode island", "south carolina",
               "south dakota", "west virginia")
_US_PHRASE_RX = re.compile("|".join(r"\b%s\b" % p for p in _US_PHRASES))
_US_SINGLE = {
    "alabama", "alaska", "arizona", "arkansas", "california", "colorado",
    "connecticut", "delaware", "florida", "hawaii", "idaho", "illinois",
    "indiana", "iowa", "kansas", "kentucky", "louisiana", "maine", "maryland",
    "massachusetts", "michigan", "minnesota", "mississippi", "missouri",
    "montana", "nebraska", "nevada", "ohio", "oklahoma", "oregon",
    "pennsylvania", "tennessee", "texas", "utah", "vermont", "virginia",
    "washington", "wisconsin", "wyoming",
}
_US_ABBR = {
    "al", "ak", "az", "ar", "ca", "co", "ct", "de", "fl", "ga", "hi", "id",
    "il", "in", "ia", "ks", "ky", "la", "me", "md", "ma", "mi", "mn", "ms",
    "mo", "mt", "ne", "nv", "nh", "nj", "nm", "ny", "nc", "nd", "oh", "ok",
    "or", "pa", "ri", "sc", "sd", "tn", "tx", "ut", "vt", "va", "wa", "wv",
    "wi", "wy", "dc", "pr",
}


def _segment_ok(seg):
    """One location segment: every token is a remote-word, US-word or US state."""
    raw = seg.strip().lower()
    if not _TOK.findall(raw) or _NON_US_PHRASE_RX.search(raw):
        return False
    rest = _US_PHRASE_RX.sub(" ", raw)
    return all(t in _OK_TOK or t in _US_SINGLE or t in _US_ABBR
               for t in _TOK.findall(rest))


def us_plausible_location(loc):
    """Does this location string say nothing that contradicts 'US remote'?

    Empty counts: the row simply did not state a place, and the company/USD
    evidence is what carries it.  "Remote", "Work From Home", "Remote (US)"
    and "US - Remote" all pass.  "Gurugram", "APAC", "Remote - Canada" and
    "3 Locations" do not, because they carry a token that is neither a
    remote-word nor a US-word.
    """
    low = loc.strip().lower()
    if not low:
        return True
    if ";" in low:
        # himalayas enumerates the countries it hires from, semicolon-joined.
        # Rejecting ANY semicolon was too blunt: "United States; Remote" alone
        # is 6,715 rows/run and every segment of it is already US-plausible.
        # Require all segments to pass instead -- "Canada; United States" still
        # fails, on `canada`, which is the case the rule was written for.
        parts = [p for p in low.split(";") if p.strip()]
        return bool(parts) and all(_segment_ok(p) for p in parts)
    return _segment_ok(low)


def sort_for_collapse(out):
    """Order classified rows (CTX + master row) so the copy the company|title
    collapse keeps comes first: a LIVE copy before a delisted one, then
    employer-direct before republisher, then bucket (MA before Remote ...),
    then a PROVEN us_basis before an inferred one, then newest seen_on, then
    newest posted.

    Liveness and directness ahead of the bucket (2026-12-20, geo-funnel F2).
    With the bucket first, a republisher's geo rewrite decided the survivor:
    careerjet/builtin relabel a remote job "Massachusetts", MA outranks
    Remote, so in 950 groups the is_agg=1 copy beat the employer's own Remote
    posting (Toast "Senior Engineering Manager": careerjet "Massachusetts"
    over getro "United States; Remote").  And delisted_on was never read, so
    3,135 groups kept a delisted survivor while a live twin existed.  The
    employer's copy is also the authoritative statement of where the job is.
    Newest is by seen_on (the date a fetcher last listed the copy) before
    posted: 2,603 survivors were last seen >14 days before a twin.

    Employer-direct before republisher, added 2026-11-10.  Sorting newest
    first alone let the republisher's copy win the company|title collapse:
    its `posted` is its own crawl date, 1-3 days fresher than the employer's,
    so in 18,295 groups a himalayas/jobgether/careerjet copy survived while the
    employer's own posting was still listed -- and that survivor is is_agg=1,
    which top50, fastapply and projects all exclude.  Same rule
    triage_load.copy_rank applies to the other feeds (ebba99f); is_republished
    is its one definition.

    Proven before inferred (2026-11-18, M4): within one bucket and one
    directness, a copy whose basis was read off the posting beats a fresher
    copy whose basis was inferred (employer town, tenant default, bare code,
    company/USD), so the survivor is not needlessly basis_weak."""
    from republisher import is_republished
    pi, ni = IDX["posted"] + len(CTX), IDX["seen_on"] + len(CTX)
    di = IDX["delisted_on"] + len(CTX)
    si, ai_, ji = (IDX["source"] + len(CTX), IDX["apply_url"] + len(CTX),
                   IDX["job_url"] + len(CTX))
    out.sort(key=lambda r: (r[ni] or "", r[pi] or ""), reverse=True)  # newest first
    out.sort(key=lambda r: (bool(r[di]),
                            is_republished(r[si] or "", r[ai_] or "", r[ji] or ""),
                            BUCKET_RANK[r[0]],
                            (r[1] or "").startswith("inferred")))
    return out


def collapse(out):
    """(survivors, n_collapsed).  One job reached by two sources is two
    job_keys but one job to look at.  company+title, not location: the Getro
    and ATS copies of a row disagree about where it is.  Pure: the caller
    runs sort_for_collapse first, so the survivor is the first copy of each
    key -- the live, employer-direct, MA-preferring, proven, newest one.  A
    blank company keys on job_key, so it never merges with anything.

    What the merge drops is kept on the survivor as the TAIL columns:
    n_reqs, alt_locations (distinct primary locations of the merged copies,
    survivor's excluded, <= 6), alt_job_keys (<= 10) and any_remote ("1" when
    any copy is remote).  A survivor whose basis is inferred borrows the
    strongest proven basis among its twins as "<basis> (via twin)" (never
    starts with "inferred", so basis_weak clears).  Per-group state exists
    only for groups that actually merged."""
    from remote_us_classify import BASIS_RANK
    n_ctx = len(CTX)
    ci, ti = IDX["company"] + n_ctx, IDX["title"] + n_ctx
    li, ji = IDX["location"] + n_ctx, IDX["job_key"] + n_ctx

    def primary(r):
        return (r[li] or "").split(";")[0].strip()

    seen, keep, n_dup = {}, [], 0
    groups = {}          # keep index -> [n, locs, keys, any_remote, best]
    for r in out:
        co = company_alias.canon_key(r[ci])
        # A blank company keys on the job (2026-12-20, F2): ("", title) merged
        # 686 careerjet rows from different employers into one survivor.
        # triage_load.ct_key refuses blank companies for the same reason.
        k = ((co, " ".join((r[ti] or "").split()).casefold()) if co
             else ("", "", r[ji]))
        at = seen.get(k)
        if at is None:
            seen[k] = len(keep)
            keep.append(r)
            continue
        n_dup += 1
        g = groups.get(at)
        if g is None:
            sv = keep[at]
            g = groups[at] = [1, [], [], is_remote(sv[n_ctx:]),
                              None, primary(sv)]
        g[0] += 1
        loc = primary(r)
        lk = loc.casefold()
        if (loc and lk != g[5].casefold() and len(g[1]) < ALT_LOC_CAP
                and all(lk != x.casefold() for x in g[1])):
            g[1].append(loc)
        if r[ji] and len(g[2]) < ALT_KEY_CAP:
            g[2].append(r[ji])
        if not g[3] and is_remote(r[n_ctx:]):
            g[3] = True
        bs = r[1] or ""
        if (bs and not bs.startswith("inferred")
                and r[0] == keep[at][0]):      # R5: same bucket only
            rank = BASIS_RANK.get(bs, 99)
            if g[4] is None or rank < g[4][0]:
                g[4] = (rank, bs)
    for i, r in enumerate(keep):
        g = groups.get(i)
        if g is None:
            r.extend(["1", "", "", "1" if is_remote(r[n_ctx:]) else ""])
            continue
        if (r[1] or "").startswith("inferred") and g[4]:
            r[1] = f"{g[4][1]} (via twin)"
        r.extend([str(g[0]), "; ".join(g[1]), " ".join(g[2]),
                  "1" if g[3] else ""])
    return keep, n_dup


def ai_of(r):
    """(band_label, ai_tier) or ("", "")."""
    title = r[IDX["title"]] or ""
    t = tier_of({"title": title, "skills": r[IDX["skills"]] or ""})
    if not t:
        return "", ""
    _, label = band_of(title, t[0])
    return label, t[0]


def startup_of(r, verdicts, co_all):
    """(tier, evidence) or ("", "") — startup_build.py:483-559 on a raw row."""
    src = r[IDX["source"]]
    if src in sbd.EXCL_SRC:
        return "", ""
    stage = (r[IDX["company_stage"]] or "").strip()
    hc = (r[IDX["company_size"]] or "").strip()
    if stage in sbd.LATE or hc == sbd.BIG_HC:
        return "", ""

    board_toks = [b.strip() for b in (r[IDX["boards"]] or "").split(";")
                  if b.strip() and ":" not in b]
    known = [b for b in board_toks if b in verdicts]
    mine = [b for b in known if verdicts[b] == "vc"]
    on_vc = bool(mine)
    if known and not mine:            # every known board is junk/ecosystem
        return "", ""

    tier = evidence = ""
    if stage in sbd.FUNDED and hc in sbd.FUNDED_HC:
        tier = "1 Funded"
        evidence = (f"{stage} · "
                    f"{'<=500' if hc in sbd.SMALL_HC else '501-1000'} staff")
    # "Pre Seed" is Getro's junk default, not a round — two corroborating
    # signals required before it counts as funded.
    elif stage == "Pre Seed" and hc in sbd.SMALL_HC and on_vc:
        tier = "1 Funded"
        evidence = f"Pre Seed · <=500 staff · VC board: {mine[0]}"
    elif on_vc and hc in sbd.SMALL_HC:
        tier = "2 VC-backed"
        evidence = f"VC board: {mine[0]}" + (
            f" (+{len(mine) - 1})" if len(mine) > 1 else "")
    elif on_vc and not hc:
        tier = "2 VC-backed"
        evidence = f"VC board: {mine[0]} · size unknown"
    elif src in sbd.ATS_DENSE and not stage and not hc:
        tier = "3 Startup ATS"
        evidence = f"{src} ATS only (startup-dense)"
    elif src in sbd.ATS_MIXED and not stage and not hc:
        tier = "4 SMB ATS"
        evidence = f"{src} ATS only (mixed SMB)"
    if not tier:
        return "", ""

    co = (r[IDX["company"]] or "").strip().lower()
    mid = sbd.HC_MID.get(hc)
    cap = min(sbd.BULK_MAX,
              max(sbd.BULK_FLOOR, sbd.BULK_PER_HEAD * mid)) if mid \
        else sbd.BULK_MAX
    if co_all.get(co, 0) > cap:
        return "", ""
    if sbd.JUNK_TITLE.search(r[IDX["title"]] or ""):
        return "", ""
    return tier, evidence


def main():
    csv.field_size_limit(10 ** 9)
    if not os.path.exists(MASTER):
        sys.exit(f"master missing: {MASTER}")

    verdicts = sb.load()
    if verdicts is None:
        print("WARNING: startup_boards.csv missing — Tier 2 (VC-backed) cannot "
              "be assigned. Run startup_boards.py first.", flush=True)
        verdicts = {}

    # ---- one disk pass: keep the geo matches, and count openings per company
    # across the WHOLE master (the bulk-poster cap needs the global figure, not
    # the figure within this slice).
    print(f"streaming {os.path.basename(MASTER)} "
          f"({os.path.getsize(MASTER) / 1e9:.2f} GB) ...", flush=True)
    hits, co_all = [], {}
    # Resolved AFTER the pass, not during it: the inferred-US test needs two
    # facts about the whole corpus (which companies prove they are US, which
    # country names the master treats as foreign) that are not known until the
    # last row is read.  Deferring the candidates keeps this a ONE disk pass —
    # the same trick co_all already uses for the bulk-poster cap.
    maybe, us_co = [], set()
    EG = geo_infer.EmployerGeo(is_remote)
    bare = geo_infer.BareSpool(EG)   # spooled to disk; see geo_infer
    # try/finally: an exception anywhere in the pass or the resolve must not
    # leave the spool (a temp dir of pickled rows, GBs on the full master) behind.
    try:
        total = cut = 0
        with open(MASTER, newline="", encoding="utf-8") as f:
            r = csv.reader(f)
            hdr_row = next(r)
            ncols = ajb.check_header(hdr_row, MASTER)
            ci, pi = IDX["company"], IDX["posted"]
            si, li, yi = IDX["state"], IDX["location"], IDX["country"]
            for row in r:
                if MAX_ROWS and total >= MAX_ROWS:
                    break
                total += 1
                # Against the HEADER's width, not the current schema's: a master
                # written before an optional column was appended is one short of
                # len(ajb.COLUMNS), and comparing to that would skip every row in
                # the file rather than none.
                if len(row) < ncols:
                    continue
                co = (row[ci] or "").strip().lower()
                if co:
                    co_all[co] = co_all.get(co, 0) + 1
                if not STRICT and co and us_basis(row[yi] or "", row[si] or "",
                                                  row[li] or "") in ("country", "state", "location"):
                    us_co.add(co)               # never worldwide-open / inferred (R23 F5)
                EG.observe(row)
                g = geo_of(row)
                if not g:
                    if infer_candidate(row):
                        maybe.append(row)
                    elif row[li] and not is_remote(row):
                        bare.add(row)
                    continue
                if POSTED_SINCE:
                    p = (row[pi] or "").strip()
                    if p and p < POSTED_SINCE:
                        cut += 1
                        continue
                hits.append((g, row))
                if total % 500_000 == 0:
                    print(f"  {total:,} rows, {len(hits):,} matched ...",
                          flush=True)

        # ---- employer-town / tenant-default state inference (geo_infer)
        n_state = 0
        for row, st, ibasis in bare.resolve():
            r2 = list(row)
            r2[IDX["state"]] = st
            g = geo_of(r2)
            if not g:
                continue
            if POSTED_SINCE:
                p = (r2[IDX["posted"]] or "").strip()
                if p and p < POSTED_SINCE:
                    cut += 1
                    continue
            hits.append(((g[0], ibasis), r2))
            n_state += 1
        print(f"  {n_state:,} state-inferred rows (employer town / tenant default) "
              f"of {bare.n_seen:,} bare-town candidates", flush=True)
    finally:
        bare.close()

    # ---- the inferred-US second chance (see INFERRED_BASIS)
    if maybe:
        added = n_city = 0
        for row in maybe:
            if EG.resolve_city(row):
                if POSTED_SINCE:
                    p = (row[IDX["posted"]] or "").strip()
                    if p and p < POSTED_SINCE:
                        cut += 1
                        continue
                hits.append((("Remote", "inferred (us city)"), row))
                n_city += 1
                continue
            if not us_plausible_location(row[IDX["location"]] or ""):
                continue
            co = (row[IDX["company"]] or "").strip().lower()
            if not (co in us_co
                    or (row[IDX["salary_currency"]] or "").upper() == "USD"):
                continue
            if POSTED_SINCE:
                p = (row[IDX["posted"]] or "").strip()
                if p and p < POSTED_SINCE:
                    cut += 1
                    continue
            hits.append((("Remote", INFERRED_BASIS), row))
            added += 1
        print(f"  {added:,} inferred-US rows admitted of {len(maybe):,} "
              f"blank-country remote candidates "
              f"({len(us_co):,} companies proven US); "
              f"{n_city:,} admitted by us-city gazetteer", flush=True)
    print(f"master {total:,} rows -> {len(hits):,} MA/US-remote/South-FL"
          + (f" ({cut:,} cut by --since {POSTED_SINCE})" if cut else ""),
          flush=True)

    # ---- classify
    out = []
    for (bucket, basis), row in hits:
        st, ev = startup_of(row, verdicts, co_all)
        band, atier = ai_of(row)
        out.append([bucket, basis, st, ev, band, atier] + row)

    n_dup = 0
    sort_for_collapse(out)
    if DEDUPE:
        out, n_dup = collapse(out)
    else:
        for r in out:
            r.extend(["1", "", "", "1" if is_remote(r[len(CTX):]) else ""])

    n_ma = sum(1 for r in out if r[0] == "MA local")
    n_sfl = sum(1 for r in out if r[0] == "South FL")
    n_rem = len(out) - n_ma - n_sfl
    n_start = sum(1 for r in out if r[2])
    n_ai = sum(1 for r in out if r[4])
    n_both = sum(1 for r in out if r[2] and r[4])
    print(f"  {len(out):,} rows ({n_ma:,} MA, {n_rem:,} US remote, "
          f"{n_sfl:,} South FL"
          + (f"; {n_dup:,} duplicate company+title collapsed" if n_dup else "")
          + ")", flush=True)
    print(f"  {n_start:,} startup-tiered | {n_ai:,} AI roles | "
          f"{n_both:,} both", flush=True)

    # ---- CSV
    out_csv = os.path.join(OUT_DIR or BASE, f"MA_US_Remote_{SNAP}.csv")
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(COLUMNS)
        w.writerows(out)
    print(f"wrote {out_csv}", flush=True)
    if NO_XLSX:
        return

    # ---- workbook
    wb = Workbook(write_only=True)
    bold = Font(bold=True)
    green = PatternFill(start_color="C6EFCE", end_color="C6EFCE",
                        fill_type="solid")
    last = get_column_letter(len(COLUMNS))
    cap = ajb.XLSX_CAP
    chunks = [out[i:i + cap] for i in range(0, len(out), cap)] or [[]]
    for n, chunk in enumerate(chunks, 1):
        ws = wb.create_sheet("Jobs" if n == 1 else f"Jobs {n}")
        for j, wd in enumerate(WIDTHS, 1):
            ws.column_dimensions[get_column_letter(j)].width = wd
        ws.freeze_panes = f"{get_column_letter(len(CTX) + 1)}2"
        ws.auto_filter.ref = f"A1:{last}{len(chunk) + 1}"
        # green = startup AND AI, the intersection worth looking at first
        ws.conditional_formatting.add(
            f"A2:{last}{len(chunk) + 1}",
            FormulaRule(formula=['AND($C2<>"",$E2<>"")'], fill=green,
                        stopIfTrue=False))
        ws.append(ajb.hdr(ws, COLUMNS, bold))
        for row in chunk:
            ws.append([ajb.safe(v) for v in row])
    if len(chunks) > 1:
        print(f"split across {len(chunks)} tabs (Excel row cap)", flush=True)

    ws = wb.create_sheet("Summary")
    ws.column_dimensions["A"].width = 46
    ws.column_dimensions["B"].width = 16

    def sec(title, pairs, limit=None):
        ws.append([])
        c = WriteOnlyCell(ws, value=title)
        c.font = bold
        ws.append([c])
        for k, v in sorted(pairs.items(), key=lambda kv: -kv[1])[:limit] \
                if limit else sorted(pairs.items(), key=lambda kv: -kv[1]):
            ws.append([ajb.safe(k), v])

    def tally(fn):
        d = {}
        for r in out:
            k = fn(r) or "(none)"
            d[k] = d.get(k, 0) + 1
        return d

    c = WriteOnlyCell(ws, value="MASSACHUSETTS + US REMOTE — every job in the "
                                "master")
    c.font = bold
    ws.append([c])
    ws.append(["Snapshot (UTC)", SNAP])
    ws.append(["Master rows scanned", total])
    ws.append(["Rows on this sheet", len(out)])
    ws.append(["  MA (on-site, hybrid or remote-in-MA)", n_ma])
    ws.append(["  US remote (outside MA)", n_rem])
    ws.append(["  South FL (on-site or hybrid)", n_sfl])
    ws.append(["  duplicate company+title collapsed", n_dup])
    ws.append([])
    ws.append(["Startup-tiered rows", n_start])
    ws.append(["AI roles", n_ai])
    ws.append(["Both (highlighted green)", n_both])
    ws.append([])
    c = WriteOnlyCell(ws, value="How to read the columns")
    c.font = bold
    ws.append([c])
    ws.append(["bucket", "MA local = physically in Massachusetts (on-site, "
                         "hybrid, or remote-in-MA). Remote = remote and "
                         "US-eligible. South FL = physically in the Miami / "
                         "Fort Lauderdale / Palm Beach metro, on-site or "
                         "hybrid only — a remote job that happens to name a "
                         "South FL city stays in Remote."])
    ws.append(["us_basis", "which signal proved US eligibility: country, "
                           "state, location wording, or worldwide-open."])
    ws.append(["startup_tier", "blank = no startup evidence, NOT 'not a "
                               "startup'. Tiers 1-2 rest on a funding round "
                               "or a VC-portfolio board. Tiers 3-4 are "
                               "inferred from which ATS the company uses and "
                               "carry no per-company data — treat them as a "
                               "prior, not a fact."])
    ws.append(["ai_band", "1 is strongest: Claude/agentic/FDE, then AI "
                          "engineer/LLM/GenAI, then other core AI, then "
                          "AI-ML adjacent, then AI tooling in skills only."])
    ws.append(["Aggregator caveat",
               "rows from aggregators (himalayas, careerjet, jobgether, "
               "workday and the rest of startup_build.EXCL_SRC) can never "
               "carry a startup tier — they publish no company stage, "
               "headcount or board. They still appear here as jobs."])

    sec("By bucket", {"MA local": n_ma, "Remote": n_rem, "South FL": n_sfl,
                      "Nearby": sum(1 for r in out if r[0] == "Nearby")})
    sec("By startup tier", tally(lambda r: r[2] or "(no startup evidence)"))
    sec("By AI band", tally(lambda r: r[4] or "(not an AI role)"))
    sec("By us_basis", tally(lambda r: r[1]))
    sec("By work mode", tally(lambda r: r[IDX["work_mode"] + len(CTX)]))
    sec("By source", tally(lambda r: r[IDX["source"] + len(CTX)]))
    sec("By posted date (top 40)",
        tally(lambda r: r[IDX["posted"] + len(CTX)]), 40)
    sec("Top 60 companies", tally(lambda r: r[IDX["company"] + len(CTX)]), 60)

    out_xlsx = os.path.join(OUT_DIR or BASE, f"MA_US_Remote_{SNAP}.xlsx")
    wb.save(out_xlsx)
    print(f"wrote {out_xlsx} ({os.path.getsize(out_xlsx) / 1e6:.0f} MB)",
          flush=True)


if __name__ == "__main__":
    main()
