#!/usr/bin/env python3
"""
slug_universe.py — the employers we know about but reach through no ATS board.

  python3 slug_universe.py [--force]

ONE streaming pass over all_jobs_master.csv (~5 min, 5.8M rows) produces the
two inputs the slug layer needs, cached until the master changes:

  slug_guess_universe.csv     employers with NO ATS url anywhere in their rows
                              and at least one US-evidenced row, busiest first.
                              slug_guess.py probes their names on other ATSes;
                              vendor_dir_discover.py uses them as keywords.
  vendor_dir_keywords_cache.json    the commonest title words across US rows, the
                              broad keyword plan for the SmartRecruiters
                              directory (which has no working paginator).

MEASURED 2026-09-16: 53,612 of 134,515 employers (459k rows) carry no ATS url;
10,669 of them have >=5 rows.  The biggest groups come from careerjet 11k,
torre 8.6k, arbeitsagentur 8k -- which is why the US filter matters: the user
chose "US-leaning only" for this universe.

US EVIDENCE IS CONSERVATIVE ON PURPOSE.  `country` is blank on ~53% of master
rows, and ma_remote_build.us_plausible_location() treats an EMPTY location as
plausible, so "blank country + plausible location" would admit most of
arbeitsagentur.  A row counts as US only when its country says so, or its
state is a US state code, or its location names a US state / "United States".

"NO ATS URL" means no apply_url/job_url on any host in ATS_HOST_RX and no row
from a source in PIPE_SOURCES.  It is a wide net on purpose: an employer whose rows already point at ANY ATS is
reached (or reachable) through that family's own discovery, so guessing its
name elsewhere is wasted probes.
"""
import argparse
import collections
import csv
import json
import os
import re
import sys
import time

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)

from candidates_common import csv_lock  # noqa: E402

MASTER = os.path.join(BASE, "all_jobs_master.csv")
UNIVERSE_CSV = os.path.join(BASE, "slug_guess_universe.csv")
KEYWORDS_JSON = os.path.join(BASE, "vendor_dir_keywords_cache.json")
STATE_JSON = os.path.join(BASE, "slug_universe_state.json")

UNIVERSE_COLS = ["key", "company", "rows", "us_rows", "top_source",
                 "sources"]
N_TITLE_WORDS = 2000

ATS_HOST_RX = re.compile(
    r"greenhouse\.io|lever\.co|ashbyhq\.com|bamboohr\.com|breezy\.hr|"
    r"applytojob\.com|jazzhr|personio\.(?:de|com)|recruitee\.com|"
    r"rippling(?:-ats)?\.com|smartrecruiters\.com|teamtailor\.com|"
    r"workable\.com|myworkday(?:jobs|site)\.com|icims\.com|"
    r"oraclecloud\.com|taleo\.net|eightfold\.ai|dover\.com|"
    r"ycombinator\.com|pinpointhq|comeet|jobvite|\bgem\.com|\bjoin\.com|"
    r"keka\.com|manatal|careers-page\.com|dayforce|ultipro|\bukg\.|"
    r"paylocity|paycom|adp\.com|zohorecruit|welcometothejungle|phenom|"
    r"radancy|successfactors|notion\.site|hibob|trakstar|paycor|"
    r"applicantpro|isolvedhire|jobscore|freshteam|homerun\.co|polymer\.co|"
    r"wellfound|getro\.com|avature|csod\.com|governmentjobs|schooljobs",
    re.I)

# Master `source` values that ARE an ATS pipe.  An employer with a row from
# one of these is reached already, even when the row's url is on the
# employer's own domain -- phenom, radancy and teamtailor all serve custom
# careers hosts, so the url test alone admitted Aerotek (phenom) and
# CommonSpirit (radancy) as "unreached" on the first build.
PIPE_SOURCES = {
    "greenhouse", "lever", "ashby", "rippling", "personio", "dover", "yc",
    "notion", "bullhorn", "smartrecruiters", "recruitee", "breezy",
    "bamboohr", "workable", "workable-dir", "workable-feed", "jazzhr",
    "teamtailor", "phenom",
    "workday", "adp", "paycom", "icims", "oracle", "successfactors",
    "eightfold", "comeet", "jobvite", "gem", "pinpoint", "keka", "join",
    "taleo", "wttj", "paylocity", "zohorecruit", "ukg", "manatal",
    "dayforce", "neogov", "radancy", "cornerstone", "rippling-tenant",
}

US_COUNTRY = {"us", "usa", "u.s.", "u.s.a.", "united states",
              "united states of america"}
US_STATES = {
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "DC", "FL", "GA", "HI",
    "ID", "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD", "MA", "MI", "MN",
    "MS", "MO", "MT", "NE", "NV", "NH", "NJ", "NM", "NY", "NC", "ND", "OH",
    "OK", "OR", "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT", "VA", "WA",
    "WV", "WI", "WY", "PR"}
US_STATE_NAMES = (
    "alabama|alaska|arizona|arkansas|california|colorado|connecticut|"
    "delaware|florida|georgia|hawaii|idaho|illinois|indiana|iowa|kansas|"
    "kentucky|louisiana|maine|maryland|massachusetts|michigan|minnesota|"
    "mississippi|missouri|montana|nebraska|nevada|new hampshire|new jersey|"
    "new mexico|new york|north carolina|north dakota|ohio|oklahoma|oregon|"
    "pennsylvania|rhode island|south carolina|south dakota|tennessee|texas|"
    "utah|vermont|virginia|washington|west virginia|wisconsin|wyoming")
# "Austin, TX" / "Remote - US" / "United States" / "Boston, Massachusetts".
# The two-letter form must follow a comma so "Paris, FR"-style codes that
# happen to collide (DE, IN, CA, PA ...) are only read as US after a comma
# AND with no other country word -- see us_row().
_US_LOC = re.compile(
    r"\b(?:united states|usa|u\.s\.a?\.?)\b|,\s*(?:%s)\b|\b(?:%s)\b"
    % ("|".join(sorted(US_STATES)), US_STATE_NAMES), re.I)
_US_REMOTE = re.compile(r"\bremote\b[^a-z]{0,4}\b(?:us|usa)\b", re.I)
_FOREIGN = re.compile(
    r"\b(?:canada|germany|deutschland|india|france|united kingdom|uk|"
    r"england|london|ireland|spain|italy|poland|netherlands|australia|"
    r"brazil|mexico|philippines|singapore|japan|china|israel|sweden|"
    r"switzerland|austria|portugal|romania|ukraine|nigeria|kenya|"
    r"south africa|pakistan|argentina|colombia|chile|"
    # Foreign cities that arrive as "City, XX" where XX is also a US state
    # code.  Measured 2026-09-16 on blank-country rows: DE/IN/ID are ~95% US
    # (Wilmington, Indianapolis, Boise) but leak Munich, Bangalore, Jakarta.
    r"munich|m\u00fcnchen|berlin|hamburg|frankfurt|cologne|stuttgart|"
    r"d\u00fcsseldorf|dusseldorf|itzehoe|bangalore|bengaluru|chennai|"
    r"hyderabad|mumbai|pune|delhi|gurgaon|gurugram|noida|kolkata|jakarta|"
    r"toronto|vancouver|montreal|calgary|ottawa|paris|madrid|barcelona|"
    r"milan|rome|amsterdam|dublin|warsaw|krakow|prague|vienna|zurich|"
    r"lisbon|stockholm|copenhagen|oslo|helsinki|dubai|manila|sydney|"
    r"melbourne|tel aviv|s\u00e3o paulo|sao paulo|buenos aires|bogota|lima)\b",
    re.I)
# Only the first word of a title-word histogram entry is kept if it is
# alphabetic and longer than 2 characters, and not one of these.
_STOP = set("""and the for with of in at to a an or by on from as is are be
senior junior sr jr lead principal staff ii iii iv i remote hybrid onsite
time full part new job jobs position role team hiring opportunity""".split())
_WORD = re.compile(r"(?<![a-z0-9#])[a-z]{3,}(?![a-z0-9#])")


def norm_key(name):
    """Casefolded, whitespace-collapsed -- triage_load.norm_co's contract.

    Inlined, not imported: triage_load pulls date_basis, and this module is
    imported by long-running network scripts that should not pay for it.
    """
    return re.sub(r"\s+", " ", (name or "").strip()).casefold()


def us_row(country, state, location):
    c = (country or "").strip().lower()
    if c:
        return c in US_COUNTRY
    if (state or "").strip().upper() in US_STATES and \
            not _FOREIGN.search(location or ""):
        return True
    loc = location or ""
    if not loc or _FOREIGN.search(loc):
        return False
    return bool(_US_LOC.search(loc) or _US_REMOTE.search(loc))


def _master_sig():
    st = os.stat(MASTER)
    return "%d:%d" % (int(st.st_mtime), st.st_size)


def _load_state():
    try:
        with open(STATE_JSON, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def fresh():
    """True when both caches exist and were built from the current master."""
    if not (os.path.exists(UNIVERSE_CSV) and os.path.exists(KEYWORDS_JSON)):
        return False
    try:
        return _load_state().get("master_sig") == _master_sig()
    except OSError:
        return True          # no master to compare against: keep the cache


def build(force=False, quiet=False):
    # run_all starts slug_guess and vendor_dir_discover together, and both
    # call build() the first time after a master rebuild.  Unlocked, they
    # shared one .tmp path and the loser's os.replace raised
    # FileNotFoundError (2026-09-18: vendor_dir_discover died on it).  The
    # lock serialises the rebuild; the waiter re-checks fresh() and reuses
    # what the winner wrote.
    if not force and fresh():
        if not quiet:
            print("slug_universe: cache is current", flush=True)
        return
    with csv_lock(UNIVERSE_CSV):
        if not force and fresh():
            if not quiet:
                print("slug_universe: cache is current", flush=True)
            return
        _build(quiet)


def _build(quiet):
    t0 = time.time()
    csv.field_size_limit(10 ** 9)
    rows = collections.Counter()
    us_rows = collections.Counter()
    has_ats = set()
    spell = {}
    srcs = collections.defaultdict(collections.Counter)
    words = collections.Counter()
    n = 0
    with open(MASTER, newline="", encoding="utf-8", errors="replace") as f:
        rd = csv.reader(f)
        h = next(rd)
        ic, it, ia, ij = (h.index("company"), h.index("title"),
                          h.index("apply_url"), h.index("job_url"))
        icn, ist, il, isrc = (h.index("country"), h.index("state"),
                              h.index("location"), h.index("source"))
        width = max(ic, it, ia, ij, icn, ist, il, isrc)
        for r in rd:
            n += 1
            if len(r) <= width:
                continue
            k = norm_key(r[ic])
            if not k:
                continue
            rows[k] += 1
            if k not in spell:
                spell[k] = r[ic].strip()
            if (r[isrc] in PIPE_SOURCES or ATS_HOST_RX.search(r[ia])
                    or ATS_HOST_RX.search(r[ij])):
                has_ats.add(k)
            else:
                srcs[k][r[isrc]] += 1
            if us_row(r[icn], r[ist], r[il]):
                us_rows[k] += 1
                for w in set(_WORD.findall(r[it].lower())):
                    if w not in _STOP:
                        words[w] += 1
            if not quiet and n % 1_000_000 == 0:
                print("  slug_universe: %dM rows, %.0fs"
                      % (n // 1_000_000, time.time() - t0), flush=True)

    out = []
    for k, c in rows.items():
        if k in has_ats or not us_rows[k]:
            continue
        s = srcs[k]
        out.append({"key": k, "company": spell[k], "rows": c,
                    "us_rows": us_rows[k],
                    "top_source": s.most_common(1)[0][0] if s else "",
                    "sources": "|".join(sorted(s))})
    out.sort(key=lambda d: (-d["rows"], d["key"]))
    tmp = UNIVERSE_CSV + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=UNIVERSE_COLS)
        w.writeheader()
        w.writerows(out)
    os.replace(tmp, UNIVERSE_CSV)

    kw = {"titles": [w for w, _ in words.most_common(N_TITLE_WORDS)],
          "built": time.strftime("%Y-%m-%d")}
    tmp = KEYWORDS_JSON + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(kw, f)
    os.replace(tmp, KEYWORDS_JSON)

    st = {"master_sig": _master_sig(), "rows": n, "employers": len(rows),
          "no_ats": sum(1 for k in rows if k not in has_ats),
          "universe": len(out), "built": time.strftime("%Y-%m-%d %H:%M")}
    tmp = STATE_JSON + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f)
    os.replace(tmp, STATE_JSON)
    if not quiet:
        print("slug_universe: %d rows, %d employers, %d with no ATS url, "
              "%d US-leaning -> %s (%.0fs)"
              % (n, st["employers"], st["no_ats"], len(out),
                 os.path.basename(UNIVERSE_CSV), time.time() - t0),
              flush=True)


def load_universe(min_rows=1):
    """[dict] busiest first.  Builds the cache first if it is stale."""
    build(quiet=True)
    with open(UNIVERSE_CSV, newline="", encoding="utf-8") as f:
        return [r for r in csv.DictReader(f)
                if int(r.get("rows") or 0) >= min_rows]


def load_title_words():
    build(quiet=True)
    with open(KEYWORDS_JSON, encoding="utf-8") as f:
        return json.load(f).get("titles") or []


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--force", action="store_true",
                    help="rebuild even if the cache matches the master")
    a = ap.parse_args()
    build(force=a.force)
    return 0


if __name__ == "__main__":
    sys.exit(main())
