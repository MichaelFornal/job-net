#!/usr/bin/env python3
"""
workable_feed_fetch.py — Workable's public job-board syndication feed.

  python3 workable_feed_fetch.py                         # download + parse
  WORKABLE_FEED_FILE=f.xml.gz python3 workable_feed_fetch.py  # a local copy
  SMOKE=2000 python3 workable_feed_fetch.py      # 2,000 <job>s, smoke_* files

WHAT IT READS
-------------
GET www.workable.com/boards/workable.xml is the Indeed-style XML feed Workable
publishes for the job boards it syndicates to.  One request, ~145 MB gzipped
(~860 MB raw), ~45 s.  Measured 2026-10-23: 169,430 <job> elements = 108,018
unique postings (a multi-location req repeats once per location, up to 6x)
from 5,417 employers, worldwide (71,283 US elements).  Last-Modified moves
during the day, so it is regenerated, not a dump.  www.workable.com/robots.txt
does not disallow /boards/.

It is NOT on the host that rate-limits.  apply.workable.com (the widget API
ats-workable uses) carries a durable per-IP penalty, and jobs.workable.com/api
(workable_dir_fetch.py) allows ~400 requests a day.  This is one request.

Each element carries title, date, referencenumber (the posting's shortcode),
url (apply.workable.com/j/{shortcode} -- no account slug), company, website,
city, state, country (ISO2), remote, jobtype, category, experience, education
and the full description.

IT IS A SUBSET, NOT THE UNIVERSE
--------------------------------
Employers choose which postings syndicate. Only 45-63% of the rows ats-workable
holds (by shortcode, per freshness bucket) appear here, so this complements the
board chain and cannot replace it. What it adds: 54,149 postings the board
chain did not hold (25,525 US, 3,942 US-remote, 555 MA) -- 36,969 of them from
employers the board chain already knows, which is the board chain being stale,
and 17,180 from 1,611 employers it has never seen.

DATES
-----
`date` IS an employer date.  Against ats-workable's published_on for the same
shortcode: 46,664 identical vs 7,220 different.  Within a multi-location
posting the elements carry different dates; the EARLIEST matches published_on
9,678 of 10,374 times (the latest only 7,589), so the earliest is kept.
date_basis.py files `workable-feed` under EMPLOYER.

DEDUPE
------
all_jobs_build.canon_key keys apply.workable.com/{slug}/j/{code} as
("workable", slug, code), so a feed row only collapses onto the board chain's
row if it carries the SAME slug.  The feed has none, so it is looked up in
contract_norm/ats_all_workable.jsonl: by shortcode first (exact), then by a
company name that maps to exactly ONE slug there.  Anything else keeps the
feed's own /j/{code} URL, which canon_key keys as ("workable", "j", code).

DIRTY LIST
----------
A feed posting whose employer resolves to a known slug but whose shortcode the
board chain does not hold means that board is stale.  workable_feed_dirty.json
({slug: postings missing}) is read by ats_fetch via ATS_DIRTY, which promotes
those boards to the head of the hot tier -- refresh targeting for zero extra
requests against apply.workable.com.

GUARDS
------
The new generation is written to .part and os.replace'd in.  A non-200, a
truncated/unparseable XML, or fewer unique postings than MIN_KEEP x the last
generation keeps the previous file and exits 1.  304 (If-Modified-Since) is a
clean no-op.

env:
  WORKABLE_FEED_FILE      parse this local .xml / .xml.gz, no download
  WORKABLE_FEED_MIN_KEEP  shrink floor vs the last generation (default 0.70)
  SMOKE                   stop after N <job> elements; smoke_* files only
"""
import collections
import csv
import gzip
import json
import os
import sys
import time
from email.utils import parsedate_to_datetime

import defusedxml.ElementTree as ET  # hardened against entity expansion
import requests
from defusedxml import DefusedXmlException

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)

import contract_common as cc  # noqa: E402
import jd_capture  # noqa: E402

SMOKE = int(os.environ.get("SMOKE") or 0)
PFX = "smoke_" if SMOKE else ""
FEED_URL = "https://www.workable.com/boards/workable.xml"
LOCAL = os.environ.get("WORKABLE_FEED_FILE") or ""
OUT = os.path.join(cc.NORM_DIR, PFX + "workable_feed.jsonl")
PART = OUT + ".part"
RAW = os.path.join(BASE, PFX + "workable_feed.xml.gz")
STATE_JSON = os.path.join(BASE, PFX + "workable_feed_state.json")
DIRTY_JSON = os.path.join(BASE, PFX + "workable_feed_dirty.json")
COMPANIES_CSV = os.path.join(BASE, PFX + "workable_feed_companies.csv")
BOARD_SRC = os.path.join(cc.NORM_DIR, "ats_all_workable.jsonl")
MIN_KEEP = float(os.environ.get("WORKABLE_FEED_MIN_KEEP") or 0.70)
# A real generation is ~108k postings; anything this small is a broken feed,
# whatever the previous count says (it also covers a first run with no prev).
MIN_ROWS = 10000
MAX_PLACES = 5
COMPANY_COLS = ["company", "website", "slug", "n_jobs", "n_us_jobs"]

US_STATE = {
    "AL": "Alabama", "AK": "Alaska", "AZ": "Arizona", "AR": "Arkansas",
    "CA": "California", "CO": "Colorado", "CT": "Connecticut",
    "DE": "Delaware", "DC": "District of Columbia", "FL": "Florida",
    "GA": "Georgia", "HI": "Hawaii", "ID": "Idaho", "IL": "Illinois",
    "IN": "Indiana", "IA": "Iowa", "KS": "Kansas", "KY": "Kentucky",
    "LA": "Louisiana", "ME": "Maine", "MD": "Maryland",
    "MA": "Massachusetts", "MI": "Michigan", "MN": "Minnesota",
    "MS": "Mississippi", "MO": "Missouri", "MT": "Montana",
    "NE": "Nebraska", "NV": "Nevada", "NH": "New Hampshire",
    "NJ": "New Jersey", "NM": "New Mexico", "NY": "New York",
    "NC": "North Carolina", "ND": "North Dakota", "OH": "Ohio",
    "OK": "Oklahoma", "OR": "Oregon", "PA": "Pennsylvania",
    "RI": "Rhode Island", "SC": "South Carolina", "SD": "South Dakota",
    "TN": "Tennessee", "TX": "Texas", "UT": "Utah", "VT": "Vermont",
    "VA": "Virginia", "WA": "Washington", "WV": "West Virginia",
    "WI": "Wisconsin", "WY": "Wyoming", "PR": "Puerto Rico",
    "GU": "Guam", "VI": "U.S. Virgin Islands", "AS": "American Samoa",
}

# ISO2 -> the country name ats-workable writes for the same postings, read off
# 2026-10-23's single-country shortcodes present in both (167 codes), plus ISO
# short names for the 35 the overlap never showed.  The board chain's spelling
# wins over ISO's on purpose ("South Korea", "Russia"): rows from the two
# sources have to group together.
COUNTRY = {
    "AD": "Andorra", "AE": "United Arab Emirates", "AF": "Afghanistan",
    "AI": "Anguilla", "AL": "Albania", "AM": "Armenia", "AO": "Angola",
    "AR": "Argentina", "AS": "American Samoa", "AT": "Austria",
    "AU": "Australia", "AW": "Aruba", "AZ": "Azerbaijan",
    "BA": "Bosnia and Herzegovina", "BB": "Barbados", "BD": "Bangladesh",
    "BE": "Belgium", "BF": "Burkina Faso", "BG": "Bulgaria", "BH": "Bahrain",
    "BI": "Burundi", "BJ": "Benin", "BL": "Saint Barthélemy", "BM": "Bermuda",
    "BN": "Brunei Darussalam", "BO": "Bolivia, Plurinational State of",
    "BQ": "Bonaire, Sint Eustatius and Saba", "BR": "Brazil", "BS": "Bahamas",
    "BT": "Bhutan", "BW": "Botswana", "BY": "Belarus", "BZ": "Belize",
    "CA": "Canada", "CD": "Congo, The Democratic Republic of the",
    "CF": "Central African Republic", "CG": "Congo", "CH": "Switzerland",
    "CI": "Côte d'Ivoire", "CL": "Chile", "CM": "Cameroon", "CN": "China",
    "CO": "Colombia", "CR": "Costa Rica", "CU": "Cuba", "CV": "Cabo Verde",
    "CW": "Curaçao", "CY": "Cyprus", "CZ": "Czechia", "DE": "Germany",
    "DJ": "Djibouti", "DK": "Denmark", "DO": "Dominican Republic",
    "DZ": "Algeria", "EC": "Ecuador", "EE": "Estonia", "EG": "Egypt",
    "ES": "Spain", "ET": "Ethiopia", "FI": "Finland", "FJ": "Fiji",
    "FR": "France", "GA": "Gabon", "GB": "United Kingdom", "GE": "Georgia",
    "GF": "French Guiana", "GG": "Guernsey", "GH": "Ghana", "GI": "Gibraltar",
    "GL": "Greenland", "GM": "Gambia", "GN": "Guinea", "GP": "Guadeloupe",
    "GQ": "Equatorial Guinea", "GR": "Greece", "GT": "Guatemala",
    "GU": "Guam", "GW": "Guinea-Bissau", "GY": "Guyana", "HK": "Hong Kong",
    "HN": "Honduras", "HR": "Croatia", "HT": "Haiti", "HU": "Hungary",
    "ID": "Indonesia", "IE": "Ireland", "IL": "Israel", "IM": "Isle of Man",
    "IN": "India", "IQ": "Iraq", "IR": "Iran, Islamic Republic of",
    "IS": "Iceland", "IT": "Italy", "JE": "Jersey", "JM": "Jamaica",
    "JO": "Jordan", "JP": "Japan", "KE": "Kenya", "KG": "Kyrgyzstan",
    "KH": "Cambodia", "KR": "South Korea", "KW": "Kuwait",
    "KY": "Cayman Islands", "KZ": "Kazakhstan",
    "LA": "Lao People's Democratic Republic", "LB": "Lebanon",
    "LC": "Saint Lucia", "LI": "Liechtenstein", "LK": "Sri Lanka",
    "LR": "Liberia", "LS": "Lesotho", "LT": "Lithuania", "LU": "Luxembourg",
    "LV": "Latvia", "LY": "Libya", "MA": "Morocco", "MC": "Monaco",
    "MD": "Moldova", "ME": "Montenegro", "MF": "Saint Martin (French part)",
    "MG": "Madagascar", "MK": "North Macedonia", "MM": "Myanmar",
    "MN": "Mongolia", "MO": "Macao", "MQ": "Martinique", "MR": "Mauritania",
    "MT": "Malta", "MU": "Mauritius", "MV": "Maldives", "MW": "Malawi",
    "MX": "Mexico", "MY": "Malaysia", "MZ": "Mozambique", "NA": "Namibia",
    "NF": "Norfolk Island", "NG": "Nigeria", "NI": "Nicaragua",
    "NL": "Netherlands", "NO": "Norway", "NP": "Nepal", "NZ": "New Zealand",
    "OM": "Oman", "PA": "Panama", "PE": "Peru", "PG": "Papua New Guinea",
    "PH": "Philippines", "PK": "Pakistan", "PL": "Poland",
    "PR": "Puerto Rico", "PS": "Palestine, State of", "PT": "Portugal",
    "PY": "Paraguay", "QA": "Qatar", "RE": "Réunion", "RO": "Romania",
    "RS": "Serbia", "RU": "Russia", "RW": "Rwanda", "SA": "Saudi Arabia",
    "SB": "Solomon Islands", "SC": "Seychelles", "SD": "Sudan",
    "SE": "Sweden", "SG": "Singapore", "SI": "Slovenia", "SK": "Slovakia",
    "SL": "Sierra Leone", "SM": "San Marino", "SN": "Senegal",
    "SO": "Somalia", "SR": "Suriname", "SS": "South Sudan",
    "ST": "Sao Tome and Principe", "SV": "El Salvador",
    "SX": "Sint Maarten (Dutch part)", "SY": "Syrian Arab Republic",
    "SZ": "Eswatini", "TD": "Chad", "TG": "Togo", "TH": "Thailand",
    "TJ": "Tajikistan", "TL": "Timor-Leste", "TM": "Turkmenistan",
    "TN": "Tunisia", "TR": "Turkey", "TT": "Trinidad and Tobago",
    "TW": "Taiwan", "TZ": "Tanzania, United Republic of", "UA": "Ukraine",
    "UG": "Uganda", "US": "United States", "UY": "Uruguay",
    "UZ": "Uzbekistan", "VA": "Holy See (Vatican City State)",
    "VE": "Venezuela, Bolivarian Republic of", "VI": "Virgin Islands, U.S.",
    "VN": "Vietnam", "XK": "Kosovo", "ZA": "South Africa", "ZM": "Zambia",
    "ZW": "Zimbabwe",
}


def norm_co(name):
    return " ".join((name or "").split()).casefold()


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


def _open(path):
    """The feed is cached gzipped; a plain .xml (or an un-gzipped answer) is
    read as-is.  Decided by magic bytes, not the file name."""
    with open(path, "rb") as f:
        magic = f.read(2)
    return gzip.open(path, "rb") if magic == b"\x1f\x8b" else open(path, "rb")


def _date(s):
    try:
        return parsedate_to_datetime(s).date().isoformat()
    except (TypeError, ValueError, IndexError):
        return ""


def board_index(path=None):
    """(shortcode -> (slug, apply_url), company -> {slugs}), ats-workable."""
    by_code, by_co = {}, collections.defaultdict(set)
    try:
        with open(path or BOARD_SRC, encoding="utf-8") as f:
            for ln in f:
                try:
                    r = json.loads(ln)
                except ValueError:
                    continue
                slug = r.get("board") or ""
                if not slug:
                    continue
                code = (r.get("job_id") or "").upper()
                if code:
                    by_code.setdefault(code, (slug, r.get("apply_url") or ""))
                co = norm_co(r.get("company"))
                if co:
                    by_co[co].add(slug)
    except OSError:
        pass
    return by_code, by_co


def resolve(code, company, by_code, by_co):
    """(slug or "", apply_url, how) for one posting.

    how: "code" -- the board chain holds this exact posting;
         "company" -- a known board, a posting it does not hold (stale board);
         "" -- an employer the board chain does not reach."""
    hit = by_code.get(code)
    if hit:
        slug, url = hit
        if "/j/" not in url:
            url = "https://apply.workable.com/%s/j/%s/" % (slug, code)
        return slug, url, "code"
    slugs = by_co.get(norm_co(company)) or ()
    if len(slugs) == 1:
        slug = next(iter(slugs))
        return slug, "https://apply.workable.com/%s/j/%s/" % (slug, code), \
            "company"
    return "", "https://apply.workable.com/j/%s" % code, ""


def _place(loc):
    city, state, ctry, _rem = loc
    if ctry == "US":
        state = US_STATE.get(state.upper(), state)
    return city, state, COUNTRY.get(ctry, ctry)


def _rank(loc):
    """Which location fills the structured columns: US-remote, then MA, then
    any US, then the first listed (min() keeps the first among equals)."""
    _city, state, ctry, rem = loc
    if ctry != "US":
        return 3
    if rem:
        return 0
    return 1 if US_STATE.get(state.upper(), state) == "Massachusetts" else 2


def norm_row(rec, board, url):
    city, state, country = _place(min(rec["locs"], key=_rank))
    remote = any(l[3] for l in rec["locs"])
    places = []
    for loc in rec["locs"]:
        p = ", ".join(x for x in _place(loc) if x)
        if p and p not in places:
            places.append(p)
    location = "; ".join(places[:MAX_PLACES])
    if len(places) > MAX_PLACES:
        location += "; +%d more" % (len(places) - MAX_PLACES)
    if not location and remote:
        location = "Remote"
    title = rec["title"]
    return cc.row(
        source="workable-feed", source_type="ats",
        company=rec["company"], title=title,
        employment_type=cc.classify_any(rec["jobtype"], title),
        work_mode=cc.work_mode(remote, text=location + " " + title),
        location=location, city=city, state=state, country=country,
        remote=remote, posted=rec["date"], apply_url=url,
        job_id=rec["code"], board=board,
        board_url=("https://apply.workable.com/%s/" % board
                   if board and not board.startswith("workable-feed:")
                   else ""))


def parse(path, by_code, by_co, limit=0):
    """{code: record}, one per shortcode, and the <job> element count.

    The description is handed to jd_capture on first sight and never held, so
    memory stays at ~108k small records instead of ~0.5 GB of HTML.
    """
    recs = {}
    n = 0
    with _open(path) as fh:
        ctx = ET.iterparse(fh, events=("start", "end"), forbid_dtd=True)
        _ev, root = next(ctx)
        for ev, el in ctx:
            if ev != "end" or el.tag != "job":
                continue
            n += 1
            d = {c.tag: (c.text or "").strip() for c in el}
            root.clear()
            code = (d.get("referencenumber") or "").upper()
            if not code:
                continue
            loc = (d.get("city") or "", d.get("state") or "",
                   d.get("country") or "", d.get("remote") == "true")
            date = _date(d.get("date"))
            r = recs.get(code)
            if r is None:
                slug, url, how = resolve(code, d.get("company"), by_code,
                                         by_co)
                board = slug or "workable-feed:" + norm_co(d.get("company"))
                recs[code] = {
                    "code": code, "title": d.get("title") or "",
                    "company": d.get("company") or "",
                    "website": d.get("website") or "",
                    "jobtype": d.get("jobtype") or "", "date": date,
                    "locs": [loc], "board": board, "url": url, "how": how}
                jd_capture.capture(
                    "workable-feed", board.lower(), code.lower(), url,
                    [d.get("description")],
                    meta={k: d[k] for k in ("category", "experience",
                                            "education") if d.get(k)} or None)
            else:
                if loc not in r["locs"]:
                    r["locs"].append(loc)
                if date and (not r["date"] or date < r["date"]):
                    r["date"] = date
            if limit and n >= limit:
                break
    return recs, n


def download(st):
    """(path, last_modified, err).  path None + err "304" = unchanged."""
    hdr = {"User-Agent": cc.UA, "Accept": "application/xml",
           "Accept-Encoding": "gzip"}
    if st.get("last_modified") and os.path.exists(OUT):
        hdr["If-Modified-Since"] = st["last_modified"]
    tmp = RAW + ".part"
    try:
        with requests.get(FEED_URL, headers=hdr, stream=True,
                          timeout=(30, 300)) as r:
            if r.status_code == 304:
                return None, "", "304"
            if r.status_code != 200:
                return None, "", "HTTP %d" % r.status_code
            with open(tmp, "wb") as f:
                # Raw, still-gzipped bytes: 145 MB on disk instead of 860.
                for chunk in r.raw.stream(1 << 20, decode_content=False):
                    f.write(chunk)
            return tmp, r.headers.get("Last-Modified") or "", ""
    except requests.RequestException as e:
        return None, "", type(e).__name__


def write_companies(recs):
    agg = {}
    for r in recs.values():
        k = norm_co(r["company"])
        e = agg.setdefault(k, {"company": r["company"],
                               "website": r["website"],
                               "slug": "" if r["board"].startswith(
                                   "workable-feed:") else r["board"],
                               "n_jobs": 0, "n_us_jobs": 0})
        e["n_jobs"] += 1
        e["n_us_jobs"] += any(l[2] == "US" for l in r["locs"])
    tmp = COMPANIES_CSV + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COMPANY_COLS)
        w.writeheader()
        for e in sorted(agg.values(), key=lambda e: (-e["n_us_jobs"],
                                                    e["company"])):
            w.writerow(e)
    os.replace(tmp, COMPANIES_CSV)


def main():
    t0 = time.time()
    st = load_json(STATE_JSON, {})
    if LOCAL:
        src, lm, err = LOCAL, "", ""
    else:
        src, lm, err = download(st)
        if err == "304":
            print("workable_feed_fetch: feed unchanged since %s -- nothing to "
                  "do" % st.get("last_modified"), flush=True)
            return 0
        if err:
            print("workable_feed_fetch: download failed (%s); keeping %s"
                  % (err, os.path.basename(OUT)), flush=True)
            return 1
    print("workable_feed_fetch: parsing %s (%.0f MB)%s"
          % (os.path.basename(src), os.path.getsize(src) / 1e6,
             " [SMOKE %d]" % SMOKE if SMOKE else ""), flush=True)

    def discard():
        # A rejected download is not kept: it is 145 MB and the next run
        # fetches a fresh one anyway.
        if src != LOCAL and os.path.exists(src):
            os.remove(src)

    by_code, by_co = board_index()
    try:
        recs, n_el = parse(src, by_code, by_co, limit=SMOKE)
    except (ET.ParseError, DefusedXmlException, OSError, EOFError) as e:
        print("workable_feed_fetch: feed unparseable (%s: %s); keeping %s"
              % (type(e).__name__, e, os.path.basename(OUT)), flush=True)
        discard()
        return 1
    finally:
        jd_capture.flush()

    prev = int(st.get("rows_last") or 0)
    if not SMOKE:
        floor = max(MIN_ROWS, int(MIN_KEEP * prev))
        if len(recs) < floor:
            print("REFUSED: %d unique postings < floor %d (last generation "
                  "%d); keeping %s" % (len(recs), floor, prev,
                                       os.path.basename(OUT)), flush=True)
            discard()
            return 1

    how = collections.Counter(r["how"] for r in recs.values())
    dirty = collections.Counter(r["board"] for r in recs.values()
                                if r["how"] == "company")
    if os.path.exists(PART):
        os.remove(PART)                  # cc.Writer appends; a crash leftover
    w = cc.Writer(PART)
    try:
        for r in recs.values():
            w.write(norm_row(r, r["board"], r["url"]))
    finally:
        w.close()
    os.replace(PART, OUT)
    save_json(DIRTY_JSON, {"workable": dict(dirty.most_common())})
    write_companies(recs)
    if src != LOCAL:
        os.replace(src, RAW)
    st.update({"rows_last": len(recs), "elements_last": n_el,
               "last_complete": time.strftime("%Y-%m-%d %H:%M"),
               "last_modified": lm or st.get("last_modified") or ""})
    if not SMOKE:
        save_json(STATE_JSON, st)
    us = sum(1 for r in recs.values() if any(l[2] == "US" for l in r["locs"]))
    print("workable_feed_fetch done: %d postings (%d <job> elements, %d US) "
          "-> %s in %.0fs | slug by shortcode %d, by company %d, "
          "unresolved %d | %d stale boards in %s"
          % (len(recs), n_el, us, os.path.basename(OUT), time.time() - t0,
             how["code"], how["company"], how[""], len(dirty),
             os.path.basename(DIRTY_JSON)), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
