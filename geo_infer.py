#!/usr/bin/env python3
"""geo_infer.py -- corpus-built geography resolvers for ma_remote_build.

Three inferences, each evidence from the master itself, all "inferred" basis
(triage sets basis_weak=1 on that prefix):

  employer town   (emp, town) was stated as one state by >= 2 rows, never as
                  anything foreign: a bare "Waltham" at that employer is MA.
  tenant default  a non-remote row at an ATS tenant whose >= 20 stated rows are
                  >= 95% one state, counting the tenant's FOREIGN rows in the
                  denominator (a regional health system's facility names) --
                  refused when the location names any country, is a placeholder
                  or a US-region phrase, or names a town the corpus states
                  mostly in another state (or the employer stated abroad).
  us city         a remote-worded row naming a bare city that the corpus knows
                  as US (>= 30 rows, < 3% foreign) and that is not ambiguous.

EmployerGeo.observe runs on every master row, so it stays cheap: blank
locations return first, states_in runs once per row, counters are keyed on
short casefolded strings.  ma_remote_build is imported lazily (it imports this
module), unless an `is_remote` callable is passed to the constructor.
"""
import os
import pickle
import re
import shutil
import tempfile
from array import array
from functools import lru_cache

import all_jobs_build as A
from contract_common import placeholder_location
from us_geo import (FOREIGN_COUNTRY_RE, FOREIGN_RE, STATE_BY_NAME, STATE_CODES,
                    US_REGION_RE, _COUNTRY_NAMES, country_class,
                    has_remote_word, states_in)

IDX = A.IDX
_LOC, _CO, _KEY = IDX["location"], IDX["company"], IDX["job_key"]
_ST, _CTRY, _TITLE = IDX["state"], IDX["country"], IDX["title"]

AMBIGUOUS_CITY = frozenset({
    "lebanon", "georgia", "del mar", "cambridge", "manchester", "london", "paris",
    "athens", "birmingham", "halifax", "victoria", "kingston", "hyderabad",
    "richmond", "vancouver", "perth",
    # regions, not cities (M7)
    "americas", "emea", "apac", "latam", "north america", "europe"})

MIN_TOWN_ROWS = 2
MIN_TENANT_ROWS = 20
TENANT_SHARE = 0.95
# A corpus town "stated elsewhere" needs this many stated rows before it can
# refuse a tenant default (one stray "Post, TX" should not).
MIN_GTOWN_ROWS = 3
TENANT_BASIS = "inferred (tenant default)"
_TFOREIGN = "~"     # the tenant counter's key for its foreign rows
MIN_CITY_US = 30
MAX_CITY_FOREIGN = 0.03
# US facility / place names that contain a foreign-country word.  Stripped
# before the FOREIGN_RE check on BOTH paths (the check itself stays strict).
COLLISION_PHRASES = ("beth israel", "jordan hospital", "new england",
                     "new london", "lebanon valley")
_COLL_RE = re.compile("|".join(re.escape(p) for p in COLLISION_PHRASES), re.I)
# Packed (emp, town) counters: value = state_index | min(count, CAP) << 6, with
# sentinels in the low 6 bits for "two states seen" and "a foreign row seen".
_STATES = sorted(STATE_CODES)
_SIDX = {c: i for i, c in enumerate(_STATES)}
CONFLICT, FOREIGN = 62, 63
CAP = 3          # value stays < 256, so CPython shares the int object

# Every country name us_geo knows (_COUNTRY_NAMES: the F4 ISO-3166 + localized
# list), for the tenant-default refusal: the curated FOREIGN_RE misses
# Luxembourg, Myanmar, Cambodia ...  Names that are also common bare US place
# names are left out; they never decide anything here alone.
_CNAME_US_TOO = frozenset((
    "georgia", "jersey", "lebanon", "jamaica", "jordan", "panama", "cuba", "grenada",
    "malta", "dominica", "greenland", "palestine", "angola", "bermuda", "reunion",
    "chad", "samoa", "american samoa"))
_CNAMES = sorted((n for n in _COUNTRY_NAMES if n not in _CNAME_US_TOO and len(n) > 2),
                 key=lambda w: (-len(w), w))
_CNAME_RE = re.compile(r"(?<!new\s)\b(?:" + "|".join(re.escape(n).replace(r"\ ", r"\s+") for n in _CNAMES)
                       + r")\b", re.I)
_CNAME_GATE = frozenset(n.split()[0].split("-")[0] for n in _CNAMES)
_WORD_RE = re.compile(r"[^\W\d_]+")
# ISO-3166 alpha-3 country codes as a list element ("Cambridge, GBR",
# "Burlington, CAN", "Grasbrunn, DEU, 85630").  Uppercase only, and only between
# separators, so "CANTON" or "Cambridge (USA)" never match.  Left out: USA, and
# codes that are also common uppercase words in a location (EST, PER, MAR, ARE).
_ISO3 = ("GBR DEU FRA ESP ITA PRT NLD BEL LUX CHE AUT IRL DNK SWE NOR FIN ISL POL CZE SVK HUN ROU BGR "
         "GRC TUR CYP MLT SVN HRV SRB BIH ALB MKD MNE UKR BLR RUS LTU LVA ISR EGY ZAF NGA KEN MOZ GHA "
         "SAU QAT KWT BHR OMN JOR LBN IND PAK BGD LKA NPL CHN HKG TWN JPN KOR SGP MYS IDN THA VNM PHL "
         "AUS NZL CAN MEX BRA ARG CHL COL URY PRY BOL ECU VEN CRI GTM HND SLV NIC DOM JAM").split()
_ISO3_RE = re.compile(r"(?:^|[,;(/|\-])\s*(" + "|".join(_ISO3) + r")\s*(?=$|[,;)/|\-(])")
# Locations that name no place: placeholders, and "areas" -- every word a US
# marker, compass/region word or filler ("US - West", "Midwest", "Northeast
# Region", "New England", "North America").  Neither path resolves them.
_NO_PLACE_RE = re.compile(
    r"^\W*(?:no\s+(?:office\s+)?location(?:\s+specified)?|location\s+(?:tbd|tba|varies|not\s+specified)"
    r"|not\s+(?:location\s+)?specified|unspecified|tbd|tba|to\s+be\s+(?:determined|announced|confirmed)"
    r"|unknown|n/a|none|not\s+applicable|not\s+location\s+specific|no\s+fixed\s+(?:location|address))\W*$",
    re.I)
_AREA_WORDS = frozenset("""
    north south east west central mid upper lower greater inland northern southern eastern western
    northeast northeastern northwest northwestern southeast southeastern southwest southwestern
    midwest midwestern midsouth atlantic pacific coast coastal gulf mountain mountains plains great lakes
    new england region regions regional territory territories area areas zone zones district division
    market markets field based travel traveling travelling nationwide national international global
    worldwide anywhere multiple various america americas na noam namer amer emea apac latam europe eu
    us usa u s a united states of the and or any""".split())
# town_of keys that are the country, not a town ("US - Boston" -> "us"): no
# employer-town key is built on them.
_US_TOWNS = frozenset(("us", "usa", "u.s.", "u.s.a.", "united states", "united states of america", "america"))
# A location's parts for the corpus-town refusal: comma/slash/dash lists, with a
# list's leading "or"/"and" dropped ("Chicago, Minneapolis, or Milwaukee").  Not
# split on a bare "and"/"&": "Mary and Elizabeth - UMC" is one facility.
_PART_RE = re.compile(r"\s*[,;/|\-–—]\s*")
_LIST_WORD_RE = re.compile(r"^(?:or|and|&)\s+")
_CUT_RE = re.compile(r"[,(–—\-|/;]")
_TAIL_RE = re.compile(r"\s+(?:office|campus|site|hq|headquarters|building|center|centre)$")
_BARE_CITY_RE = re.compile(r"^[a-z][a-z .'\-]{1,30}$")
_US_FIELD = {"united states", "usa", "us", "united states of america", ""}


def tenant_of(job_key):
    """"<family>|<board>" for an ats| job_key, else ""."""
    if job_key.startswith("ats|"):
        p = job_key.split("|", 3)
        if len(p) >= 3 and p[1] and p[2]:
            return p[1] + "|" + p[2]
    return ""


def town_of(location):
    """Lowercased primary segment, cut at the first , ( dash | / ;, with a
    trailing office/campus/... word stripped."""
    s = _CUT_RE.split((location or "").lower(), 1)[0].strip()
    while True:
        t = _TAIL_RE.sub("", s).strip()
        if t == s:
            return s
        s = t


def _country_named(loc):
    """A country name from the full list, when one is in `loc` ("" if none)."""
    low = loc.lower()
    for tok in _WORD_RE.findall(low):
        if tok in _CNAME_GATE:
            m = _CNAME_RE.search(loc)
            return m.group(0) if m else ""
    return ""


def _not_a_place(loc):
    """True for a placeholder ("No Office Location", "TBD") or an area that is
    no town ("US - West", "Midwest", "United States", "North America").  A town
    beside the country ("Houma, United States") is a place."""
    if _NO_PLACE_RE.match(loc):
        return True
    toks = _WORD_RE.findall(loc.lower())
    return bool(toks) and all(t in _AREA_WORDS for t in toks)


@lru_cache(maxsize=50000)
def _loc_info(loc):
    """Everything observe/resolve need from a location string alone, cached:
    locations repeat heavily and FOREIGN_RE.search dominates the cost.

    (states, foreign word, town, country name, not-a-place); the last two are
    only computed for rows with neither a state nor a foreign word."""
    clean = _COLL_RE.sub(" ", loc)
    m = FOREIGN_RE.search(clean) or _ISO3_RE.search(loc)
    sts, fword = states_in(loc), (m.group(m.lastindex or 0).strip() if m else "")
    if sts or fword:
        return sts, fword, town_of(loc), "", False
    return sts, fword, town_of(loc), _country_named(clean), _not_a_place(loc)


def foreign_word(loc):
    return _loc_info(loc)[1]


def _state_of_row(row, sts):
    st = (row[_ST] or "").strip()
    if st:
        u = st.upper()
        if u in STATE_CODES:
            return u
        c = STATE_BY_NAME.get(st.lower())
        if c:
            return c
    if len(sts) == 1:
        return next(iter(sts))
    return ""


def _tkey(emp, town):
    return hash(emp + "\x1f" + town) & 0xFFFFFFFFFFFFFFF


class EmployerGeo:
    def __init__(self, is_remote=None):
        self._is_remote = is_remote
        self.town = {}      # hash(emp+\x1f+town) -> packed int (see CONFLICT)
        self.tenant = {}    # tenant -> {state: n, "~": n_foreign}   (a few thousand keys)
        self.city = {}      # city -> n_us | n_foreign << 24
        self.gtown = {}     # hash(town) -> state_index | n << 6, or CONFLICT (then gmulti)
        self.gmulti = {}    # hash(town) -> {state_index: n} for towns stated in 2+ states

    town_of = staticmethod(town_of)

    def _remote(self, row):
        if self._is_remote is None:
            import ma_remote_build
            self._is_remote = ma_remote_build.is_remote
        return self._is_remote(row)

    # ---- corpus pass
    def observe(self, row):
        loc = row[_LOC]
        if not loc:
            # A foreign country with no location still counts against the tenant.
            ctry = row[_CTRY]
            if ctry and ctry.lower() not in _US_FIELD:
                key = row[_KEY]
                ten = tenant_of(key) if key else ""
                if ten and country_class(ctry, "", row[_ST]) == "FOREIGN":
                    self._bump_tenant(ten, _TFOREIGN)
            return
        sts, fword, town, cname, _ = _loc_info(loc)
        ctry = row[_CTRY]
        foreign = bool(fword)
        if not foreign and ctry and ctry.lower() not in _US_FIELD:
            foreign = country_class(ctry, loc, row[_ST]) == "FOREIGN"
        key = row[_KEY]
        ten = tenant_of(key) if key else ""
        emp = ten or (row[_CO] or "").strip().lower()
        if foreign:
            if emp and town:
                self._bump_town(_tkey(emp, town), FOREIGN)
            if town and _BARE_CITY_RE.match(town):
                self._city(town, 1)
            if ten:
                self._bump_tenant(ten, _TFOREIGN)
            return
        st = _state_of_row(row, sts)
        if not st:
            if cname and ten:
                # A stateless row naming a country the curated list misses
                # (Luxembourg) is foreign for the tenant's denominator only; the
                # employer-town counter keeps its strict FOREIGN_RE meaning.
                self._bump_tenant(ten, _TFOREIGN)
            return
        si = _SIDX[st]
        if emp and town:
            self._bump_town(_tkey(emp, town), si)
        if ten:
            self._bump_tenant(ten, st)
        if town and _BARE_CITY_RE.match(town):
            first = loc.split(",", 1)[0].strip().lower()
            if first == town:
                self._bump_gtown(town, si)
                if "," in loc and len(sts) == 1:
                    self._city(town, 0)

    def _bump_tenant(self, ten, k):
        c = self.tenant.get(ten)
        if c is None:
            self.tenant[ten] = {k: 1}
        else:
            c[k] = c.get(k, 0) + 1

    def _bump_gtown(self, town, si):
        k = hash(town)
        d = self.gtown
        v = d.get(k)
        if v is None:
            d[k] = si | 64
            return
        low = v & 63
        if low == CONFLICT:
            m = self.gmulti[k]
            m[si] = m.get(si, 0) + 1
        elif low == si:
            if (v >> 6) < (1 << 20):
                d[k] = v + 64
        else:
            d[k] = CONFLICT
            self.gmulti[k] = {low: v >> 6, si: 1}

    def _town_elsewhere(self, town, si):
        """True when the corpus states `town` (>= MIN_GTOWN_ROWS rows) in another
        state unanimously or mostly (one other state holds a strict majority).
        A name split across states with no majority ("Springfield") is not."""
        k = hash(town)
        v = self.gtown.get(k)
        if v is None:
            return False
        low = v & 63
        if low != CONFLICT:
            return low != si and (v >> 6) >= MIN_GTOWN_ROWS
        m = self.gmulti[k]
        tot = sum(m.values())
        if tot < MIN_GTOWN_ROWS:
            return False
        top, n = max(m.items(), key=lambda kv: kv[1])
        return top != si and 2 * n > tot

    def _bump_town(self, k, si):
        d = self.town
        v = d.get(k)
        if v is None:
            d[k] = si | 64
            return
        low = v & 63
        if low == FOREIGN:
            return
        if si == FOREIGN:
            d[k] = FOREIGN
        elif low == CONFLICT:
            return
        elif low != si:
            d[k] = CONFLICT
        elif (v >> 6) < CAP:
            d[k] = v + 64

    def _city(self, city, i):
        # packed: n_us | n_foreign << 24 (one int per city, not a list)
        self.city[city] = self.city.get(city, 0) + (1 << (24 * i))

    # ---- resolvers
    def _prep(self, row):
        """The counter-independent half of resolve_state: (tkey, tenant) with
        0 / "" where that path is closed, or None when nothing can resolve."""
        loc = row[_LOC]
        if not loc:
            return None
        sts, fword, town, cname, no_place = _loc_info(loc)
        if sts or fword or not town or no_place:
            return None
        if country_class(row[_CTRY], loc, row[_ST]) == "FOREIGN":
            return None
        key = row[_KEY]
        ten = tenant_of(key) if key else ""
        emp = ten or (row[_CO] or "").strip().lower()
        tk = _tkey(emp, town) if (emp and town and town not in _US_TOWNS
                                  and not any(ch.isdigit() for ch in town)) else 0
        if cname or placeholder_location(loc) or US_REGION_RE.search(loc):
            ten = ""            # a country name / placeholder / US region never takes a tenant default
        if not tk and not ten:
            return None
        if self._remote(row):
            return None         # remote rows take neither path
        return tk, ten

    def _tenant_state(self, ten):
        """The tenant's default state, or "": >= MIN_TENANT_ROWS stated rows, one
        state holding >= TENANT_SHARE of stated + FOREIGN rows."""
        c = self.tenant.get(ten)
        if not c:
            return ""
        nf = c.get(_TFOREIGN, 0)
        tot = sum(c.values()) - nf
        if tot < MIN_TENANT_ROWS:
            return ""
        st, n = max(((k, x) for k, x in c.items() if k != _TFOREIGN), key=lambda kv: kv[1])
        return st if n >= TENANT_SHARE * (tot + nf) else ""

    def _decide(self, tk, ten, memo=None):
        v = self.town.get(tk) if tk else None
        if v is not None:
            low = v & 63
            if low < CONFLICT and (v >> 6) >= MIN_TOWN_ROWS:
                return _STATES[low], "inferred (employer town)"
        if not ten:
            return None
        if memo is None:
            st = self._tenant_state(ten)
        else:
            st = memo.get(ten)
            if st is None:
                st = memo[ten] = self._tenant_state(ten)
        if not st:
            return None
        if v is not None and (v & 63) != _SIDX[st]:
            return None         # the employer stated this town abroad, in 2 states, or in another state
        return st, TENANT_BASIS

    def _tenant_ok(self, row, st):
        """Counter-dependent refusals for a tenant default: any part of the
        location ("Savannah", "Chicago, Minneapolis, or Milwaukee") that the
        corpus states mostly in another state.  The first part is keyed like
        every town (town_of: "Savannah Office" -> savannah); later parts must BE
        a town as written ("Bradley Center" is a facility, not Bradley, IL).
        Facility abbreviations ("BH" in "BH-Cranston-Bradley Center", "MOB",
        "NENA": all caps, <= 4 letters) and parts under 3 letters are skipped."""
        si = _SIDX[st]
        for i, part in enumerate(_PART_RE.split(row[_LOC] or "")):
            part = part.strip()
            if len(part) <= 4 and part.isupper():
                continue
            low = _LIST_WORD_RE.sub("", part.lower())
            t = town_of(low) if i == 0 else low.split("(", 1)[0].strip()
            if len(t) >= 3 and _BARE_CITY_RE.match(t) and self._town_elsewhere(t, si):
                return False
        return True

    def resolve_state(self, row):
        p = self._prep(row)
        if not p:
            return None
        got = self._decide(*p)
        if got and got[1] == TENANT_BASIS and not self._tenant_ok(row, got[0]):
            return None
        return got

    def resolve_city(self, row):
        loc = (row[_LOC] or "").strip()
        city = loc.lower()
        if not _BARE_CITY_RE.match(city) or city in AMBIGUOUS_CITY \
                or city in STATE_BY_NAME or FOREIGN_COUNTRY_RE.search(city):
            return ""
        v = self.city.get(city)
        if not v:
            return ""
        n_us, n_for = v & 0xFFFFFF, v >> 24
        if n_us < MIN_CITY_US or n_for / (n_us + n_for) >= MAX_CITY_FOREIGN:
            return ""
        if "hybrid" in city or not has_remote_word((row[_TITLE] or "") + " " + loc):
            return ""
        if country_class(row[_CTRY], loc, row[_ST]) == "FOREIGN" or not self._remote(row):
            return ""
        return "inferred (us city)"


class BareSpool:
    """Bare-town candidates, spooled to a temp file during the master pass.
    Memory holds only (offset, town key, tenant id) in typed arrays; the rows
    that actually resolve are re-read after the pass."""

    def __init__(self, eg):
        self.eg = eg
        self.dir = tempfile.mkdtemp(prefix="geo_bare_")
        self.f = open(os.path.join(self.dir, "bare.pkl"), "w+b")
        self.off, self.tk, self.ten = array("q"), array("q"), array("i")
        self.tenants, self._tid = [""], {"": 0}
        self.n_seen = 0

    def add(self, row):
        self.n_seen += 1
        p = self.eg._prep(row)
        if not p:
            return
        tk, ten = p
        tid = self._tid.get(ten)
        if tid is None:
            tid = self._tid[ten] = len(self.tenants)
            self.tenants.append(ten)
        self.off.append(self.f.tell())
        self.tk.append(tk)
        self.ten.append(tid)
        pickle.dump(row, self.f, protocol=pickle.HIGHEST_PROTOCOL)

    def resolve(self):
        """Yield (row, state, basis) for each stored row that resolves."""
        self.f.flush()
        memo = {}
        for off, tk, tid in zip(self.off, self.tk, self.ten):
            got = self.eg._decide(tk, self.tenants[tid], memo)
            if got:
                self.f.seek(off)
                row = pickle.load(self.f)
                if got[1] == TENANT_BASIS and not self.eg._tenant_ok(row, got[0]):
                    continue
                yield row, got[0], got[1]

    def close(self):
        self.f.close()
        shutil.rmtree(self.dir, ignore_errors=True)
