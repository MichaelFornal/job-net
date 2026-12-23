#!/usr/bin/env python3
"""us_geo.py -- the one geography vocabulary the pipeline shares.

A leaf module: it imports no jb module.  Everything is precompiled at import,
and states_in is memoised because the master pass calls it millions of times.

    states_in(text)            -> frozenset of US state codes the text names
    country_class(c, loc, st)  -> "US" | "BLANK" | "FOREIGN"
    has_remote_word(text)      -> bool
    FOREIGN_RE                 -> country/province/city/postcode markers

Why it exists: state parsing used to live in a dozen ad-hoc regexes, and every
one of them tripped on the same traps -- a two-letter state code that is also an
ISO country code (MA is Morocco, CA is Canada, DE is Germany, IN is India), a
state name that is also a city ("Kansas City"), and a city that is also a
foreign place ("London, KY").
"""
import re
from functools import lru_cache

STATE_CODES = {
    "AL": "alabama", "AK": "alaska", "AZ": "arizona", "AR": "arkansas", "CA": "california",
    "CO": "colorado", "CT": "connecticut", "DE": "delaware", "FL": "florida", "GA": "georgia",
    "HI": "hawaii", "ID": "idaho", "IL": "illinois", "IN": "indiana", "IA": "iowa",
    "KS": "kansas", "KY": "kentucky", "LA": "louisiana", "ME": "maine", "MD": "maryland",
    "MA": "massachusetts", "MI": "michigan", "MN": "minnesota", "MS": "mississippi",
    "MO": "missouri", "MT": "montana", "NE": "nebraska", "NV": "nevada", "NH": "new hampshire",
    "NJ": "new jersey", "NM": "new mexico", "NY": "new york", "NC": "north carolina",
    "ND": "north dakota", "OH": "ohio", "OK": "oklahoma", "OR": "oregon", "PA": "pennsylvania",
    "RI": "rhode island", "SC": "south carolina", "SD": "south dakota", "TN": "tennessee",
    "TX": "texas", "UT": "utah", "VT": "vermont", "VA": "virginia", "WA": "washington",
    "WV": "west virginia", "WI": "wisconsin", "WY": "wyoming",
    "DC": "district of columbia", "PR": "puerto rico",
}
STATE_BY_NAME = {n: c for c, n in STATE_CODES.items()}
STATE_BY_NAME.update({
    "massachusets": "MA", "massachusett": "MA", "massachussetts": "MA", "masachusetts": "MA",
    "pennsylvannia": "PA", "conneticut": "CT",
})

# US codes that are also ISO-3166 alpha-2 country codes.
ISO2_COLLIDE = frozenset("AL AR AZ CA CO DE GA ID IL IN KY LA MA MD ME MN MO MS MT NC NE PA SC SD TN VA".split())

# ---------------------------------------------------------------------------
# Foreign markers.  Two tiers (see the Guard in states_in):
#   COUNTRY: countries, foreign provinces/states, regions, postcodes.  A hit
#            always suppresses state codes in the segment.
#   CITY:    foreign city names -- and countries that are also US towns
#            (Peru IL, Poland OH, Holland MI).  A hit suppresses codes too,
#            unless the segment is exactly the US form "Town, ST".
# Started from contract_pool.NON_US_RE minus manchester and "ltd (uk)".
# ---------------------------------------------------------------------------
_COUNTRY_WORDS = """canada brazil brasil argentina colombia chile uruguay costa rica latam
united kingdom uk england scotland wales ireland germany deutschland france spain espana españa portugal
italy italia netherlands belgium switzerland austria polska czech slovakia hungary romania bulgaria serbia
croatia slovenia greece ukraine belarus russia latvia lithuania estonia finland iceland bosnia herzegovina
macedonia albania montenegro moldova armenia azerbaijan tbilisi india pakistan bangladesh sri lanka nepal
china hong kong taiwan japan south korea singapore malaysia indonesia thailand vietnam philippines
australia new zealand south africa nigeria kenya egypt morocco maroc ghana tanzania uganda ethiopia uae
saudi qatar israel emea apac europe european union eu bv srl sarl gmbh georgia (country)
brandenburg bavaria bayern nrw north rhine baden württemberg wurttemberg saxony sachsen hesse hessen
thuringia thüringen thuringen niedersachsen rheinland ontario quebec québec british columbia alberta
manitoba saskatchewan nova scotia new brunswick newfoundland karnataka maharashtra telangana tamil nadu
kerala gujarat rajasthan andhra uttar pradesh west bengal haryana punjab new south wales queensland
victoria australia casablanca rabat tangier tanger marrakech agadir fes fez meknes oujda kenitra tetouan
maranhão maranhao imperatriz são luís sao luis são luis sao luís ma'anshan provincia de"""
# Multi-word markers are listed on their own lines in _COUNTRY_PHRASES; the
# blob above is only split on the known phrase starts below.
_COUNTRY_PHRASES = [
    "costa rica", "united kingdom", "sri lanka", "hong kong", "south korea", "new zealand", "south africa",
    "european union", "georgia (country)", "north rhine", "nova scotia", "new brunswick", "tamil nadu",
    "uttar pradesh", "west bengal", "new south wales", "victoria australia", "british columbia",
    "são luís", "sao luis", "são luis", "sao luís", "provincia de"]
def _words(blob, phrases):
    """Split a whitespace blob into single words plus the listed phrases."""
    out = list(phrases)
    rest = " " + " ".join(blob.split()) + " "
    for p in sorted(phrases, key=len, reverse=True):
        rest = rest.replace(" " + p + " ", " ")
    out += rest.split()
    return sorted(set(out), key=lambda w: (-len(w), w))


def _alt(words):
    return "|".join(re.escape(w).replace(r"\ ", r"\s+") for w in words)


_COUNTRY_LIST = _words(_COUNTRY_WORDS, _COUNTRY_PHRASES)
# Every city-tier marker carries its own country's ISO-2 code: "Berlin, DE" is
# Germany, not Delaware, so the "Town, ST" exemption never applies when ST is
# the matched city's own country code ("London, KY" and "Paris, TX" stay US).
_CITY_COUNTRY = {}
for _cc, _names in (
    ("CA", "toronto vancouver montreal montréal ottawa calgary"),
    ("DE", "berlin munich münchen munchen hamburg frankfurt"),
    ("FR", "paris"), ("ES", "madrid barcelona"), ("PT", "lisbon porto"), ("IT", "rome milan milano"),
    ("NL", "amsterdam utrecht holland"), ("BE", "brussels"), ("CH", "zurich zürich geneva"),
    ("AT", "vienna"),
    ("PL", "poland warsaw warszawa kraków krakow wrocław wroclaw gdańsk gdansk poznań poznan katowice "
           "łódź lodz łodz"),
    ("CZ", "prague"), ("HU", "budapest"), ("RO", "bucharest"), ("BG", "sofia"), ("RS", "belgrade"),
    ("GR", "athens"), ("TR", "turkey istanbul"), ("UA", "kyiv kiev lviv"), ("RU", "moscow"),
    ("LV", "riga"), ("LT", "vilnius"), ("EE", "tallinn"), ("FI", "helsinki"), ("SE", "sweden stockholm"),
    ("NO", "norway oslo"), ("DK", "denmark copenhagen"),
    ("IN", "bengaluru bangalore mumbai delhi hyderabad pune chennai noida gurgaon gurugram"),
    ("CN", "beijing shanghai shenzhen"), ("JP", "tokyo osaka"), ("KR", "seoul"),
    ("MY", "kuala lumpur"), ("ID", "jakarta"), ("TH", "bangkok"), ("VN", "hanoi"), ("PH", "manila cebu"),
    ("AU", "sydney melbourne brisbane perth"), ("NZ", "auckland"),
    ("ZA", "johannesburg cape town"), ("NG", "lagos"), ("KE", "nairobi"), ("EG", "cairo"),
    ("AE", "dubai abu dhabi"), ("SA", "riyadh"), ("QA", "doha"), ("IL", "tel aviv jerusalem haifa"),
    ("PE", "lima peru"), ("IE", "dublin"), ("GB", "london edinburgh glasgow"),
    ("CO", "bogotá bogota medellín medellin"), ("CL", "santiago"), ("AR", "buenos aires"),
    ("BR", "são paulo sao paulo"), ("MX", "mexico city guadalajara monterrey mexico"),
    ("PA", "panama city"),
):
    _PH = ("kuala lumpur", "cape town", "abu dhabi", "tel aviv", "buenos aires", "são paulo",
           "sao paulo", "mexico city", "panama city")
    _rest = " " + _names + " "
    for _p in _PH:
        if " " + _p + " " in _rest:
            _CITY_COUNTRY[_p] = _cc
            _rest = _rest.replace(" " + _p + " ", " ")
    for _w in _rest.split():
        _CITY_COUNTRY[_w] = _cc
_CITY_LIST = sorted(_CITY_COUNTRY, key=lambda w: (-len(w), w))

# Gate: the first word of every marker.  The big word regexes run only when the
# segment contains one of these tokens (a superset test, so it never hides a hit).
_TOKEN_RE = re.compile(r"[^\W\d_]+(?:'[^\W\d_]+)?")
_GATE = frozenset(w.split()[0] for w in _COUNTRY_LIST + _CITY_LIST)
_GATE_COUNTRY = frozenset(w.split()[0] for w in _COUNTRY_LIST)
_GATE_CITY = frozenset(w.split()[0] for w in _CITY_LIST)

_COUNTRY_WORD_RE = re.compile(r"(?<!new\s)\b(?:" + _alt(_COUNTRY_LIST) + r")\b", re.I)
_CITY_WORD_RE = re.compile(r"(?<!new\s)\b(?:" + _alt(_CITY_LIST) + r")\b", re.I)
# Dotted legal forms, German Land codes ("DE-NW-Remote"), UK/Canadian postcodes
# (case-sensitive: "MA 01810" is not one), and Canadian provinces either after a
# comma or in the Workday country-province shape ("CA-ON-Markham", "CA-AB Olds";
# never "CA-ON-SITE").
_PROV = r"(?:AB|BC|MB|NB|NL|NS|NT|NU|ON|PE|QC|SK|YT)"
_PROV_SHAPES = r",\s*" + _PROV + r"\b|\bCA-" + _PROV + r"\b(?![-\s]*(?i:site)\b)"
_COUNTRY_SHAPE_RE = re.compile(
    r"(?i:sp\.\s*z\s*o\.?\s*o\.?|s\.?a\.?r\.?l\b)"
    r"|\bDE-(?:NW|BY|BW|BE|BB|HB|HH|HE|MV|NI|RP|SL|SN|ST|SH|TH)\b"
    r"|\b[A-Z]{1,2}\d[A-Z\d]?\s*\d[A-Z]{2}\b"
    r"|\b[A-Z]\d[A-Z]\s*\d[A-Z]\d\b"
    r"|" + _PROV_SHAPES)
_PROVINCE_RE = re.compile(_PROV_SHAPES)
_DE_LAND_RE = re.compile(r"\bDE-(?:NW|BY|BW|BE|BB|HB|HH|HE|MV|NI|RP|SL|SN|ST|SH|TH)\b")

# Country-tier markers whose own ISO-2 code is ALSO a US state code.  Only those
# can ever equal the "ST" of a "Town, ST" segment; every other marker has no code
# that could collide, so it never blocks the US-form exemption.  '*' (emea,
# apac, latam, europe, eu, UK/CA postcodes) means "any code": never exempts.
_COUNTRY_CODE = {}
for _c, _ws in (
    ("CA", "canada ontario quebec québec british columbia alberta manitoba saskatchewan nova scotia "
           "new brunswick newfoundland"),
    ("DE", "germany deutschland brandenburg bavaria bayern nrw north rhine baden württemberg wurttemberg "
           "saxony sachsen hesse hessen thuringia thüringen thuringen niedersachsen rheinland gmbh"),
    ("IN", "india karnataka maharashtra telangana tamil nadu kerala gujarat rajasthan andhra uttar pradesh "
           "west bengal haryana punjab"),
    ("IL", "israel"), ("MA", "morocco maroc casablanca rabat tangier tanger marrakech agadir fes fez "
                       "meknes oujda kenitra tetouan"),
    ("CO", "colombia"), ("AR", "argentina"), ("AL", "albania"), ("AZ", "azerbaijan"), ("MD", "moldova"),
    ("ME", "montenegro"), ("ID", "indonesia"), ("TN", "tunisia"),
    ("*", "emea apac latam europe european union eu"),
):
    for _w in _ws.split():
        _COUNTRY_CODE[_w] = _c
_COUNTRY_CODE.update({"nova scotia": "CA", "new brunswick": "CA", "british columbia": "CA",
                      "tamil nadu": "IN", "uttar pradesh": "IN", "west bengal": "IN",
                      "north rhine": "DE", "european union": "*", "costa rica": ""})
for _w in ("nova", "scotia", "new", "brunswick", "british", "columbia", "tamil", "nadu", "uttar", "pradesh",
           "west", "bengal", "north", "rhine", "union", "european"):
    _COUNTRY_CODE.pop(_w, None)


class _Foreign(object):
    """A regex-like object with a cheap token gate in front of the big scan."""
    def __init__(self, word_re, gate, shape_re=None, full=None):
        self.word_re, self.gate, self.shape_re, self.full = word_re, gate, shape_re, full

    def __getattr__(self, name):                  # finditer, sub, pattern ... on the word regex
        return getattr(self.word_re, name)

    def search(self, text, toks=None):
        if self.shape_re is not None and (any(c.isdigit() for c in text) or "," in text or "." in text
                                          or "DE-" in text or "CA-" in text):
            m = self.shape_re.search(text)
            if m:
                return m
        if toks is None:
            toks = _TOKEN_RE.findall(text.lower())
        for tok in toks:
            if tok in self.gate:
                return self.word_re.search(text)
        return None


FOREIGN_COUNTRY_RE = _Foreign(_COUNTRY_WORD_RE, _GATE_COUNTRY, _COUNTRY_SHAPE_RE)
FOREIGN_CITY_RE = _Foreign(_CITY_WORD_RE, _GATE_CITY)
FOREIGN_RE = _Foreign(re.compile(r"\b(?:" + _alt(_COUNTRY_LIST + _CITY_LIST) + r")\b", re.I),
                      _GATE, _COUNTRY_SHAPE_RE)


# ---------------------------------------------------------------------------
# States.
# ---------------------------------------------------------------------------
_CODES = "|".join(sorted(STATE_CODES))
_NAMES = "|".join(re.escape(n) for n in sorted(STATE_BY_NAME, key=lambda n: (-len(n), n)))

# Full names, word-bounded, longest first.  "Kansas City"/"Virginia Beach" are
# city names, not the state.
_NAME_RE = re.compile(r"\b(" + _NAMES + r")\b(?!\s+(?:city|beach)\b)", re.I)
_NAME_FIRST = frozenset(n.split()[0] for n in STATE_BY_NAME)
_WASH_DC_RE = re.compile(r",?\s*d\.?c\b", re.I)
# "Indiana, PA": a full state name before a different code is a city name.
_NAME_COMMA_CODE_RE = re.compile(
    r"^\s*(" + _NAMES + r")\s*,\s*([A-Za-z]{2})\s*(?:,\s*(?:us|usa|united states)\s*)?$", re.I)

_SEP = r"[\s\-_|:,/]"
_REMOTE_CORE = (r"(?i:remote(?:ly)?|virtual|telecommut\w*|telework\w*|work(?:ing)?\s+(?:from|at)\s+home|"
                r"wfh|home[- ]based)")
_US_MARK = r"(?:US|USA|(?i:united\s+states))"
_C = r"(" + _CODES + r")"
# English-word codes count only after a comma, in parentheses or beside a US
# marker -- never via the remote-word / segment-start / segment-end shapes.
_WORD_CODES = frozenset("OR IN ME OK HI ID".split())
_C2 = r"(" + "|".join(c for c in sorted(STATE_CODES) if c not in _WORD_CODES) + r")"

# Uppercase-code positions.  Each has exactly one capture group.
_UPPER_RES = [
    re.compile(r",\s*" + _C + r"\b"),                                        # after a comma
    re.compile(r"\(\s*" + _C + r"\s*\)"),                                    # (MA)
    re.compile(r"\b" + _US_MARK + _SEP + r"+" + _C + r"\b"),                 # US MA
    re.compile(r"\b" + _C + _SEP + r"+" + _US_MARK + r"\b"),                 # MA - US
    re.compile(r"\b" + _REMOTE_CORE + _SEP + r"+" + _C2 + r"\b"),            # Telecommuter TX
    re.compile(r"\b" + _C2 + _SEP + r"+" + _REMOTE_CORE),                    # TX - Work from home
    re.compile(r"\s*" + _C2 + r"\s*[\-\u2013\u2014:|/]\s*[A-Z][A-Za-z]"),   # PA - Pittsburgh (match)
    re.compile(r"\s*" + _C2 + r"\s+[A-Z]{3,}\b"),                           # MA WOBURN (match)
    re.compile(r"\b[A-Z][A-Za-z.'\-]+\s+" + _C2 + r"\s*(?:\([^)]*\)\s*)?$"), # Woburn MA (Hybrid)
    re.compile(r"\b[A-Z][A-Za-z.'\-]+\s+" + _C2 + r"\s+\d{1,5}\b"),          # Framingham MA 550 ...
    re.compile(r"\s*" + _C2 + r"\s*$"),                                      # MA (match)
]
# Cheap necessary conditions per rule (a substring or regex that must be in the segment).
_REMOTE_TOKS = frozenset("remote remotely virtual wfh home".split())
_ANCHORED = (6, 7, 10)
_ANY_CODE_RE = re.compile(r"\b(?:" + _CODES + r")\b")
# R26: the codes that dominate the country-code collisions (Canada, Germany,
# India) count via the remote-word shapes (4, 5) and the segment-start shapes
# (6, 7, 10) only when the same ;-segment carries a US marker: "CA Remote" /
# "DE-Remote" / "CA-San Jose" / a bare "CA" are no state, "US CA Remote" and
# "CA - Remote, USA" are CA.  Comma, parenthesis and US-marker positions
# ("San Jose, CA", "Remote (CA)", "US-CA-San Jose") are unchanged, and so is
# the segment-end "<Town> CA" (rule 8, R26b): "Sacramento CA" is CA, while the
# foreign city tier already voids "Toronto CA".  When rule 8's town slot holds a
# remote word ("Remote CA", "Telecommuter CA") it is the remote-word shape and
# stays gated.
_MARKED_ONLY = frozenset(("CA", "IN", "DE"))
_MARKED_RULES = frozenset((4, 5, 6, 7, 10))
_SEG_US_MARK_RE = re.compile(r"\b(?:US|USA)\b|(?i:united\s+states)")
_REMOTE_WORD_START_RE = re.compile(r"(?i)(?:remote(?:ly)?|virtual|telecommut\w*|telework\w*|wfh|home)\b")


def _upper_codes(seg, toks, low):
    out = set()
    if not _ANY_CODE_RE.search(seg):
        return out
    us = "us" in toks or "usa" in toks or "united" in toks
    rem = bool(toks & _REMOTE_TOKS) or "telecommut" in low or "telework" in low
    gates = ("," in seg, "(" in seg, us, us, rem, rem, True, True, True, True, True)
    marked = None
    for i, rx in enumerate(_UPPER_RES):
        if not gates[i]:
            continue
        if i in _ANCHORED:
            m = rx.match(seg)
            found = (m,) if m else ()
        else:
            found = rx.finditer(seg)
        for m in found:
            c = m.group(1)
            if c in _MARKED_ONLY and (i in _MARKED_RULES
                                      or (i == 8 and _REMOTE_WORD_START_RE.match(m.group(0).lstrip()))):
                if marked is None:
                    marked = bool(_SEG_US_MARK_RE.search(seg))
                if not marked:
                    continue
            out.add(c)
    return out


# Lowercase codes: only after a comma, at the end or before ", us".
_LOWER_RE = re.compile(r",\s*([a-z]{2})\s*(?:$|,\s*(?:us|usa|united\s+states)\s*$)")

# The US form of a segment: "<words>, ST<trailer>".  <words> is any text; the
# trailer is a sequence of at most one each of: ZIP / ZIP+4 / store number,
# "#<digits>", a parenthetical, ", US|USA|United States", then optionally one
# free-text tail (" - text" or " / text", no commas) which must hold no foreign
# marker.  Parsed in Python, one element at a time, so nothing backtracks.
_ST_PART_RE = re.compile(r"\s*([A-Za-z]{2})\b(.*)$", re.S)
_TRAIL_ELEMS = (
    ("zip", re.compile(r"[\s,]+\d{3,5}(?:-\d{4})?(?![\w-])")),
    ("hash", re.compile(r"\s*#\s*\d+(?!\w)")),
    ("paren", re.compile(r"\s*\([^)]*\)")),
    ("us", re.compile(r"\s*,\s*(?:US|USA|United\s+States)\b", re.I)),
)
_FREE_TAIL_RE = re.compile(r"\s*[-/]\s*[^,]*$")
_US_FORM_MAX = 200


def _trailer_ok(tail):
    seen = set()
    pos, n = 0, len(tail)
    while True:
        if not tail[pos:].strip():
            return True
        for name, rx in _TRAIL_ELEMS:
            if name in seen:
                continue
            m = rx.match(tail, pos)
            if m and m.end() > pos:
                seen.add(name)
                pos = m.end()
                break
        else:
            m = _FREE_TAIL_RE.match(tail, pos)
            if not m:
                return False
            free = tail[pos:]
            return not (_COUNTRY_WORD_RE.search(free) or _CITY_WORD_RE.search(free))


def _us_form_state(seg):
    """The ST of a "<words>, ST<trailer>" segment, uppercased, else None.
    "US" is never taken as the state."""
    if len(seg) > _US_FORM_MAX:
        return None
    parts = seg.split(",")
    if len(parts) < 2 or len(parts) > 20:
        return None
    for i in range(len(parts) - 1, 0, -1):
        m = _ST_PART_RE.match(parts[i])
        if not m or m.group(1).upper() == "US":
            continue
        tail = m.group(2) + "".join("," + q for q in parts[i + 1:])
        if _trailer_ok(tail):
            return m.group(1).upper()
    return None


def _own_codes(seg):
    """The country codes of every foreign marker in `seg` ('*' = any)."""
    own = set()
    for m in _COUNTRY_WORD_RE.finditer(seg):
        own.add(_COUNTRY_CODE.get(re.sub(r"\s+", " ", m.group(0).lower()), ""))
    for m in _CITY_WORD_RE.finditer(seg):
        own.add(_CITY_COUNTRY.get(re.sub(r"\s+", " ", m.group(0).lower()), ""))
    if _PROVINCE_RE.search(seg):
        own.add("CA")
    if _DE_LAND_RE.search(seg):
        own.add("DE")
    if _COUNTRY_SHAPE_RE.search(seg) and not (_PROVINCE_RE.search(seg) or _DE_LAND_RE.search(seg)):
        own.add("*")
    own.discard("")
    return own


def _segment_states(seg, codes_ok=True):
    low = seg.lower()
    toks = frozenset(_TOKEN_RE.findall(low))
    # Candidates first (cheap); the foreign guard only runs when there is one.
    names = set()
    m2 = _NAME_COMMA_CODE_RE.match(seg)
    skip_names = bool(m2 and m2.group(2).upper() in STATE_CODES
                      and STATE_BY_NAME[m2.group(1).lower()] != m2.group(2).upper())
    if not skip_names and not toks.isdisjoint(_NAME_FIRST):
        for m in _NAME_RE.finditer(seg):
            name = m.group(1).lower()
            if name == "washington" and _WASH_DC_RE.match(seg, m.end()):
                names.add("DC")
            else:
                names.add(STATE_BY_NAME[name])
    codes = _upper_codes(seg, toks, low) if codes_ok else set()
    if "," in seg and codes_ok:
        for m in _LOWER_RE.finditer(seg):
            c = m.group(1).upper()
            if c in STATE_CODES:
                codes.add(c)
    if not names and not codes:
        return names
    country_hit = FOREIGN_COUNTRY_RE.search(seg, toks)
    city_hit = (not country_hit) and codes and FOREIGN_CITY_RE.search(seg, toks)
    if country_hit or city_hit:
        st = _us_form_state(seg)
        if st in STATE_CODES:
            own = _own_codes(seg)
            if st not in own and "*" not in own:
                return names | codes                    # "Lake Wales, FL": a US town named like a marker
        if country_hit:
            return set()                                # a foreign marker voids the segment
        codes = set()                                   # foreign city: no bare codes
    return names | codes


_ISO_TOKEN_RE = re.compile(r"\b[A-Z]{2}\b")
_MANY_CAPS_RE = re.compile(r"\b[A-Z]{2}\b[^A-Za-z]+\b[A-Z]{2}\b[^A-Za-z]+\b[A-Z]{2}\b")


@lru_cache(maxsize=500000)
def states_in(text):
    """The set of state codes `text` names (a frozenset, so the cache is safe)."""
    if not text:
        return frozenset()
    out = set()
    # A run of >= 3 distinct non-US ISO country codes ("GB / DE / FR / NO ...",
    # also inside "Remote (GB; DE; FR)") is a country-code list: its two-letter
    # tokens are not state codes, so only full state names count.
    codes_ok = len(set(_ISO_TOKEN_RE.findall(text)) - set(STATE_CODES)) < 3 \
        if _MANY_CAPS_RE.search(text) else True
    for seg in text.split(";"):
        if seg.strip():
            out |= _segment_states(seg, codes_ok)
    return frozenset(out)


# ---------------------------------------------------------------------------
# Country field.
# ---------------------------------------------------------------------------
_BLANK_RE = re.compile(
    r"remote|worldwide|global|anywhere|none|n/?a|- none specified -|regular|full[- ]time|"
    r"part[- ]time|day shift|flexible|on-?site|hybrid|\d+\s*hours?", re.I)
_US_COUNTRY_OK = {"us", "usa", "united states", "united states of america", "america", "united-states"}
_US_LOCAL_RE = re.compile(
    r"(?:états-unis|etats-unis|estados unidos|vereinigte staaten(?: von amerika)?|"
    r"verenigde staten|stati uniti)", re.I)
_US_FORM_COUNTRY_RE = re.compile(r"(?:remote[- ]*)?us(?:a)?(?: - remote)?", re.I)
_CITY_ST_RE = re.compile(r"^.+,\s*([A-Za-z]{2})$")

_ISO2_ALL = frozenset((
    "AD AE AF AG AI AL AM AO AQ AR AS AT AU AW AX AZ BA BB BD BE BF BG BH BI BJ BL BM BN BO BQ BR BS BT BV BW "
    "BY BZ CA CC CD CF CG CH CI CK CL CM CN CO CR CU CV CW CX CY CZ DE DJ DK DM DO DZ EC EE EG EH ER ES ET FI "
    "FJ FK FM FO FR GA GB GD GE GF GG GH GI GL GM GN GP GQ GR GS GT GU GW GY HK HM HN HR HT HU ID IE IL IM IN "
    "IO IQ IR IS IT JE JM JO JP KE KG KH KI KM KN KP KR KW KY KZ LA LB LC LI LK LR LS LT LU LV LY MA MC MD ME "
    "MF MG MH MK ML MM MN MO MP MQ MR MS MT MU MV MW MX MY MZ NA NC NE NF NG NI NL NO NP NR NU NZ OM PA PE PF "
    "PG PH PK PL PM PN PR PS PT PW PY QA RE RO RS RU RW SA SB SC SD SE SG SH SI SJ SK SL SM SN SO SR SS ST SV "
    "SX SY SZ TC TD TF TG TH TJ TK TL TM TN TO TR TT TV TW TZ UA UG UK UM US UY UZ VA VC VE VG VI VN VU WF WS "
    "XK YE YT ZA ZM ZW").split())

# A compact country-name list: what a country field says when it is not the US.
_COUNTRY_NAMES = frozenset((
    "canada;mexico;brazil;brasil;argentina;colombia;chile;peru;uruguay;paraguay;bolivia;ecuador;venezuela;"
    "panama;guatemala;honduras;jamaica;dominican republic;costa rica;united kingdom;uk;england;scotland;"
    "wales;northern ireland;ireland;germany;deutschland;france;spain;espana;portugal;italy;italia;"
    "netherlands;belgium;luxembourg;switzerland;austria;poland;polska;czechia;czech republic;slovakia;"
    "hungary;romania;bulgaria;serbia;croatia;slovenia;greece;turkey;ukraine;belarus;russia;latvia;"
    "lithuania;estonia;finland;sweden;norway;denmark;iceland;bosnia;albania;montenegro;moldova;georgia;"
    "armenia;azerbaijan;malta;cyprus;india;pakistan;bangladesh;sri lanka;nepal;china;hong kong;taiwan;"
    "japan;south korea;korea;singapore;malaysia;indonesia;thailand;vietnam;philippines;australia;"
    "new zealand;south africa;nigeria;kenya;egypt;morocco;ghana;tanzania;uganda;ethiopia;tunisia;algeria;"
    "uae;united arab emirates;saudi arabia;qatar;israel;jordan;kuwait;bahrain;oman;lebanon;iraq;iran;"
    "europe;emea;apac;latam").split(";"))


# F4 (R23): the rest of the ISO-3166 English short names, plus common
# localized / foreign-language spellings.  A country field holding any of these
# is FOREIGN, whatever the state field says.
_COUNTRY_NAMES = _COUNTRY_NAMES | frozenset((
    "latin america;caribbean;central america;south america;africa;asia;middle east;"
    "afghanistan;aland islands;american samoa;andorra;angola;anguilla;antarctica;antigua and barbuda;aruba;"
    "bahamas;barbados;belize;benin;bermuda;bhutan;bosnia and herzegovina;botswana;bouvet island;"
    "british indian ocean territory;brunei;brunei darussalam;burkina faso;burundi;cabo verde;cape verde;"
    "cambodia;cameroon;cayman islands;central african republic;chad;christmas island;cocos islands;comoros;"
    "congo;democratic republic of the congo;cook islands;cote d'ivoire;ivory coast;cuba;curacao;djibouti;"
    "dominica;el salvador;equatorial guinea;eritrea;eswatini;swaziland;falkland islands;faroe islands;fiji;"
    "french guiana;french polynesia;gabon;gambia;gibraltar;greenland;grenada;guadeloupe;guernsey;guinea;"
    "guinea-bissau;guyana;haiti;holy see;vatican;isle of man;jersey;kazakhstan;kiribati;kosovo;kyrgyzstan;"
    "laos;lesotho;liberia;libya;liechtenstein;macao;macau;madagascar;malawi;maldives;mali;marshall islands;"
    "martinique;mauritania;mauritius;mayotte;micronesia;monaco;mongolia;montserrat;mozambique;myanmar;namibia;"
    "nauru;new caledonia;nicaragua;niger;niue;north korea;north macedonia;macedonia;norfolk island;palau;"
    "palestine;papua new guinea;pitcairn;reunion;rwanda;saint helena;saint kitts and nevis;saint lucia;"
    "saint martin;saint pierre and miquelon;saint vincent and the grenadines;samoa;san marino;"
    "sao tome and principe;senegal;seychelles;sierra leone;sint maarten;solomon islands;somalia;south sudan;"
    "sudan;suriname;svalbard;syria;tajikistan;timor-leste;togo;tokelau;tonga;trinidad and tobago;"
    "turkmenistan;turks and caicos islands;tuvalu;uzbekistan;vanuatu;yemen;zambia;zimbabwe;"
    "turkiye;türkiye;allemagne;alemania;españa;espagne;bresil;italie;pologne;polonia;nederland;"
    "pays-bas;paises bajos;schweiz;suisse;svizzera;suiza;österreich;osterreich;autriche;méxico;"
    "mexique;perú;perou;inde;indien;kanada;royaume-uni;reino unido;irlande;irlanda;belgique;belgien;"
    "belgica;bélgica;suede;schweden;suecia;norvege;norwegen;noruega;danemark;danmark;dinamarca;"
    "finlande;finnland;finlandia;grece;griechenland;grecia;roumanie;rumänien;rumania;tschechien;"
    "ceska republika;česká republika;ungarn;hongrie;hungria;japon;japón;chine;filipinas;"
    "philippinen;pays de galles;ecosse;"
    "россия;украина;беларусь;"
    "польша;германия;франция;"
    "италия;испания;китай;"
    "япония;индия;турция;"
    "日本;中国;中國;台灣;台湾;한국;대한민국").split(";"))


_US_MARK_RE = re.compile(r"\b(?:US|USA)\b|(?i:united\s+states)")


def _state_named(state):
    s = (state or "").strip()
    return bool(s) and (s.upper() in STATE_CODES or s.lower() in STATE_BY_NAME)


def country_class(country, location="", state=""):
    """"US", "BLANK" (no usable country) or "FOREIGN"."""
    raw = (country or "").strip()
    c = raw.lower().replace(".", "").strip()
    location = location or ""
    if not c or _BLANK_RE.fullmatch(c):
        return "BLANK"
    if c in _US_COUNTRY_OK or _US_LOCAL_RE.fullmatch(c) or _US_FORM_COUNTRY_RE.fullmatch(c):
        return "US"
    if c == "georgia":
        # The country Georgia unless a US proof stands beside it: the state
        # field is the code "GA", or the location carries a GA code shape (not
        # the bare name "Georgia"), or GA beside an explicit US marker.
        if (state or "").strip().upper() == "GA":
            return "US"
        if "GA" in states_in(location) and (_US_MARK_RE.search(location)
                                            or re.search(r"(?:,|\()\s*GA\b|\bGA\b", location)):
            return "US"
        return "FOREIGN"
    if c in STATE_BY_NAME:
        return "US"
    m = _CITY_ST_RE.match(raw)
    if m and m.group(1).upper() in STATE_CODES and m.group(1).upper() in states_in(raw):
        return "US"
    up = raw.upper()
    if up in STATE_CODES:
        if up not in ISO2_COLLIDE:
            return "US"
        st = (state or "").strip()
        if _BLANK_RE.fullmatch(st):
            st = ""
        if st and st.upper() != up and not _state_named(st):
            return "FOREIGN"                    # "AB" / "GJ" / "Berlin": a foreign region
        if FOREIGN_RE.search(location):
            return "FOREIGN"
        if st.upper() == up:
            return "US"                         # the state field IS the code; a spelled-out name is not proof
        if up in states_in(location):
            if _US_MARK_RE.search(location) or STATE_CODES[up] in location.lower():
                return "US"
            for seg in location.split(";"):
                if _us_form_state(seg) == up and up in states_in(seg):
                    return "US"
        return "FOREIGN"
    if c in _COUNTRY_NAMES or up in _ISO2_ALL:
        return "FOREIGN"
    return "BLANK" if (states_in(location) or _state_named(state)) else "FOREIGN"


# ---------------------------------------------------------------------------
# Remote words and US shapes.
# ---------------------------------------------------------------------------
# "remote" is matched case-by-case with only a lowercase-letter guard so glued
# tokens ("Remote_US", "RemoteUS", "US_Remote") still count, as the old substring
# test did, while "Remoteness" does not.
REMOTE_WORDS_RE = re.compile(
    r"(?<![a-z])(?:[Rr]emote|REMOTE)(?:ly|LY)?(?![a-z])|"
    r"\b(?i:virtual|telecommut\w*|telework\w*|work(?:ing)? (?:from|at) home|wfh|"
    r"home[- ]based|anywhere in the u\.?s\.?a?)\b")


def has_remote_word(text):
    return bool(REMOTE_WORDS_RE.search(text or ""))


US_REGION_RE = re.compile(
    r"multiple states|any state|all 50 states|continental u\.?s|lower 48|\bnyc\b|new york city|"
    r"bay area|silicon valley|tri-state area|dmv area", re.I)

US_WORD_SHAPE_RE = re.compile(
    r"^(?:(?:us|usa|u\.s\.)\s*[-\u2013\u2014,:|]\s*\S|(?:us|usa)\s+(?:telecommuter|remote|virtual|wfh))", re.I)
