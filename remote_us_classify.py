#!/usr/bin/env python3
"""US-remote classifier shared by the remote workbook build.

country is blank on ~52% of remote rows and inconsistent where present
('US' / 'USA' / 'United States' / 'us'), so location and state are used as
fallbacks.  Country codes in this corpus are ISO-2, so 'CA' is Canada, 'DE' is
Germany, 'IN' is India -- and a country field that holds a code which is also a
US state code ('CA', 'MA', 'IN', ...) is read as US ONLY with proof: the state
field equals the code, or the location carries a US/USA/United States marker
and names that state, or one segment has the US form "<words>, <code>".  A
non-empty state field that is not a US state ("AB", "GJ") means foreign.  The
verdict comes from us_geo.country_class.
"""
import re

import us_geo as US_GEO

US_COUNTRY = {
    "us", "usa", "united states", "united states of america",
    "united-states", "america",
}

STATE_NAMES = list(US_GEO.STATE_CODES.values())
STATE_ABBR = set(US_GEO.STATE_CODES)

# strong = unambiguous "this is the United States" wording.
# Split case-insensitive (unambiguous words) from case-sensitive (the bare
# 'US' token, so the English pronoun 'us' in e.g. 'come join us' can't fire).
# "us only" moved to the case-insensitive side 2026-12-20 (geo-funnel F3): the
# case-sensitive `US\s*only` missed "US Only" / "US ONLY", and "us only" is not
# a pronoun use anyone writes in a location field.
STRONG_US_CI_RE = re.compile(
    r"united states of america|united states|\bu\.?s\.?a\b|\busa\b"
    r"|\bu\.s\.\B|\bus[- ]based\b|\bnationwide\b|\bus\s*only\b",
    re.I)
_SEP = r"\s*[-–—,/|()]*\s*"
STRONG_US_CS_RE = re.compile(
    r"\(US\)|\bUS" + _SEP + r"[Rr]emote\b|\b[Rr]emote" + _SEP + r"US\b"
    r"|\bUSA\b")
# ', TX' / ', TX ' / ', TX;' style segments -- uppercase only
ABBR_RE = re.compile(r",\s*([A-Z]{2})(?=\b)")
STATE_NAME_RE = re.compile(
    r"\b(" + "|".join(re.escape(s) for s in STATE_NAMES) + r")\b", re.I)
WORLD_RE = re.compile(
    r"\banywhere\b|\bworldwide\b|\bglobal(ly)?\b|\bany location\b"
    r"|\banywhere in the world\b|\bfully distributed\b", re.I)


def _strong(loc):
    return bool(STRONG_US_CI_RE.search(loc) or STRONG_US_CS_RE.search(loc))


def _norm_country(c):
    # All dots out, not just the ends (2026-11-10).  strip(".") turned
    # "U.S.A." into "u.s.a" and "U.S." into "u.s", neither of which is in
    # US_COUNTRY -- so both spellings read as a FOREIGN country.
    return c.strip().lower().replace(".", "").strip()


def us_basis(country, state, location):
    """Return '' (not US), or the reason this row is US-remote-eligible:
    'country' | 'state' | 'location' | 'worldwide-open'."""
    st = (state or "").strip()
    loc = location or ""

    cls = US_GEO.country_class(country, loc, st)
    if cls == "US":
        return "country"
    if cls == "FOREIGN":
        # an explicit foreign country only yields to unambiguous US wording
        # (multi-country postings like 'Canada; United States')
        return "location" if _strong(loc) else ""

    # country blank from here on
    if st.upper() in STATE_ABBR or st.lower() in STATE_NAMES:
        return "state"
    if _strong(loc) or STATE_NAME_RE.search(loc) or US_GEO.states_in(loc):
        return "location"
    for seg in loc.split(";"):
        if US_GEO.US_WORD_SHAPE_RE.search(seg.strip()):
            return "location"
    if US_GEO.US_REGION_RE.search(loc):
        return "location"
    if WORLD_RE.search(loc):
        return "worldwide-open"
    return ""


BASIS_RANK = {"country": 0, "state": 1, "location": 2, "worldwide-open": 3}
