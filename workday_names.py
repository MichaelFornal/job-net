"""workday_names -- display name for a Workday board, from its site id.

A leaf module (no ledger, no network) so tests and the alias tools can import it
cheaply: workday_fetch loads a very large posted ledger at import.  workday_fetch
re-imports every name below.

Workday exposes no company field.  The SITE id is usually the company
('Northrop_Grumman_External_Site'), but some sites are CHANNELS shared by many
tenants ('equest', 'broadbean_external', 'Lateral_Hires'); for those the tenant
id is the better name.
"""
import re

CHANNEL_SITE_WORDS = {
    "broadbean", "equest", "e quest", "linkedin", "indeed", "campus", "staff",
    "faculty", "student", "early", "private", "confidential", "university",
    "lateral", "glassdoor", "ziprecruiter", "dice", "monster", "handshake"}

_SITE_NOISE = {
    "external", "internal", "site", "sites", "careers", "career", "jobs",
    "job", "search", "portal", "ext", "int", "global", "corporate", "opening",
    "openings", "opportunities", "apply", "applicant", "candidate", "talent",
    "recruiting", "recruitment", "hiring", "gateway", "cx", "www", "main",
    "public", "default", "home", "careersite", "jobsite", "employment",
    "workday", "wd", "page", "board", "new", "live", "prod", "en", "us",
    "experienced", "professional", "hourly", "rec",
}
_CAMEL = re.compile(r"(?<=[a-z0-9])(?=[A-Z])")


def _tidy(name):
    name = re.sub(r"\s+", " ", name).strip()
    # Leave existing capitalisation alone for acronyms (RTX, NGC, BMC); only
    # title-case tokens that arrived all-lower.
    return " ".join(t if (t.isupper() or not t.islower()) else t.capitalize()
                    for t in name.split())


def _mine(site):
    """Name mined from the site id alone, or "" when nothing plausible is left."""
    raw = _CAMEL.sub(" ", site or "")
    toks = [t for t in re.split(r"[\s_\-.]+", raw) if t]
    keep = []
    for t in toks:
        if t.lower() in _SITE_NOISE or t.isdigit():
            continue
        # Sites glue the noise on ('alliancebernsteincareers',
        # 'targetcareers'), so strip a trailing noise word when what is left
        # is still a plausible name.
        for noise in ("careers", "career", "external", "jobs", "careersite"):
            if len(t) > len(noise) + 2 and t.lower().endswith(noise):
                t = t[:-len(noise)]
                break
        keep.append(t)
    if keep and max(len(t) for t in keep) >= 3:
        return _tidy(" ".join(keep))
    return ""


def _alnum(x):
    return re.sub(r"[^a-z0-9]", "", str(x or "").casefold())


# Channel names are compared SPACELESS: _mine splits camel case, so the site
# "LinkedIn" mines as "Linked In" and "ZipRecruiter" as "Zip Recruiter".
_CHANNEL_ALNUM = frozenset(_alnum(w) for w in CHANNEL_SITE_WORDS)
_alnum_cache = {}


def _alnum_set(names):
    """Spaceless copy of a (frozen) channel-name set, memoized per set."""
    if not isinstance(names, frozenset):
        return {_alnum(c) for c in names}
    r = _alnum_cache.get(names)
    if r is None:
        r = _alnum_cache[names] = {_alnum(c) for c in names}
    return r


def _is_static_channel(name):
    cf = name.casefold()
    toks = cf.split()
    return (_alnum(name) in _CHANNEL_ALNUM or cf in CHANNEL_SITE_WORDS
            or (bool(toks) and all(t in CHANNEL_SITE_WORDS for t in toks)))


def _is_channel(name, channel_names):
    return _is_static_channel(name) or _alnum(name) in _alnum_set(channel_names)


def channel_names(pairs):
    """Mined names that come out for 3 or more DISTINCT tenants: a site name
    shared across employers is a channel, not a company."""
    by = {}
    for tenant, site in pairs:
        n = _mine(site)
        if n:
            by.setdefault(n.casefold(), (n, set()))[1].add(tenant)
    return frozenset(n for n, ts in by.values() if len(ts) >= 3)


def company_of(tenant, site, channel_names=frozenset()):
    """Best-effort display name: the site id's company, else the tenant id when
    the site is a channel (CHANNEL_SITE_WORDS or a data-derived channel name)."""
    name = _mine(site)
    if name:
        # A mined name the tenant id itself starts with (bdouk/"BDO",
        # csiweb/"CSI") is the company, even if other tenants share the site.
        # Only for DATA-derived channel names: the static words (University,
        # Early, Staff) stay channels even when the tenant starts with them.
        fn, ft = _alnum(name), _alnum(tenant)
        if not _is_channel(name, channel_names) or (
                fn and ft.startswith(fn) and not _is_static_channel(name)):
            return name
    name = _tidy(_CAMEL.sub(" ", tenant or "").replace("-", " ").replace("_", " "))
    return name or tenant
