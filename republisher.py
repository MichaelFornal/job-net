"""The ONE republisher test: is this copy's Apply button a republisher's?

Lives at the repo root so the master merge (all_jobs_build) and triage_load share
it.  triage_load.is_republished delegates here.  Pure string logic, no network.

Memoized on (source, host, first path segment): a 7M-row merge asks for the same
few thousand combinations.  is_republisher_url also matches a
"/jobgether"-style PATH fragment (jobs.lever.co/jobgether), so the key carries the
first path segment as well as the host; every fragment in AGG_HOSTS is single-segment.
The memo is functools.lru_cache over a scheme-less "host/segment" string, and the
decision is re-derived from that string, so the cache key is the whole input.
"""
import functools
import urllib.parse

# Hosts whose Apply button belongs to the republisher rather than the employer.
AGG_HOSTS = ("himalayas.app", "jobgether.com", "/jobgether", "welcometothejungle.com",
             "remote.io", "careerjet", "jobviewtrack.com", "linkedin.com", "glassdoor",
             "ziprecruiter", "indeed.com", "adzuna", "jooble", "talent.com",
             "simplyhired", "dice.com", "monster.com", "wellfound", "remoterocketship",
             "builtin.com", "ycombinator.com", "rr.jobsyn.org")

# Republishes, but names the employer and the role is real: stays visible.
VIS_EXEMPT_HOSTS = ("ycombinator.com",)


def is_republisher_url(url):
    """Host-anchored republisher test, for VISIBILITY (jobs.is_agg).

    A substring scan is the wrong shape for this question:
    `job-boards.greenhouse.io/ziprecruiter/jobs/7913937` is ZipRecruiter hiring
    on its OWN Greenhouse board, and a substring scan calls it a republisher
    because the employer's name happens to be an aggregator's name.  Same for
    `n2publishingglassdoor`.  That is the identical failure mode as reusing
    EXCL_SRC as an aggregator list -- a name matching in the wrong position --
    so it does not get to survive the fix for it.

    Matching rules, all anchored:
      * a dotted entry ("himalayas.app")  -> host equals it or is a subdomain
      * a bare word ("careerjet")         -> it is a whole DOT-SEPARATED LABEL
                                             of the host, which still catches
                                             careerjet.co.uk / adzuna.de but
                                             not .../ziprecruiter/jobs/...
      * a "/fragment" entry ("/jobgether")-> matched against the PATH, which is
                                             how a republisher running its own
                                             employer board gets caught:
                                             jobs.lever.co/jobgether.
    """
    sp = urllib.parse.urlsplit((url or "").lower())
    host, path = sp.netloc, sp.path
    if not host:
        return False
    if any(host == h or host.endswith("." + h) for h in VIS_EXEMPT_HOSTS):
        return False
    labels = set(host.split("."))
    for a in AGG_HOSTS:
        if a.startswith("/"):
            if path.startswith(a) or path.startswith(a[1:]):
                return True
        elif "." in a:
            if host == a or host.endswith("." + a):
                return True
        elif a in labels:
            return True
    return False


@functools.lru_cache(maxsize=200000)
def _test(source, hostseg):
    from triage.lanes import AGGREGATORS
    return (source in AGGREGATORS) or is_republisher_url(
        "https://" + hostseg if hostseg else "")


def _by_host(source, apply_url, job_url):
    u = apply_url or job_url
    if not u:
        return _test(source, "")
    i = u.find("://")
    i = 0 if i < 0 else i + 3
    j = u.find("/", i)
    if j < 0:
        return _test(source, u[i:])
    k = u.find("/", j + 1)
    return _test(source, u[i:k] if k >= 0 else u[i:])


@functools.lru_cache(maxsize=200000)
def _by_row(source, apply_url, job_url):
    return _by_host(source, apply_url, job_url)


def is_republished(source, apply_url, job_url=""):
    """Two layers: the exact (source, apply_url, job_url) triple (the merge sees
    the same pair repeatedly and a C-level cache hit is ~10x a string parse),
    then, on a miss, the (source, host/segment) memo above."""
    return _by_row(source, apply_url, job_url)
