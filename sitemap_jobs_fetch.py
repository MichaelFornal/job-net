#!/usr/bin/env python3
"""sitemap_jobs_fetch.py -- careers hosts that publish a sitemap and schema.org JobPosting markup.

  SITEMAP_JOBS_BUDGET_MIN=30 python3 sitemap_jobs_fetch.py [--out contract_norm/sitemap_jobs.jsonl] [--limit-hosts N]

For each row of tenants/sitemap_hosts.csv (standing discovery's list, when it exists)
plus the tracked tenants_seed/sitemap_hosts.csv (host,company,sitemap_url,job_url_re,src;
a host in both is read from tenants/):
robots.txt first (a host whose robots.txt cannot be read is skipped; a host whose
sitemap path or job paths are disallowed for * is skipped, and its cache purged),
then the sitemap (sitemap indexes followed; RSS-style <item><link> feeds read too),
then ONLY job URLs not already in the per-host cache, at max(1.5 s, Crawl-delay).
A job page is parsed from JSON-LD JobPosting, or from the schema.org microdata that
SAP SuccessFactors RMK career sites ("/job/<slug>/<id>/") emit instead -- measured
2026-11-18: careers.ll.mit.edu and careers.fitch.group serve microdata, no JSON-LD.
Country comes from the markup (cc.jobposting_geo), never hard-coded; an undated page
leaves posted "".  A URL that gives no JobPosting is remembered for 7 days.

At most MAX_PER_HOST (200; env SITEMAP_JOBS_MAX_PER_HOST) new job pages are fetched per host per run, so one huge
sitemap cannot eat the budget; the rest arrive on later runs.  Cache
sitemap_jobs_cache.json (beside --out) = {host: {url: row | {"_miss": date}}};
cached URLs that left the sitemap are dropped.  The output is rewritten from the
cache: rows seen in this run's sitemap get seen_on=today, rows of hosts not reached
this run keep their old seen_on and age out after KEEP_DAYS.

Never touches career{N}.successfactors.* (robots Disallow: / -- see successfactors_fetch).
Refusal = 403/429/503/challenge: back off 30 s then 60 s, give the host up on the 3rd.
Hosts run least-recently-attempted first (sitemap_jobs_state.json beside --out), so a
budget stop never starves the tail of the CSV.  CSV host / allow_hosts values are
canonicalised (case, trailing dot, IDN -> punycode) before use.
Exit 1 when a host was given up, a page failed after retries, a host could not be
reached (network error, 5xx, DNS failure on its robots.txt or every sitemap), or no
host succeeded at all; 0 for a clean run or a budget stop.
"""
import argparse
import csv
import html as htmlmod
import json
import ipaddress
import os
import re
import socket
import sys
import time
from datetime import date, datetime, timedelta, timezone
from urllib.parse import quote, urljoin, urlsplit

from urllib3.util import parse_url

import requests

import contract_common as cc

BASE = os.path.dirname(os.path.abspath(__file__))
HOSTS_CSV = os.path.join(BASE, "tenants", "sitemap_hosts.csv")         # gitignored, generated
SEED_CSV = os.path.join(BASE, "tenants_seed", "sitemap_hosts.csv")     # tracked seed list
DEFAULT_OUT = os.path.join(cc.NORM_DIR, "sitemap_jobs.jsonl")
SPACING = 1.5
BACKOFF0 = 30
KEEP_DAYS = 30
MISS_DAYS = 7
MAX_PER_HOST = 200
MAX_SITEMAPS = 40            # sitemap files read per host (index children included)
FLUSH_EVERY = 100            # job pages
DEFAULT_JOB_RE = r"/job/[^/]+/\d+/?"


MAX_HOPS = 3
SHRINK_KEY = "__shrink__"       # host-cache marker row (a _miss dict, never emitted)
BLOCKED = -1                     # Client.get status for a URL the SSRF guard refused


def _public_ip(ip):
    """True only for a globally routable address (is_global refuses loopback, private,
    link-local, CGNAT 100.64/10, multicast, reserved, unspecified, documentation...)."""
    try:
        a = ipaddress.ip_address(ip.split("%")[0])
    except ValueError:
        return False
    m = getattr(a, "ipv4_mapped", None)
    if m is not None:
        a = m
    return a.is_global and not a.is_multicast


_PATH_SAFE = "/%:@!$&'()*+,;=-._~"


def canon_url(url):
    """The URL REBUILT from validated parts (scheme://host[:port]path?query), or None.

    Refuses backslashes, userinfo, control characters, odd ports, IP-literal-shaped
    authorities, non-http(s), and any URL on which urlsplit and urllib3 (what requests
    connects with) disagree about the host -- `https://127.0.0.1:8766\\@h.test/`
    splits to h.test but connects to 127.0.0.1.  Spaces and other unsafe ASCII / non-ASCII
    in the path or query are percent-encoded; an IDN host is converted to punycode; a
    trailing host dot and a default port (:443 on https, :80 on http) are dropped."""
    if not isinstance(url, str) or "\\" in url or any(c < " " or c == "\x7f" for c in url):
        return None
    url = url.strip(" ")
    try:
        sp = urlsplit(url)
        host, port = sp.hostname, sp.port
    except ValueError:
        return None
    if sp.scheme not in ("http", "https") or "@" in sp.netloc or not host or ":" in host:
        return None
    if port not in (None, 80, 443):
        return None
    try:
        host = host.lower().rstrip(".").encode("idna").decode("ascii")
    except UnicodeError:
        return None
    if not host or "%" in host or " " in host:
        return None
    path = quote(sp.path or "/", safe=_PATH_SAFE)
    q = quote(sp.query, safe=_PATH_SAFE + "?")
    default = 443 if sp.scheme == "https" else 80
    out = "%s://%s%s%s%s" % (sp.scheme, host, ":%d" % port if port and port != default else "",
                             path, "?" + q if q else "")
    try:
        u3 = parse_url(out)
    except Exception:
        return None
    if (u3.host or "").lower().rstrip(".") != host:
        return None
    return out


def _pq(url):
    sp = urlsplit(url)
    return (sp.path or "/") + ("?" + sp.query if sp.query else "")


class Stop(Exception):
    """Budget spent: stop the whole run cleanly."""


class HostGone(Exception):
    """This host refused 3x: give it up, carry on with the next."""


# ---- robots --------------------------------------------------------------
def robots_ok(robots_txt, path):
    """True when `path` (with query) is allowed for User-agent * under RFC 9309."""
    return cc.robots_checker(robots_txt or "")(path)


def robots_sitemaps(robots_txt):
    return [m.strip() for m in re.findall(r"(?im)^\s*sitemap\s*:\s*(\S+)", robots_txt or "")]


def robots_delay(robots_txt):
    """Crawl-delay seconds for the * group (0 when absent or junk); grouped
    User-agent lines read as one group (cc.star_rules)."""
    for k, v in cc.star_rules(robots_txt):
        if k == "crawl-delay":
            try:
                return min(max(float(v), 0.0), 30.0)
            except ValueError:
                return 0.0
    return 0.0


# ---- sitemap -------------------------------------------------------------
_DESC = re.compile(r"<description>.*?</description>", re.S | re.I)
_LOC = re.compile(r"<loc>\s*(?:<!\[CDATA\[)?\s*([^<\]]+?)\s*(?:\]\]>)?\s*</loc>", re.I)
_ITEM_LINK = re.compile(r"<item>.*?<link>\s*([^<\s]+)\s*</link>", re.S | re.I)


def parse_sitemap(xml, job_url_re, fetch=None, depth=2, _seen=None):
    """Job URLs (matching job_url_re) in a urlset or an RSS-style feed.  A
    <sitemapindex> is followed through fetch(url) -> xml text | None, `depth`
    levels deep; with no fetch an index yields nothing."""
    xml = xml or ""
    rx = re.compile(job_url_re)
    seen = _seen if _seen is not None else set()
    out = []
    if re.search(r"<sitemapindex", xml, re.I):
        if fetch is None or depth <= 0:
            return []
        for child in _LOC.findall(xml):
            child = htmlmod.unescape(child)
            if child in seen or len(seen) >= MAX_SITEMAPS:
                continue
            seen.add(child)
            out.extend(parse_sitemap(fetch(child), job_url_re, fetch, depth - 1, seen))
    else:
        xml = _DESC.sub("", xml)
        urls = _LOC.findall(xml) or _ITEM_LINK.findall(xml)
        out = [htmlmod.unescape(u) for u in urls]
    got, dup = [], set()
    for u in out:
        try:
            ok = u not in dup and rx.search(urlsplit(u).path)
        except ValueError:                      # malformed <loc>: skip it, not the run
            continue
        if ok:
            dup.add(u)
            got.append(u)
    return got


# ---- job page ------------------------------------------------------------
_LD = re.compile(r'<script[^>]*type=["\']application/ld\+json["\'][^>]*>(.*?)</script>', re.S | re.I)
_META = re.compile(r"<meta\b[^>]*>", re.I)
_ATTR = re.compile(r'([\w:-]+)\s*=\s*(?:"([^"]*)"|\'([^\']*)\')')
_H_TITLE = re.compile(r'itemprop=["\']title["\'][^>]*>(.*?)</', re.S | re.I)
_TAG = re.compile(r"<[^>]+>")
_US_DATE = re.compile(r"[A-Za-z]{3}\s+([A-Za-z]{3})\s+(\d{1,2})\s+[\d:]+\s+\w+\s+(\d{4})$")
_MONTHS = {m: i + 1 for i, m in enumerate("Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split())}


def _find_jobposting(obj):
    if isinstance(obj, list):
        for o in obj:
            r = _find_jobposting(o)
            if r:
                return r
    elif isinstance(obj, dict):
        t = obj.get("@type")
        if t == "JobPosting" or (isinstance(t, list) and "JobPosting" in t):
            return obj
        return _find_jobposting(obj.get("@graph"))
    return None


def _ld_jobposting(html):
    for m in _LD.finditer(html or ""):
        try:
            d = json.loads(m.group(1).strip())
        except ValueError:
            continue
        jp = _find_jobposting(d)
        if jp:
            return jp
    return None


def _microdata_jobposting(html):
    """An ld-shaped dict from schema.org microdata <meta itemprop=...> tags, or None."""
    if not re.search(r"schema\.org/JobPosting", html or "", re.I):
        return None
    meta = {}
    for tag in _META.findall(html):
        a = {k.lower(): (v1 or v2) for k, v1, v2 in _ATTR.findall(tag)}
        if a.get("itemprop") and "content" in a:
            meta.setdefault(a["itemprop"], htmlmod.unescape(a["content"]).strip())
    m = _H_TITLE.search(html)
    title = htmlmod.unescape(_TAG.sub("", m.group(1))).strip() if m else ""
    if not title:
        return None
    addr = {"addressLocality": meta.get("addressLocality", ""), "addressRegion": meta.get("addressRegion", ""),
            "addressCountry": meta.get("addressCountry", "")}
    return {"@type": "JobPosting", "title": title, "datePosted": meta.get("datePosted", ""),
            "hiringOrganization": meta.get("hiringOrganization", ""),
            "jobLocation": {"address": addr} if any(addr.values()) else {}}


def _posted(v):
    if not v:
        return ""
    s = str(v).strip()
    d = cc.ymd(iso=s)
    if d:
        return d
    m = _US_DATE.search(s)                      # "Tue Nov 10 00:00:00 UTC 2026" (RMK microdata)
    if m and m.group(1) in _MONTHS:
        try:
            return date(int(m.group(3)), _MONTHS[m.group(1)], int(m.group(2))).isoformat()
        except ValueError:
            return ""
    return ""


def job_id_of(url):
    segs = [s for s in urlsplit(url).path.split("/") if s]
    for s in reversed(segs):
        if s.isdigit():
            return s
    return "/".join(segs)[:80]


def parse_jobposting_html(html, host, url="", company=""):
    """A cc.row for the JobPosting in `html` (JSON-LD, else microdata); None when
    there is no usable posting."""
    jp = _ld_jobposting(html) or _microdata_jobposting(html)
    if not jp:
        return None
    title = htmlmod.unescape(str(jp.get("title") or jp.get("name") or "")).strip()
    if not title:
        return None
    org = jp.get("hiringOrganization")
    if isinstance(org, list):
        org = org[0] if org else ""
    if isinstance(org, dict):
        org = org.get("name")
    g = cc.jobposting_geo(jp)
    emp = jp.get("employmentType")
    if isinstance(emp, list):
        emp = ", ".join(str(x) for x in emp)
    r = cc.row(
        source="sitemap", source_type="ats",
        job_id="%s:%s" % (host, job_id_of(url)) if url else host,
        title=title, company=str(org or company or "").strip(),
        employment_type=str(emp or "").replace("_", " ").title() if emp else "",
        city=g["city"], state=g["state"], country=g["country"], location=g["location"],
        remote=g["remote"], posted=_posted(jp.get("datePosted")),
        apply_url=url, job_url=url, board=host)
    return cc.safe_row(r)


# ---- http ----------------------------------------------------------------
class Client:
    """One politeness domain per host: spacing, refusal counter, 30 s backoff."""

    def __init__(self, deadline, sess=None, sleep=time.sleep, resolver=None):
        self.s = sess or cc.session()
        self.resolver = resolver or socket.getaddrinfo
        self.allowed = set()            # hostnames this seed row may fetch
        self._ok = {}                   # per-host resolution verdict cache
        self.dns_fail = set()           # hosts whose name did not resolve (a failure, not a refusal)
        self.robots = {}                # host -> allowed(path?query) from that host's own robots.txt
        self.deadline = deadline
        self.sleep = sleep
        self.last = 0.0
        self.refusals = 0
        self.requests = 0
        self.delay = SPACING
        self.failed = 0                 # pages that failed after retries (not 404)

    def new_host(self, delay=0.0, allow=None):
        self.refusals = 0
        self.delay = max(SPACING, delay)
        if allow is not None:
            self.allowed = {a.lower() for a in allow}
            self.robots = {}

    def host_ok(self, host):
        """Public, resolvable, not an IP literal (cached per host)."""
        host = (host or "").lower().rstrip(".")
        if host in self._ok:
            return self._ok[host]
        ok = False
        if host and not re.fullmatch(r"[\d.]+|[0-9a-f:]+", host) and "[" not in host:
            try:
                ips = {ai[4][0] for ai in self.resolver(host, None)}
                ok = bool(ips) and all(_public_ip(i) for i in ips)
                if not ips:
                    self.dns_fail.add(host)
            except OSError:
                ok = False
                self.dns_fail.add(host)
            except UnicodeError:
                ok = False
        self._ok[host] = ok
        return ok

    def canon(self, url):
        """The rebuilt URL when it passes every rule (scheme, shape, allowed host,
        public address), else None."""
        u = canon_url(url)
        if u is None:
            return None
        host = urlsplit(u).hostname
        return u if host in self.allowed and self.host_ok(host) else None

    def url_ok(self, url):
        return self.canon(url) is not None

    def robots_ok(self, url):
        """True unless the URL's own host has a loaded robots.txt that disallows it."""
        u = self.canon(url)
        if u is None:
            return False
        fn = self.robots.get(urlsplit(u).hostname)
        return fn is None or fn(_pq(u))

    def _refuse(self):
        self.refusals += 1
        if self.refusals >= 3:
            raise HostGone("host refused 3x")
        self.sleep(BACKOFF0 * 2 ** (self.refusals - 1))

    def get(self, url, accept="*/*"):
        """(status, text).  status 0 = unreachable after retries.  Raises Stop on
        budget, HostGone on 3 consecutive refusals."""
        nerr = 0
        url = self.canon(url)
        if url is None or not self.robots_ok(url):
            return BLOCKED, ""
        hops = 0
        while True:
            if time.time() >= self.deadline:
                raise Stop("budget")
            gap = self.delay - (time.time() - self.last)
            if gap > 0:
                self.sleep(gap)
            self.last = time.time()
            self.requests += 1
            try:
                r = self.s.get(url, timeout=40, headers={"Accept": accept}, allow_redirects=False)
            except requests.RequestException:
                nerr += 1
                if nerr > 2:
                    return 0, ""
                self.sleep(2 * nerr)
                continue
            st, txt = r.status_code, r.text or ""
            if st in (301, 302, 303, 307, 308):
                hdrs = getattr(r, "headers", None) or {}
                nxt = self.canon(urljoin(url, hdrs.get("Location") or hdrs.get("location") or ""))
                hops += 1
                if hops > MAX_HOPS or nxt is None or not self.robots_ok(nxt):
                    return BLOCKED, ""      # off-host / private / robots / too many hops: not followed
                url = nxt
                continue
            if st in (403, 429, 503) or cc.is_challenge(st, txt):
                self._refuse()
                continue
            self.refusals = 0
            return st, txt


# ---- one host ------------------------------------------------------------
_SF_HOST = re.compile(r"(^|\.)(successfactors\.(com|eu)|sapsf\.(com|eu))$", re.I)


def _is_sf(host):
    return bool(_SF_HOST.search((host or "").strip().lower()))


def _read_robots(client, host):
    """(status, text) for host's robots.txt; 404/410 = no rules."""
    st, txt = client.get("https://%s/robots.txt" % host, "text/plain")
    return (200, "") if st in (404, 410) else (st, txt)


def _unreachable(client, url, st):
    """True when a fetch failed for want of the host (network error after retries,
    5xx, or a name that did not resolve), as opposed to a refusal or a policy block."""
    return st == 0 or st >= 500 or (st == BLOCKED and (urlsplit(url).hostname or "") in client.dns_fail)


def canon_host(h):
    """A CSV host value as the fetcher compares hosts: stripped, lower-case, no trailing
    dot, IDN -> punycode; "" when it is not a plausible hostname."""
    h = (h or "").strip().lower().rstrip(".")
    if not h:
        return ""
    try:
        h = h.encode("idna").decode("ascii")
    except UnicodeError:
        return ""
    lab = r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?"
    return h if re.fullmatch(r"%s(?:\.%s)+" % (lab, lab), h) else ""


def fetch_host(h, client, cache, today, max_pages=None):
    """Process one seed row.  cache is this host's {url: row | {"_miss": date}}
    (mutated).  Returns (status, n_new) with status in ok | robots | skipped | failed
    (the host could not be reached: network error, 5xx, DNS); HostGone is raised on
    refusals."""
    host = canon_host(h["host"]) or h["host"].strip().lower()
    max_pages = max_pages or int(os.environ.get("SITEMAP_JOBS_MAX_PER_HOST") or MAX_PER_HOST)
    extra = [x for x in (canon_host(y) for y in (h.get("allow_hosts") or "").split()) if x and not _is_sf(x)]
    allow = {host} | set(extra)
    client.new_host(allow=allow)
    st, rtxt = _read_robots(client, host)
    if st != 200:
        if _unreachable(client, "https://%s/" % host, st):
            print("  %-34s robots.txt unreachable (%s): host FAILED" % (
                host, "DNS" if st == BLOCKED else "HTTP %s" % st), flush=True)
            return "failed", 0
        print("  %-34s robots.txt unreadable (HTTP %s): host skipped" % (host, st), flush=True)
        return "skipped", 0
    robots = {host: cc.robots_checker(rtxt)}
    delay = robots_delay(rtxt)
    for x in extra:                           # each allowed host answers to its OWN robots.txt
        if x == host:
            continue
        xs, xt = _read_robots(client, x)
        if xs == 200:
            robots[x] = cc.robots_checker(xt)
            delay = max(delay, robots_delay(xt))
        else:
            allow.discard(x)
            print("  %-34s allow_hosts %s: robots.txt unreadable, host dropped" % (host, x), flush=True)
    client.new_host(delay, allow=allow)
    client.robots = robots
    jre = (h.get("job_url_re") or "").strip() or DEFAULT_JOB_RE
    net_fail = []

    def fetch_xml(u):
        s, t = client.get(u, "application/xml,text/xml,*/*")   # robots-checked inside get
        if _unreachable(client, u, s):
            net_fail.append(s)
        return t if s == 200 else None

    # Sitemap candidates in order: the CSV value, robots "Sitemap:" lines, /sitemap.xml.
    cands, seen_c = [], set()
    for u in [(h.get("sitemap_url") or "").strip()] + robots_sitemaps(rtxt) + ["https://%s/sitemap.xml" % host]:
        cu = client.canon(u) if u else None
        if cu and cu not in seen_c:
            seen_c.add(cu)
            cands.append(cu)
    urls, read_empty, blocked = None, False, 0
    for sm in cands:
        if not client.robots_ok(sm):
            blocked += 1
            continue
        root = fetch_xml(sm)
        if root is None:
            continue
        got = parse_sitemap(root, jre, fetch_xml)
        if got:
            urls = got
            break
        read_empty = True
    if not urls and net_fail:
        print("  %-34s sitemap unreachable (HTTP %s): host FAILED" % (host, net_fail[0]), flush=True)
        return "failed", 0
    if urls is None:
        if read_empty:
            urls = []
        elif cands and blocked == len(cands):
            cache.clear()
            print("  %-34s robots disallows every sitemap: host skipped" % host, flush=True)
            return "robots", 0
        else:
            print("  %-34s sitemap unreadable: host skipped" % host, flush=True)
            return "skipped", 0
    urls = [client.canon(u) for u in urls]
    urls = list(dict.fromkeys(u for u in urls if u))
    n_all = len(urls)
    urls = [u for u in urls if client.robots_ok(u)]      # each URL against ITS host's robots
    if n_all and not urls:
        cache.clear()
        print("  %-34s robots disallows every job page: host skipped" % host, flush=True)
        return "robots", 0
    # Shrink guard: a sitemap that empties or collapses (>80%) against the RECENT cache is
    # suspect (a half-loaded feed would purge the host).  Held once; accepted when it is
    # still true on a LATER run (marker SHRINK_KEY = date first seen).
    cut = (date.fromisoformat(today) - timedelta(days=KEEP_DAYS)).isoformat()
    have = sum(1 for k, c in cache.items() if k != SHRINK_KEY and "_miss" not in c
               and (c.get("seen_on") or today) >= cut)
    if not urls or (have >= 5 and len(urls) < 0.2 * have):
        first = (cache.get(SHRINK_KEY) or {}).get("seen_on")
        if not first or first >= today:
            cache[SHRINK_KEY] = {"_miss": today, "seen_on": today}
            print("  %-34s sitemap parsed to %d url(s) against %d recent cached: held one run"
                  % (host, len(urls), have), flush=True)
            return "skipped", 0
        print("  %-34s shrink repeated since %s: accepted" % (host, first), flush=True)
    cache.pop(SHRINK_KEY, None)
    live = set(urls)
    for u in [u for u in cache if u not in live and u != SHRINK_KEY]:      # left the sitemap: gone
        del cache[u]
    cutoff = (date.fromisoformat(today) - timedelta(days=MISS_DAYS)).isoformat()
    todo = []
    for u in urls:
        c = cache.get(u)
        if c is None or ("_miss" in c and c["_miss"] < cutoff):
            todo.append(u)
        elif "_miss" not in c:
            c["seen_on"] = today                         # still listed: refresh its window
    n_new = 0
    for u in todo[:max_pages]:
        s, txt = client.get(u, "text/html,*/*")
        if s == 200:
            r = parse_jobposting_html(txt, host, u, company=h.get("company", ""))
            if r:
                cache[u] = cc.stamp_seen(r, today)
                n_new += 1
            else:
                cache[u] = {"_miss": today}
        elif s in (404, 410, BLOCKED):                   # retry after MISS_DAYS, not nightly
            cache[u] = {"_miss": today}
        else:
            client.failed += 1
    print("  %-34s sitemap=%d new=%d cached=%d%s" % (
        host, len(urls), n_new, sum(1 for c in cache.values() if "_miss" not in c),
        " (%d more next run)" % (len(todo) - max_pages) if len(todo) > max_pages else ""), flush=True)
    return "ok", n_new


def load_hosts(path=None):
    """Seed rows; host and allow_hosts values canonicalised (canon_host: case,
    trailing dot, IDN -> punycode; junk dropped); successfactors.* / sapsf.* hosts
    (robots Disallow: /) are excluded as seed hosts and from allow_hosts.
    No path: HOSTS_CSV (tenants/) then SEED_CSV (tenants_seed/), first row per host wins."""
    if path is None:
        out, seen = [], set()
        for r in load_hosts(HOSTS_CSV) + load_hosts(SEED_CSV):
            if r["host"] not in seen:
                seen.add(r["host"])
                out.append(r)
        return out
    if not os.path.exists(path):
        return []
    out = []
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            raw = (r.get("host") or "").strip()
            host = canon_host(raw)
            if not host:
                if raw:
                    print("  sitemap_hosts: %r is not a hostname, row skipped" % raw, flush=True)
                continue
            if _is_sf(host):
                continue
            r["host"] = host
            r["allow_hosts"] = " ".join(x for x in (canon_host(y) for y in (r.get("allow_hosts") or "").split())
                                        if x and not _is_sf(x))
            out.append(r)
    return out


def write_rows(out, cache, today, keep_days=KEEP_DAYS):
    cut = (date.fromisoformat(today) - timedelta(days=keep_days)).isoformat()
    n = 0
    tmp = out + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        for host in sorted(cache):
            for u, r in cache[host].items():
                if "_miss" in r or (r.get("seen_on") or today) < cut:
                    continue
                f.write(json.dumps(r) + "\n")
                n += 1
    os.replace(tmp, out)
    return n


def main(argv=None, client=None, hosts=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=DEFAULT_OUT)
    ap.add_argument("--limit-hosts", type=int, default=None)
    a = ap.parse_args(argv)
    budget = float(os.environ.get("SITEMAP_JOBS_BUDGET_MIN", "30")) * 60
    t0 = time.time()
    out = os.path.abspath(a.out)
    os.makedirs(os.path.dirname(out), exist_ok=True)
    cache_path = os.path.join(os.path.dirname(out), "sitemap_jobs_cache.json")
    cache = cc.load_state(cache_path)
    st_path = os.path.join(os.path.dirname(out), "sitemap_jobs_state.json")
    sst = cc.load_state(st_path)
    att = sst.setdefault("__attempt__", {})
    today = datetime.now(timezone.utc).date().isoformat()
    cl = client or Client(t0 + budget)
    rows = hosts if hosts is not None else load_hosts()
    for h in rows:
        h["host"] = canon_host(h["host"]) or h["host"].strip().lower()
    # least-recently-attempted first (never attempted first), stable by CSV order
    rows = [h for _, h in sorted(enumerate(rows), key=lambda ih: (att.get(ih[1]["host"], ""), ih[0]))]
    if a.limit_hosts:
        rows = rows[:a.limit_hosts]
    gone, skipped, failed, done, n_new, stopped, errs, tried = [], [], [], 0, 0, False, [], 0
    for i, h in enumerate(rows):
        host = h["host"]
        hc = cache.setdefault(host, {})
        att[host] = datetime.now(timezone.utc).isoformat(timespec="microseconds")
        tried += 1
        try:
            status, n = fetch_host(h, cl, hc, today)
        except Stop:
            stopped = True
            break
        except HostGone:
            gone.append(host)
            print("  %-34s refused 3x: host given up" % host, flush=True)
            continue
        except Exception as e:                  # one bad host must not end the run
            errs.append(host)
            print("  %-34s FAILED %s: %s" % (host, type(e).__name__, e), flush=True)
            continue
        finally:
            if (i + 1) % 5 == 0:
                cc.save_state(cache_path, cache)
                cc.save_state(st_path, sst)
        n_new += n
        if status == "ok":
            done += 1
        elif status == "skipped":
            skipped.append(host)
        elif status == "failed":
            failed.append(host)
    for host in [k for k, v in cache.items() if not v and k not in {r["host"] for r in rows}]:
        del cache[host]
    cc.save_state(cache_path, cache)
    cc.save_state(st_path, sst)
    total = write_rows(out, cache, today)
    if gone or cl.failed or errs or failed:
        why, rc = "%d host(s) given up, %d unreachable, %d errored, %d page(s) failed" % (
            len(gone), len(failed), len(errs), cl.failed), 1
    elif tried and not done:
        why, rc = "no host succeeded (%d tried)" % tried, 1
    elif stopped:
        why, rc = "budget stop", 0
    else:
        why, rc = "clean", 0
    print("sitemap_jobs: %d hosts ok, %d skipped, %d unreachable, %d given up; %d new rows, %d rows out, "
          "%d requests, %.0fs; %s (rc=%d)"
          % (done, len(skipped), len(failed), len(gone), n_new, total, cl.requests, time.time() - t0, why, rc))
    return rc


if __name__ == "__main__":
    sys.exit(main())
