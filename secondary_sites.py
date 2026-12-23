#!/usr/bin/env python3
"""Secondary career sites of tenants jb already knows (SI-1 layer 2).

A tenant jb scrapes usually has MORE portals than the one the corpus happened
to link to.  Two enumerators, both rotated oldest-checked-first inside a wall
clock budget and re-checked every 30 days (secondary_sites_state.json):

  Workday  https://<tenant>.<pod>.myworkdayjobs.com/robots.txt lists every
           site the tenant publishes (Sitemap: and Allow: lines).  Sites not
           yet in tenants/workday.csv are added as src="robots" rows.
  iCIMS    a scraped tenant is "<prefix>-<co>" (careers-libertymutual).  The
           same <co> often also runs campus-, internal-, professional- ...
           portals.  Each unknown prefix is probed at
           https://<p>-<co>.icims.com/jobs/search?ss=1 ; a real portal answers
           200 with iCIMS markup, a missing one answers 404 "gone:".  This is a
           GUESS-probe, so it honours the candidate host's robots.txt, treats a
           challenge page as blocked, and is capped per run (budget, --limit)
           and per company (len(ICIMS_PREFIXES) probes).

  --seed-finds DIR  one-shot: seed the magap scouts' NEW / *_UNLISTED finds
           (workday, icims, oracle, taleo) into the TRACKED tenants_seed/ lists
           with src="magap".  ats_mine_tenants merges tenants_seed/<fam>.csv;
           workday seeds are applied to tenants/workday.csv here (the miner does
           not merge a workday seed).

Every write to a tenant list goes through candidates_common (csv_lock +
write_rows / locked_merge), never a bare open("w").

    secondary_sites.py [--tenants-dir DIR] [--state-dir DIR] [--seed-dir DIR]
                       [--budget-min N] [--limit N] [--dry-run]
                       [--seed-finds DIR] [--only workday,icims]
"""
import argparse
import csv
import datetime
import json
import os
import re
import sys
import time
from urllib.parse import urlparse

import requests

import candidates_common as cand
import contract_common as cc

BASE = os.path.dirname(os.path.abspath(__file__))
STATE_NAME = "secondary_sites_state.json"
RECHECK_DAYS = 30
SPACING = 1.0                      # seconds between requests
TIMEOUT = 20
ICIMS_PREFIXES = ("careers", "campus", "jobs", "external",
                  "analystcareers", "associatecareers", "uscareers",
                  "hourly", "professional")
WD_COLS = ["tenant", "wd_host", "site", "n_rows", "example_url", "wd_domain", "src"]
ICIMS_COLS = ["tenant", "n_rows", "example_url", "src"]
# Names Workday robots.txt carries that are not career sites.
_WD_NOT_SITE = {"refreshfacet", "wday", "fs", "assets", "cx", "sitemap.xml",
                "robots.txt", "login", "account", "apply", "api"}
# Sites that are never public career portals.
_WD_PRIVATE = re.compile(r"private|hidden|internal|employee|temp-gateway",
                         re.I)
STRIKES_KEY = "__strikes"
SHORT_RECHECK_DAYS = 3
STRIKES_TO_SHORT = 2
STRIKES_TO_LONG = 3
BACKOFF = (30, 60)               # seconds after the 1st / 2nd 429 on a host
WORKDAY_SHARE = 0.6              # of the budget; iCIMS gets the rest (and slack)
_LOCALE = re.compile(r"^[a-z]{2}(?:-[A-Za-z]{2})?$")
_ICIMS_MARK = re.compile(r"icims_content|icims_iframe|iCIMS_JobsTable|"
                         r"iCIMS_MainWrapper|/jobs/\d+/", re.I)
_TITLE = re.compile(r"<title>(.*?)</title>", re.I | re.S)
# A tenant label safe to put in a hostname: no dots, slashes, ports or userinfo.
_TENANT_OK = re.compile(r"[a-z0-9][a-z0-9_-]*", re.I)
# The portal prefixes an iCIMS tenant is split on (<prefix>-<co>): the probe set,
# plus the portal words seen in tenants/icims.csv (2026-11-19 census: careers 440,
# uscareers 15, jobs 15, employees 9, globalcareers 9, nursing, field, clinical,
# usjobs, enapply ...).  Anything else is part of the company name: "smith-nephew"
# is one company, not prefix "smith" + company "nephew".
_ICIMS_SPLIT = re.compile(
    r"(?:%s|[a-z]{0,16}(?:careers?|jobs|apply)\d*|careers[a-z]{0,6}\d*|"
    r"campus|external|internal|employees|university|universityprograms|hourly|"
    r"professional|field|franchise|clinical|clinicalexternal|nursing|staff|"
    r"physicians|faculty|global|talent|associates|international|management|emea|"
    r"canada|uk|us|australia|carrieres)" % "|".join(ICIMS_PREFIXES))


def tenant_ok(t):
    """True for a tenant that can be used as a hostname label."""
    return bool(t) and bool(_TENANT_OK.fullmatch(t))


def _today():
    return datetime.date.today()


def _iso(d):
    return d.isoformat()


# ---------------------------------------------------------------- parsing
def parse_workday_robots(text, host=None):
    """Ordered, de-duplicated site names a Workday robots.txt publishes.

    The format (verified on a live tenant) is
        Sitemap: https://<t>.<pod>.myworkdayjobs.com/<Site>/siteMap.xml
        User-agent: *
        Allow: /<Site>/
        Disallow: /refreshFacet/
    so sites come from the Sitemap and Allow lines (a leading locale segment,
    /en-US/<Site>/, is skipped); Disallow lines, the platform's own paths and
    private-looking sites never count.  With `host`, a Sitemap line pointing at
    another host is ignored."""
    out, seen = [], set()

    def first_site(path):
        parts = [p for p in path.split("/") if p]
        if parts and _LOCALE.match(parts[0]) and len(parts) > 1:
            parts = parts[1:]
        return parts[0] if parts else ""

    for raw in (text or "").splitlines():
        line = raw.strip()
        m = re.match(r"(?i)sitemap:\s*(\S+)", line)
        if m:
            u = urlparse(m.group(1))
            if host and u.netloc and u.netloc.lower() != host.lower():
                continue
            name = first_site(u.path)
        else:
            m = re.match(r"(?i)allow:\s*(/[^\s*$?]*)", line)
            name = first_site(m.group(1)) if m else ""
        if (not name or name.lower() in _WD_NOT_SITE or _LOCALE.match(name)
                or name.lower().endswith((".xml", ".txt"))
                or _WD_PRIVATE.search(name)):
            continue
        if name.lower() not in seen:
            seen.add(name.lower())
            out.append(name)
    return out


def new_workday_sites(text, known_sites, host=None):
    """Sites in the robots text that `known_sites` (case-insensitive) lacks."""
    have = {s.lower() for s in known_sites}
    return [s for s in parse_workday_robots(text, host) if s.lower() not in have]


def icims_split(tenant):
    """("careers", "libertymutual") for "careers-libertymutual"; None when the
    tenant carries no <known prefix>-<co> shape ("smith-nephew" is a company,
    so it never yields a "nephew" to probe) or is not a valid host label."""
    t = (tenant or "").strip().lower()
    if "-" not in t or not tenant_ok(t):
        return None
    p, co = t.split("-", 1)
    if not (p and co and _ICIMS_SPLIT.fullmatch(p)):
        return None
    return p, co


def icims_prefix_candidates(known_tenants, prefixes=ICIMS_PREFIXES):
    """{co: [candidate tenant, ...]} -- for each <co> seen among the known
    <prefix>-<co> tenants, every prefix in `prefixes` whose "<p>-<co>" is not
    already a known tenant."""
    known = {(t or "").strip().lower() for t in known_tenants}
    cos = {}
    for t in sorted(known):
        sp = icims_split(t)
        if sp and tenant_ok(sp[1]):
            cos.setdefault(sp[1], None)
    out = {}
    for co in cos:
        cands = ["%s-%s" % (p, co) for p in prefixes if "%s-%s" % (p, co) not in known]
        if cands:
            out[co] = cands
    return out


def icims_is_portal(status, body):
    """A real iCIMS portal: 200, not a "gone:" page, not a challenge, iCIMS
    listing markup present."""
    if status != 200 or not body:
        return False
    if cc.is_challenge(status, body):
        return False
    m = _TITLE.search(body[:4000])
    if m and m.group(1).strip().lower().startswith("gone:"):
        return False
    return bool(_ICIMS_MARK.search(body))


# ---------------------------------------------------------------- state
def due(keys, state, today=None, recheck_days=RECHECK_DAYS):
    """Keys not checked inside the last `recheck_days`, oldest check first
    (never-checked first, ties by key)."""
    today = today or _today()
    cut = _iso(today - datetime.timedelta(days=recheck_days))
    out = [k for k in keys if (state.get(k) or "") <= cut]
    out.sort(key=lambda k: (state.get(k) or "", k))
    return out


def stamp(state, key, today=None, final=True):
    """Record a check.  A FINAL answer (robots Disallow, 404/410, a parsed
    robots) re-checks in RECHECK_DAYS.  A transient failure (challenge, status
    0, 403, 429, 5xx) is a strike: the 2nd consecutive strike stamps for a short
    re-check (SHORT_RECHECK_DAYS) and the 3rd for the full RECHECK_DAYS, so a flaky key neither stalls the rotation on
    itself nor burns the budget every run.  A strike-1 key stays unstamped."""
    today = today or _today()
    strikes = state.setdefault(STRIKES_KEY, {})
    if final:
        strikes.pop(key, None)
        state[key] = _iso(today)
        return
    n = strikes.get(key, 0) + 1
    strikes[key] = n
    if n >= STRIKES_TO_LONG:
        state[key] = _iso(today)              # persistently failing: 30 days
    elif n >= STRIKES_TO_SHORT:
        state[key] = _iso(today - datetime.timedelta(days=RECHECK_DAYS - SHORT_RECHECK_DAYS))


# ---------------------------------------------------------------- csv io
def _read(path):
    if not os.path.exists(path):
        return [], []
    with open(path, newline="", encoding="utf-8") as f:
        rd = csv.DictReader(f)
        return list(rd), list(rd.fieldnames or [])


def merge_workday_rows(path, new_rows, dry=False):
    """Grow-only merge of Workday site rows keyed (tenant, site), case-
    insensitive, under csv_lock + atomic write_rows.  -> rows actually added."""
    import contextlib
    # A dry run must not even create <path>.lock: it takes no lock.
    with (contextlib.nullcontext() if dry else cand.csv_lock(path)):
        rows, cols = _read(path)
        cols = cols or list(WD_COLS)
        have = {((r.get("tenant") or "").lower(), (r.get("site") or "").lower())
                for r in rows}
        add = []
        for r in new_rows:
            k = (r["tenant"].lower(), r["site"].lower())
            if k in have:
                continue
            have.add(k)
            add.append({c: r.get(c, "") for c in cols})
        if add and not dry:
            cand.write_rows(path, cols, rows + add)
        return add


def merge_tenants(path, found, dry=False):
    """locked_merge for the shared tenant,n_rows,example_url,src lists.
    `found` = {tenant: {column: value}}.  -> new tenant keys."""
    if dry:                      # locked_merge's lock file is a write
        have = {(r.get("tenant") or "").strip().lower() for r in _read(path)[0]}
        return sorted(k for k in found if k.lower() not in have)
    return cand.locked_merge(path, "tenant", found, "secondary_sites",
                             default_cols=ICIMS_COLS)


# ---------------------------------------------------------------- network
class Fetcher:
    """Spaced GETs.  A 429 backs off (BACKOFF seconds, then again) and after 3
    429s from a host the host is given up for the rest of the run (status 429
    returned at once); callers treat 429 as transient, never as "blocked"."""

    def __init__(self, spacing=SPACING, sleep=time.sleep):
        self.s = requests.Session()
        self.s.headers["User-Agent"] = cc.UA
        self.spacing = spacing
        self.sleep = sleep
        self.n = 0
        self._t = 0.0
        self.given_up = set()

    def _once(self, url):
        wait = self.spacing - (time.time() - self._t)
        if wait > 0:
            self.sleep(wait)
        self._t = time.time()
        self.n += 1
        try:
            r = self.s.get(url, timeout=TIMEOUT, allow_redirects=True)
            return r.status_code, r.text
        except requests.RequestException:
            return 0, ""

    def get(self, url):
        host = urlparse(url).netloc
        if host in self.given_up:
            return 429, ""
        for delay in BACKOFF + (None,):
            status, text = self._once(url)
            if status != 429:
                return status, text
            if delay is None:
                break
            self.sleep(delay)
        self.given_up.add(host)
        return 429, ""


# ---------------------------------------------------------------- workday
def workday_tenants(path):
    """{tenant: {"pod": wd_host, "sites": set(lower), "domain": ...}} for the
    myworkdayjobs.com tenants (myworkdaysite hosts have another URL shape)."""
    out = {}
    rows, _ = _read(path)
    for r in rows:
        t = (r.get("tenant") or "").strip()
        pod = (r.get("wd_host") or "").strip()
        dom = (r.get("wd_domain") or "myworkdayjobs.com").strip() or "myworkdayjobs.com"
        if not tenant_ok(t) or not re.fullmatch(r"wd\d+", pod) \
                or dom != "myworkdayjobs.com":
            continue
        e = out.setdefault(t, {"pod": pod, "sites": set(), "domain": dom})
        if (r.get("site") or "").strip():
            e["sites"].add(r["site"].strip().lower())
    return out


def run_workday(tenants_dir, state, fetcher, deadline, limit, dry, log):
    path = os.path.join(tenants_dir, "workday.csv")
    tenants = workday_tenants(path)
    keys = {"workday:" + t: t for t in tenants}
    order = due(list(keys), state)
    log("workday: %d tenants, %d due" % (len(tenants), len(order)))
    checked = added = 0
    for k in order:
        if limit and checked >= limit:
            break
        if deadline and time.time() > deadline:
            log("workday: budget reached")
            break
        t = keys[k]
        e = tenants[t]
        wdhost = "%s.%s.%s" % (t, e["pod"], e["domain"])
        status, text = fetcher.get("https://%s/robots.txt" % wdhost)
        checked += 1
        if status == 200 and "user-agent" in text.lower():
            sites = new_workday_sites(text, e["sites"], wdhost)
            if not parse_workday_robots(text, wdhost):
                log("  workday %s: robots.txt 200 but names no site" % wdhost)
            rows = [{"tenant": t, "wd_host": e["pod"], "site": s, "n_rows": 0,
                     "example_url": "https://%s.%s.%s/%s" % (t, e["pod"], e["domain"], s),
                     "wd_domain": e["domain"], "src": "robots"} for s in sites]
            for r in rows:
                log("  workday %s.%s NEW SITE %s" % (t, e["pod"], r["site"]))
            if rows:
                added += len(merge_workday_rows(path, rows, dry))
            if not dry:
                stamp(state, k)
        elif status in (404, 410):
            if not dry:
                stamp(state, k)                    # no robots: nothing to learn
        else:
            log("  workday %s: robots %s -- transient, strike" % (t, status))
            if not dry:
                stamp(state, k, final=False)
    log("workday: checked %d, %d new site row(s)%s"
        % (checked, added, " (dry run, nothing written)" if dry else ""))
    return checked, added


# ---------------------------------------------------------------- icims
def probe_icims(fetcher, host):
    """"portal" | "none" | "blocked" | "transient" for one candidate host.
    robots.txt first: it is the polite gate AND the cheap existence test (a
    missing tenant answers 404 "gone:", so most guesses cost one request).
    "blocked" is FINAL (the host's robots.txt disallows the probe);
    "transient" is a challenge page, status 0, 403, 429 or 5xx."""
    def bad(status, body):
        return status == 0 or status in (403, 429) or status >= 500 \
            or cc.is_challenge(status, body)
    status, text = fetcher.get("https://%s/robots.txt" % host)
    if status in (404, 410):
        return "none"
    if status != 200 or bad(status, text):
        return "transient"
    if not cc.robots_checker(text)("/jobs/search?ss=1"):
        return "blocked"
    status, body = fetcher.get("https://%s/jobs/search?ss=1" % host)
    if bad(status, body):
        return "transient"
    return "portal" if icims_is_portal(status, body) else "none"


def run_icims(tenants_dir, seed_dir, state, fetcher, deadline, limit, dry, log):
    path = os.path.join(tenants_dir, "icims.csv")
    known = {r["tenant"].strip().lower() for r in _read(path)[0] if r.get("tenant")}
    known |= {r["tenant"].strip().lower()
              for r in _read(os.path.join(seed_dir, "icims.csv"))[0] if r.get("tenant")}
    cands = icims_prefix_candidates(known)
    keys = {"icims:" + co: co for co in cands}
    order = due(list(keys), state)
    log("icims: %d companies with unknown prefixes, %d due" % (len(cands), len(order)))
    checked, found = 0, {}
    for k in order:
        if limit and checked >= limit:
            break
        if deadline and time.time() > deadline:
            log("icims: budget reached")
            break
        co = keys[k]
        transient = False
        for cand_t in cands[co]:
            host = "%s.icims.com" % cand_t
            v = probe_icims(fetcher, host)
            if v == "blocked":
                log("  icims %s disallowed by its robots.txt -- skipped" % host)
                continue
            if v == "transient":
                log("  icims %s transient failure (challenge/429/5xx)" % host)
                transient = True
                if host in fetcher.given_up:
                    break
                continue
            if v == "portal":
                log("  icims %s NEW PORTAL" % host)
                found[cand_t] = {"n_rows": "0", "src": "prefix",
                                 "example_url": "https://%s/jobs/search?ss=1" % host}
        checked += 1
        if not dry:
            stamp(state, k, final=not transient)
    added = merge_tenants(path, found, dry) if found else []
    log("icims: checked %d compan(ies), %d new tenant(s)%s"
        % (checked, len(added),
           " (dry run, nothing written)" if dry else ""))
    return checked, len(found)


# ---------------------------------------------------------------- seeding
def _board_parts(url):
    m = re.match(r"https?://([a-z0-9_-]+)\.(wd\d+)\.myworkdayjobs\.com/"
                 r"(?:[a-z]{2}-[A-Za-z]{2}/)?([^/?#]+)", url or "", re.I)
    return m.groups() if m else None


def seed_candidates(finds_dir):
    """{family: [row]} of the scouts' finds that jb does not read yet: status
    NEW, or a note flagging SITE_UNLISTED / SECONDARY_UNLISTED.  Workday rows
    are {tenant, wd_host, site, ...}; the rest are {tenant, example_url, ...}."""
    out = {"workday": [], "icims": [], "oracle": [], "taleo": [], "_nosite": []}
    for name in ("workday-secondary.r2.boards.jsonl", "secondary-portals.r2.boards.jsonl"):
        path = os.path.join(finds_dir, name)
        if not os.path.exists(path):
            continue
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    d = json.loads(line)
                except ValueError:
                    continue
                fam = d.get("ats_family")
                note = d.get("note") or ""
                if fam not in out:
                    continue
                # *_UNLISTED is a SITE-level finding: it only adds a tenant for
                # families whose tenant row is per-site (workday) or per-portal
                # (icims).  oracle/taleo tenants are whole-tenant rows, so for
                # them only a NEW (tenant not read at all) finding seeds.
                unlisted = "SITE_UNLISTED" in note or "SECONDARY_UNLISTED" in note
                if not (d.get("status") == "NEW"
                        or (unlisted and fam in ("workday", "icims"))):
                    continue
                url = d.get("board_url") or ""
                if fam == "workday":
                    p = _board_parts(url)
                    if not p:
                        out["_nosite"].append(d.get("tenant") or url)
                        continue
                    if _WD_PRIVATE.search(p[2]):
                        continue                  # not a public portal
                    out[fam].append({"tenant": p[0].lower(), "wd_host": p[1].lower(),
                                     "site": p[2], "n_rows": str(d.get("total_roles") or 0),
                                     "example_url": url, "wd_domain": "myworkdayjobs.com",
                                     "src": "magap"})
                else:
                    t = (d.get("tenant") or "").strip().lower()
                    if t:
                        out[fam].append({"tenant": t, "n_rows": str(d.get("total_roles") or 0),
                                         "example_url": url, "src": "magap"})
    return out


def seed_from_finds(finds_dir, seed_dir, dry, log):
    """Seed the finds into tenants_seed/ (tracked) and apply workday seeds to
    tenants/workday.csv.  Idempotent: grow-only merges."""
    cands = seed_candidates(finds_dir)
    if not dry:
        os.makedirs(seed_dir, exist_ok=True)
    for t in cands.pop("_nosite", []):
        log("seed workday: NEW find %s has no parsable site in its board_url "
            "-- not seeded (secondary_sites will find its sites from robots.txt)" % t)
    for fam, rows in cands.items():
        if fam == "workday":
            sp = os.path.join(seed_dir, "workday.csv")
            a = merge_workday_rows(sp, rows, dry)
            log("seed workday: %d row(s) of %d new in tenants_seed/workday.csv"
                % (len(a), len(rows)))
            continue
        found = {r["tenant"]: r for r in rows}
        new = merge_tenants(os.path.join(seed_dir, fam + ".csv"), found, dry)
        log("seed %s: %d tenant(s) of %d new in tenants_seed/%s.csv"
            % (fam, len(new), len(found), fam))


def apply_workday_seed(seed_dir, tenants_dir, dry, log):
    """tenants_seed/workday.csv -> tenants/workday.csv (src=magap rows survive
    ats_mine_tenants, which keeps every non-corpus row)."""
    sp = os.path.join(seed_dir, "workday.csv")
    rows = [r for r in _read(sp)[0] if not _WD_PRIVATE.search(r.get("site") or "")]
    if not rows:
        return 0
    a = merge_workday_rows(os.path.join(tenants_dir, "workday.csv"), rows, dry)
    if a:
        log("workday seed: %d site row(s) applied to tenants/workday.csv" % len(a))
    return len(a)


# ---------------------------------------------------------------- main
def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--tenants-dir", default=os.path.join(BASE, "tenants"))
    ap.add_argument("--state-dir", default=BASE)
    ap.add_argument("--seed-dir", default=os.path.join(BASE, "tenants_seed"))
    ap.add_argument("--budget-min", type=float,
                    default=float(os.environ.get("SECONDARY_BUDGET_MIN", "20")))
    ap.add_argument("--limit", type=int, default=0,
                    help="max tenants/companies probed PER family (0 = no cap)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--only", default="workday,icims")
    ap.add_argument("--seed-finds", help="dir of scout *.boards.jsonl to seed once")
    a = ap.parse_args(argv)
    log = lambda m: print(m, flush=True)          # noqa: E731
    only = {x.strip() for x in a.only.split(",") if x.strip()}

    if a.seed_finds:
        seed_from_finds(a.seed_finds, a.seed_dir, a.dry_run, log)
    if "workday" in only:
        apply_workday_seed(a.seed_dir, a.tenants_dir, a.dry_run, log)

    state_path = os.path.join(a.state_dir, STATE_NAME)
    state = cc.load_state(state_path)
    deadline = time.time() + a.budget_min * 60 if a.budget_min else 0
    f = Fetcher()
    try:
        import signal
        # run_all stops a step with SIGTERM; turn it into SystemExit so the
        # finally below saves the state (same pattern as phenom_fetch).
        signal.signal(signal.SIGTERM, lambda *_a: sys.exit(143))
    except ValueError:      # not the main thread (tests)
        pass
    try:
        if "workday" in only:
            wd_deadline = (time.time() + a.budget_min * 60 * WORKDAY_SHARE
                           if a.budget_min else 0)
            run_workday(a.tenants_dir, state, f, wd_deadline, a.limit, a.dry_run, log)
        if "icims" in only:
            run_icims(a.tenants_dir, a.seed_dir, state, f, deadline, a.limit,
                      a.dry_run, log)
    finally:
        if not a.dry_run:
            os.makedirs(a.state_dir, exist_ok=True)
            cc.save_state(state_path, state)
    log("DONE secondary_sites: %d request(s)" % f.n)
    return 0


CRASH_RC = 3


def cli(argv=None):
    """main(), except that an unexpected exception exits CRASH_RC (3) with its
    traceback.  Python's own crash code is 1, which run_all's ok_rc=(0, 1)
    records as a "tolerated" partial success."""
    try:
        return main(argv)
    except Exception:
        import traceback
        traceback.print_exc()
        return CRASH_RC


if __name__ == "__main__":
    sys.exit(cli())
