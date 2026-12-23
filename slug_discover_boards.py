#!/usr/bin/env python3
"""
slug_discover_boards.py — emit per-family board-slug candidate lists for
every ATS apex in slug_common.APEXES.

  python3 slug_discover_boards.py                     all apexes, NO Wayback
  python3 slug_discover_boards.py --cdx               ...plus the CDX crawl
  python3 slug_discover_boards.py --apex rippling     one family (~1 min)
  python3 slug_discover_boards.py --apex rippling,personio
  python3 slug_discover_boards.py --measure-only      metrics, no full crawl
  python3 slug_discover_boards.py --no-grep           skip the corpus greps
  SMOKE=2 python3 slug_discover_boards.py --apex rippling
                                                      2 pages/apex, smoke_* out

WAYBACK IS OPT-IN (2026-09-02).  The default run touches no archive at all: it
harvests from the cached raw dump, <family>_cc_slugs.txt (Common Crawl, written
by rippling_cc_discover.py and alt_discover_boards.py), getro_ats_slugs.json,
the previous candidate CSV, and greps of all_jobs_master.csv +
getro_all_jobs.jsonl.  That is complete discovery without web.archive.org,
which spent 2026-09-02 returning HTTP 429 to every request for over 24 hours.
Pass --cdx (or CDX_ENABLE=1) to add the archive's marginal rows when it is up;
the windowing contract is unchanged, so a later --cdx run picks up exactly the
window every skipped run left unstamped.

COST.  The greps dominate: two corpora totalling ~4.8 GB, re-scanned once per
family at ~17 MB/s, so ~50 min for a full 11-family run.  --no-grep skips them
(and the rippling name_hint column).  Do not try to collapse them into one
union scan -- measured slower, see grep_add.

WINDOWED CRAWLING (fixed 2026-09-02)
    This script froze for six weeks and reported success the whole time.
    numpages() was memoised on the apex pattern alone and every one of its
    3,596 pages was marked done in a July run, so `--discover` issued ZERO CDX
    requests and re-parsed a 595 MB stale dump.  Nothing in the output said so:
    the raw-row counts were byte-identical run after run and no one reads a
    number that does not change.

    Both caches are now keyed on (pattern, window) via cdx_common, where the
    window is a capture date.  A finished crawl can therefore never mean
    "nothing to do" -- the next run opens a NEW keyspace.  last_crawl is
    stamped only after a window comes back with zero failed pages; a partial
    window that stamped would move the next window past pages it never
    fetched, which is the same silent gap in a new costume.

    The window is inferred from the RAW DUMP's mtime, not this state file's.
    A state file is rewritten by runs that fetched nothing, so its mtime dates
    the last time the script RAN; the dump's dates the last time it SUCCEEDED.
    Here they were 09-01 and 08-26 -- trusting the state file would have
    skipped six days on the first repaired run.  See cdx_common._infer_day.

    CDX_SINCE=20260701 forces a window; CDX_FULL=1 re-walks all-time.
    slug_cdx_selftest.py proves all of this offline, with no network.

Outputs (all prefixed smoke_ under SMOKE):
  slug_wayback_urls.txt      raw dump, "tag\\turlkey" per line, append-only
  slug_discovery_state.json  pages_done / numpages / collapse_probe — this
                             is expensive to rebuild, so run_all.py must NOT
                             rotate it away on an ordinary refresh
  <family>_candidates.csv    slug,sources,name_hint   (one per family)
  wayback_ats_slugs.json     {family: {slug: n}} sidecar merged by ats_fetch.py
  slug_discovery_report.txt  the measured baseline (Metric A/B/C)

Every slug count this repo quotes should come from the report file.  The
published baselines it replaces were not reproducible: one apex claimed 7,107
slugs and actually yields 1,164, because a too-shallow collapse silently drops
slugs that share a prefix.  Metric A now measures that per apex instead of
assuming it.
"""
import concurrent.futures as cf
import csv
import json
import os
import re
import subprocess
import sys
import threading
import time

import candidates_common as cnd
import cdx_common as cdx
import slug_common as sc

BASE = sc.BASE
SMOKE = int(os.environ.get("SMOKE") or 0)
PFX = "smoke_" if SMOKE else ""
WORKERS = 6

RAW_TXT = os.path.join(BASE, PFX + "slug_wayback_urls.txt")
CDX_OK_STAMP = os.path.join(BASE, "logs", PFX + "cdx_crawl.ok")
STATE_JSON = os.path.join(BASE, PFX + "slug_discovery_state.json")
SIDECAR = os.path.join(BASE, PFX + "wayback_ats_slugs.json")
REPORT = os.path.join(BASE, PFX + "slug_discovery_report.txt")
ALLJOBS_CSV = os.path.join(BASE, "all_jobs_master.csv")
GETRO_JSONL = os.path.join(BASE, "getro_all_jobs.jsonl")
GETRO_PREV = os.path.join(BASE, "getro_all_jobs.prev.jsonl")
GETRO_SLUGS = os.path.join(BASE, "getro_ats_slugs.json")

_lock = threading.Lock()
_state = {}


def cand_csv(family):
    return os.path.join(BASE, PFX + family + "_candidates.csv")


# ------------------------------------------------------------------ crawling
def fetch_page(apex, page, since=None):
    s = sc.session()
    try:
        # expect_for(): an fl=original apex returns plain URLs, which contain
        # no ')' and would be rejected wholesale by the urlkey shape test.
        body = sc.cdx_get(s, sc.page_params(apex, page, since=since),
                          sc.expect_for(apex), apex)
    finally:
        s.close()
    lines = [ln.strip() for ln in body.splitlines() if ln.strip()]
    key = cdx.page_key(apex.tag, since, page)
    with _lock:
        # Bytes first, state second: a page must never be recorded done
        # before its rows are durable on disk.
        with open(RAW_TXT, "a", encoding="utf-8") as f:
            for ln in lines:
                f.write("%s\t%s\n" % (apex.tag, ln))
            f.flush()
            os.fsync(f.fileno())
        _state["pages_done"][key] = len(lines)
        if not lines:
            _state["empty_pages"].append(key)
        sc.save_state(STATE_JSON, _state)
    return len(lines)


def year_chunk(apex, year):
    """Fallback for a page that failed every retry: narrow by capture date so
    a different index shard is touched.  A slug archived at all was archived
    in some year, so the union preserves recall even though the partitioning
    differs from `page`."""
    s = sc.session()
    try:
        body = sc.cdx_get(s, {
            "url": apex.pattern, "fl": apex.fl, "collapse": apex.collapse,
            "from": str(year), "to": str(year), "limit": "200000",
        }, sc.expect_for(apex), apex)
    finally:
        s.close()
    lines = [ln.strip() for ln in body.splitlines() if ln.strip()]
    key = "%s:y%d" % (apex.tag, year)
    with _lock:
        with open(RAW_TXT, "a", encoding="utf-8") as f:
            for ln in lines:
                f.write("%s\t%s\n" % (apex.tag, ln))
            f.flush()
            os.fsync(f.fileno())
        _state["pages_done"][key] = len(lines)
        sc.save_state(STATE_JSON, _state)
    return len(lines)


def crawl(apexes):
    s = sc.session()
    jobs = []
    windows = {}
    try:
        for a in apexes:
            # A changed collapse depth invalidates everything already crawled
            # for this apex — the old pages were collapsed more aggressively
            # and are missing slugs.  Without this the next run would keep the
            # shallow results and quietly report them as complete.
            used = _state.setdefault("collapse_used", {}).get(a.tag)
            if used and used != a.collapse:
                stale = [k for k in _state["pages_done"]
                         if k.startswith(a.tag + ":")]
                for k in stale:
                    del _state["pages_done"][k]
                print("  %-22s collapse %s -> %s, dropping %d cached pages"
                      % (a.tag, used, a.collapse, len(stale)), flush=True)
            _state["collapse_used"][a.tag] = a.collapse

            # THE FREEZE: this cache was keyed on the pattern alone, so a
            # count taken in July was returned forever and every page was
            # already marked done -- 3,596 of them.  `--discover` issued zero
            # CDX requests for six weeks and re-parsed a 595 MB stale dump.
            # Keying on (pattern, window) makes each new window a new
            # keyspace, so a finished crawl can never mean "nothing to do".
            since = cdx.since_for(_state, a.pattern, STATE_JSON)
            ck = cdx.cache_key(a.pattern, since)
            if ck in _state["numpages"]:
                n = _state["numpages"][ck]
            else:
                n = sc.numpages(s, a, since=since)
                with _lock:
                    _state["numpages"][ck] = n
                    sc.save_state(STATE_JSON, _state)
            if SMOKE:
                n = min(n, SMOKE)
            age = cdx.age_days(_state, a.pattern, STATE_JSON)
            print("  " + cdx.describe(a.tag, a.pattern, since, n, _state)
                  + ("" if age is None else ", last crawl %dd ago" % age),
                  flush=True)
            cdx.verify(_state, a.pattern, since, n)
            windows[a.tag] = since
            for page in range(n):
                if cdx.page_key(a.tag, since, page) not in _state["pages_done"]:
                    jobs.append((a, page))
    finally:
        s.close()
    if not jobs:
        return 0
    import random
    random.shuffle(jobs)      # spread apexes across workers
    t0 = time.time()
    done = failed = 0
    with cf.ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(fetch_page, a, p, windows.get(a.tag)): (a, p)
                for a, p in jobs}
        for fut in cf.as_completed(futs):
            a, p = futs[fut]
            done += 1
            try:
                fut.result()
            except Exception as e:            # noqa: BLE001 — keep going
                failed += 1
                print("  PAGE FAIL %s:%d %s" % (a.tag, p, str(e)[:70]),
                      flush=True)
            if done % 20 == 0:
                el = time.time() - t0
                eta = el / done * (len(jobs) - done) / 60
                print("  %d/%d pages | eta %.0fm" % (done, len(jobs), eta),
                      flush=True)
    # Stamp last_crawl ONLY for apexes whose window came back whole.  A
    # partial window that stamped would move the next window past the pages
    # it never fetched -- the same silent gap in a new costume.
    if not failed:
        with _lock:
            for a in apexes:
                cdx.mark_crawled(_state, a.pattern)
            npruned = cdx.prune(_state)
            sc.save_state(STATE_JSON, _state)
        if npruned:
            print("  pruned %d expired window key(s)" % npruned, flush=True)
    elif jobs:
        print("  %d page(s) failed -- last_crawl NOT stamped, this window "
              "will be retried next run" % failed, flush=True)
    return failed


def window_np(a):
    """(since, numpages) for this apex's CURRENT window.

    Every reader has to resolve the window the same way the crawler did, or
    the report counts one keyspace's pages against another's total and the
    recall column goes nonsense.  Falls back to the legacy un-windowed key so
    a state file written before the fix still reports.
    """
    since = cdx.since_for(_state, a.pattern, STATE_JSON)
    np = _state["numpages"].get(cdx.cache_key(a.pattern, since))
    if np is None:
        np = _state["numpages"].get(a.pattern, 0)
    return since, np


def run_year_fallback(apexes):
    """Second pass for apexes that still have missing pages."""
    todo = []
    for a in apexes:
        since, n = window_np(a)
        if SMOKE:
            n = min(n, SMOKE)
        missing = [p for p in range(n)
                   if cdx.page_key(a.tag, since, p) not in _state["pages_done"]]
        if not missing:
            continue
        this_year = time.gmtime().tm_year
        for y in range(2015, this_year + 1):
            if "%s:y%d" % (a.tag, y) not in _state["pages_done"]:
                todo.append((a, y))
    if not todo:
        return
    print("year-chunk fallback: %d windows" % len(todo), flush=True)
    with cf.ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(year_chunk, a, y): (a, y) for a, y in todo}
        for fut in cf.as_completed(futs):
            a, y = futs[fut]
            try:
                fut.result()
            except Exception as e:            # noqa: BLE001
                print("  YEAR FAIL %s:%d %s" % (a.tag, y, str(e)[:70]),
                      flush=True)


# ------------------------------------------------------------- other sources
GREP_PAT = {
    # 1-3 path segments, not 1, so the locale-prefixed shape
    # ats.rippling.com/en-US/{org}/jobs reaches _rippling_slug's anchor rule
    # below.  Stopping at the first segment hands back the locale string and
    # loses the board entirely -- measured: 15 distinct locale prefixes appear
    # on this host, and 4,567 of 37,032 cached wayback rows are locale-first.
    "rippling": r"ats\.rippling\.com(?:/[A-Za-z0-9_.-]+){1,3}",
    # different key space, different fetcher -- see slug_common.APEXES
    "rippling-tenant": r"[A-Za-z0-9_-]+\.rippling-ats\.com",
    "personio": r"[A-Za-z0-9_-]+\.jobs\.personio\.(de|com)",
    "breezy": r"[A-Za-z0-9_-]+\.breezy\.hr",
    "recruitee": r"[A-Za-z0-9_-]+\.recruitee\.com",
    "jazzhr": r"[A-Za-z0-9_-]+\.applytojob\.com",
    "bamboohr": r"[A-Za-z0-9_-]+\.bamboohr\.com",
    "teamtailor": r"[A-Za-z0-9_-]+\.teamtailor\.com",
    "smartrecruiters": r"jobs\.smartrecruiters\.com/[A-Za-z0-9_.-]+",
    "workable": r"apply\.workable\.com/[A-Za-z0-9_.-]+|[A-Za-z0-9_-]+\.workable\.com",
}
# The 15 locale prefixes actually observed on ats.rippling.com, measured over
# the 37,032 cached wayback rows (2026-08-24).  This is an explicit ALLOWLIST
# on purpose: a pattern like ^[a-z]{2}-[a-z0-9]{2,4}$ eats ko-op, which is a
# real live board, and a looser one also eats cp-hire, dk-law and iq-sig.
# Same failure mode the country-name blocklist had in the us-basis work.
LOCALE_SEGS = {
    "en-us", "en-gb", "en-ca", "en-au", "de-de", "fr-fr", "fr-ca",
    "es-es", "es-419", "pt-br", "pt-pt", "nl-nl", "pl-pl", "ar-dz", "ar-eg",
}

_RIPPLING_PATH = re.compile(r"^ats\.rippling\.com/(.+)$")


def _rippling_slug(hit):
    """ats.rippling.com/[locale/]{org}[/jobs/...] -> org, mirroring the
    anchor="jobs" rule in slug_common.slug_of: take the segment immediately
    before the literal `jobs`, else the first non-locale, non-junk segment."""
    m = _RIPPLING_PATH.match(hit)
    if not m:
        return None
    parts = [x for x in m.group(1).split("/") if x]
    if "jobs" in parts:
        i = parts.index("jobs")
        return parts[i - 1] if i >= 1 else None
    for x in parts:
        if x in LOCALE_SEGS or x in ("embed", "_next", "static"):
            continue
        return x
    return None


_HOST_SLUG = re.compile(r"^([A-Za-z0-9_.-]+?)\.(jobs\.personio|breezy|"
                        r"recruitee|applytojob|bamboohr|teamtailor|"
                        r"rippling-ats|workable)\.")
_PATH_SLUG = re.compile(r"^(?:ats\.rippling\.com|jobs\.smartrecruiters\.com|"
                        r"apply\.workable\.com)/([A-Za-z0-9_.-]+)")
# Labels that are junk for ONE family only (slug_common keeps them out of the
# shared JUNK): teamtailor's data-region hosts na. / au. are never a tenant.
_FAMILY_JUNK = {"teamtailor": frozenset(("na", "au"))}


def getro_dump():
    """The getro dump the corpus grep reads (2026-11-25, spec B12).

    Under run_all this sweep runs in the BACKGROUND, past the discovery
    barrier, so its grep lands at an arbitrary point of the refresh -- after
    rotation has moved getro_all_jobs.jsonl to getro_all_jobs.prev.jsonl
    and while getro_fetch_jobs rewrites the live name from empty.  The live
    file was then absent ("missing, skipped": that night's getro slugs lost)
    or a fraction of a generation.  THE RULE: read the .prev when it exists
    and the live file is absent or SMALLER than it -- still being refetched;
    otherwise the live file.  Outside run_all a .prev that outweighs the
    live file costs one generation of staleness and nothing else (candidates
    only grow; liveness is the probe's job).  No coupling to run_all's
    marker: the two sizes say it."""
    try:
        prev_sz = os.path.getsize(GETRO_PREV)
    except OSError:
        return GETRO_JSONL
    try:
        live_sz = os.path.getsize(GETRO_JSONL)
    except OSError:
        return GETRO_PREV
    return GETRO_PREV if live_sz < prev_sz else GETRO_JSONL


def grep_add(path, family, add, tag):
    """`path` is a file or a zero-arg callable naming one (getro_dump),
    resolved at open time -- and once more if the file moved in between
    (rotation is an os.replace: an fd opened before it reads the moved,
    complete inode; one opened after resolves again)."""
    resolve = path if callable(path) else (lambda: path)
    fh = q = None
    for _ in range(2):
        q = resolve()
        try:
            fh = open(q, "rb")
            break
        except FileNotFoundError:
            continue
    if fh is None:
        print("  (%s: %s missing, skipped)"
              % (tag, os.path.basename(q)), flush=True)
        return
    pat = GREP_PAT.get(family)
    if not pat:
        fh.close()
        return
    # ONE SCAN PER FAMILY, deliberately.  A union alternation cached across
    # families looks like the obvious win (11 families x 2 corpora x ~4.8 GB
    # is ~53 GB of scanning) and was MEASURED on 2026-09-02 to be worse: on an
    # 8 MB sample the union took 23s against 11.4s for ten separate scans,
    # because a large alternation defeats grep's literal prescan and forces
    # the general DFA over every byte.  Results were identical (0 of 10
    # families differed), so this is purely about speed -- do not "optimise"
    # it back.  The real lever is --no-grep, not a smarter pattern.
    with fh:
        out = subprocess.run(["grep", "-aoE", pat], stdin=fh,
                             capture_output=True, text=True).stdout
    n = 0
    for hit in set(out.splitlines()):
        hit = hit.strip().lower()
        seg = _rippling_slug(hit) if family == "rippling" else None
        if seg is None:
            m = _PATH_SLUG.match(hit)
            seg = m.group(1) if m else None
        if seg is None:
            m = _HOST_SLUG.match(hit)
            seg = m.group(1) if m else None
        # ats.rippling.com/en-us/... -> the locale, not a board
        if seg in LOCALE_SEGS:
            continue
        s = sc.clean(seg)
        if s and s not in _FAMILY_JUNK.get(family, ()):
            add(s, tag)
            n += 1
    print("  %s/%s: %d slugs%s" % (family, tag, n, " (from %s)"
                                    % os.path.basename(q)
                                    if callable(path) else ""), flush=True)


def name_hints_rippling():
    """Real company names for rippling boards, free, from the master CSV.

    The master already holds ~340 distinct ats.rippling.com boards syndicated
    via Getro, each with a proper company name — far better than
    slug.replace('-', ' ').title().
    """
    hints = {}
    if not os.path.exists(ALLJOBS_CSV):
        return hints
    with open(ALLJOBS_CSV, "rb") as fh:
        out = subprocess.run(["grep", "-a", "ats.rippling.com"], stdin=fh,
                             capture_output=True, text=True).stdout
    csv.field_size_limit(10 ** 7)
    for row in csv.reader(out.splitlines()):
        if len(row) < 2:
            continue
        company = (row[0] or "").strip()
        if not company:
            continue
        for cell in row:
            m = re.search(r"ats\.rippling\.com(?:/[A-Za-z0-9_.-]+){1,3}",
                          (cell or "").lower())
            if m:
                s = sc.clean(_rippling_slug(m.group(0)) or "")
                if s and s not in hints:
                    hints[s] = company
                break
    return hints


# ------------------------------------------------------------------- metrics
def metric_a(apexes):
    """Collapse-loss probe: does the production collapse depth drop slugs?"""
    out = {}
    s = sc.session()
    try:
        for a in apexes:
            _since, n = window_np(a)
            if not n:
                continue
            if a.raw_only:
                # Metric A measures slug loss by collapse depth, and a
                # raw_only apex has no single slug to lose -- running it here
                # would compare two empty sets and report a clean 0.00%.
                print("  metric-A skip %s (raw_only)" % a.tag, flush=True)
                continue
            pages = sorted({0, n // 2, max(0, n - 1)})
            if SMOKE:
                pages = pages[:1]
            lo_all, hi_all = set(), set()
            for p in pages:
                deep = "urlkey:%d" % (len(a.prefix) + a.budget + 24)
                try:
                    b_lo = sc.cdx_get(s, sc.page_params(a, p), "rows", a)
                    b_hi = sc.cdx_get(s, sc.page_params(a, p, deep), "rows", a)
                except RuntimeError as e:
                    print("  metric-A skip %s:%d (%s)"
                          % (a.tag, p, str(e)[:50]), flush=True)
                    continue
                for body, acc in ((b_lo, lo_all), (b_hi, hi_all)):
                    for ln in body.splitlines():
                        sl = sc.slug_of(a, ln.strip())
                        if sl:
                            acc.add(sl)
            lost = hi_all - lo_all
            rate = (len(lost) / len(hi_all)) if hi_all else 0.0
            out[a.tag] = {"lo": len(lo_all), "hi": len(hi_all),
                          "lost": len(lost), "rate": rate,
                          "sample": sorted(lost)[:5]}
    finally:
        s.close()
    return out


def known_slugs(family):
    known = set()
    if os.path.exists(GETRO_SLUGS):
        try:
            with open(GETRO_SLUGS, encoding="utf-8") as f:
                for k in (json.load(f).get(family) or {}):
                    s = sc.clean(k)
                    if s:
                        known.add(s)
        except (OSError, json.JSONDecodeError):
            pass
    return known


def sidecar_known(family):
    """Slugs other producers published to *_ats_slugs.json for this family.

    careers_ats_slugs.json and nonprofit_ats_slugs.json carry personio and
    rippling keys that nothing read: those two families are fetched off the
    candidate CSV this script writes, not off the sidecars.  getro's file is
    read by known_slugs() under its own tag (ats_fetch._priority keys on
    "getro"), and this script's own sidecar is not an independent source.
    """
    # alt_, vendordir_ and guess_ are skipped too: their producers merge into
    # the candidate CSV themselves under their OWN tag (altdisc, srdir,
    # guess).  Reading their sidecars here stamped every such row `sidecar`
    # as well, so slug_channel_report could never show those channels as the
    # sole finder -- srdir read 180 exclusive of 2,526 live on 2026-09-16.
    skip = {os.path.basename(GETRO_SLUGS), os.path.basename(SIDECAR),
            "alt_ats_slugs.json", "vendordir_ats_slugs.json",
            "guess_ats_slugs.json"}
    out = set()
    for k in cnd.sidecar_slugs(family, base=BASE, exclude=skip):
        sl = sc.clean(k.lower())
        if sl and sl not in LOCALE_SEGS:
            out.add(sl)
    return out


# --------------------------------------------------------------- aggregation
# Tags aggregate() derives itself on every run.  Anything else in a row's
# `sources` was written by ANOTHER producer (altdisc, srdir, guess, miami ...)
# and is carried forward verbatim, so per-channel attribution survives the
# rebuild instead of collapsing to "prev".
OWN_TAGS = {"prev", "wayback", "getro", "commoncrawl", "alljobs",
            "getro-jsonl", "sidecar"}
# Derived only by the corpus greps.  A --no-grep run does not recompute them,
# so it must carry them forward like a foreign tag -- otherwise one offline
# run strips `alljobs` from every row, and ats_fetch._priority() keys on it.
GREP_TAGS = {"alljobs", "getro-jsonl"}


def prev_rows(family, own=OWN_TAGS):
    """{slug: (foreign_tags, name_hint)} for this family's candidate CSV.

    Re-validated, not trusted verbatim: the file may predate a hygiene fix,
    and re-admitting its rows blindly would resurrect the locale strings and
    the *.rippling-ats.com tenant hosts that were deliberately split out.
    """
    path = cand_csv(family)
    if not os.path.exists(path):
        return {}
    out = {}
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            sl = sc.clean((row.get("slug") or "").strip().lower())
            if not sl or sl in LOCALE_SEGS:
                continue
            tags = {t for t in (row.get("sources") or "").split("|")
                    if t and t not in own}
            hint = (row.get("name_hint") or "").strip()
            old = out.get(sl)
            if old:
                tags |= old[0]
                hint = old[1] or hint
            out[sl] = (tags, hint)
    return out


def cc_slugs(family):
    """Slugs harvested by rippling_cc_discover.py, if that file exists."""
    path = os.path.join(BASE, PFX + family + "_cc_slugs.txt")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        return [ln.strip().lower() for ln in f if ln.strip()]


def raw_only_family(apexes, fam):
    """Every apex of `fam` is raw_only: its candidate CSV belongs to a family-specific
    parser (workday_discover_boards.py owns workday_candidates.csv), never to us."""
    return all(getattr(a, "raw_only", False) for a in apexes if a.family == fam)


def aggregate(apexes, do_grep):
    fams = sorted({a.family for a in apexes})
    per = {f: {} for f in fams}          # family -> slug -> set(sources)

    def adder(family):
        def add(slug, src):
            per[family].setdefault(slug, set()).add(src)
        return add

    prev_hints = {f: {} for f in fams}   # family -> slug -> name_hint
    own = OWN_TAGS if do_grep else OWN_TAGS - GREP_TAGS

    tag_apex = {a.tag: a for a in apexes}
    if os.path.exists(RAW_TXT):
        with open(RAW_TXT, encoding="utf-8") as f:
            for line in f:
                tag, _, key = line.partition("\t")
                a = tag_apex.get(tag)
                if a is None or a.raw_only:
                    # raw_only: the rows are cached for a family-specific
                    # parser (workday_discover_boards.py) and slug_of would
                    # read an fl=original URL as a urlkey and return junk.
                    continue
                sl = sc.slug_of(a, key.strip())
                if sl:
                    per[a.family].setdefault(sl, set()).add("wayback")

    for fam in fams:
        add = adder(fam)
        # Seed with what we already had.  aggregate() rebuilds the candidate
        # CSV from live sources only, so a board whose last sighting has since
        # aged out becomes unfindable: all_jobs_master.csv is --since-filtered,
        # and o1-labs-operating-corporation -- a board that still answers 200
        # -- vanished from the pool exactly this way on 2026-08-24.  Candidates
        # must only ever grow; liveness is the probe's job, not discovery's.
        for k, (tags, hint) in prev_rows(fam, own).items():
            add(k, "prev")
            for t in tags:
                add(k, t)
            if hint:
                prev_hints[fam][k] = hint
        for k in known_slugs(fam):
            add(k, "getro")
        for k in sidecar_known(fam):
            add(k, "sidecar")
        # Common Crawl is a separate corpus from Wayback and it is the only
        # surface still paying for rippling (+208 slugs, 2026-08-24).  Read
        # here so a full --apex rippling run, which rebuilds the candidates
        # CSV from scratch, cannot silently drop them.
        for k in cc_slugs(fam):
            add(k, "commoncrawl")
        if do_grep:
            grep_add(ALLJOBS_CSV, fam, add, "alljobs")
            grep_add(getro_dump, fam, add, "getro-jsonl")

    hints = name_hints_rippling() if ("rippling" in fams and do_grep) else {}

    sidecar = {}
    for fam in fams:
        if raw_only_family(apexes, fam):
            # 2026-12-20: workday is raw_only and has no slugs here; rewriting its CSV
            # turned workday_discover_boards' verdict file (12,755 rows) into a 0-row
            # slug header every night, ~20 min after that step wrote it.
            continue
        # ATOMIC, and it has to be.  run_all no longer joins this sweep before
        # the refresh phase (it cost 2,990s for +6 slugs and 0 net-new boards
        # while holding 14 fetcher families), so it now writes these CSVs while
        # personio_fetch_jobs and rippling_tenant_fetch are READING them.  A
        # plain open(...,"w") truncates in place: a reader that arrives mid-
        # write sees a short file and silently fetches a shrunken board list.
        # tmp + os.replace makes the reader see either generation, never half.
        # Same pattern as the sidecar below and alt_discover_boards.py:622.
        #
        # LOCKED, and the file RE-READ under the lock.  The snapshot above is
        # ~50 minutes old by now, and alt_discover_boards (running in
        # parallel under run_all) merges into these same CSVs meanwhile.
        # Writing the stale snapshot back dropped its rows: 137 bamboohr, 95
        # breezy, 138 recruitee on 2026-09-16.  Whatever landed since the
        # snapshot is unioned in with its own tags; name_hints another
        # producer wrote survive unless this run computed a fresh one.
        cpath = cand_csv(fam)
        with cnd.csv_lock(cpath):
            late = 0
            for k, (tags, hint) in prev_rows(fam, own).items():
                if k not in per[fam]:
                    late += 1
                    per[fam][k] = {"prev"}
                per[fam][k] |= tags
                if hint and not prev_hints[fam].get(k):
                    prev_hints[fam][k] = hint
            rows = sorted(per[fam])
            cnd.write_rows(cpath, ["slug", "sources", "name_hint"], [
                {"slug": sl,
                 "sources": "|".join(sorted(per[fam][sl])),
                 "name_hint": hints.get(sl) or prev_hints[fam].get(sl, "")}
                for sl in rows])
        if late:
            print("  %s: kept %d candidate(s) another producer added "
                  "during this sweep" % (fam, late), flush=True)
        sidecar[fam] = {sl: 1 for sl in rows}
    # PRESERVE-MERGE, not overwrite.  aggregate() only ever sees the families
    # selected by --apex, so a plain rewrite makes each run erase every other
    # family's entry -- that is how the sidecar ended up as {"workday": 0}
    # and rippling's 3,028-slug entry disappeared.
    merged = {}
    if os.path.exists(SIDECAR):
        try:
            with open(SIDECAR, encoding="utf-8") as f:
                prev = json.load(f)
            if isinstance(prev, dict):
                merged.update(prev)
        except (ValueError, OSError) as e:
            print("  (sidecar unreadable, starting fresh: %s)" % e, flush=True)
    merged.update(sidecar)
    tmp = SIDECAR + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(merged, f)
    os.replace(tmp, SIDECAR)
    return per


def write_report(apexes, per, probe):
    fams = sorted({a.family for a in apexes})
    lines = ["family           pages    raw_rows   slugs   known  recall  "
             "loss%   collapse", "-" * 82]
    for fam in fams:
        taglist = [a for a in apexes if a.family == fam]
        pages_done = sum(1 for a in taglist for k in _state["pages_done"]
                         if k.startswith(a.tag + ":"))
        # windowed keys are "tag:since:page"; the startswith above counts them
        # too, which is what we want -- pages fetched for this apex, ever.
        pages_tot = sum(min(window_np(a)[1], SMOKE) if SMOKE
                        else window_np(a)[1] for a in taglist)
        raw = sum(v for k, v in _state["pages_done"].items()
                  if any(k.startswith(a.tag + ":") for a in taglist))
        slugs = set(per.get(fam) or {})
        known = known_slugs(fam)
        recall = (len(slugs & known) / len(known)) if known else float("nan")
        worst = max((probe.get(a.tag, {}).get("rate", 0.0) for a in taglist),
                    default=0.0)
        lines.append("%-16s %3d/%-4d %9d %7d %7d  %5.3f  %5.2f  %s"
                     % (fam, pages_done, pages_tot, raw, len(slugs),
                        len(known), recall, worst * 100,
                        ",".join(a.collapse for a in taglist)))
    body = "\n".join(lines) + "\n"
    with open(REPORT, "w", encoding="utf-8") as f:
        f.write(body)
    print()
    print(body, end="")
    return body


# ---------------------------------------------------------------------- main
def select(spec):
    if not spec:
        return list(sc.APEXES)
    want = {x.strip().lower() for x in spec.split(",") if x.strip()}
    out = [a for a in sc.APEXES if a.tag in want or a.family in want]
    if not out:
        raise SystemExit("unknown --apex %r (families: %s)"
                         % (spec, ", ".join(sc.FAMILIES)))
    return out


def argval(argv, flag, default=None):
    if flag in argv:
        i = argv.index(flag)
        if i + 1 < len(argv):
            return argv[i + 1]
    return default


def main(argv=None):
    argv = list(argv if argv is not None else sys.argv[1:])
    apexes = select(argval(argv, "--apex"))
    do_grep = "--no-grep" not in argv and not SMOKE
    measure_only = "--measure-only" in argv
    # WAYBACK IS OPT-IN as of 2026-09-02.  web.archive.org rate-limits by IP
    # for hours at a time, and when it does, this script's CDX half cannot
    # succeed no matter how it is scheduled — while its offline half (the
    # cached 595 MB dump, the corpus greps, <family>_cc_slugs.txt from the
    # Common Crawl producers) is complete discovery in its own right and needs
    # no archive at all.  Making the crawl the DEFAULT meant an outage cost the
    # harvest too; making it opt-in costs only the archive's marginal rows on
    # the runs where it is up.
    #
    # Turn it back on with `--cdx` or CDX_ENABLE=1 when the archive is healthy;
    # the windowing contract is unchanged, so a later --cdx run picks up
    # exactly the window every skipped run left unstamped.
    no_cdx = "--no-cdx" in argv or not (
        "--cdx" in argv or os.environ.get("CDX_ENABLE") == "1")

    global _state
    _state = sc.load_state(STATE_JSON)
    # cdx.load() resolves the legacy crawl date from the file mtime ONCE, before
    # anything writes.  It has to happen here and not lazily: numpages() saves
    # state, which bumps the mtime, so a later per-pattern lookup would hand the
    # first apex July and every apex after it today -- silently skipping the gap
    # on 15 of the 16 patterns.  That exact bug shipped in lever and was caught
    # by the offline test, not by reading the code.
    # RAW_TXT, not just STATE_JSON: the state file is rewritten by runs that
    # fetched nothing, so its mtime says when this last RAN; the dump's says
    # when it last SUCCEEDED.  Here they are 09-01 vs 08-26.
    _state = cdx.load_into(_state, STATE_JSON, ref=RAW_TXT)

    if SMOKE:
        print("SMOKE MODE: %d pages/apex, artifacts prefixed '%s'"
              % (SMOKE, PFX), flush=True)
    print("apexes: %s" % ", ".join(a.tag for a in apexes), flush=True)

    # A CDX outage must not cost the harvest half.  crawl() and metric_a()
    # both talk to web.archive.org; aggregate() does not -- it greps
    # all_jobs_master.csv and getro_all_jobs.jsonl, a corpus no archive is
    # needed to read, and re-parses the raw dump already on disk.  Before this,
    # a 429 raised out of numpages() and killed the process before a single
    # grep ran, so an archive being down meant NO discovery at all rather than
    # reduced discovery.  --no-cdx forces the same path deliberately.
    cdx_ok = True
    if not measure_only and not no_cdx:
        try:
            crawl(apexes)
            run_year_fallback(apexes)
        # SystemExit as well: cdx.verify raises it on a nonsense page count,
        # and `except Exception` let that skip every grep below.
        except (Exception, SystemExit) as e:      # noqa: BLE001
            cdx_ok = False
            print("CDX UNAVAILABLE (%s: %s) -- continuing with greps and the "
                  "cached dump; the window is left unstamped so the next run "
                  "retries this exact gap"
                  % (type(e).__name__, str(e)[:90]), flush=True)
    elif no_cdx:
        cdx_ok = False
        print("Wayback crawl SKIPPED (opt-in; pass --cdx or CDX_ENABLE=1 to "
              "run it) — harvesting from the corpus greps, the cached dump "
              "and <family>_cc_slugs.txt", flush=True)

    if cdx_ok:
        probe = metric_a(apexes)
        _state["collapse_probe"] = {k: {kk: vv for kk, vv in v.items()
                                        if kk != "sample"}
                                    for k, v in probe.items()}
        sc.save_state(STATE_JSON, _state)
    else:
        # metric_a is a CDX probe too.  Reuse the last good measurement rather
        # than reporting a collapse depth of zero loss that was never taken.
        probe = {k: dict(v, sample=v.get("sample", []))
                 for k, v in (_state.get("collapse_probe") or {}).items()}
        print("  (collapse metric reused from the last CDX run: %d apexes)"
              % len(probe), flush=True)

    per = aggregate(apexes, do_grep)
    write_report(apexes, per, probe)

    raw_rows = sum(v for k, v in _state["pages_done"].items()
                   if any(k.startswith(a.tag + ":") for a in apexes))
    fams = sorted({a.family for a in apexes})
    for fam in fams:
        if raw_only_family(apexes, fam):
            continue                      # its CSV is not ours (see aggregate)
        print("%d raw wayback rows -> %d candidate slugs -> %s"
              % (raw_rows, len(per.get(fam) or {}), cand_csv(fam)), flush=True)
    if len(fams) > 1:
        print("TOTAL: %d raw wayback rows -> %d candidate slugs across "
              "%d families -> %s"
              % (raw_rows, sum(len(per[f]) for f in fams), len(fams), REPORT),
              flush=True)

    # --- exit conditions
    shallow = [t for t, v in probe.items() if v["rate"] > 0.005]
    if shallow:
        for t in shallow:
            v = probe[t]
            print("COLLAPSE TOO SHALLOW: %s loses %d slugs (%.2f%%) e.g. %s"
                  % (t, v["lost"], v["rate"] * 100, v["sample"]), flush=True)
        raise SystemExit("collapse too shallow for %s — raise slug_budget "
                         "and re-crawl" % ",".join(shallow))
    for fam in fams:
        known = known_slugs(fam)
        if known:
            rec = len(set(per.get(fam) or {}) & known) / len(known)
            if rec < 0.85:
                print("WARNING: %s recall %.3f against %d known slugs — the "
                      "crawl may be broken regardless of raw count"
                      % (fam, rec, len(known)), flush=True)
    # The gate below asks "did this run fetch every page of its window?".  That
    # question is only meaningful if the run TRIED.  When the crawl was skipped
    # (--no-cdx) or the archive was down (cdx_ok False), every windowed page key
    # is missing by construction — measured 2026-09-02 against the real state
    # file: 3,505/3,505 (100.00%) — so the gate raised SystemExit and a run that
    # had correctly written all five artifacts from the greps and the cached
    # dump reported FAILURE.  run_all gives this step ok_rc=(0,), so it then
    # retried, paying the ~55-minute grep phase a second time before giving up.
    #
    # Nothing is being hidden: last_crawl is still not stamped (mark_crawled is
    # only reached on the clean path), so the next run with a working archive
    # re-asks for exactly this window.  See cdx_common.mark_crawled.
    if not measure_only and not cdx_ok:
        print("skipping the missing-pages gate — no crawl was attempted this "
              "run, so the window is untouched and will be retried whole",
              flush=True)
    if not measure_only and cdx_ok:
        per_apex = {}
        total_pages = 0
        for a in apexes:
            since, n = window_np(a)
            if SMOKE:
                n = min(n, SMOKE)
            total_pages += n
            miss = [p for p in range(n)
                    if cdx.page_key(a.tag, since, p)
                    not in _state["pages_done"]]
            if miss:
                per_apex[a.tag] = miss
        missing = sum(len(v) for v in per_apex.values())
        if missing:
            # Whether a missing page is recoverable is decided by ONE thing:
            # has the year-chunk fallback already been spent on its apex?
            # Before that, re-running is how the page gets recovered and
            # exiting non-zero is correct.  After it, the page has been asked
            # for two different ways and web.archive.org refused both, so
            # another identical attempt is not a recovery strategy — it is a
            # loop.  run_all.py relaunches this script up to 40 times, and
            # each cycle re-greps the 669 MB master once per family, so an
            # unrecoverable page used to cost hours and still delivered
            # nothing.  Ceiling below keeps a genuinely broken crawl fatal.
            unspent = [t for t in per_apex
                       if not any(k.startswith(t + ":y")
                                  for k in _state["pages_done"])]
            frac = missing / max(total_pages, 1)
            print("MISSING PAGES: %d/%d (%.2f%%)"
                  % (missing, total_pages, frac * 100), flush=True)
            for tag in sorted(per_apex):
                pages = per_apex[tag]
                print("  %-22s %3d dropped%s  %s"
                      % (tag, len(pages),
                         " (year-fallback NOT yet spent)"
                         if tag in unspent else "",
                         ",".join(str(p) for p in pages[:12])
                         + ("..." if len(pages) > 12 else "")), flush=True)
            if unspent:
                raise SystemExit(
                    "%d CDX pages still missing and the year-chunk fallback "
                    "has not run for %s — re-run"
                    % (missing, ",".join(sorted(unspent))))
            if frac > 0.20:
                raise SystemExit(
                    "%d/%d pages missing (%.1f%%) — past the 20%% ceiling "
                    "this is a broken crawl, not flaky pages"
                    % (missing, total_pages, frac * 100))
            print("ACCEPTED WITH GAPS: the year-chunk fallback was already "
                  "spent on every affected apex, so these %d pages are "
                  "treated as unrecoverable rather than re-looped.  Coverage "
                  "%.2f%%.  Re-crawl them by deleting their keys from %s."
                  % (missing, (1 - frac) * 100,
                     os.path.basename(STATE_JSON)), flush=True)
        # The crawl was attempted and its window is settled (whole, or gaps
        # accepted above).  discover_full_chain.sh gates the next crawl on the
        # age of THIS file.  It used to gate on slug_wayback_urls.txt's mtime,
        # and on 2026-09-28 a crawl that failed 3,429 pages and was killed at
        # its ceiling had still appended to the dump -- so the dump said
        # "fresh" and the retry was put off a week.  Every SystemExit above,
        # and a SIGTERM from the supervisor, leaves this unwritten.
        if not SMOKE:
            try:
                os.makedirs(os.path.dirname(CDX_OK_STAMP), exist_ok=True)
                with open(CDX_OK_STAMP, "w") as f:
                    f.write(time.strftime("%Y-%m-%dT%H:%M:%SZ\n",
                                          time.gmtime()))
            except OSError as e:
                print("WARNING: could not write %s: %s" % (CDX_OK_STAMP, e),
                      flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
