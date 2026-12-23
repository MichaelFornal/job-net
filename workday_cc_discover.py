#!/usr/bin/env python3
"""workday_cc_discover.py — Workday board discovery from the Common Crawl
URL index, with no Wayback CDX anywhere in it.

  python3 workday_cc_discover.py                newest 6 crawls, both hosts
  python3 workday_cc_discover.py --crawls 2     fewer crawls
  python3 workday_cc_discover.py --dry-run      measure, write nothing
  python3 workday_cc_discover.py --redo         re-sweep crawls already done
  SMOKE=1 python3 workday_cc_discover.py        1 crawl, smoke_* outputs

WHY THIS EXISTS
    Workday was the last family with exactly ONE discovery surface.  Every
    other pipe got a Wayback-free channel in alt_discover_boards.py on
    2026-09-02, but that script deliberately skips Workday and says why: a
    Workday board is a (tenant, pod, site) TRIPLE, not a slug, so writing
    first-label slugs into workday_candidates.csv would corrupt a keyspace it
    does not own.  That reasoning is right, and it left a hole.  The hole
    matters more than the others: Workday measured 328 rows per board on
    2026-08-19, the highest of any platform here.

    When web.archive.org answered 429 for hours on 2026-09-02, Workday
    discovery had nothing to fall back on.  This is the fallback.

MEASURED 2026-09-02, before this file was written:

    channel   verdict
    --------  ----------------------------------------------------------
    cc        WORKS.  243 distinct triples from ONE 3,000-record page of
              CC-MAIN-2026-34; the crawl reports 5 pages for the domain.
    urlscan   NOTHING.  page.domain:myworkdayjobs.com -> total 0.  Not a
              channel for this family.  Do not add it.

    QUERY SHAPE IS LOAD-BEARING, the same trap alt_discover_boards records
    for bamboohr: `url=*.myworkdayjobs.com&matchType=domain` returns HTTP
    404, while the bare apex `url=myworkdayjobs.com&matchType=domain`
    returns the tenants.  A wildcard here looks like a dead platform.

THIS IS A PRODUCER, NOT A PARSER — the whole point
    workday_discover_boards.parse_raw() already implements every rule that
    makes a Workday URL a board: production pods only (^wd\\d+$), sandbox
    tenant suffixes, locale-prefix stripping, asset extensions, the chrome
    path set, the 64-char site cap.  Those rules were measured over three
    documented traps and they are not reimplemented here.

    So this script emits lines in the SAME `tag\\turl` format the Wayback
    sweep writes, and workday_discover_boards parses and probes them through
    workday_fetch.post_jobs unchanged.  A second intake path that re-derived
    "what is a board" would eventually disagree with the primary one, and the
    disagreement would show up as junk tenants in tenants/workday.csv rather
    than as an error.

    CASE IS PRESERVED VERBATIM.  {site} is case-sensitive
    ("SwisscomExternalCareers") and a lowercased site 404s, which is why
    slug_common marks these apexes fl=original.  lines_from_records() must
    never normalise the url; workday_cc_selftest.py asserts it.

OUTPUT — a SEPARATE dump, deliberately
    workday_cc_urls.txt     "tag\\turl" per line, append-only, deduped.
    workday_cc_state.json   {crawl_id: {...}} so a re-run skips swept crawls.

    NOT appended to slug_wayback_urls.txt, even though the format is
    identical and it would need no parser change at all.  That dump is owned
    by the Wayback sweep, and its row count being byte-identical run after
    run is the diagnostic that eventually caught a six-week silent freeze
    (see cdx_common.py).  A second writer would destroy that signal and the
    provenance along with it.  workday_discover_boards reads both files.

    Neither file may be rotated by run_all: they are the accumulated record
    of every crawl swept, and re-earning them costs the full sweep.
"""
import argparse
import datetime
import gzip
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)

import cc_shards as ccs           # noqa: E402
import slug_common as sc          # noqa: E402
import workday_fetch as wf        # noqa: E402

SMOKE = int(os.environ.get("SMOKE") or 0)
PFX = "smoke_" if SMOKE else ""

COLLINFO = "https://index.commoncrawl.org/collinfo.json"
INDEX = "https://index.commoncrawl.org/%s-index"

# Bare apex + matchType=domain.  See the header: the wildcard shape 404s.
TARGETS = (wf.JOBS_DOMAIN, wf.SITE_DOMAIN)          # myworkdayjobs / -site
# host -> the tag workday_discover_boards.TAGS expects on the left of the tab.
TAG_OF = {wf.JOBS_DOMAIN: "workday-jobs", wf.SITE_DOMAIN: "workday-site"}

CRAWLS = int(os.environ.get("WORKDAY_CC_CRAWLS") or 6)
TRIES = 5
TIMEOUT = 240

CC_TXT = os.path.join(BASE, PFX + "workday_cc_urls.txt")
CC_STATE = os.path.join(BASE, PFX + "workday_cc_state.json")
TODAY = datetime.date.today().isoformat()

# Matches either Workday host anywhere in the url, so one pass tags both.
HOST_RE = re.compile(
    r"^https?://(?:[a-z0-9][a-z0-9._-]*\.)?(myworkdayjobs\.com|"
    r"myworkdaysite\.com)(?:[:/]|$)", re.I)


def _get(url):
    """GET with backoff.  The CC index throws transient 502/503 under load;
    both were observed on 2026-08-24 and both cleared on retry, so a single
    failure must never be read as 'this crawl has no Workday urls'."""
    last = None
    for attempt in range(TRIES):
        try:
            req = urllib.request.Request(
                url, headers={"User-Agent": sc.UA, "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
                raw = r.read()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return raw.decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            last = e
            if e.code == 404:        # this crawl has no rows for the apex
                return ""
            time.sleep(min(10 * (attempt + 1), 60))
        except Exception as e:       # noqa: BLE001 - transient by nature
            last = e
            time.sleep(min(10 * (attempt + 1), 60))
    print("  ! giving up: %s" % str(last)[:90], flush=True)
    return None


def lines_from_records(records):
    """CC index records -> ["<tag>\\t<url>", ...], url untouched.

    Foreign hosts are dropped rather than tagged; a record with no url is
    skipped rather than raised on.  Order is preserved so a sweep's output
    is stable and diffable.
    """
    out = []
    for rec in records:
        url = (rec.get("url") or "").strip()
        if not url:
            continue
        m = HOST_RE.match(url)
        if not m:
            continue
        tag = TAG_OF.get(m.group(1).lower())
        if not tag:
            continue
        out.append("%s\t%s" % (tag, url))
    return out


def crawl_ids(n):
    txt = _get(COLLINFO)
    if not txt:
        raise SystemExit("cannot read Common Crawl collinfo.json")
    return [c["id"] for c in json.loads(txt)][:n]


def load_state(redo):
    if redo or not os.path.exists(CC_STATE):
        return {}
    try:
        with open(CC_STATE, encoding="utf-8") as f:
            return json.load(f)
    except (ValueError, OSError):
        return {}


def save_state(st):
    tmp = CC_STATE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f, indent=1, sort_keys=True)
    os.replace(tmp, CC_STATE)       # atomic: a killed run leaves the old file


def load_existing():
    """Every line already banked, so a re-sweep appends only what is new."""
    if not os.path.exists(CC_TXT):
        return set()
    with open(CC_TXT, encoding="utf-8", errors="replace") as f:
        return {ln.rstrip("\n") for ln in f if ln.strip()}


def sweep(cid, target):
    """One crawl, one apex, ALL pages.  Returns (lines, records, complete).

    Paginated on purpose.  A bare query returns whatever the index feels like
    serving and the shortfall is silent; showNumPages gives the real count,
    and the crawl counts as complete only when every page parsed.  An
    incomplete crawl is never stamped into the state file, so the next run
    re-asks for it -- the same contract cdx_common enforces for last_crawl.

    2026-12-20: read from the shards on data.commoncrawl.org first (cc_shards.py;
    the index server 504'd the 12-18 run and CC-51 stayed PARTIAL).  The index
    server below is the fallback when the shards cannot serve the crawl or come
    back partial.
    """
    sh = ccs.query(cid, target, match="domain")
    if sh is not None and sh[1]:
        return lines_from_records(sh[0]), len(sh[0]), True
    base = "%s?url=%s&matchType=domain" % (
        INDEX % cid, urllib.parse.quote(target, safe=""))
    meta = _get(base + "&output=json&showNumPages=true")
    if meta is None:
        return [], 0, False
    pages = 1
    try:
        pages = max(1, int(json.loads(meta.strip() or "{}").get("pages", 1)))
    except (ValueError, AttributeError):
        pass
    lines, recs, complete = [], 0, True
    for pg in range(pages):
        txt = _get("%s&output=json&page=%d" % (base, pg))
        if txt is None:
            complete = False
            continue
        batch = []
        for line in txt.splitlines():
            line = line.strip()
            if not line:
                continue
            recs += 1
            try:
                batch.append(json.loads(line))
            except ValueError:
                continue
        lines.extend(lines_from_records(batch))
    return lines, recs, complete


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--crawls", type=int, default=SMOKE or CRAWLS,
                    help="how many of the newest crawls to sweep")
    ap.add_argument("--dry-run", action="store_true",
                    help="measure and report, write nothing")
    ap.add_argument("--redo", action="store_true",
                    help="re-sweep crawls the state file marks done")
    args = ap.parse_args()

    state = load_state(args.redo)
    existing = load_existing()
    print("workday_cc_discover: %d line(s) already banked in %s"
          % (len(existing), os.path.basename(CC_TXT)), flush=True)

    fresh, swept = [], 0
    seen = set(existing)
    for cid in crawl_ids(args.crawls):
        if cid in state and not args.redo:
            print("  %s  skipped (already swept %s)"
                  % (cid, state[cid].get("at", "?")), flush=True)
            continue
        ok_all = True
        for target in TARGETS:
            lines, recs, complete = sweep(cid, target)
            # Filter and record in ONE pass.  Building the list first and
            # updating `seen` afterwards lets duplicates WITHIN a batch
            # through -- the first sweep wrote 281,502 lines for 280,767
            # distinct ones.  Harmless downstream (parse_raw keys on the
            # triple) but it inflates the "new" count, which is the number
            # this channel is judged by.
            new = []
            for ln in lines:
                if ln not in seen:
                    seen.add(ln)
                    new.append(ln)
            fresh.extend(new)
            ok_all = ok_all and complete
            print("  %s  %-18s %6d recs  %5d urls  %5d new%s"
                  % (cid, target, recs, len(lines), len(new),
                     "" if complete else "  (PARTIAL, will retry)"),
                  flush=True)
        swept += 1
        # Only a clean sweep is stamped; a partial one must be re-asked for.
        if ok_all and not args.dry_run:
            state[cid] = {"at": TODAY, "new": len(fresh)}

    if args.dry_run:
        print("\n--dry-run: %d new line(s) from %d crawl(s), nothing written"
              % (len(fresh), swept))
        return 0

    if fresh:
        with open(CC_TXT, "a", encoding="utf-8") as f:
            f.write("\n".join(fresh) + "\n")
    save_state(state)
    print("\nwrote %d new line(s) -> %s  (%d total)"
          % (len(fresh), os.path.basename(CC_TXT), len(existing) + len(fresh)))
    print("next: python3 workday_discover_boards.py   # parses + probes these")
    return 0


if __name__ == "__main__":
    sys.exit(main())
