#!/usr/bin/env python3
"""Discover rippling board slugs from the Common Crawl URL index.

WHY THIS EXISTS
    Rippling discovery had exactly one surface: Wayback CDX (two apexes in
    slug_common.APEXES) plus greps of all_jobs_master.csv and the Getro dump.
    That is near-exhausted -- re-mining the 1.8 GB master yields 18 slugs the
    crawler had not already seen.  Common Crawl is a genuinely different
    corpus and it pays here, MEASURED 2026-08-24 against the 3,029 known
    candidates:

        CC-MAIN-2026-34   9,183 records  1,081 slugs   117 new
        CC-MAIN-2026-30   9,947          1,059          51 new (cum 168)
        CC-MAIN-2026-21   8,162            956           1 new
        CC-MAIN-2026-12   1,148            364           7 new
        CC-MAIN-2025-38   1,417            469           4 new
        ...older crawls trail off to 0-3 each
        ------------------------------------------------
        10 crawls                                      183 new

    Probing 40 of those new slugs against the live board API: 33 live (82%),
    29 carrying jobs, 316 jobs total -- about 8 jobs per new board.

    The yield SATURATES after ~4 crawls.  Sweeping deeper history is nearly
    free (one HTTP call each) but do not expect it to scale: 2023-40 returned
    221 records and 0 new slugs.  lever_discover_boards.py:15 records Common
    Crawl as tried-and-rejected for Lever; that verdict does not transfer,
    because Lever's boards were already saturated by CDX and rippling's are
    not.

SLUG EXTRACTION
    Uses the SAME anchor-before-`jobs` rule as slug_common.slug_of, which is
    load-bearing: 4,567 of the 37,032 cached wayback rows are locale-first
    (/en-US/{org}/jobs/...), and taking the first path segment yields the
    LOCALE and silently drops the board.  15 distinct locale prefixes are in
    play; slug_discover_boards.LOCALE_SEGS is the explicit allowlist, because
    a regex for them eats ko-op, a real live board.

OUTPUT
    rippling_cc_slugs.txt      one slug per line, append-merged, durable.
                               slug_discover_boards.aggregate() reads this as
                               a source, so a later --apex rippling run does
                               NOT drop these the way a CSV-only merge would.
    rippling_cc_state.json     {crawl_id: {"records": n, "slugs": n, "at": d}}
                               so a re-run skips crawls already swept.
    rippling_candidates.csv    merged in place, source tag "commoncrawl",
                               preserving existing sources and name_hint.

USAGE
    python3 rippling_cc_discover.py            # newest 12 crawls
    RIPPLING_CC_CRAWLS=4 python3 ...           # fewer
    RIPPLING_CC_REDO=1 python3 ...             # ignore state, re-sweep
    SMOKE=2 python3 ...                        # 2 crawls, smoke_* outputs
"""
import csv
import datetime
import gzip
import io
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import cc_shards as ccs
import slug_common as sc
import slug_discover_boards as sd

BASE = sc.BASE
SMOKE = int(os.environ.get("SMOKE") or 0)
PFX = "smoke_" if SMOKE else ""

COLLINFO = "https://index.commoncrawl.org/collinfo.json"
INDEX = "https://index.commoncrawl.org/%s-index"
TARGET = "ats.rippling.com/*"

CRAWLS = int(os.environ.get("RIPPLING_CC_CRAWLS") or 12)
REDO = bool(int(os.environ.get("RIPPLING_CC_REDO") or 0))
TRIES = 5
TIMEOUT = 240

CC_TXT = os.path.join(BASE, PFX + "rippling_cc_slugs.txt")
CC_STATE = os.path.join(BASE, PFX + "rippling_cc_state.json")
CAND_CSV = os.path.join(BASE, PFX + "rippling_candidates.csv")
TODAY = datetime.date.today().isoformat()


def _get(url):
    """GET with backoff.  The CC index throws transient 502/503 under load --
    both were observed and both cleared on retry, so a single failure must
    never be read as 'this crawl has no rippling URLs'."""
    last = None
    for attempt in range(TRIES):
        try:
            req = urllib.request.Request(
                url, headers={"User-Agent": sc.UA,
                              "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
                raw = r.read()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return raw.decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            last = e
            if e.code == 404:            # crawl has no rows for this prefix
                return ""
            time.sleep(min(10 * (attempt + 1), 60))
        except Exception as e:
            last = e
            time.sleep(min(10 * (attempt + 1), 60))
    print("  ! giving up: %s" % str(last)[:90], flush=True)
    return None


def slug_of_url(url):
    """https://ats.rippling.com/[locale/]{org}/jobs[/{uuid}] -> org."""
    path = re.sub(r"^https?://[^/]+/?", "", url).split("?")[0].split("#")[0]
    parts = [x for x in path.split("/") if x]
    low = [x.lower() for x in parts]
    if "jobs" not in low:
        return None
    i = low.index("jobs")
    if i == 0:
        return None
    seg = low[i - 1]
    if seg in sd.LOCALE_SEGS:
        return None
    return sc.clean(seg)


def crawl_ids():
    txt = _get(COLLINFO)
    if not txt:
        raise SystemExit("cannot read Common Crawl collinfo.json")
    ids = [c["id"] for c in json.loads(txt)]
    n = SMOKE if SMOKE else CRAWLS
    return ids[:n]


def load_state():
    if REDO or not os.path.exists(CC_STATE):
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
    os.replace(tmp, CC_STATE)


def load_known():
    """Every slug the existing pipeline already knows, for the `new` column."""
    known = set()
    for path, col in ((CAND_CSV, "slug"),
                      (os.path.join(BASE, PFX + "rippling_job_boards.csv"),
                       "slug")):
        if not os.path.exists(path):
            continue
        with open(path, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                s = (row.get(col) or "").strip().lower()
                if s:
                    known.add(s)
    return known


def sweep_crawl(cid):
    """One crawl, all pages.  Returns (slugs, records, complete).

    Paginated on purpose: a bare query returns whatever the index feels like
    serving, and the shortfall is silent.  showNumPages gives the real page
    count, and a crawl only counts as complete when every page parsed.

    2026-12-20: read from the shards on data.commoncrawl.org first (cc_shards.py;
    the index server 503'd CC-51 on 12-18).  The index server below is the
    fallback when the shards cannot serve the crawl or come back partial.
    """
    sh = ccs.query(cid, TARGET)
    if sh is not None and sh[1]:
        slugs = {s for s in (slug_of_url(d.get("url") or "") for d in sh[0]) if s}
        return slugs, len(sh[0]), True
    base = "%s?url=%s" % (INDEX % cid, urllib.parse.quote(TARGET, safe=""))
    meta = _get(base + "&output=json&showNumPages=true")
    if meta is None:
        return set(), 0, False
    pages = 1
    try:
        pages = max(1, int(json.loads(meta.strip() or "{}").get("pages", 1)))
    except (ValueError, AttributeError):
        pass
    slugs = set()
    recs = 0
    complete = True
    for pg in range(pages):
        txt = _get("%s&output=json&page=%d" % (base, pg))
        if txt is None:
            complete = False
            continue
        for line in txt.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                d = json.loads(line)
            except ValueError:
                continue
            recs += 1
            sl = slug_of_url(d.get("url") or "")
            if sl:
                slugs.add(sl)
    return slugs, recs, complete


def sweep():
    known = load_known()
    state = load_state()
    have = set()
    if os.path.exists(CC_TXT):
        with open(CC_TXT, encoding="utf-8") as f:
            have = {ln.strip().lower() for ln in f if ln.strip()}
    print("baseline: %d known candidates, %d slugs already in %s"
          % (len(known), len(have), os.path.basename(CC_TXT)), flush=True)

    ids = crawl_ids()
    todo = [c for c in ids if c not in state]
    print("crawls: %d selected, %d already swept, %d to do"
          % (len(ids), len(ids) - len(todo), len(todo)), flush=True)

    found = set(have)
    print("\n%-20s %9s %8s %7s %9s" % ("crawl", "records", "slugs", "new",
                                       "cum_new"), flush=True)
    for cid in todo:
        slugs, recs, complete = sweep_crawl(cid)
        fresh = slugs - found
        found |= slugs
        # Only bank a crawl as swept when every page came back.  The CC index
        # answers 200 with a TRUNCATED body under load -- CC-MAIN-2026-30
        # returned 9,947 records on one attempt and 622 on another -- and a
        # short read is indistinguishable from a small crawl.  Banking that
        # would freeze the shortfall in forever.
        if complete and recs:
            state[cid] = {"records": recs, "slugs": len(slugs), "at": TODAY}
            save_state(state)
        mark = "" if (complete and recs) else "  (partial, will retry)"
        print("%-20s %9d %8d %7d %9d%s"
              % (cid, recs, len(slugs), len(fresh), len(found - known), mark),
              flush=True)

    tmp = CC_TXT + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write("\n".join(sorted(found)) + "\n")
    os.replace(tmp, CC_TXT)

    new = sorted(found - known)
    print("\ntotal slugs seen: %d   NEW vs known candidates: %d"
          % (len(found), len(new)), flush=True)
    if new:
        print("sample: %s" % ", ".join(new[:12]), flush=True)
    return new


def merge_candidates(new):
    """Add the new slugs to rippling_candidates.csv, preserving what is there.

    aggregate() rebuilds that CSV from scratch on a full discovery run, which
    is why CC_TXT is the durable artifact and aggregate() reads it as a
    source.  This merge just makes the slugs usable NOW, without waiting for
    a 2.5-4h slug sweep.
    """
    if not new:
        print("nothing to merge", flush=True)
        return 0
    # LOCKED (2026-09-16): the slug sweep and slug_guess.py rewrite this same
    # file from background discover chains; an unlocked read-modify-replace
    # here and there loses whichever lands first.
    import candidates_common as cnd
    with cnd.csv_lock(CAND_CSV):
        return _merge_locked(new)


def _merge_locked(new):
    rows = {}
    order = []
    if os.path.exists(CAND_CSV):
        with open(CAND_CSV, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                s = (row.get("slug") or "").strip().lower()
                if not s:
                    continue
                if s not in rows:
                    order.append(s)
                rows[s] = {
                    "sources": set(
                        x for x in (row.get("sources") or "").split("|") if x),
                    "name_hint": (row.get("name_hint") or "").strip(),
                }
    added = 0
    for s in new:
        if s not in rows:
            rows[s] = {"sources": set(), "name_hint": ""}
            order.append(s)
            added += 1
        rows[s]["sources"].add("commoncrawl")
    tmp = CAND_CSV + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["slug", "sources", "name_hint"])
        for s in sorted(rows):
            w.writerow([s, "|".join(sorted(rows[s]["sources"])),
                        rows[s]["name_hint"]])
    os.replace(tmp, CAND_CSV)
    print("merged into %s: %d rows total, %d newly added"
          % (os.path.basename(CAND_CSV), len(rows), added), flush=True)
    return added


def main():
    new = sweep()
    merge_candidates(new)
    print("\nnext: python3 rippling_probe_boards.py", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
