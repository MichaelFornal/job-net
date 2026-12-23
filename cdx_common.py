#!/usr/bin/env python3
"""
cdx_common.py — the rolling-window contract for Wayback CDX board discovery.

THE BUG THIS EXISTS TO PREVENT.  Every *_discover_boards.py pages the CDX API and
records progress in *_discovery_state.json as two dicts:

    {"pages_done": {"us-jobs:7": 1204, ...}, "numpages": {"jobs.lever.co/*": 367}}

Neither carries a timestamp, and `numpages()` returns the cached page count
without ever re-asking.  So once every page of every host is marked done the
script is finished FOREVER: it issues zero CDX requests, re-parses the raw dump
it wrote on the first crawl, and exits 0.  `run_all.rotate_family` deliberately
does not rotate these files (they cost hours to rebuild) and points at
`--discover` as the escape hatch -- but --discover reads the same watermark.

Measured 2026-09-02 across five consecutive `run_all.py --discover` runs:

    lever      "434202 raw wayback rows -> 9092 candidates"   <- same 434202 every run
    greenhouse "547307 raw wayback rows -> 18151 candidates"  <- same 547307 every run
    ashby      "234448 raw wayback rows -> 6399 candidates"   <- same 234448 every run
    all three: "0 CDX pages to fetch"

Six weeks frozen.  Lever's board count moved 2,842 -> 2,849 (+7) and greenhouse's
8,376 -> 8,493 (+117), and every one of those came from the getro/master greps,
not from CDX.  Over the same six weeks lever LOST 1,518 postings and greenhouse
4,088, because dead boards drop out of a frozen universe and nothing enters it.

THE FIX is a window, not an expiry.  Re-walking all-time every run costs ~993
pages at ~25s each and would gate every fetcher in `run_all --discover`.  CDX
filters on capture timestamp, so `from=<last crawl>` returns exactly the captures
we have not seen -- minutes instead of hours, cheap enough to run every time.
`pages_done` is keyed by window, so a new window is a fresh keyspace and the old
"all done" verdict cannot suppress it.

    window "20260701"  ->  pages_done["us-jobs:20260701:7"]
    all-time (None)    ->  pages_done["us-jobs:7"]        (legacy key, unchanged)

WHAT A WINDOW MISSES: a board whose captures ALL predate the window.  Those are
already in the raw dump from the original all-time crawl, which is never
discarded -- the dump is append-only and every run re-parses the whole thing.

USAGE -- see lever_discover_boards.py; the shape is the same in all of them:

    _state = cdx.load(STATE_JSON)                     # replaces the local loader
    since  = cdx.since_for(_state, pattern, STATE_JSON)
    n      = numpages(session, pattern, since)        # caches per (pattern, window)
    key    = cdx.page_key(tag, since, page)
    ...                                               # crawl as before
    cdx.mark_crawled(_state, pattern)                 # only after a CLEAN window

ENV
    CDX_SINCE=YYYYMMDD   crawl this window explicitly (the catch-up run)
    CDX_SINCE=all        force one all-time walk without discarding state
    CDX_FULL=1           wipe pages_done + numpages and re-walk all-time
    CDX_OVERLAP_DAYS=2   re-cover this many days before the last crawl
"""
import json
import os
from datetime import date, datetime, timedelta

# Days of the previous window to re-cover.  Wayback's index is not instantaneous
# -- a capture made on day N can appear after we have already crawled day N -- so
# a window that starts exactly where the last one ended drops those rows.
OVERLAP_DAYS = int(os.environ.get("CDX_OVERLAP_DAYS") or 2)

# pages_done entries older than this are dropped so the file cannot grow without
# bound.  Legacy two-part keys ("tag:page") are the all-time record and are kept
# forever -- pruning one would re-crawl an all-time page for nothing.
KEEP_DAYS = int(os.environ.get("CDX_KEEP_DAYS") or 120)

_FMT = "%Y%m%d"


def load(path, ref=None):
    """The discovery state dict, with every key this module needs present.

    `ref` is the artifact that only grows when rows actually land (the raw
    dump).  Pass it: a state file is rewritten even by a run that fetched
    nothing, so on its own its mtime dates the last RUN, not the last SUCCESS.
    See _infer_day.
    """
    st = {}
    if os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as f:
                st = json.load(f)
        except (OSError, ValueError):
            st = {}
    if not isinstance(st, dict):
        st = {}
    st.setdefault("pages_done", {})
    st.setdefault("numpages", {})
    st.setdefault("last_crawl", {})
    # Resolve the legacy crawl date ONCE, here, before anything writes.
    # numpages() calls save_state(), which rewrites this file and bumps its
    # mtime -- so a per-pattern mtime lookup gives the FIRST host the real July
    # date and every host after it today, silently skipping six weeks of
    # captures on three of lever's four patterns.  Caught by the offline test,
    # not by reading the code.
    if (not st["last_crawl"] and not st.get("last_crawl_inferred")
            and st["pages_done"]):
        st["last_crawl_inferred"] = _infer_day(path, ref)
    if os.environ.get("CDX_FULL") == "1":
        # A deliberate all-time re-walk.  last_crawl is kept so the NEXT run
        # still windows correctly off today rather than re-doing this.
        st["pages_done"] = {}
        st["numpages"] = {}
        print("cdx: CDX_FULL=1 -- pages_done and numpages wiped, "
              "re-walking all-time", flush=True)
    return st


def _infer_day(*paths):
    """The EARLIEST mtime among the artifacts handed in, as YYYYMMDD.

    Which file you ask matters.  A state file is rewritten on every run --
    including a run that fetched nothing -- so its mtime is the last time the
    script RAN.  The raw dump only grows when rows actually land, so its mtime
    is the last time the script SUCCEEDED.  slug_discover's differ by six days
    (state 09-01, dump 08-26) and trusting the state mtime would silently skip
    that gap: exactly the failure this whole module exists to end.  Earliest
    wins, because a window that is too wide only re-fetches, while one that is
    too narrow loses postings for good.
    """
    days = []
    for p in paths:
        if p and os.path.exists(p):
            days.append(date.fromtimestamp(os.path.getmtime(p)).strftime(_FMT))
    return min(days) if days else None


def load_into(st, path, ref=None):
    """Apply load()'s defaults and legacy-date inference to a dict some other
    module already read off disk.  slug_common.load_state owns extra keys
    (empty_pages, collapse_probe, collapse_used) that this module must not
    drop, so slug_discover loads through that and then adopts the window
    fields here.  Same one-shot mtime rule as load()."""
    st.setdefault("pages_done", {})
    st.setdefault("numpages", {})
    st.setdefault("last_crawl", {})
    if (not st["last_crawl"] and not st.get("last_crawl_inferred")
            and st["pages_done"]):
        st["last_crawl_inferred"] = _infer_day(path, ref)
    if os.environ.get("CDX_FULL") == "1":
        st["pages_done"] = {}
        st["numpages"] = {}
        print("cdx: CDX_FULL=1 -- pages_done and numpages wiped, "
              "re-walking all-time", flush=True)
    return st


def save(path, state):
    """Atomic write -- these files are updated from crawl threads."""
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f)
    os.replace(tmp, path)


def since_for(state, pattern, state_path=None):
    """The YYYYMMDD to crawl this pattern from, or None for all-time.

    Order: an explicit CDX_SINCE; else this pattern's last clean crawl minus the
    overlap; else the legacy date load() inferred; else all-time.  `state_path`
    is accepted for call-site symmetry and is no longer read -- see load().
    """
    env = (os.environ.get("CDX_SINCE") or "").strip()
    if env:
        if env.lower() in ("all", "none", "0"):
            return None
        return env
    if os.environ.get("CDX_FULL") == "1":
        return None

    last = (state.get("last_crawl", {}).get(pattern)
            # Legacy state: pages_done is populated but nothing recorded WHEN.
            # load() froze the file's mtime -- that crawl's finish time -- into
            # last_crawl_inferred before any write could move it.
            or state.get("last_crawl_inferred"))
    if not last:
        return None                          # never crawled -- take all-time
    try:
        d = datetime.strptime(last, _FMT).date()
    except ValueError:
        return None
    return (d - timedelta(days=OVERLAP_DAYS)).strftime(_FMT)


def params(since):
    """CDX query params for a window.  Empty dict for an all-time crawl."""
    return {"from": since} if since else {}


def cache_key(pattern, since):
    """numpages cache key.  All-time keeps the bare pattern so legacy state
    still answers, and so verify() has the all-time figure to compare against."""
    return pattern if not since else "%s|%s" % (pattern, since)


def page_key(tag, since, page):
    """pages_done key.  All-time keeps the legacy two-part shape."""
    return "%s:%d" % (tag, page) if not since else "%s:%s:%d" % (tag, since, page)


def verify(state, pattern, since, n_window):
    """Warn when a window did not reduce the PAGE count.  Never fatal.

    CDX paginates over index blocks for the URL prefix and applies `from=` as a
    row filter, so a window can legitimately return the same numpages while
    still returning far fewer ROWS per page.  When that happens the crawl is
    still correct -- we just pay the full page count for it.  An earlier draft
    raised SystemExit here; that turned a cost surprise into a total failure of
    a pipe whose whole problem was already that it did nothing.  The real
    guards against an over-long crawl live in run_all (tries=2 plus a
    hard_timeout) and in mark_crawled, which refuses to stamp a partial window.

    A window LARGER than all-time used to be fatal ("a subset cannot exceed
    its superset").  That reasoning assumed both counts were taken at the same
    moment, and they never are: the all-time count is cached from the FIRST
    crawl (July) while the window count is fresh, and the index keeps growing.
    Because page counts ignore from=, a fresh window count IS today's all-time
    count.  ashby's jobs.ashbyhq.com/* went 40 (July) -> 53, and from 10-01 the
    SystemExit killed ashby-disc in ~5s every run -- before its greps and its
    candidate rebuild -- for 41 slugs and counting.  So a modestly larger
    window now refreshes the stale all-time count, warns, and carries on.

    Only a window wildly past all-time (> 5x) is still treated as a response
    that was not what we asked for, and stays fatal.
    """
    if not since:
        return
    allt = state.get("numpages", {}).get(pattern)
    if not isinstance(allt, int) or allt < 10:
        return                               # too small to tell anything
    if n_window > 5 * allt:
        raise SystemExit(
            "cdx: %s returned %d pages for the window from=%s against an "
            "all-time count of %d -- more than 5x, refusing to trust this "
            "response." % (pattern, n_window, since, allt))
    if n_window > allt:
        print("  cdx: WARN window from=%s returned %d pages for %s, more than "
              "the cached all-time %d -- the index grew since that count was "
              "taken; refreshing all-time to %d and continuing."
              % (since, n_window, pattern, allt, n_window), flush=True)
        state.setdefault("numpages", {})[pattern] = n_window
        return
    if n_window == allt:
        print("  cdx: NOTE from=%s did not reduce paging for %s (%d pages, "
              "same as all-time) -- the window still filters rows, but every "
              "page must be walked." % (since, pattern, n_window), flush=True)


def mark_crawled(state, pattern, day=None):
    """Record that `pattern` is crawled through today.  Call ONLY after every
    page of the window landed -- a partial window that stamps last_crawl moves
    the next window past the pages it missed."""
    state.setdefault("last_crawl", {})[pattern] = (
        day or date.today()).strftime(_FMT)


def prune(state, keep_days=KEEP_DAYS):
    """Drop windowed bookkeeping older than keep_days.  Returns the count.

    Both dicts gain entries every run -- one pages_done key per page and one
    numpages key per (pattern, window) -- so without this the state file grows
    forever.  Bare keys are the all-time record and are always kept: dropping
    one would re-walk an all-time page for nothing.
    """
    cutoff = date.today() - timedelta(days=keep_days)

    def _old(stamp):
        try:
            return datetime.strptime(stamp, _FMT).date() < cutoff
        except ValueError:
            return False

    drop = [k for k in state.get("pages_done", {})
            if len(k.split(":")) == 3 and _old(k.split(":")[1])]
    for k in drop:
        del state["pages_done"][k]

    ndrop = [k for k in state.get("numpages", {})
             if "|" in k and _old(k.rsplit("|", 1)[1])]
    for k in ndrop:
        del state["numpages"][k]
    return len(drop) + len(ndrop)


def describe(tag, pattern, since, n_window, state):
    """One log line that makes a future freeze visible without reading state."""
    allt = state.get("numpages", {}).get(pattern)
    win = "from=%s" % since if since else "ALL-TIME"
    extra = " (all-time %s)" % allt if isinstance(allt, int) else ""
    return "%s: window %s -> %d pages%s" % (tag, win, n_window, extra)


def age_days(state, pattern, state_path=None):
    """How stale this pattern's crawl is, for a staleness warning.  None if new."""
    last = (state.get("last_crawl", {}).get(pattern)
            or state.get("last_crawl_inferred"))
    if not last:
        return None
    try:
        return (date.today() - datetime.strptime(last, _FMT).date()).days
    except ValueError:
        return None
