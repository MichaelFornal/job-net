#!/usr/bin/env python3
"""
state_refresh.py — drop the DONE keys from a fetch state, keep the DEAD ones.

  python3 state_refresh.py [--dry-run] <state.json> [<state.json> ...]

Why this exists.  Most of the tail fetchers (oracle, icims, adp, paycom,
workday) have no refresh flag: `work()` skips any tenant whose state says
"done", so re-running one is nearly a no-op and its rows stay as old as the day
they were fetched.  The only way to refresh those tenants is to forget they
were done.

But deleting the whole state file forgets two different things at once.  The
"done" markers are cheap to rebuild — that is just re-fetching.  The dead
markers are not: they are a census that cost real time to learn, and each one
encodes a platform-specific discrimination that is easy to get wrong
(workday's 403-S22 closed board vs a 403 from the edge; comeet's 302 to the
vendor marketing site; keka's /TenantNotFound.html; zohorecruit's 403
ORG_NOT_FOUND being terminal while its 404 means the org is ALIVE under a
different portal name).  Throwing those away means re-probing every corpse and
re-deriving those distinctions on the next run.

So: keep every key whose value looks dead, drop every key that looks done.
The fetcher then re-fetches exactly the live tenants and skips the corpses.

Dead marks have a shelf life.  A mark written by dead_mark() is
"dead:<verdict>@<YYYY-MM-DD>" and looks_dead() is True for 7 + crc32(key) % 7
days (a per-key 7..13 day jitter, stable across processes, so a family's marks
do not all come due on one night).  An undated legacy mark counts as already
expired: the board is re-probed once and, if still dead, re-stamped.  Families
with their own longer TTL (FAMILY_TTL: icims 30d, radancy 14d, env overridable,
0 = never expire) pass it as ttl_days.  retired / not_a_board / aggregator_drop /
migrated / unsupported are classifications and never expire.  Workday's
HTML-shell verdict goes through second_strike(): "pending:<verdict>@<ISO>" until
a second strike >= 24h later, forgotten after PENDING_TTL_DAYS.  Fetchers
skip a board with settled_dead(), never with `== "dead"`.

Duplicate rows are not a concern here.  Every one of these writes through
contract_common.Writer in append mode, and bh_build_combined.py collapses on
(source, board, job_id) keeping max(posted) — so a re-fetched posting merges
with its older copy instead of doubling.  The cost is disk and build time, not
correctness.
"""

import datetime
import json
import os
import re
import shutil
import sys
import zlib
from collections import Counter

# Same list ats_fetch/coverage_report use.  A value that starts with any of
# these is a corpse or a permanent refusal and is worth remembering.
DEAD = ("dead", "err", "retired", "not_a_board", "aggregator_drop",
        "blocked", "migrated", "unsupported", "error")


DEAD_TTL_DAYS = 7          # base shelf life of a dead verdict
TTL_JITTER_DAYS = 7        # per-key extra 0..6 days so a family never expires in one night
PENDING_TTL_DAYS = 30      # a first strike nobody confirmed is forgotten after this
# Families that already had their own, longer shelf life.  Keyed by the state
# file's basename; 0 means never expire.  The fetchers read the same env vars
# and pass the value as looks_dead(ttl_days=...), so refresh and fetch agree.
FAMILY_TTL = {
    "icims_fetch_state.json": float(os.environ.get("ICIMS_DEAD_TTL_DAYS") or 30),
    "radancy_fetch_state.json": float(os.environ.get("RADANCY_DEAD_TTL_DAYS") or 14),
}
# Prefixes that are a verdict about the probe, not a permanent classification:
# only these age out.  retired / not_a_board / aggregator_drop / migrated /
# unsupported are decisions, so they stay forever whatever their date.
_AGING = ("dead", "err", "error", "blocked")
_DATE_AT = re.compile(r"@(\d{4}-\d{2}-\d{2})(?:[T ](\d{2}:\d{2}(?::\d{2})?))?$")
_DATE_COLON = re.compile(r":(\d{4}-\d{2}-\d{2})$")   # ats_fetch "dead:gone:<today>"


def now_iso():
    """Local time, second resolution: the one clock every dead/pending mark uses."""
    return datetime.datetime.now().isoformat(timespec="seconds")


def _now_str(now):
    return now if isinstance(now, str) else now.isoformat(timespec="seconds")


def dead_mark(verdict, now):
    """"dead:<verdict>@<YYYY-MM-DD>".  `now` is an ISO date or datetime string."""
    return "dead:%s@%s" % (verdict, _now_str(now)[:10])


def _parse_ts(text):
    t = str(text).replace(" ", "T")
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M", "%Y-%m-%d"):
        try:
            return datetime.datetime.strptime(t, fmt)
        except ValueError:
            pass
    return None


def mark_date(v):
    """The date a mark was written, or None for a legacy undated mark."""
    if isinstance(v, dict):
        at = str(v.get("at") or "")[:10]
        return _parse_ts(at) if at else None
    s = str(v or "")
    m = _DATE_AT.search(s) or _DATE_COLON.search(s)
    return _parse_ts(m.group(1)) if m else None


def ttl_for(key=None, ttl_days=None):
    """Effective shelf life in days.  An explicit ttl_days wins (0 = never).
    Otherwise 7 + crc32(key) % 7, stable across processes, so the marks a
    family wrote in one night do not all come due on the same night."""
    if ttl_days is not None:
        return ttl_days
    if key is None:
        return DEAD_TTL_DAYS
    return DEAD_TTL_DAYS + zlib.crc32(str(key).encode("utf-8")) % TTL_JITTER_DAYS


def _as_day(today):
    if today is None:
        today = datetime.date.today()
    if isinstance(today, str):
        t = _parse_ts(today[:10])
        return t if t is not None else _as_day(None)    # unparseable -> today
    if isinstance(today, datetime.datetime):
        return datetime.datetime(today.year, today.month, today.day)
    return datetime.datetime(today.year, today.month, today.day)


def looks_dead(v, today=None, ttl_days=None, key=None):
    s = (v.get("status") if isinstance(v, dict) else v)
    s = str(s or "").lower()
    if not any(s.startswith(m) for m in DEAD):
        return False
    if not any(s.startswith(m) for m in _AGING):
        return True
    ttl = ttl_for(key, ttl_days)
    if not ttl:                 # 0 = never expires, dated or not
        return True
    d = mark_date(v)
    if d is None:               # legacy undated mark == written today-8: due once
        return False
    return (_as_day(today) - d).days < ttl


def settled_dead(v, today=None, ttl_days=None, key=None):
    """True for a "dead..." mark still inside its shelf life.  The check the
    fetchers' skip tests use in place of `v == "dead"` / startswith("dead:")."""
    s = str(v.get("status") if isinstance(v, dict) else v or "").lower()
    return s.startswith("dead") and looks_dead(v, today, ttl_days, key)


def _pending_first(v):
    if not str(v.get("status") if isinstance(v, dict) else v or "").startswith("pending:"):
        return None
    m = re.search(r"@(\d{4}-\d{2}-\d{2}T[\d:]+)$", str(v))
    return _parse_ts(m.group(1)) if m else None


def is_pending(v, today=None):
    """A "pending:<verdict>@<ISO>" first strike, until PENDING_TTL_DAYS."""
    first = _pending_first(v)
    if first is None:
        return False
    return (_as_day(today) - first).days < PENDING_TTL_DAYS


def second_strike(prev, new_verdict, now):
    """Keep a board skipped only on a second dead verdict >= 24h after the first.
    Otherwise a "pending:<verdict>@<ISO time>" mark that keeps the FIRST strike's time."""
    now_s = _now_str(now)
    if len(now_s) == 10:
        now_s += "T00:00:00"
    first = _pending_first(prev)
    cur = _parse_ts(now_s)
    if first is not None and cur is not None and (cur - first) >= datetime.timedelta(hours=24):
        return dead_mark(new_verdict, now_s)
    stamp = now_s if first is None else first.isoformat(timespec="seconds")
    return "pending:%s@%s" % (new_verdict, stamp)


def drop_keys(path, keys):
    """Remove exactly `keys` from a state file; return how many were present and dropped.
    Atomic (tmp + replace); an unreadable / non-dict file is left alone and returns 0."""
    keys = set(keys)
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        return 0
    if not isinstance(d, dict):
        return 0
    hit = [k for k in d if k in keys]
    if not hit:
        return 0
    for k in hit:
        del d[k]
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f)
    os.replace(tmp, path)
    return len(hit)


def main_paths(files, dry=False, scopes=None):
    """Programmatic entry point, so run_all can call this in-process.

    Kept separate from main() so the CLI keeps its exact behaviour and the
    caller does not have to fake sys.argv.

    scopes maps a path to a tuple of key prefixes.  A scoped file has ONLY the
    keys under those prefixes considered for re-fetch; every other key is kept
    verbatim, whatever its status.  This exists for atstail_fetch_state.json,
    which is keyed "{family}:{tenant}" across six families: five of them have
    no refresh path at all and sat frozen, while the sixth (zohorecruit) is
    already refreshed by ATSTAIL_REFRESH and must not be touched from here.
    Without scoping the choice is "unfreeze five" or "leave all six" — this
    makes it neither.
    """
    scopes = scopes or {}
    for p in files:
        scope = scopes.get(p)
        if not os.path.exists(p):
            print(f"{os.path.basename(p):36} MISSING — skipped")
            continue
        try:
            with open(p, encoding="utf-8") as f:
                d = json.load(f)
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            # Never rewrite a file we could not read: an unreadable state loads
            # as {} downstream, and "rewriting" it would make that permanent.
            print(f"{os.path.basename(p):36} PARSE FAIL ({e}) — LEFT ALONE")
            continue
        if not isinstance(d, dict):
            print(f"{os.path.basename(p):36} not a dict — LEFT ALONE")
            continue

        ttl = FAMILY_TTL.get(os.path.basename(p))

        def _keep(k, v):
            return looks_dead(v, ttl_days=ttl, key=k) or is_pending(v)
        if scope:
            keep = {k: v for k, v in d.items() if not k.startswith(scope) or _keep(k, v)}
        else:
            keep = {k: v for k, v in d.items() if _keep(k, v)}
        drop = len(d) - len(keep)
        # Count only the genuinely dead.  Under a scope `keep` also holds
        # every out-of-scope key regardless of status, and folding those in
        # would report live tenants as corpses.
        kinds = Counter(str(v.get("status") if isinstance(v, dict) else v)
                        .split(":")[0] for k, v in keep.items() if looks_dead(v, ttl_days=ttl, key=k))
        tag = f"[{','.join(scope)}] " if scope else ""
        print(f"{os.path.basename(p):36} {tag}{len(d):>6} keys -> "
              f"re-fetch {drop:>6}, keep {len(keep):>5} "
              f"dead {dict(kinds) if kinds else ''}")
        if dry:
            continue
        bak = p + ".full"
        if not os.path.exists(bak):
            shutil.copy2(p, bak)          # one pristine copy, never overwritten
        tmp = p + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(keep, f)
        os.replace(tmp, p)                # atomic: a torn state reads as {}


def main():
    dry = "--dry-run" in sys.argv
    files = [a for a in sys.argv[1:] if not a.startswith("--")]
    if not files:
        sys.exit(__doc__)
    main_paths(files, dry=dry)


if __name__ == "__main__":
    main()
