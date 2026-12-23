#!/usr/bin/env python3
"""
probe_common.py — the re-probe TTL for *_probe_results.csv.

THE BUG THIS EXISTS TO PREVENT.  lever_probe_boards.py and
greenhouse_probe_boards.py resume by skipping any candidate already classified:

    if row["status"] in ("live", "dead"):
        done.add(row["slug"])
    todo = [c for c in cands if c["slug"] not in done]

There was no date column, no TTL, and neither *_probe_results.csv is in
run_all.rotate_family.  So a verdict is PERMANENT.  Measured 2026-09-02:
6,247 Lever slugs and 9,663 Greenhouse tokens had been sitting at `dead` since
July, and both scripts finished in ONE SECOND printing "0 to probe".

That matters because dead is the changing verdict.  A slug is a company name;
"no board at api.lever.co/acme" in July says nothing about September, and a
company that adopted Lever last month stays invisible forever even after
discovery finds its slug again.  The same shape as frozen-watermark-pipes:
a completed-work marker with no expiry is a permanent one.

WHAT IS DELIBERATELY *NOT* RE-PROBED: live boards.  The fetcher hits every one
of them on every run and already records `404 at fetch time` in its own state
(78 lever, 287 greenhouse on 2026-09-01), so re-probing them would buy nothing
and roughly triple the sweep.  Only `dead` carries a TTL.

A BLANK `checked` COUNTS AS EXPIRED.  This is what re-opens the 15,910 rows
already on disk -- exactly how themuse's query_ts sidecar re-opened its 8,210
frozen cells.  Rows written before this column existed have no date, so the
first run after this change re-probes all of them; every run after that only
re-probes what has actually aged out.

USAGE -- the resume gate becomes:

    if st == "live" or not pc.expired(row, TTL):
        done.add(key)
        keep_rows.append([row.get(c, "") for c in RES_COLS])
    # an expired `dead` row is deliberately NOT kept: it is about to be
    # re-probed and re-appended, and keeping it would duplicate the row.

and every writerow gains the stamp:

    w.writerow(row + [pc.stamp()])

WHY THE DEFAULT IS 14 DAYS, NOT 3.  Measured on the 2026-09-02 catch-up, which
re-probed a full six-week backlog: 6,247 dead Lever slugs returned **1** live
board (honeybeerobotics) and 9,664 dead Greenhouse tokens returned **22**
(popsugar, thedodo, singulargenomics, mavrck, altisales, ...).  23 real boards
for ~16 minutes of probing.  Pro-rated, a 3-day TTL would spend that same 16
minutes to find roughly 1.6 boards -- and it would spend it on
`run_all --discover`'s critical path, where all discovery is joined before any
fetcher starts.  A company adopting Greenhouse does not need to be noticed
within 3 days.  14 keeps essentially the same boards at a fifth of the cost.

Most of the dead pool is not companies at all: Lever converts 31% of its
Wayback candidates and Greenhouse 47%, and the remainder is largely partial
slugs left by the urlkey collapse, which is why Lever's recovery rate is 0.02%
against Greenhouse's 0.23%.

PER-SLUG JITTER (2026-12-20).  Every dead row was stamped on the same day, so
all of them came due on the same night every 14 days: on 12-14 the greenhouse
probe hit its 1,800 s ceiling ("8000/9811 ... live 4") and the discovery barrier
took 45.5 min instead of ~20.  Each row's TTL is now moved by a deterministic
per-slug amount within +-30% (14 -> 9.8..18.2 days), so the herd spreads out
and stays spread.  A row with no slug/token keeps the plain TTL.

ENV
    PROBE_TTL_DAYS=14   how long a `dead` verdict is trusted (0 = every run)
"""
import os
import zlib
from datetime import date, datetime

COL = "checked"
_FMT = "%Y-%m-%d"
JITTER = 0.30           # +- share of the TTL a row's own deadline moves


def ttl_days(default=14.0):
    """Days a `dead` verdict is trusted.  0 means re-probe every run."""
    try:
        return float(os.environ.get("PROBE_TTL_DAYS") or default)
    except ValueError:
        return default


def stamp(day=None):
    """Today, as this column stores it."""
    return (day or date.today()).strftime(_FMT)


def ttl_for(key, ttl, spread=JITTER):
    """`ttl` moved by a deterministic per-key amount in [-spread, +spread) * ttl
    (crc32 of the key, so the same slug gets the same TTL on every run)."""
    if not key or not ttl:
        return ttl
    u = zlib.crc32(str(key).encode("utf-8")) / 4294967296.0      # [0, 1)
    return ttl * (1.0 + spread * (2.0 * u - 1.0))


def _row_key(row):
    for c in ("token", "slug", "tenant"):
        v = (row.get(c) or "").strip()
        if v:
            return v
    return ""


def expired(row, ttl):
    """True when this row's verdict is old enough to re-ask.

    An absent, blank or unparseable date is EXPIRED -- a row we cannot date is
    a row we cannot vouch for, and the failure we are guarding against is
    trusting a stale verdict forever.
    """
    raw = (row.get(COL) or "").strip()
    if not raw:
        return True
    try:
        d = datetime.strptime(raw, _FMT).date()
    except ValueError:
        return True
    return (date.today() - d).days >= ttl_for(_row_key(row), ttl)


def census(rows, ttl):
    """(live, dead_fresh, dead_expired, other) — for the one-line log."""
    live = dead_fresh = dead_exp = other = 0
    for r in rows:
        st = r.get("status")
        if st == "live":
            live += 1
        elif st == "dead":
            if expired(r, ttl):
                dead_exp += 1
            else:
                dead_fresh += 1
        else:
            other += 1
    return live, dead_fresh, dead_exp, other
