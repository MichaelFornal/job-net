#!/usr/bin/env python3
"""
candidates_common.py — the grow-only contract for *_candidates.csv.

THE BUG THIS EXISTS TO PREVENT.  Every discover script builds its candidate
set from a fresh crawl and writes it with open(OUT_CSV, "w"), which truncates.
A crawl that comes back SHORT therefore DELETES boards: the probe only probes
candidates, so a board that falls out of the list is never re-probed, never
lands in <fam>_job_boards.csv, and its rows vanish from the master on the next
rotation.  Nothing reports it -- the run exits 0 and the family's master just
gets smaller.

Measured 2026-08-26 on notion.  Diffing that run's probe results against the
2026-08-13 backup:

    overlap 2,127 boards, status changed on 15     <- real churn, 0.7%
    lost entirely (in old, absent from new): 802   <- ALL of them 'live'

802 live boards were not re-probed and found dead; they fell out of the
candidate list. notion_jobs_master.csv halved, 5,971 rows -> 2,558. dover lost
36% the same way. greenhouse/ashby/lever only escaped because their Wayback
crawls happened to return supersets that day -- it is crawl luck, so one flaky
CDX session silently deletes boards.

careers_hosts.py already states the rule ("Candidates only ever GROW -- the
previous file is read back and merged, the same contract
slug_discover_boards.prev_slugs enforces").  This module is that contract, made
reusable, for the six scripts that did not have it.

USAGE -- two lines around the existing write, which is left exactly as it is so
a failure here can never corrupt a file the old code would have written fine:

    _prev = cnd.snapshot(OUT_CSV)              # BEFORE open(OUT_CSV, "w")
    with open(OUT_CSV, "w", ...) as f:
        ...                                    # unchanged
    cnd.readmit(OUT_CSV, _prev, ("slug",))     # AFTER the block closes

Re-admission is deliberately verbatim, unlike slug_discover_boards.prev_slugs
which re-validates as it reads.  These files carry no hygiene rules that a
later fix would need to strip; the probe is what decides, and a stale row costs
one probe while a dropped row costs a board.
"""
import contextlib
import csv
import fcntl
import glob
import json
import os


def _key(row, keycols, lower=True):
    """Identity tuple, or None when the row cannot supply one.

    `lower` is NOT cosmetic.  Folding case is right for greenhouse tokens and
    ashby slugs, whose APIs are case-insensitive, and wrong for lever, whose
    are not: lever_discover_boards's own docstring records that
    `InfrastructureandCapitalProjects` is live while its lowercase 404s, which
    is why that script keeps exact case throughout and alt_discover_boards
    merges it with `"lower": False`.

    Folding it here made readmit() treat an exact-case row as already present
    whenever the fresh crawl produced any case-variant, so instead of being
    re-admitted it was DROPPED.  Measured 2026-09-02, the first run that got
    far enough to rebuild the CSV: lever's alt-discovered rows fell 74 -> 17.
    A grow-only store that silently sheds rows is worse than no store.
    """
    vals = []
    for c in keycols:
        v = (row.get(c) or "").strip()
        if lower:
            v = v.lower()
        if not v:
            return None
        vals.append(v)
    return tuple(vals)


def snapshot(path):
    """Every row currently in a candidates CSV, as dicts.  [] if absent.

    Call this BEFORE the truncating write -- afterwards the rows are gone.
    """
    if not os.path.exists(path):
        return []
    try:
        with open(path, newline="", encoding="utf-8") as f:
            return list(csv.DictReader(f))
    except (OSError, csv.Error):
        return []


def readmit(path, prev, keycols, quiet=False, lower=True):
    """Append rows from `prev` whose key the freshly written file lacks.

    Returns the number re-admitted.  Columns are taken from the NEW file, so a
    schema change fills unknown fields blank rather than corrupting the row.

    Pass lower=False for a case-SENSITIVE keyspace (lever).  See _key.
    """
    if not prev:
        return 0
    try:
        with open(path, newline="", encoding="utf-8") as f:
            rd = csv.DictReader(f)
            cols = rd.fieldnames or []
            have = {k for k in (_key(r, keycols, lower) for r in rd)
                    if k}
    except (OSError, csv.Error):
        return 0
    if not cols:
        return 0
    fresh, seen = [], set()
    for r in prev:
        k = _key(r, keycols, lower)
        if not k or k in have or k in seen:
            continue
        seen.add(k)
        fresh.append(r)
    if not fresh:
        return 0
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        for r in fresh:
            w.writerow([r.get(c, "") for c in cols])
    if not quiet:
        print("grow-only: re-admitted %d candidate(s) this crawl did not "
              "produce -> %s" % (len(fresh), os.path.basename(path)),
              flush=True)
    return len(fresh)


# ---------------------------------------------------------------- concurrency
# THE LOST UPDATE THIS PREVENTS.  run_all runs the `slugs` and `alt-disc`
# discover chains in parallel (both are in its `background` set).
# slug_discover_boards.aggregate() snapshots each <fam>_candidates.csv at the
# start of a ~50-minute grep and rewrites the file at the end; anything
# alt_discover_boards merged in between was overwritten.  Measured 2026-09-16:
# 137 bamboohr, 95 breezy and 138 recruitee alt-discovered slugs were missing
# from their CSVs.  tmp + os.replace only stops a READER seeing half a file --
# it does nothing for two WRITERS.  Every writer takes this lock around its
# read-modify-replace; readers never need it, because the replace is atomic.
@contextlib.contextmanager
def csv_lock(path):
    """Exclusive advisory lock on `<path>.lock` for a read-modify-replace."""
    with open(path + ".lock", "a") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fh, fcntl.LOCK_UN)


def write_rows(path, cols, rows):
    """Atomic rewrite: readers see the old file or the new one, never half."""
    tmp = path + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    os.replace(tmp, path)


def locked_merge(path, keycol, found, tag, lower=True, default_cols=None,
                 dry=False):
    """Grow-only, schema-preserving merge into a candidates CSV.  -> new keys.

    `found` is an iterable of keys, or a {key: {column: value}} mapping whose
    extra values fill columns the file already has (e.g. name_hint).  Only
    keys the file lacks are appended, with `sources` = `tag`; existing rows
    are written back untouched.  The header is whatever the file already
    carries, so eu_hint/name_hint survive and this never needs to know them.

    Pass lower=False for a case-SENSITIVE keyspace (lever) -- see _key.
    """
    extra = found if isinstance(found, dict) else {}
    norm = (lambda s: s.lower()) if lower else (lambda s: s)
    with csv_lock(path):
        rows, cols = [], []
        if os.path.exists(path):
            with open(path, newline="", encoding="utf-8") as f:
                rd = csv.DictReader(f)
                cols = list(rd.fieldnames or [])
                rows = list(rd)
        if not cols:
            cols = list(default_cols or [keycol, "sources"])
        have = {norm((r.get(keycol) or "").strip()) for r in rows}
        have.discard("")
        new, seen = [], set()
        for k in found:
            k = (k or "").strip()
            nk = norm(k)
            if not k or nk in have or nk in seen:
                continue
            seen.add(nk)
            new.append(k if not lower else nk)
        new.sort()
        if dry or not new:
            return new
        for k in new:
            r = {c: "" for c in cols}
            for c, v in (extra.get(k) or {}).items():
                if c in r and v:
                    r[c] = v
            r[keycol] = k
            if "sources" in r:
                r["sources"] = tag
            rows.append(r)
        write_rows(path, cols, rows)
    return new


def sidecar_slugs(family, base=None, exclude=()):
    """Every slug any *_ats_slugs.json sidecar holds for `family`.

    ats_fetch.load_slugs() reads these for its own eight platforms, but
    greenhouse/lever/ashby/rippling/personio are fetched off their candidate
    CSVs, so their keys in careers_ats_slugs.json / nonprofit_ats_slugs.json
    reached no fetcher at all.  Their discover scripts union this in.

    `smoke_*` files are test artifacts and are never production input.
    `exclude` names basenames the caller writes itself (a script must not
    read its own sidecar back as an independent source).
    """
    base = base or os.path.dirname(os.path.abspath(__file__))
    out = set()
    for p in sorted(glob.glob(os.path.join(base, "*_ats_slugs.json"))):
        name = os.path.basename(p)
        if name.startswith("smoke_") or name in exclude:
            continue
        try:
            with open(p, encoding="utf-8") as f:
                d = json.load(f)
        except (OSError, ValueError):
            continue
        if not isinstance(d, dict):
            continue
        for k in (d.get(family) or ()):
            k = (k or "").strip()
            if k:
                out.add(k)
    return out


def foreign_tags(prev, keycol, own, lower=True):
    """{key: tags} for `sources` tags in `prev` that the writer does not derive.

    A discover script rebuilds `sources` from its own channels, so a row it
    re-finds loses the tag another producer stamped on it (altdisc, srdir,
    guess, miami).  Union these back in before writing and per-channel
    attribution survives the rebuild.
    """
    out = {}
    for r in prev:
        k = _key(r, (keycol,), lower)
        if not k:
            continue
        tags = {t for t in (r.get("sources") or "").split("|")
                if t and t not in own}
        if tags:
            out.setdefault(k[0], set()).update(tags)
    return out
