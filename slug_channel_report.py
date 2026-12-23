#!/usr/bin/env python3
"""
slug_channel_report.py — what each board-discovery channel actually delivers.

  python3 slug_channel_report.py            # prints + slug_channel_report.txt

Every producer stamps the candidates it adds with a `sources` tag (wayback,
alljobs, getro, commoncrawl, altdisc, srdir, guess, sidecar, miami ...), and
the discover scripts now carry foreign tags forward instead of rewriting them.
This joins those tags against the fetchers' own liveness records and reports,
per family and per tag:

  cand   candidates carrying the tag
  live   of those, boards the fetcher currently gets rows from
  excl   live boards that tag ALONE found (no other channel ever reported
         them; `prev` is bookkeeping, not a channel)

`excl` is the number that decides whether a channel is worth its runtime --
the same lesson job-source-mix taught for sources: rank by what nobody else
supplies, not by volume.  Candidate COUNT is never the verdict (the
certificate-transparency channel looked 17x better by count and found zero
boards).

Liveness, per family, from what the fetchers write:
  greenhouse / lever / rippling    <fam>_job_boards.csv   (probe-verified)
  ashby / personio                 <fam>_job_boards.csv   (n_jobs > 0 / live)
  ats_fetch's platforms            ats_yield_ledger.json + ats_workable_yield_
                                   ledger.json: rows > 0, not gone/retired
"""
import collections
import csv
import json
import os
import sys
import time

BASE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(BASE, "slug_channel_report.txt")
LEDGERS = ("ats_yield_ledger.json", "ats_workable_yield_ledger.json")
# family -> (key column, case-sensitive?)
FAMILIES = {
    "greenhouse": ("token", False), "lever": ("slug", True),
    "ashby": ("slug", False), "rippling": ("slug", False),
    "personio": ("slug", False), "bamboohr": ("slug", False),
    "breezy": ("slug", False), "jazzhr": ("slug", False),
    "recruitee": ("slug", False), "smartrecruiters": ("slug", False),
    "teamtailor": ("slug", False), "workable": ("slug", False),
}
BOOKKEEPING = {"prev"}


def _rows(path):
    try:
        with open(os.path.join(BASE, path), newline="",
                  encoding="utf-8") as f:
            return list(csv.DictReader(f))
    except OSError:
        return []


def live_sets():
    live = collections.defaultdict(set)
    for fam in ("greenhouse", "lever", "rippling"):
        key, cs = FAMILIES[fam]
        for r in _rows(fam + "_job_boards.csv"):
            k = (r.get(key) or "").strip()
            if k:
                live[fam].add(k if cs else k.lower())
    for r in _rows("ashby_job_boards.csv"):
        if int(r.get("n_jobs") or 0) > 0:
            live["ashby"].add((r.get("slug") or "").lower())
    for r in _rows("personio_job_boards.csv"):
        if (r.get("status") or "") == "live":
            live["personio"].add((r.get("slug") or "").lower())
    for name in LEDGERS:
        try:
            with open(os.path.join(BASE, name), encoding="utf-8") as f:
                led = json.load(f)
        except (OSError, ValueError):
            continue
        for k, v in led.items():
            plat, _, slug = k.partition(":")
            if not isinstance(v, dict) or not slug:
                continue
            if v.get("gone") or v.get("retired"):
                continue
            if int(v.get("rows") or 0) > 0:
                live[plat].add(slug.lower())
    return live


def main():
    live = live_sets()
    lines = ["slug channel report  %s" % time.strftime("%Y-%m-%d %H:%M"),
             "",
             "%-16s %-12s %8s %8s %8s" % ("family", "tag", "cand", "live",
                                          "excl"),
             "-" * 56]
    totals = collections.defaultdict(lambda: [0, 0, 0])
    for fam, (key, cs) in FAMILIES.items():
        rows = _rows(fam + "_candidates.csv")
        if not rows:
            continue
        per = collections.defaultdict(lambda: [0, 0, 0])
        for r in rows:
            k = (r.get(key) or "").strip()
            if not k:
                continue
            k = k if cs else k.lower()
            tags = {t for t in (r.get("sources") or "").split("|") if t}
            chans = tags - BOOKKEEPING
            is_live = k in live[fam]
            for t in chans or {"(prev-only)"}:
                per[t][0] += 1
                if is_live:
                    per[t][1] += 1
                    if len(chans) == 1:
                        per[t][2] += 1
        n_live = sum(1 for r in rows
                     if ((r.get(key) or "").strip() if cs
                         else (r.get(key) or "").strip().lower())
                     in live[fam])
        lines.append("%-16s %-12s %8d %8d" % (fam, "(all)", len(rows),
                                              n_live))
        for t, (c, l_, e) in sorted(per.items(), key=lambda kv: -kv[1][1]):
            lines.append("%-16s %-12s %8d %8d %8d" % ("", t, c, l_, e))
            tot = totals[t]
            tot[0] += c
            tot[1] += l_
            tot[2] += e
    lines += ["", "all families", "-" * 56]
    for t, (c, l_, e) in sorted(totals.items(), key=lambda kv: -kv[1][2]):
        lines.append("%-16s %-12s %8d %8d %8d" % ("", t, c, l_, e))
    text = "\n".join(lines) + "\n"
    tmp = OUT + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp, OUT)
    sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
