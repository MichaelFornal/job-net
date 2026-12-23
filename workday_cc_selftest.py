#!/usr/bin/env python3
"""workday_cc_selftest.py — offline proof for the Common Crawl Workday channel.

  python3 workday_cc_selftest.py

NO NETWORK.  Every fixture below is a real record shape copied out of the
2026-09-02 measurement against CC-MAIN-2026-34, so this test fails if either
half of the channel drifts:

  1. workday_cc_discover.lines_from_records — the PRODUCER.  It must emit
     `tag\turl` lines in exactly the format slug_wayback_urls.txt uses, must
     tag by host, and must pass the url through UNTOUCHED.  Case is
     load-bearing ({site} is case-sensitive) and lowercasing here would hand
     every tenant a site that 404s, which is the failure slug_common's
     raw_only+fl=original exists to prevent.

  2. workday_discover_boards.parse_raw — the PARSER, reused unchanged.  The
     producer is only safe because it does NOT reimplement this.  These cases
     prove the three documented traps still fire on CC-sourced rows:
     sandbox pods, locale-shifted sites, and asset/chrome paths.

Written 2026-09-02 alongside the channel, following slug_cdx_selftest.py's
precedent: a discovery pipe that can only be tested by crawling is a pipe
that silently freezes (see cdx_common.py's six-week no-op).
"""
import json
import os
import sys
import tempfile

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)

import workday_cc_discover as wcc          # noqa: E402
import workday_discover_boards as wdb      # noqa: E402

FAILED = []


def check(label, got, want):
    if got == want:
        print("  ok   %s" % label)
    else:
        print("  FAIL %s\n       got  %r\n       want %r" % (label, got, want))
        FAILED.append(label)


# --------------------------------------------------------------- producer
def test_producer():
    print("producer: lines_from_records")
    # Real CC index rows: the `url` field, one JSON object per line.
    recs = [
        {"url": "https://2020companies.wd1.myworkdayjobs.com/External_Careers"},
        {"url": "https://3m.wd1.myworkdayjobs.com/Search"},
        # myworkdaysite.com is the second host and a different url shape.
        {"url": "https://wd1.myworkdaysite.com/recruiting/hawks/External"},
        # Not Workday at all — must be dropped, not tagged.
        {"url": "https://boards.greenhouse.io/acme"},
        # Malformed / missing url must not raise.
        {"nourl": 1},
    ]
    got = wcc.lines_from_records(recs)
    check("tags by host, drops foreign hosts", got, [
        "workday-jobs\thttps://2020companies.wd1.myworkdayjobs.com/"
        "External_Careers",
        "workday-jobs\thttps://3m.wd1.myworkdayjobs.com/Search",
        "workday-site\thttps://wd1.myworkdaysite.com/recruiting/hawks/External",
    ])

    # CASE IS LOAD-BEARING.  This is the whole reason the apex uses
    # fl=original; a lowercasing producer would be silently useless.
    mixed = [{"url": "https://swisscom.wd3.myworkdayjobs.com/"
                     "SwisscomExternalCareers"}]
    check("preserves case verbatim", wcc.lines_from_records(mixed), [
        "workday-jobs\thttps://swisscom.wd3.myworkdayjobs.com/"
        "SwisscomExternalCareers"])

    # The format must match the existing dump byte for byte: one tab, no
    # trailing whitespace, or parse_raw's `line.partition("\t")` mis-splits.
    line = wcc.lines_from_records(mixed)[0]
    check("exactly one tab separator", line.count("\t"), 1)
    check("no trailing newline in the value", line.strip(), line)


# ----------------------------------------------------------------- parser
def test_parser_reuse():
    print("parser: workday_discover_boards.parse_raw over CC-sourced rows")
    urls = [
        # keepers
        "https://2020companies.wd1.myworkdayjobs.com/External_Careers",
        # locale prefix shifts the site by one — must be stripped, not indexed
        "https://gbmc.wd1.myworkdayjobs.com/en-US/GBMC",
        "https://2020companies.wd1.myworkdayjobs.com/de-DE/Karriere",
        # rejects
        "https://gbmc.wd1.myworkdayjobs.com/assets/images/favicon.ico",
        "https://gbmc.wd1.myworkdayjobs.com/robots.txt",
        # sandbox pod: SURT sorts impl- before wd, so CC page 0 is full of these
        "https://acme.impl-wd10.myworkdayjobs.com/Careers",
        "https://acme.wd10-preview.myworkdayjobs.com/Careers",
        # sandbox tenant on a production pod
        "https://acme-uat.wd1.myworkdayjobs.com/Careers",
        # chrome path
        "https://acme.wd1.myworkdayjobs.com/wday/authgwy/x",
    ]
    recs = [{"url": u} for u in urls]

    fd, path = tempfile.mkstemp(prefix="wd_cc_selftest_", suffix=".txt")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write("\n".join(wcc.lines_from_records(recs)) + "\n")
        found, skipped = wdb.parse_raw([path])
    finally:
        os.unlink(path)

    got = sorted((t, p, s) for (t, p, s, _d) in found)
    check("keeps only real boards, locale stripped", got, [
        ("2020companies", "wd1", "External_Careers"),
        ("2020companies", "wd1", "Karriere"),
        ("gbmc", "wd1", "GBMC"),
    ])
    check("sandbox pods rejected", skipped.get("sandbox-pod"), 2)
    check("sandbox tenant rejected", skipped.get("sandbox-tenant"), 1)
    check("assets rejected", skipped.get("asset"), 2)
    check("chrome path rejected", skipped.get("not-a-site"), 1)


def test_missing_sources_is_not_a_crash():
    print("parser: absent dumps")
    found, _ = wdb.parse_raw(["/nonexistent/a.txt", "/nonexistent/b.txt"])
    check("no sources -> empty, no exception", dict(found), {})


# ------------------------------------------------- dead-verdict memory
def test_dead_memory():
    """2026-12-20: workday_discover_boards re-probed the same ~2,500 most-seen dead
    boards every night (0.0-0.3% live) and never reached the other ~880.  A board
    probed dead within DEAD_MEMORY_DAYS is skipped BEFORE the --limit cut, and the
    verdict file carries the probe date so the memory survives the rewrite."""
    import csv
    import datetime
    print("workday_discover_boards: dead verdicts are remembered")
    tmp = tempfile.mkdtemp(prefix="wd_dead_mem_")
    raw = os.path.join(tmp, "raw.txt")
    rows = [("a", 4), ("b", 3), ("c", 2), ("d", 1), ("e", 1)]
    with open(raw, "w", encoding="utf-8") as f:
        for t, n in rows:
            for _ in range(n):
                f.write("workday-jobs\thttps://%s.wd1.myworkdayjobs.com/Careers\n" % t)
    today = datetime.date.today()
    ago = lambda n: (today - datetime.timedelta(days=n)).isoformat()
    cand = os.path.join(tmp, "workday_candidates.csv")
    jobs = wdb.wf.JOBS_DOMAIN
    with open(cand, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["tenant", "wd_host", "site", "wd_domain", "cdx_hits",
                    "probe_jobs", "status", "probed_on"])
        w.writerow(["a", "wd1", "careers", jobs, 4, "", "dead", ago(5)])   # case twin: still remembered
        w.writerow(["b", "wd1", "Careers", jobs, 3, "", "dead", ago(45)])  # too old: due
        w.writerow(["c", "wd1", "Careers", jobs, 2, "", "dead", ""])       # undated legacy: due
        w.writerow(["d", "wd1", "Careers", jobs, 1, "", "dead", ago(1)])   # fresh: skipped
    probed = []

    def fake_probe(board):
        probed.append(board[0])
        return board, (7 if board[0] == "b" else None)
    saved = (wdb.RAW_SOURCES, wdb.CAND_CSV, wdb.TENANTS_CSV, wdb.probe_one, sys.argv)
    wdb.RAW_SOURCES = (raw,)
    wdb.CAND_CSV = cand
    wdb.TENANTS_CSV = os.path.join(tmp, "tenants_workday.csv")
    wdb.probe_one = fake_probe
    sys.argv = ["workday_discover_boards.py", "--limit", "2", "--workers", "1"]
    try:
        wdb.main()
    finally:
        (wdb.RAW_SOURCES, wdb.CAND_CSV, wdb.TENANTS_CSV, wdb.probe_one, sys.argv) = saved
    check("fresh dead verdicts skipped before --limit; the 2 most-seen DUE boards probed",
          sorted(probed), ["b", "c"])
    got = {r["tenant"]: (r["status"], r.get("probed_on")) for r in csv.DictReader(open(cand))}
    check("verdict file: probed today, remembered dead keep their date, rest unprobed", got, {
        "a": ("dead", ago(5)), "b": ("live", today.isoformat()), "c": ("dead", today.isoformat()),
        "d": ("dead", ago(1)), "e": ("unprobed", "")})
    t = list(csv.DictReader(open(os.path.join(tmp, "tenants_workday.csv"))))
    check("live board merged", [(r["tenant"], r["src"]) for r in t], [("b", "cdx")])
    # second night: a and d still remembered, c now remembered too; e is reached
    probed.clear()
    wdb.RAW_SOURCES, wdb.CAND_CSV, wdb.TENANTS_CSV, wdb.probe_one = (
        (raw,), cand, os.path.join(tmp, "tenants_workday.csv"), fake_probe)
    sys.argv = ["workday_discover_boards.py", "--limit", "2", "--workers", "1"]
    try:
        wdb.main()
    finally:
        (wdb.RAW_SOURCES, wdb.CAND_CSV, wdb.TENANTS_CSV, wdb.probe_one, sys.argv) = saved
    check("next night reaches the never-probed board instead of re-probing", probed, ["e"])
    # one night's verdicts do not all come due on the same later night
    v = {("t%d" % i, "wd1", "careers", jobs): ("dead", ago(30)) for i in range(400)}
    n = len(wdb.recent_dead(v, today.isoformat()))
    check("verdicts 30 days old: some still remembered, some due (jittered)", 100 < n < 300, True)
    v = {("t%d" % i, "wd1", "careers", jobs): ("dead", ago(20)) for i in range(400)}
    check("verdicts 20 days old: all remembered", len(wdb.recent_dead(v, today.isoformat())), 400)


if __name__ == "__main__":
    test_producer()
    test_parser_reuse()
    test_missing_sources_is_not_a_crash()
    test_dead_memory()
    print()
    if FAILED:
        print("FAILED %d check(s): %s" % (len(FAILED), ", ".join(FAILED)))
        sys.exit(1)
    print("all checks passed")
