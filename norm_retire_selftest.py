#!/usr/bin/env python3
"""norm_retire_selftest.py -- offline proof for retiring a source whose fetch
has stopped working (contract_common.retired_files, 2026-11-24).

  python3 norm_retire_selftest.py

NO NETWORK.  themuse has been behind a Cloudflare challenge since 11-09; its
file kept 246,815 rows from 11-06 that every builder served as live until they
aged out by posted date.  A ledgered source with no ok fetch for RETIRE_DAYS
now drops out of cc.norm_files() and bh_build_combined, and comes back by
itself on the first ok fetch.
"""
import datetime as dt
import io
import json
import os
import sys
import tempfile
import time
from contextlib import redirect_stdout

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)

import contract_common as cc  # noqa: E402

FAILED = []
TODAY = dt.date(2026, 11, 24)


def check(label, got, want):
    if got == want:
        print("  ok   %s" % label)
    else:
        print("  FAIL %s\n       got  %r\n       want %r" % (label, got, want))
        FAILED.append(label)


def _dir(ledger, files, mtimes=None):
    d = tempfile.mkdtemp()
    for name in files:
        with open(os.path.join(d, name), "w", encoding="utf-8") as f:
            f.write(json.dumps({"title": "Engineer", "source": name}) + "\n")
    for name, day in (mtimes or {}).items():
        ts = time.mktime((day.year, day.month, day.day, 12, 0, 0, 0, 0, -1))
        os.utime(os.path.join(d, name), (ts, ts))
    if ledger is not None:
        with open(os.path.join(d, cc.FETCH_OK_NAME), "w",
                  encoding="utf-8") as f:
            f.write(ledger if isinstance(ledger, str) else json.dumps(ledger))
    return d


def _e(status, last_ok):
    return {"last_status": status, "last_ok": last_ok, "at": "2026-11-24"}


def test_retired_files():
    print("retired_files: which ledgered sources are left out")
    led = {
        "ok.jsonl": _e("ok", "2026-11-24"),
        "walled.jsonl": _e("frozen", None),         # never ok; mtime 11-06
        "new.jsonl": _e("failed", None),            # never ok; mtime today
        "blip.jsonl": _e("zero", "2026-11-23"),     # one bad night
        "edge.jsonl": _e("failed", "2026-11-10"),   # exactly RETIRE_DAYS
        "old.jsonl": _e("restored", "2026-11-09"),  # one day past it
        "gone.jsonl": _e("frozen", None),           # no file, no last_ok
        "junk.jsonl": "not a dict",
    }
    d = _dir(led, ["ok.jsonl", "walled.jsonl", "new.jsonl", "blip.jsonl",
                   "edge.jsonl", "old.jsonl", "unledgered.jsonl"],
             {"walled.jsonl": dt.date(2026, 11, 6),
              "new.jsonl": TODAY,
              "ok.jsonl": dt.date(2026, 10, 1)})
    got = cc.retired_files(d, today=TODAY)
    check("retired set", got,
          {"walled.jsonl": "2026-11-06", "old.jsonl": "2026-11-09"})
    check("an ok fetch is never retired, however old the file",
          "ok.jsonl" in got, False)
    check("a file absent from the ledger is never retired",
          "unledgered.jsonl" in got, False)
    check("missing ledger retires nothing",
          cc.retired_files(_dir(None, ["a.jsonl"]), today=TODAY), {})
    check("unreadable ledger retires nothing",
          cc.retired_files(_dir("{oops", ["a.jsonl"]), today=TODAY), {})
    check("non-dict ledger retires nothing",
          cc.retired_files(_dir("[1, 2]", ["a.jsonl"]), today=TODAY), {})


def test_retire_days_per_file():
    print("retired_files: a per-file RETIRE_DAYS override (icims 30, "
          "2026-12-20)")
    # iCIMS has 504'd platform-wide since 12-18 (last ok 12-16).  At the
    # default 14 days its 11,063 main rows would drop on 12-31; 30 days lets
    # a 2-4 week vendor outage pass without deleting rows the 90-day posted
    # window still holds.
    check("icims.jsonl gets 30 days", cc.RETIRE_DAYS_BY_FILE.get("icims.jsonl"),
          30)
    check("the default stays 14", cc.RETIRE_DAYS, 14)
    day = lambda n: (TODAY - dt.timedelta(days=n)).isoformat()  # noqa: E731
    led = {"icims.jsonl": _e("frozen", day(20)),
           "icims_edge.jsonl": _e("frozen", day(30)),
           "other.jsonl": _e("frozen", day(20))}
    d = _dir(led, list(led))
    saved = dict(cc.RETIRE_DAYS_BY_FILE)
    cc.RETIRE_DAYS_BY_FILE["icims_edge.jsonl"] = 30
    try:
        check("icims at 20 days stays in; a default file at 20 days retires",
              cc.retired_files(d, today=TODAY), {"other.jsonl": day(20)})
        led["icims.jsonl"] = _e("frozen", day(31))
        with open(os.path.join(d, cc.FETCH_OK_NAME), "w",
                  encoding="utf-8") as f:
            json.dump(led, f)
        check("icims one day past 30 retires; exactly 30 does not",
              cc.retired_files(d, today=TODAY),
              {"icims.jsonl": day(31), "other.jsonl": day(20)})
    finally:
        cc.RETIRE_DAYS_BY_FILE.clear()
        cc.RETIRE_DAYS_BY_FILE.update(saved)


def test_retire_day_boundary():
    print("retired_files: retired once last good is MORE than N days old")
    # jobgether: last ok 2026-12-10.  Still built on 12-24 (14 days), out on
    # 12-25 (15).  Deliberate, not an off-by-one: 'edge' in
    # test_retired_files pins the same rule.
    led = {"jobgether.jsonl": _e("frozen", "2026-12-10")}
    d = _dir(led, ["jobgether.jsonl"])
    check("12-24: in", cc.retired_files(d, today=dt.date(2026, 12, 24)), {})
    check("12-25: retired", cc.retired_files(d, today=dt.date(2026, 12, 25)),
          {"jobgether.jsonl": "2026-12-10"})


def test_retire_ignores_rotated_families():
    print("retired_files: ledger names with no contract_norm file are not "
          "sources")
    # run_all ledgers the rotated family dumps in BASE since 2026-11-25
    # ("restored" after a FALLBACK); they must never read as retired.
    led = {"personio_all_jobs.jsonl": _e("restored", "2026-10-01"),
           "getro_all_jobs.jsonl": _e("frozen", "2026-10-01"),
           "themuse.jsonl": _e("frozen", "2026-10-01")}
    d = _dir(led, ["themuse.jsonl", "careerjet.jsonl"])
    check("only the contract_norm source is retired",
          cc.retired_files(d, today=TODAY), {"themuse.jsonl": "2026-10-01"})
    check("norm_files unchanged",
          [os.path.basename(p) for p in cc.norm_files(d)],
          ["careerjet.jsonl"])


def test_norm_files_leaves_retired_out():
    print("norm_files: a retired source is not read, and comes back on ok")
    led = {"themuse.jsonl": _e("frozen", None),
           "careerjet.jsonl": _e("ok", "2026-11-24")}
    d = _dir(led, ["themuse.jsonl", "careerjet.jsonl", "boards.jsonl",
                   "boards_all.jsonl", "themuse.prev.jsonl"],
             {"themuse.jsonl": dt.date(2026, 11, 6)})
    names = lambda: [os.path.basename(p) for p in cc.norm_files(d)]  # noqa
    check("themuse left out (superseded + .prev rules intact)", names(),
          ["boards_all.jsonl", "careerjet.jsonl"])
    led["themuse.jsonl"] = _e("ok", TODAY.isoformat())
    with open(os.path.join(d, cc.FETCH_OK_NAME), "w", encoding="utf-8") as f:
        json.dump(led, f)
    check("first ok fetch brings it back", names(),
          ["boards_all.jsonl", "careerjet.jsonl", "themuse.jsonl"])


def test_bh_build_combined_skips_retired():
    print("bh_build_combined: the INCLUDE loop skips a retired file")
    import bh_build_combined as B
    led = {"themuse.jsonl": _e("frozen", None),
           "careerjet.jsonl": _e("ok", "2026-11-24")}
    d = _dir(led, ["themuse.jsonl", "careerjet.jsonl"],
             {"themuse.jsonl": dt.date(2026, 11, 6)})
    out_csv = os.path.join(d, "out.csv")
    saved = (cc.NORM_DIR, B.INCLUDE, B.OUT_CSV, B.PER_FILE_LAST,
             B.warn_unlisted, os.environ.get("PORTALS_XLSX"))
    cc.NORM_DIR, B.INCLUDE, B.OUT_CSV = d, ["themuse.jsonl",
                                            "careerjet.jsonl"], out_csv
    B.PER_FILE_LAST = os.path.join(d, "per_file.json")
    B.warn_unlisted = lambda: None
    os.environ.pop("PORTALS_XLSX", None)
    buf = io.StringIO()
    try:
        with redirect_stdout(buf):
            B.main()
    finally:
        (cc.NORM_DIR, B.INCLUDE, B.OUT_CSV, B.PER_FILE_LAST,
         B.warn_unlisted, px) = saved
        if px is not None:
            os.environ["PORTALS_XLSX"] = px
    log = buf.getvalue()
    check("retired line printed",
          "(retired themuse.jsonl: no ok fetch since 2026-11-06" in log, True)
    with open(out_csv, encoding="utf-8") as f:
        body = f.read()
    check("careerjet row written", "careerjet.jsonl" in body, True)
    check("no themuse row written", "themuse.jsonl" in body, False)


def main():
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
    print()
    if FAILED:
        print("FAILED %d check(s): %s" % (len(FAILED), ", ".join(FAILED)))
        sys.exit(1)
    print("all checks passed")


if __name__ == "__main__":
    main()
