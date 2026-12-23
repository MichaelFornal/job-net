#!/usr/bin/env python3
"""icims_selftest.py -- offline proof of icims_fetch's outage preflight
(2026-12-20).

    python3 icims_selftest.py        # no network; temp files only

From 2026-12-18 every *.icims.com host answered HTTP 504 from CloudFront, and
so did the Career Site API.  get() retries each request 5x, so the 12-18 run
spent 38 min driving 833 tenants into PENDING for 0 rows.  icims_fetch now
probes a few tenants and one career site first; when every probe is a 5xx or
no answer at all it exits 1 in seconds and writes nothing.
"""
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import redirect_stdout

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)
sys.dont_write_bytecode = True

import requests  # noqa: E402

import icims_fetch as IF  # noqa: E402

FAILED = []


def check(label, got, want):
    if got == want:
        print("  ok   %s" % label)
    else:
        print("  FAIL %s\n       got  %r\n       want %r" % (label, got, want))
        FAILED.append(label)


class _Resp:
    def __init__(self, code, text=""):
        self.status_code, self.text, self.headers = code, text, {}


class _Sess:
    """Stands in for icims_fetch.session(): `answer(url)` -> a _Resp, or an
    exception instance to raise.  Records every URL asked for."""
    def __init__(self, answer):
        self.answer, self.urls = answer, []

    def get(self, url, **k):
        self.urls.append(url)
        a = self.answer(url)
        if isinstance(a, Exception):
            raise a
        return a

    def close(self):
        pass


_504 = _Resp(504, "<H1>504 Gateway Timeout ERROR</H1> We can't connect to "
                  "the server for this app or website at this time.")
TENANTS = ["securitycareers-aus", "field-hrblock", "careers-acme",
           "careers-other"]
STATE = {"x": {"status": "migrated", "csx": "https://careers.rollins.com"},
         "y": {"status": "migrated", "csx": "https://careers.rollins.com"},
         "z": {"status": "migrated", "csx": "http://jobs.aon.com"},
         "d": {"status": "dead", "why": "http404"}}


def _with(answer):
    s = _Sess(answer)
    IF.session = lambda: s
    # offline: every career-site name resolves to a public address
    IF.cc._resolve = lambda host, resolver: ((2, 1, 6, "", ("8.8.8.8", 0)),)
    return s


def test_probe_targets():
    print("12-20: the preflight probes 3 tenant portals + 1 career site")
    urls = IF.probe_urls(TENANTS, STATE)
    check("3 tenant portal pages, in seed order",
          urls[:3], [IF.page_url(t, 0) for t in TENANTS[:3]])
    check("+ the career site most tenants migrated to, page 1 of its API",
          urls[3:], ["https://careers.rollins.com/api/jobs?page=1&limit=1"])
    check("no migrated tenant in the state -> the fallback career site",
          IF.probe_urls(TENANTS, {})[3:],
          [IF.CSX_PROBE_DEFAULT + "/api/jobs?page=1&limit=1"])


def test_outage_verdicts():
    print("12-20: only 5xx / no answer from EVERY probe is an outage")
    _with(lambda u: _504)
    down, why = IF.outage(TENANTS, STATE)
    check("all 504 -> outage", down, True)
    check("... each probe named with its answer", len(why), 4)
    _with(lambda u: requests.exceptions.ReadTimeout("read timed out"))
    check("all timeouts -> outage", IF.outage(TENANTS, STATE)[0], True)
    _with(lambda u: (_Resp(503) if "rollins" in u
                     else requests.exceptions.ConnectionError("refused")))
    check("5xx + connection errors mixed -> outage",
          IF.outage(TENANTS, STATE)[0], True)
    _with(lambda u: _Resp(200, "ok") if "rollins" in u else _504)
    check("the career site answers 200 but every portal 504s -> outage "
          "(pass 2 reaches a career site only through a portal)",
          IF.outage(TENANTS, STATE)[0], True)
    _with(lambda u: (_Resp(200, "ok") if "rollins" in u
                     else requests.exceptions.ConnectionError("refused")))
    down, why = IF.outage(TENANTS, STATE)
    check("12-20 live shape: portals refuse, career site 200 -> outage",
          down, True)
    check("... the career site's answer is still reported",
          why[3].endswith("-> answered"), True)
    _with(lambda u: _Resp(200, "ok") if "field-hrblock" in u else _504)
    check("one portal answers 200 -> not an outage",
          IF.outage(TENANTS, STATE)[0], False)
    check("no tenants at all -> not an outage (nothing to probe)",
          IF.outage([], STATE)[0], False)
    _with(lambda u: _Resp(404) if "securitycareers" in u else _504)
    check("one tenant 404s (the edge answered: a dead tenant) -> not an "
          "outage", IF.outage(TENANTS, STATE)[0], False)
    _with(lambda u: _Resp(403))
    check("all 403 (the WAF; get() keeps its retries) -> not an outage",
          IF.outage(TENANTS, STATE)[0], False)
    _with(lambda u: _Resp(200, "x"))
    check("all 200 -> not an outage", IF.outage(TENANTS, STATE)[0], False)


def test_main_outage_exits_1_untouched():
    print("12-20: an outage run exits 1 in seconds and touches no file")
    tmp = tempfile.mkdtemp(prefix="icims_")
    old = (IF.OUT, IF.STATE, IF.LEDGER, IF.TENANTS)
    try:
        ten = os.path.join(tmp, "tenants.csv")
        with open(ten, "w", encoding="utf-8") as f:
            f.write("tenant,n_rows,example_url,src\n")
            for t in TENANTS:
                f.write("%s,1,https://%s.icims.com/jobs/1/x/job,corpus\n"
                        % (t, t))
        st = os.path.join(tmp, "state.json")
        with open(st, "w", encoding="utf-8") as f:
            json.dump(STATE, f)
        before = {n: os.path.getmtime(os.path.join(tmp, n))
                  for n in os.listdir(tmp)}
        IF.OUT = os.path.join(tmp, "icims.jsonl")
        IF.STATE, IF.LEDGER, IF.TENANTS = (st, os.path.join(tmp, "led.json"),
                                           ten)
        s = _with(lambda u: _504)
        buf = io.StringIO()
        t0 = time.time()
        with redirect_stdout(buf):
            rc = IF.main()
        check("exit 1", rc, 1)
        check("one request per probe (4), no retries, no tenant pass",
              len(s.urls), 4)
        check("well under a minute", time.time() - t0 < 30, True)
        after = {n: os.path.getmtime(os.path.join(tmp, n))
                 for n in os.listdir(tmp)}
        check("no icims.jsonl / ledger written, state untouched",
              after, before)
        lines = buf.getvalue().strip().splitlines()
        check("last line names the outage and 0 rows (run_all's ZERO flag)",
              lines[-1], "DONE icims: 0 rows written this run (iCIMS outage)")
    finally:
        IF.OUT, IF.STATE, IF.LEDGER, IF.TENANTS = old
        shutil.rmtree(tmp, ignore_errors=True)


def test_entry_point_propagates_exit_code():
    print("12-20: `python3 icims_fetch.py` exits with main()'s code")
    with open(os.path.join(BASE, "icims_fetch.py"), encoding="utf-8") as f:
        tail = f.read().rstrip().splitlines()[-2:]
    check("__main__ raises SystemExit(main())", tail,
          ['if __name__ == "__main__":', "    raise SystemExit(main())"])


def test_run_all_row_tolerates_exit_1():
    print("12-20: run_all's icims row takes exit 1 as tolerated, no retry")
    d = tempfile.mkdtemp(prefix="icims_plan_")
    try:
        env = {"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "HOME": d,
               "TMPDIR": d, "RUN_ALL_BASE": d, "PYTHONDONTWRITEBYTECODE": "1"}
        r = subprocess.run([sys.executable, "-B",
                            os.path.join(BASE, "run_all.py"), "--dump-plan"],
                           env=env, cwd=d, capture_output=True, text=True,
                           timeout=120)
        rows = json.loads(r.stdout)["rows"] if r.returncode == 0 else {}
    finally:
        shutil.rmtree(d, ignore_errors=True)
    row = rows.get("icims/icims_fetch") or {}
    check("icims/icims_fetch planned", bool(row), True)
    check("ok_rc (0, 1)", row.get("ok_rc"), [0, 1])


def main():
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
            except Exception as e:          # noqa: BLE001
                import traceback
                traceback.print_exc()
                print("  FAIL %s raised %s: %s" % (name, type(e).__name__, e))
                FAILED.append(name)
    print("\n%s" % ("ALL OK" if not FAILED else
                    "%d FAILED: %s" % (len(FAILED), FAILED)))
    return 1 if FAILED else 0


if __name__ == "__main__":
    sys.exit(main())
