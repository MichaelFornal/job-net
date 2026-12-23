#!/usr/bin/env python3
"""master_dates_selftest.py -- offline proof for the master-dates changes.

  python3 master_dates_selftest.py

NO NETWORK.  Each test_* function covers one task of the master-dates plan.
"""
import json
import os
import re
import sys
import tempfile

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)

FAILED = []


def check(label, got, want):
    if got == want:
        print("  ok   %s" % label)
    else:
        print("  FAIL %s\n       got  %r\n       want %r" % (label, got, want))
        FAILED.append(label)


def test_stamp_seen():
    print("seen_on: stamp_seen")
    import contract_common as cc
    check("seen_on is the last common column", cc.COLUMNS[-1], "seen_on")
    check("blank gets today", cc.stamp_seen({"seen_on": ""}, today="2026-11-18")["seen_on"], "2026-11-18")
    check("missing gets today", cc.stamp_seen({}, today="2026-11-18")["seen_on"], "2026-11-18")
    check("explicit kept", cc.stamp_seen({"seen_on": "2026-10-01"}, today="2026-11-18")["seen_on"], "2026-10-01")
    check("row() carries the key", "seen_on" in cc.row(title="x"), True)


def test_writer_stamps():
    print("seen_on: Writer")
    import contract_common as cc
    p = os.path.join(tempfile.mkdtemp(), "w.jsonl")
    w = cc.Writer(p)
    w.write(cc.row(title="A"))
    w.close()
    got = json.loads(open(p).read().splitlines()[0])["seen_on"]
    check("Writer stamps today", bool(re.match(r"\d{4}-\d{2}-\d{2}$", got)), True)


def test_portal_merge_seen():
    print("seen_on: portal merge")
    import bh_build_combined as bh
    a = bh._row({"title": "T", "seen_on": "2026-11-01"}); b = bh._row({"title": "T", "seen_on": "2026-11-17"})
    bh._merge(a, b); check("portal merge keeps newest seen", a[bh._I["seen_on"]], "2026-11-17")
    c = bh._row({"title": "T", "seen_on": ""}); d = bh._row({"title": "T", "seen_on": "2026-11-05"})
    bh._merge(c, d); check("blank + date -> date", c[bh._I["seen_on"]], "2026-11-05")
    check("portals header has seen_on", "seen_on" in bh.COLS, True)


def _mrow(**kw):
    import all_jobs_build as A
    r = A.blank_row()
    for k, v in kw.items(): r[A.IDX[k]] = v
    return r


def _days_ago(n):
    """UTC date n days back -- the clock all_jobs_build.FRESH_SINCE uses."""
    import datetime as _dt
    return (_dt.datetime.now(_dt.timezone.utc).date() - _dt.timedelta(days=n)).isoformat()


def test_window_uses_seen():
    print("seen_on: master window")
    import all_jobs_build as A
    since = "2026-08-20"
    open_old = _mrow(posted="2026-06-01", seen_on="2026-11-17", job_key="k1"); open_old[A.LASTSEEN] = "2026-06-01"
    check("old posted, seen today -> kept", A.in_window(open_old, since, set()), True)
    gone = _mrow(posted="2026-06-01", seen_on="2026-07-01", job_key="k2"); gone[A.LASTSEEN] = "2026-06-01"
    check("not seen in 90 days -> cut", A.in_window(gone, since, set()), False)


def test_blank_seen_falls_back():
    import all_jobs_build as A
    r = _mrow(posted="2026-06-01", seen_on="", job_key="k3"); r[A.LASTSEEN] = "2026-06-01"
    check("blank seen + old posted -> cut (old rule)", A.in_window(r, "2026-08-20", set()), False)
    r2 = _mrow(posted="2026-10-01", seen_on="", job_key="k4"); r2[A.LASTSEEN] = "2026-10-01"
    check("blank seen + recent posted -> kept", A.in_window(r2, "2026-08-20", set()), True)


def test_protected_keys_still_kept():
    import all_jobs_build as A
    r = _mrow(posted="2026-01-01", seen_on="2026-01-01", job_key="kp"); r[A.LASTSEEN] = "2026-01-01"
    check("approved/applied kept", A.in_window(r, "2026-08-20", {"kp"}), True)


def test_master_merge_seen_max():
    import all_jobs_build as A
    a = _mrow(seen_on="2026-10-01"); b = _mrow(seen_on="2026-11-17")
    A.merge(a, b); check("master merge keeps newest seen", a[A.IDX["seen_on"]], "2026-11-17")
    c = _mrow(seen_on=""); d = _mrow(seen_on="2026-11-05")
    A.merge(c, d); check("blank + date -> date", c[A.IDX["seen_on"]], "2026-11-05")


def test_snapshot_seen_uses_source_jsonl():
    import tempfile, time
    import all_jobs_build as A
    d = tempfile.mkdtemp()
    c = os.path.join(d, "x.csv"); j = os.path.join(d, "x.jsonl")
    open(c, "w").close(); open(j, "w").close()
    old = time.time() - 10 * 86400
    os.utime(j, (old, old))
    want = time.strftime("%Y-%m-%d", time.localtime(old))
    check("csv today, jsonl 10d old -> 10d old", A.snapshot_seen(c, j), want)
    check("missing jsonl -> csv mtime", A.snapshot_seen(c, j + ".no"),
          time.strftime("%Y-%m-%d", time.localtime(os.path.getmtime(c))))
    check("every snapshot has a source", set(A.SNAPSHOT_SOURCES), set(A.SNAPSHOT_INPUTS))


def test_cutoff_line_greppable():
    import all_jobs_build as A
    line = A.CUTOFF_FMT.format(since="2026-08-20", cut=1, kept=2, undated=3, saved=4,
                               ceiling="2025-11-18", ceiling_cut=5)
    check("cutoff line keeps 'posted-date cutoff'", "posted-date cutoff" in line, True)
    check("cutoff line names the ceiling", "posted ceiling 2025-11-18" in line, True)


def test_old_header_loads():
    import all_jobs_build as A
    old = A.COLUMNS[:A.COLUMNS.index("seen_on")]
    check("old master header accepted", A.check_header(old) == len(old), True)
    check("WIDTHS parallel to COLUMNS", len(A.WIDTHS), len(A.COLUMNS))


def test_posted_source():
    import all_jobs_build as A
    g = _mrow(source="getro", posted="2026-11-01", posted_source="getro")
    w = _mrow(source="workday", posted="2026-11-01", posted_source="workday")
    A.merge(g, w); check("tie -> employer copy supplies the date", g[A.IDX["posted_source"]], "workday")
    g2 = _mrow(source="getro", posted="2026-10-01", posted_source="getro")
    w2 = _mrow(source="workday", posted="2026-11-01", posted_source="workday")
    A.merge(g2, w2); check("older getro date kept, basis stays getro", (g2[A.IDX["posted"]], g2[A.IDX["posted_source"]]), ("2026-10-01", "getro"))
    j = _mrow(source="jobgether", posted="2026-11-10", posted_source="jobgether")
    e = _mrow(source="greenhouse", posted="2026-11-02", posted_source="greenhouse")
    A.merge(j, e); check("earlier employer date wins with its source", (j[A.IDX["posted"]], j[A.IDX["posted_source"]]), ("2026-11-02", "greenhouse"))
    check("posted_source is last column", A.COLUMNS[-1], "posted_source")


def test_employer_copy_takes_identity():
    import all_jobs_build as A
    rep = _mrow(source="jobgether", company="Acme (via Jobgether)", title="Data Analyst - Remote US",
                apply_url="https://jobs.lever.co/jobgether/abc", location="United States", job_key="K")
    emp = _mrow(source="greenhouse", company="Acme", title="Data Analyst",
                apply_url="https://boards.greenhouse.io/acme/jobs/1", location="Boston, MA", state="MA",
                seen_on=_days_ago(0))
    A.merge(rep, emp)
    check("source -> employer", rep[A.IDX["source"]], "greenhouse")
    check("title -> employer", rep[A.IDX["title"]], "Data Analyst")
    check("apply_url -> employer", rep[A.IDX["apply_url"]], "https://boards.greenhouse.io/acme/jobs/1")
    check("geo -> employer", (rep[A.IDX["location"]], rep[A.IDX["state"]]), ("Boston, MA", "MA"))
    check("job_key untouched", rep[A.IDX["job_key"]], "K")


def test_employer_first_not_overwritten():
    import all_jobs_build as A
    emp = _mrow(source="greenhouse", title="Data Analyst", location="Boston, MA")
    rep = _mrow(source="jobgether", title="Data Analyst (Remote)", location="United States",
                apply_url="https://jobs.lever.co/jobgether/x")
    A.merge(emp, rep); check("employer-first row keeps its identity", (emp[A.IDX["source"]], emp[A.IDX["location"]]), ("greenhouse", "Boston, MA"))


def test_placeholder_geo_replaced_in_portal_merge():
    import bh_build_combined as bh, contract_common as cc
    check("placeholder detector", [cc.placeholder_location(s) for s in ("2 Locations", "", "Boston, MA")], [True, True, False])
    a = bh._row({"title": "T", "location": "3 Locations"}); b = bh._row({"title": "T", "location": "Waltham, MA", "state": "MA"})
    bh._merge(a, b); check("portal geo from the informative copy", a[bh._I["location"]], "Waltham, MA")


def test_swap_leaves_dates_alone():
    import all_jobs_build as A
    rep = _mrow(source="jobgether", apply_url="https://jobs.lever.co/jobgether/abc", posted="2026-11-10",
                posted_source="jobgether", seen_on=_days_ago(0))
    emp = _mrow(source="greenhouse", apply_url="https://boards.greenhouse.io/acme/jobs/1", posted="2026-11-02",
                posted_source="greenhouse", seen_on=_days_ago(1))
    A.merge(rep, emp)
    check("swap happened", rep[A.IDX["source"]], "greenhouse")
    check("dates after swap", (rep[A.IDX["posted"]], rep[A.IDX["posted_source"]], rep[A.IDX["seen_on"]]),
          ("2026-11-02", "greenhouse", _days_ago(0)))
    import republisher
    check("republisher.is_republished", (republisher.is_republished("jobgether", ""), republisher.is_republished("greenhouse", "https://boards.greenhouse.io/a/1")), (True, False))


def test_geo_swap_never_blanks_or_downgrades():
    import all_jobs_build as A, bh_build_combined as bh
    I = A.IDX
    # rule 2 (elif): a has a placeholder location, keeps Remote when b's mode is blank
    a = _mrow(source="getro", location="", work_mode="Remote", remote="True", apply_url="https://x.example/a")
    b = _mrow(source="greenhouse", location="New York, NY", state="NY", apply_url="https://boards.greenhouse.io/c/jobs/1")
    A.merge(a, b)
    check("rule2 location from b", (a[I["location"]], a[I["state"]]), ("New York, NY", "NY"))
    check("rule2 Remote kept", (a[I["work_mode"]], a[I["remote"]]), ("Remote", "True"))
    # republisher b cannot override employer a
    a = _mrow(source="workday", location="2 Locations", work_mode="On-site", state="MA", city="Boston",
              apply_url="https://x.wd1.myworkdayjobs.com/j/1")
    b = _mrow(source="jobgether", location="United States", work_mode="Remote", apply_url="https://jobgether.com/o/1")
    A.merge(a, b)
    check("republisher b skipped", (a[I["location"]], a[I["work_mode"]], a[I["state"]], a[I["city"]]),
          ("2 Locations", "On-site", "MA", "Boston"))
    # rule 1: blank employer apply_url does not wipe the republisher's
    rep = _mrow(source="jobgether", apply_url="https://jobs.lever.co/jobgether/abc", title="T (Remote)", location="United States")
    emp = _mrow(source="greenhouse", apply_url="", job_url="", title="T", location="Boston, MA",
                seen_on=_days_ago(0))
    A.merge(rep, emp)
    check("rule1 blank apply_url kept", rep[I["apply_url"]], "https://jobs.lever.co/jobgether/abc")
    check("rule1 source moves, title moves", (rep[I["source"]], rep[I["title"]]), ("greenhouse", "T"))
    # bh rule 2
    a = bh._row({"title": "T", "source": "getro", "location": "", "work_mode": "Remote", "remote": "True"})
    b = bh._row({"title": "T", "source": "greenhouse", "location": "Waltham, MA", "state": "MA",
                 "apply_url": "https://boards.greenhouse.io/c/jobs/1"})
    bh._merge(a, b)
    check("bh Remote kept", (a[bh._I["location"]], a[bh._I["work_mode"]], a[bh._I["remote"]]), ("Waltham, MA", "Remote", "True"))
    a = bh._row({"title": "T", "source": "workday", "location": "2 Locations", "work_mode": "On-site", "state": "MA",
                 "apply_url": "https://x.wd1.myworkdayjobs.com/j/1"})
    b = bh._row({"title": "T", "source": "jobgether", "location": "United States", "work_mode": "Remote",
                 "apply_url": "https://jobgether.com/o/1"})
    bh._merge(a, b)
    check("bh republisher b skipped", (a[bh._I["location"]], a[bh._I["work_mode"]], a[bh._I["state"]]), ("2 Locations", "On-site", "MA"))


def test_window_posted_ceiling():
    print("C3/I3: window = newest of seen/posted, plus the posted ceiling")
    import all_jobs_build as A
    since, ceil, fresh = "2026-08-20", "2025-11-18", "2026-11-17"

    def r_(posted="", seen="", key="k", lastseen=None):
        r = _mrow(posted=posted, seen_on=seen, job_key=key)
        r[A.LASTSEEN] = posted if lastseen is None else lastseen
        return r
    check("old posted 2025-06-01 + fresh seen -> cut by the ceiling",
          A.in_window(r_("2025-06-01", fresh), since, set(), ceil), False)
    check("same row, no ceiling -> kept (ceiling is opt-in per call)",
          A.in_window(r_("2025-06-01", fresh), since, set()), True)
    check("posted 2026-06-01 + fresh seen -> kept",
          A.in_window(r_("2026-06-01", fresh), since, set(), ceil), True)
    check("seen 2026-08-01 + newer posted 2026-11-01 -> kept (newest wins, I3)",
          A.in_window(r_("2026-11-01", "2026-08-01"), since, set(), ceil), True)
    check("stale seen + stale posted -> cut",
          A.in_window(r_("2026-07-01", "2026-08-01"), since, set(), ceil), False)
    check("undated + fresh seen -> kept (exempt from the ceiling)",
          A.in_window(r_("", fresh), since, set(), ceil), True)
    check("undated + no seen -> kept", A.in_window(r_("", ""), since, set(), ceil), True)
    check("protected key with ancient dates -> kept",
          A.in_window(r_("2023-01-01", "2023-01-01", key="kp"), since, {"kp"}, ceil), True)
    check("ceiling judges the newest posted (LASTSEEN), not the oldest",
          A.in_window(r_("2024-01-01", fresh, lastseen="2026-10-01"), since, set(), ceil), True)
    check("posted exactly on the ceiling -> kept", A.in_window(r_(ceil, fresh), since, set(), ceil), True)
    import datetime as _dt
    want = "" if A.CEILING_DAYS <= 0 else (
        _dt.datetime.now(_dt.timezone.utc).date() - _dt.timedelta(days=A.CEILING_DAYS)).isoformat()
    check("_posted_ceiling is today - CEILING_DAYS", A._posted_ceiling(), want)
    if not os.environ.get("ALL_JOBS_POSTED_CEILING_DAYS"):
        check("CEILING_DAYS defaults to 365", A.CEILING_DAYS, 365)


def test_swap_needs_live_fresh_employer():
    print("I1: rule-1 identity swap only from a live, freshly seen employer copy")
    import all_jobs_build as A
    I = A.IDX

    def pair(**emp_kw):
        rep = _mrow(source="jobgether", apply_url="https://jobgether.com/offer/1", company="Acme", title="X (Remote)",
                    location="United States", work_mode="Remote", remote="True", seen_on=_days_ago(0))
        emp = _mrow(source="ashby", apply_url="https://jobs.ashbyhq.com/acme/uuid", company="Acme", title="X",
                    location="Boston, MA", state="MA", work_mode="On-site", **emp_kw)
        A.merge(rep, emp)
        return rep
    r = pair(seen_on=_days_ago(0))
    check("live + fresh employer -> swap", (r[I["source"]], r[I["apply_url"]], r[I["title"]]),
          ("ashby", "https://jobs.ashbyhq.com/acme/uuid", "X"))
    r = pair(seen_on=_days_ago(0), delisted_on=_days_ago(1))
    check("delisted employer -> no swap", (r[I["source"]], r[I["apply_url"]], r[I["title"]]),
          ("jobgether", "https://jobgether.com/offer/1", "X (Remote)"))
    check("delisted employer -> live wins unchanged", r[I["delisted_on"]], "")
    r = pair(seen_on=_days_ago(30))
    check("stale employer (seen 30 days ago) -> no swap", (r[I["source"]], r[I["apply_url"]]),
          ("jobgether", "https://jobgether.com/offer/1"))
    r = pair(seen_on="")
    check("employer with blank seen_on -> no swap", (r[I["source"]], r[I["apply_url"]]),
          ("jobgether", "https://jobgether.com/offer/1"))
    check("no swap keeps the republisher's geo", (r[I["location"]], r[I["work_mode"]], r[I["remote"]]),
          ("United States", "Remote", "True"))
    r = pair(seen_on=A.FRESH_SINCE)
    check("seen exactly FRESH_SINCE -> swap", r[I["source"]], "ashby")
    check("FRESH_SINCE is today - 7 by default",
          A.FRESH_SINCE == _days_ago(7) or bool(os.environ.get("ALL_JOBS_SWAP_FRESH_DAYS")), True)
    # a delisted republisher row still comes back live from a live employer copy
    rep = _mrow(source="jobgether", apply_url="https://jobgether.com/offer/2", delisted_on=_days_ago(3))
    emp = _mrow(source="ashby", apply_url="https://jobs.ashbyhq.com/acme/2", seen_on=_days_ago(0))
    A.merge(rep, emp)
    check("live employer revives a delisted republisher row", (rep[I["source"]], rep[I["delisted_on"]]), ("ashby", ""))


def test_swap_moves_mode_pair():
    print("I2: rule 1 moves work_mode and remote from the employer copy as a pair")
    import all_jobs_build as A
    I = A.IDX
    rep = _mrow(source="jobgether", apply_url="https://jobgether.com/offer/2", location="United States",
                work_mode="Remote", remote="True")
    emp = _mrow(source="greenhouse", apply_url="https://boards.greenhouse.io/acme/jobs/9", location="Boston, MA",
                work_mode="On-site", remote="", seen_on=_days_ago(0))
    A.merge(rep, emp)
    check("On-site employer copy -> On-site, remote cleared",
          (rep[I["location"]], rep[I["work_mode"]], rep[I["remote"]]), ("Boston, MA", "On-site", ""))
    rep = _mrow(source="jobgether", apply_url="https://jobgether.com/offer/3", location="United States",
                work_mode="Remote", remote="True", city="", state="")
    emp = _mrow(source="greenhouse", apply_url="https://boards.greenhouse.io/acme/jobs/10", location="Boston, MA",
                state="MA", work_mode="", remote="", seen_on=_days_ago(0))
    A.merge(rep, emp)
    check("blank employer mode -> work_mode '' and remote ''", (rep[I["work_mode"]], rep[I["remote"]]), ("", ""))
    check("location block still non-blank-only", (rep[I["location"]], rep[I["state"]]), ("Boston, MA", "MA"))
    rep = _mrow(source="jobgether", apply_url="https://jobgether.com/offer/4", location="United States",
                city="Springfield", work_mode="Remote", remote="True")
    emp = _mrow(source="greenhouse", apply_url="https://boards.greenhouse.io/acme/jobs/11", location="Boston, MA",
                city="", work_mode="Hybrid", remote="False", seen_on=_days_ago(0))
    A.merge(rep, emp)
    check("blank employer city does not wipe a's", rep[I["city"]], "Springfield")
    check("employer Hybrid/False move as a pair", (rep[I["work_mode"]], rep[I["remote"]]), ("Hybrid", "False"))
    rep = _mrow(source="jobgether", apply_url="https://jobgether.com/offer/5", location="United States",
                work_mode="Remote", remote="True")
    emp = _mrow(source="greenhouse", apply_url="https://boards.greenhouse.io/acme/jobs/12", location="2 Locations",
                work_mode="On-site", seen_on=_days_ago(0))
    A.merge(rep, emp)
    check("placeholder employer location -> no geo/mode copy", (rep[I["location"]], rep[I["work_mode"]], rep[I["remote"]]),
          ("United States", "Remote", "True"))


def test_web3career_emit_no_stamp():
    print("C1: web3career rows carry no seen_on (append-only cache)")
    import shutil
    import web3career_fetch as W
    d = tempfile.mkdtemp()
    orig = W.OUT
    W.OUT = os.path.join(d, "web3career.jsonl")
    try:
        W.emit({"123": ("/analyst-acme/123", {"title": "Analyst", "datePosted": "2025-01-05 10:00:00 +0000",
                                              "hiringOrganization": {"name": "Acme"}}, False)}, {})
        rec = json.loads(open(W.OUT).read().splitlines()[0])
    finally:
        W.OUT = orig
        shutil.rmtree(d, ignore_errors=True)
    check("web3career seen_on blank", rec.get("seen_on"), "")
    check("web3career posted kept", rec.get("posted"), "2025-01-05")


def test_norm_dedupe_seen_max():
    print("C2: norm_dedupe carries seen_on forward as a max")
    import shutil
    import norm_dedupe as nd
    d = tempfile.mkdtemp()
    p = os.path.join(d, "workday.jsonl")
    rows = [
        # previous generation row (pre-Task-1: no seen_on), then this run's appended copy
        {"source": "workday", "board": "acme", "job_id": "R1", "posted": "2026-07-29", "title": "First"},
        {"source": "workday", "board": "acme", "job_id": "R1", "posted": "2026-07-29", "seen_on": "2026-11-19",
         "title": "Second"},
        # stamped first copy, then a later re-fetch
        {"source": "workday", "board": "acme", "job_id": "R2", "posted": "2026-11-19", "seen_on": "2026-11-19"},
        {"source": "workday", "board": "acme", "job_id": "R2", "posted": "2026-11-19", "seen_on": "2027-03-01"},
        # a later copy with a blank seen_on never wins
        {"source": "workday", "board": "acme", "job_id": "R3", "posted": "2026-10-01", "seen_on": "2026-11-10"},
        {"source": "workday", "board": "acme", "job_id": "R3", "posted": "2026-10-01", "seen_on": ""},
        # posted and seen_on both advance
        {"source": "workday", "board": "acme", "job_id": "R4", "posted": "2026-09-01", "seen_on": "2026-10-01"},
        {"source": "workday", "board": "acme", "job_id": "R4", "posted": "2026-11-01", "seen_on": "2026-11-15"},
    ]
    with open(p, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
    try:
        res = nd.dedupe(p)
        got = {}
        for ln in open(p):
            r = json.loads(ln)
            got[r["job_id"]] = r
    finally:
        shutil.rmtree(d, ignore_errors=True)
    check("dedupe installed", (res.get("action"), res.get("out")), ("deduped", 4))
    check("pre-change row gains the later copy's seen_on", got["R1"].get("seen_on"), "2026-11-19")
    check("first copy's identity kept", got["R1"]["title"], "First")
    check("later sighting wins", got["R2"]["seen_on"], "2027-03-01")
    check("blank never wins", got["R3"]["seen_on"], "2026-11-10")
    check("posted and seen both advance", (got["R4"]["posted"], got["R4"]["seen_on"]), ("2026-11-01", "2026-11-15"))


def test_bh_interns_seen_on():
    import bh_build_combined as bh
    check("bh interns seen_on like posted", bh._I["seen_on"] in bh._INTERN_I, True)


def test_workday_slug_location():
    import workday_fetch as wf, all_jobs_build as A
    check("waltham", wf.slug_location("/job/Waltham-MA-USA/Architect_R0266707"), "Waltham MA USA")
    check("state words", wf.slug_location("/job/Raynham-Massachusetts-United-States-of-America/PM_R-1"), "Raynham Massachusetts United States of America")
    check("waltham reads MA", A.regions_of("Waltham MA USA (2 Locations)", "", ""), ["MA"])


def test_slug_edge_cases():
    import workday_fetch as wf
    check("triple dash", wf.slug_location("/job/US---Massachusetts/Analyst_R1"), "US Massachusetts")
    check("no job segment", wf.slug_location("/details/Analyst_R1"), "")
    check("empty", wf.slug_location(""), "")
    row = wf.norm_row({"externalPath": "/job/Boston/Analyst_R9", "title": "Analyst", "locationsText": "3 Locations"},
                      "acme", "wd1", "Ext", "Acme", "https://acme.wd1.myworkdayjobs.com/Ext")
    check("placeholder replaced, count kept", row["location"], "Boston (3 Locations)")
    row2 = wf.norm_row({"externalPath": "/job/Boston/Analyst_R9", "title": "Analyst", "locationsText": "Cambridge, MA"},
                       "acme", "wd1", "Ext", "Acme", "https://acme.wd1.myworkdayjobs.com/Ext")
    check("real location untouched", row2["location"], "Cambridge, MA")


def test_carry_known():
    import ats_fetch as AF
    AF._dated.clear()
    AF._dated[("jazzhr", "acme", "7")] = {"posted": "2026-10-02", "city": "Boston", "state": "MA", "country": "US",
                                          "location": "Boston, MA", "employment_type": "Full-time"}
    r = AF.carry_known("jazzhr", "acme", "7", {"posted": "", "location": "", "state": "", "title": "Analyst"})
    check("date carried", r["posted"], "2026-10-02"); check("geo carried", r["state"], "MA")
    r2 = AF.carry_known("jazzhr", "acme", "7", {"posted": "2026-11-01", "location": "Remote"})
    check("fresh values win", (r2["posted"], r2["location"]), ("2026-11-01", "Remote"))
    check("bamboo type 1 Remote", AF.BAMBOO_LOCATION_TYPE.get("1"), "Remote")
    check("still a member", ("jazzhr", "acme", "7") in AF._dated, True)
    check("unknown key untouched", AF.carry_known("jazzhr", "acme", "9", {"posted": ""})["posted"], "")
    AF._dated.clear()


def test_bamboo_location_type():
    import ats_fetch as AF
    orig = AF.gj
    AF.gj = lambda *a, **k: {"result": [
        {"id": "1", "jobOpeningName": "Analyst", "employmentStatusLabel": "Contract", "locationType": "1"},
        {"id": "5", "jobOpeningName": "Regional Sales Rep-TX", "employmentStatusLabel": "Contract", "locationType": "1"},
        {"id": "2", "jobOpeningName": "Analyst", "employmentStatusLabel": "Contract", "locationType": "0"},
        {"id": "4", "jobOpeningName": "Analyst", "employmentStatusLabel": "Contract", "locationType": "2"},
        {"id": "3", "jobOpeningName": "Analyst", "employmentStatusLabel": "Contract"}]}
    AF._dated.clear()
    AF._dated[("bamboohr", "acme", "2")] = {"posted": "2026-10-05"}
    try:
        rows = {r["job_id"]: r for r in AF.f_bamboohr(None, "acme")}
    finally:
        AF.gj = orig
        AF._dated.clear()
    check("type 1 office title remote", (rows["1"]["remote"], rows["1"]["work_mode"]), (True, "Remote"))
    check("type 1 field title guarded", (rows["5"]["remote"], rows["5"]["work_mode"]), (False, ""))
    check("type 0 on-site, not remote", (rows["2"]["remote"], rows["2"]["work_mode"]), (False, "On-site"))
    check("type 2 hybrid", (rows["4"]["remote"], rows["4"]["work_mode"]), (False, "Hybrid"))
    check("absent type not remote", (rows["3"]["remote"], rows["3"]["work_mode"]), (False, ""))
    check("bamboo date carried", rows["2"]["posted"], "2026-10-05")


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
