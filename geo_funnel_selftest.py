#!/usr/bin/env python3
"""geo_funnel_selftest.py -- offline checks for the 2026-12-20 geo-funnel fixes
(master -> MA_US_Remote recall).

  python3 geo_funnel_selftest.py

NO NETWORK, no live DB.  Each test_* covers one fix:
  F1  all_jobs_build: workday "N Locations" placeholder -> URL slug location
  F2  ma_remote_build: collapse survivor order; blank company keys on job_key
  F3  remote phrasing: "US Only" any case; time-zone / US-region / "in the US"
  F7  ma_remote_build.is_remote: work_mode "remote" in any case (npo-idealist)
  F4  all_jobs_build.in_window: 730-day posted ceiling for a row seen in 7 days
"""
import csv
import os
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


def _mrow(**kw):
    """A raw master row (no CTX prefix)."""
    import all_jobs_build as A
    r = [""] * len(A.COLUMNS)
    for k, v in kw.items():
        r[A.IDX[k]] = v
    return r


WD = "https://acme.wd1.myworkdayjobs.com/Ext/job/%s/Architect_R0266707"

PORTALS_HDR = ["source", "source_type", "company", "title", "employment_type",
               "work_mode", "location", "city", "state", "country", "remote",
               "salary_min", "salary_max", "salary_currency", "salary_period",
               "posted", "apply_url", "job_id", "board", "board_url",
               "delisted_on", "job_url", "seen_on", "sources", "n_sources"]


def _portals(rows):
    d = tempfile.mkdtemp()
    p = os.path.join(d, "portals.csv")
    with open(p, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(PORTALS_HDR)
        for kw in rows:
            w.writerow([kw.get(c, "") for c in PORTALS_HDR])
    return p


def test_f1_workday_slug_location():
    print("F1: workday slug location (all_jobs_build)")
    import all_jobs_build as A
    check("slug from a full URL", A.workday_slug_location(WD % "Waltham-MA-USA"), "Waltham MA USA")
    check("slug unquoted, dash runs collapse",
          A.workday_slug_location(WD % "US---Massachusetts%20Boston"), "US Massachusetts Boston")
    check("myworkdaysite host shape",
          A.workday_slug_location("https://wd1.myworkdaysite.com/recruiting/acme/Ext/job/US-TX-Austin/X_R1"),
          "US TX Austin")
    check("no /job/<seg>/ -> blank",
          A.workday_slug_location("https://acme.wd1.myworkdayjobs.com/Ext/job/Analyst_R1"), "")
    check("empty url", A.workday_slug_location(""), "")
    check("placeholder gets the slug, count kept",
          A.workday_location("2 Locations", WD % "US-MA-Boston"), "US MA Boston (2 Locations)")
    check("blank gets the bare slug (workday_fetch.norm_row's form)",
          A.workday_location("", WD % "Boston"), "Boston")
    check("real location untouched", A.workday_location("Cambridge, MA", WD % "Boston"), "Cambridge, MA")
    check("no slug -> placeholder untouched",
          A.workday_location("3 Locations", "https://acme.wd1.myworkdayjobs.com/Ext/job/X_R1"),
          "3 Locations")


def test_f1_load_portals_and_key():
    print("F1: load_portals applies it to workday rows only, job_key unchanged")
    import all_jobs_build as A
    url = WD % "US-MA-Boston"
    p = _portals([
        dict(source="workday", source_type="ats", company="Acme", title="Architect",
             location="2 Locations", apply_url=url, board="acme"),
        dict(source="icims", source_type="ats", company="Acme", title="Architect",
             location="2 Locations", apply_url="https://careers-acme.icims.com/jobs/1/job"),
    ])
    rows = list(A.load_portals(p))
    L = A.IDX["location"]
    check("workday placeholder -> slug", rows[0][L], "US MA Boston (2 Locations)")
    check("non-workday placeholder untouched", rows[1][L], "2 Locations")
    k_new, t_new = A.job_key(rows[0])
    old = list(rows[0])
    old[L] = "2 Locations"
    check("job_key does not depend on the location", A.job_key(old), (k_new, t_new))
    check("workday key is canonical tier 1", (k_new.startswith("ats|workday|acme|"), t_new), (True, 1))


def test_f1_gate_reads_the_slug():
    print("F1: ma_remote_build.geo_of parses the slug location")
    import ma_remote_build as M
    g = M.geo_of(_mrow(location="US MA Boston (3 Locations)"))
    check("MA slug -> MA local", g and g[0], "MA local")
    g = M.geo_of(_mrow(location="Waltham MA USA (2 Locations)"))
    check("Waltham MA USA -> MA local", g and g[0], "MA local")
    g = M.geo_of(_mrow(location="Remote Colorado USA (2 Locations)", work_mode="Remote", remote="True"))
    check("remote US slug -> Remote", g and g[0], "Remote")
    g = M.geo_of(_mrow(location="Virginia DC Metro Remote (2 Locations)", work_mode="Remote", remote="True"))
    check("Virginia DC Metro Remote -> Remote", g and g[0], "Remote")
    check("bare placeholder stays out (the bug)",
          M.geo_of(_mrow(location="2 Locations", work_mode="Remote", remote="True")), None)
    check("on-site elsewhere stays out",
          M.geo_of(_mrow(location="US TX Austin (2 Locations)")), None)
    check("foreign remote slug stays out",
          M.geo_of(_mrow(location="CAN ON GTA Remote (2 Locations)", work_mode="Remote", remote="True")), None)


def _crow(bucket, basis, key, source="greenhouse", url=None, delisted="",
          seen="", posted="2026-12-01", co="Acme", title="Solutions Engineer",
          loc="Remote", remote="True"):
    """A classified row (CTX prefix + master row) as sort_for_collapse sees it."""
    url = url or "https://boards.greenhouse.io/acme/jobs/" + key
    return [bucket, basis, "", "", "", ""] + _mrow(
        job_key=key, source=source, apply_url=url, job_url="", delisted_on=delisted,
        seen_on=seen, posted=posted, company=co, title=title, location=loc,
        remote=remote)


def _survivors(rows):
    import ma_remote_build as M
    keep, nd = M.collapse(M.sort_for_collapse(rows))
    return [r[M.IDX["job_key"] + len(M.CTX)] for r in keep], nd


def test_f2_collapse_order():
    print("F2: survivor = live, then direct, then bucket, then proven, then newest seen")
    cj = "https://www.careerjet.com/jobad/us1"
    got = _survivors([
        _crow("MA local", "state", "rep-ma", source="careerjet", url=cj, loc="Massachusetts", remote=""),
        _crow("Remote", "country", "direct-remote")])
    check("direct Remote copy beats republisher's MA relabel", got, (["direct-remote"], 1))
    got = _survivors([
        _crow("MA local", "state", "dead-ma", delisted="2026-12-10", loc="Boston, MA", remote=""),
        _crow("Remote", "country", "live-remote")])
    check("live copy beats a delisted one across buckets", got, (["live-remote"], 1))
    got = _survivors([
        _crow("Remote", "country", "live-rep", source="careerjet", url=cj),
        _crow("Remote", "country", "dead-direct", delisted="2026-12-10")])
    check("live republisher beats delisted direct", got, (["live-rep"], 1))
    got = _survivors([
        _crow("Remote", "country", "r1"),
        _crow("MA local", "state", "m1", loc="Boston, MA", remote="")])
    check("equal liveness and directness: bucket still decides (MA first)", got, (["m1"], 1))
    got = _survivors([
        _crow("Remote", "inferred (company/USD)", "inf", seen="2026-12-18"),
        _crow("Remote", "country", "proven", seen="2026-12-01")])
    check("proven beats a fresher inferred copy", got, (["proven"], 1))
    got = _survivors([
        _crow("Remote", "country", "old-seen-new-posted", seen="2026-12-01", posted="2026-12-10"),
        _crow("Remote", "country", "new-seen-old-posted", seen="2026-12-18", posted="2026-11-01")])
    check("newest seen_on wins before posted", got, (["new-seen-old-posted"], 1))
    got = _survivors([
        _crow("Remote", "country", "unseen", posted="2026-12-10"),
        _crow("Remote", "country", "seen", seen="2026-12-01", posted="2026-11-01")])
    check("a stamped copy beats an unstamped one", got, (["seen"], 1))
    got = _survivors([
        _crow("Remote", "country", "p-old", posted="2026-11-01"),
        _crow("Remote", "country", "p-new", posted="2026-12-10")])
    check("no seen_on anywhere: newest posted", got, (["p-new"], 1))


def test_f2_blank_company_keys_on_job_key():
    print("F2: blank-company rows do not collapse across employers")
    cj = "https://www.careerjet.com/jobad/us%d"
    got = _survivors([
        _crow("Remote", "country", "b1", source="careerjet", url=cj % 1, co=""),
        _crow("Remote", "country", "b2", source="careerjet", url=cj % 2, co="  ")])
    check("two blank-company rows, same title -> two survivors", got, (["b1", "b2"], 0))
    got = _survivors([
        _crow("Remote", "country", "a1", co="Acme"),
        _crow("Remote", "country", "a2", co="Acme, Inc.")])
    check("named company still collapses by company+title", (len(got[0]), got[1]), (1, 1))


def test_f3_us_only_any_case():
    print("F3: 'US Only' is US wording in any case (remote_us_classify)")
    from remote_us_classify import us_basis
    for loc in ("US Only", "US ONLY", "Remote (us only)", "Remote - US only", "USonly"):
        check("us_basis(%r)" % loc, us_basis("", "", loc), "location")
    check("pronoun 'us' still proves nothing", us_basis("", "", "Join us"), "")
    check("'Remote - US' unchanged", us_basis("", "", "Remote - US"), "location")


def test_f3_phrasing_allowlist():
    print("F3: us_plausible_location admits US time-zone / region phrasing")
    import ma_remote_build as M
    for loc in ("Remote in the US", "Remote within the US", "Remote - EST", "Remote - CST",
                "Remote (PST)", "Pacific Time Zone", "Eastern Time Zone", "Central Time",
                "Mountain Time", "East Coast", "West Coast", "Remote Eligible, US",
                "Remote - Northeast", "Remote - Midwest", "US Only",
                "Remote, Eastern or Central time zones"):
        check("plausible %r" % loc, M.us_plausible_location(loc), True)
    for loc in ("Middle East", "Asia Pacific", "Remote - Central America", "Central America",
                "Gold Coast", "West Africa", "East London", "Remote - EMEA", "Remote - Canada",
                "Pacific Islands", "Remote - PT", "3 Locations", "Remote - Eastern Europe",
                "Central Europe Time Zone", "Remote - North East", "North West"):
        check("still refused %r" % loc, M.us_plausible_location(loc), False)


def test_f7_lowercase_work_mode():
    print("F7: work_mode 'remote' (npo-idealist writes lowercase) is remote")
    import ma_remote_build as M
    r = _mrow(source="npo-idealist", work_mode="remote", country="US")
    check("lowercase remote is remote", M.is_remote(r), True)
    g = M.geo_of(r)
    check("npo-idealist US remote row is admitted", g and g[0], "Remote")
    check("'Remote' unchanged", M.is_remote(_mrow(work_mode="Remote")), True)
    check("'hybrid' alone is not remote", M.is_remote(_mrow(work_mode="hybrid")), False)


def _days_ago(n):
    import datetime as _dt
    return (_dt.datetime.now(_dt.timezone.utc).date() - _dt.timedelta(days=n)).isoformat()


def test_f4_seen_ceiling():
    print("F4: a row a fetcher listed in the last 7 days gets the 730-day ceiling")
    import all_jobs_build as A

    def r_(posted, seen, key="k"):
        r = A.blank_row()
        r[A.IDX["posted"]], r[A.IDX["seen_on"]], r[A.IDX["job_key"]] = posted, seen, key
        r[A.LASTSEEN] = posted
        return r
    since, ceil = _days_ago(90), _days_ago(365)
    sc = A._seen_ceiling()
    check("_seen_ceiling is (today-7, today-730)", sc, (_days_ago(7), _days_ago(730)))
    check("posted 500d ago, seen 2d ago -> kept",
          A.in_window(r_(_days_ago(500), _days_ago(2)), since, set(), ceil, sc), True)
    check("posted 500d ago, seen exactly 7d ago -> kept",
          A.in_window(r_(_days_ago(500), _days_ago(7)), since, set(), ceil, sc), True)
    check("posted 500d ago, seen 8d ago -> cut (365 still applies)",
          A.in_window(r_(_days_ago(500), _days_ago(8)), since, set(), ceil, sc), False)
    check("posted 800d ago, seen today -> cut (past 730)",
          A.in_window(r_(_days_ago(800), _days_ago(0)), since, set(), ceil, sc), False)
    check("no seen arg -> the old 365 rule",
          A.in_window(r_(_days_ago(500), _days_ago(0)), since, set(), ceil), False)
    check("ceiling off -> no ceiling at all",
          A.in_window(r_(_days_ago(900), _days_ago(0)), since, set(), "", sc), True)
    check("undated + fresh seen -> kept",
          A.in_window(r_("", _days_ago(0)), since, set(), ceil, sc), True)
    if not os.environ.get("ALL_JOBS_SEEN_CEILING_DAYS"):
        check("SEEN_CEILING_DAYS defaults to 730", A.SEEN_CEILING_DAYS, 730)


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
