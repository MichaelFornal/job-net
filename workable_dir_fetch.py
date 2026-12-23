#!/usr/bin/env python3
"""
workable_dir_fetch.py — the US half of Workable's own job directory, as a feed.

  python3 workable_dir_fetch.py            # resumes the walk in progress
  SMOKE=50 python3 workable_dir_fetch.py   # 50 pages into smoke_* files only

WHAT IT READS
-------------
GET jobs.workable.com/api/v1/jobs?query=&location=United States[&pageToken=T]
is the search behind Workable's candidate site: every published posting of
every Workable customer.  Measured 2026-09-16: 69,442 US postings (170,350
worldwide), 20 per page, `nextPageToken` paging verified 60 pages deep at
~1.2 s a page -- so a full US walk is ~3,500 pages, ~70 minutes.

WHY A FEED AND NOT A SLUG SOURCE
--------------------------------
The payload has NO account slug (company.id is a UUID, company.url points
back at jobs.workable.com, linkoutUrl is null, and the view page applies on
jobs.workable.com itself).  Guessing the slug from the company name was
measured instead: apply.workable.com answered 429 to 276 of ~345 guesses even
at one worker, one request a second.  The directory already carries title,
location and the company, so the rows are taken directly.

`created` IS NOT AN EMPLOYER DATE.  Measured 2026-09-16 against the widget
API for the same postings: directory 2026-09-15 vs published_on 2026-04-21,
2026-05-06, 2026-05-11 -- the directory re-dates its listings.  It is still
written to `posted` (it is the only date there is) and date_basis.py files
`workable-dir` under AGGREGATOR, so every row carries the weak-date pill.

DEDUPE, AND WHY COVERED EMPLOYERS ARE SKIPPED
---------------------------------------------
all_jobs_build.canon_key keys jobs.workable.com/view/{id} as ("workable",
"view", id) -- a tier-1 key that can never equal the apply.workable.com/{slug}
/j/{shortcode} key the ats-workable chain produces for the same posting.  So a
company we already fetch through its own board would be DOUBLE-counted.  This
feed therefore skips every company whose name already appears in
contract_norm/ats_all_workable.jsonl and adds only the employers that chain
does not reach -- which is the point of it.  Skipped companies are still listed
in workable_dir_companies.csv with covered=1.

GENERATIONS
-----------
Rows go to contract_norm/workable_dir.jsonl.part while a walk is in progress
(the build reads *.jsonl only, so a half walk is invisible).  When the walk
ends, the part file replaces workable_dir.jsonl in one os.replace, so postings
that closed drop out and a reader never sees a half file.  A walk that ends far
short of totalSize is NOT promoted -- it prints INCOMPLETE and starts over.

The cursor lives in workable_dir_fetch_state.json, so a budget-bounded run
resumes the next night.  If Workable refuses a stale token the walk restarts.

THE QUOTA (measured 10-08 .. 11-12, eleven runs)
-----------------------------------------------
Exactly 400 requests per IP, then `429 retry-after=86400`; a request inside
the ban gets the time LEFT (51,511 s once), not a fresh 24 h.  So a walk is
~3,300 pages / 400 = 8-9 windows at 20 a page.  Three things follow:

  * blocked_until.  A 429's Retry-After is stored in the state, and a run that
    starts inside the window sends NO request and prints INCOMPLETE.
  * Page size.  The API pages Google-style (pageToken / nextPageToken /
    totalSize, AIP-158) but the jobs.workable.com frontend never sends a size,
    so whether one is honored was unknown.  The walk probes it for free: each
    candidate name rides on a REAL next page, a page of more than 20 keeps the
    name (state `size_param`), exactly 20 moves to the next name, and a 4xx
    with a candidate attached drops the name and retries the same token bare
    -- it must never reach the Refused branch, which deletes the part file.
    The cursor is a search_after over (score, ?, created, id), not an offset,
    so a different page size continues the same walk.
  * WORKABLE_DIR_WAIT_OUT=1 sleeps out each 429 window instead of quitting,
    for a standalone walk that should finish without waiting on run_all:
      caffeinate -i nohup env WORKABLE_DIR_WAIT_OUT=1 \\
        WORKABLE_DIR_BUDGET=604800 python3 workable_dir_fetch.py \\
        >> logs/workable_dir_fetch.log 2>&1 &
    It holds workable_dir_fetch.lock throughout, so run_all's step skips
    (exit 0, INCOMPLETE) instead of appending to the same part file.

Rotating IPs to dodge the quota is quota evasion -- don't.

env:
  WORKABLE_DIR_BUDGET    wall-clock seconds for this run (default 5400)
  WORKABLE_DIR_GAP       seconds between requests (default 1.0)
  WORKABLE_DIR_PATIENCE  seconds one page may spend backing off before the
                         run stops and resumes next night (default 1500)
  WORKABLE_DIR_PAGE_SIZE page size to ask for (default 100; 0 = never send one)
  WORKABLE_DIR_WAIT_OUT  1 = sleep out 429 windows until the walk completes
  WORKABLE_DIR_BAN_WAIT  a run that starts with at most this many seconds left
                         on the ban waits it out, then walks (default 2700)
"""
import csv
import fcntl
import json
import os
import sys
import time

import requests

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)

import contract_common as cc  # noqa: E402

SMOKE = int(os.environ.get("SMOKE") or 0)
PFX = "smoke_" if SMOKE else ""
OUT = os.path.join(cc.NORM_DIR, PFX + "workable_dir.jsonl")
PART = OUT + ".part"
STATE_JSON = os.path.join(BASE, PFX + "workable_dir_fetch_state.json")
LOCK_PATH = os.path.join(BASE, PFX + "workable_dir_fetch.lock")
COMPANIES_CSV = os.path.join(BASE, PFX + "workable_dir_companies.csv")
COVERED_SRC = os.path.join(cc.NORM_DIR, "ats_all_workable.jsonl")

API = "https://jobs.workable.com/api/v1/jobs"
LOCATION = "United States"
BUDGET = float(os.environ.get("WORKABLE_DIR_BUDGET") or 5400)
GAP = float(os.environ.get("WORKABLE_DIR_GAP") or 1.0)
PAGE = 20
# PATIENCE, not a failure count.  The first real run (2026-09-16) walked 396
# pages cleanly, drew HTTP 429 on page 397, and quit after 8 failures spread
# over ~4 minutes -- with ~80 of its 90 budget minutes unused.  A rate window
# outlasts a few minutes; the budget, not a count, is what should end a run.
# So a failed page waits BACKOFF[i] (or Retry-After) and the walk stops only
# once one page has waited PATIENCE seconds in total, and after a 429 the
# page gap stays doubled for SLOW_PAGES clean pages.
BACKOFF = (30, 60, 120, 240, 300)
PATIENCE = float(os.environ.get("WORKABLE_DIR_PATIENCE") or 1500)
SLOW_PAGES = 200
# Promote a finished walk only if it saw at least this share of totalSize.
MIN_SHARE = 0.85
_ps = (os.environ.get("WORKABLE_DIR_PAGE_SIZE") or "").strip()
SIZE = int(_ps) if _ps else 100
SIZE_NAMES = ("pageSize", "limit", "size")
WAIT_OUT = os.environ.get("WORKABLE_DIR_WAIT_OUT") == "1"
WAIT_MARGIN = 120          # seconds past Retry-After before the next request
# 2026-12-20: the ban is 24 h from the 400th request, which lands ~8 min into the run, so a
# run started at the same clock time next day met a window with minutes left and sent
# nothing: every other night was empty.  Up to this much remaining ban is slept out inside
# the step (run_all's deadline for it is 7,200 s); a longer one still skips the night.
BAN_WAIT_MAX = float(os.environ.get("WORKABLE_DIR_BAN_WAIT") or 2700)
COMPANY_COLS = ["id", "title", "website", "n_us_jobs", "covered"]


def norm_co(name):
    return " ".join((name or "").split()).casefold()


def load_json(path, default):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def save_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f)
    os.replace(tmp, path)


def covered_companies():
    """Employer names the ats-workable chain already fetches by board."""
    out = set()
    try:
        with open(COVERED_SRC, encoding="utf-8") as f:
            for ln in f:
                try:
                    c = json.loads(ln).get("company")
                except ValueError:
                    continue
                if c:
                    out.add(norm_co(c))
    except OSError:
        pass
    return out


def part_state():
    """(job ids already in the part file, {company_id: company row})."""
    ids, cos = set(), {}
    try:
        with open(PART, encoding="utf-8") as f:
            for ln in f:
                try:
                    ids.add(json.loads(ln).get("job_id"))
                except ValueError:
                    continue
    except OSError:
        pass
    for r in _read_companies():
        cos[r["id"]] = r
    return ids, cos


def _read_companies():
    try:
        with open(COMPANIES_CSV, newline="", encoding="utf-8") as f:
            return list(csv.DictReader(f))
    except OSError:
        return []


def write_companies(cos):
    tmp = COMPANIES_CSV + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COMPANY_COLS, extrasaction="ignore")
        w.writeheader()
        for r in sorted(cos.values(),
                        key=lambda r: (-int(r.get("n_us_jobs") or 0),
                                       r.get("title") or "")):
            w.writerow(r)
    os.replace(tmp, COMPANIES_CSV)


MODE = {"remote": "Remote", "hybrid": "Hybrid", "on_site": "On-site",
        "onsite": "On-site"}


def norm_row(j):
    c = j.get("company") or {}
    loc = j.get("location") or {}
    city = loc.get("city") or ""
    state = loc.get("subregion") or ""
    country = loc.get("countryName") or ""
    wp = (j.get("workplace") or "").lower()
    remote = wp == "remote"
    place = ", ".join(x for x in (city, state, country) if x)
    return cc.row(
        source="workable-dir", source_type="ats",
        company=c.get("title") or "",
        title=j.get("title") or "",
        employment_type=cc.classify_any(j.get("employmentType") or "",
                                        j.get("title")),
        work_mode=MODE.get(wp, ""), remote=remote,
        location=place or ("Remote" if remote else ""),
        city=city, state=state, country=country,
        posted=cc.ymd(iso=j.get("created")),
        apply_url=j.get("url") or "",
        job_id=j.get("id") or "",
        board="workable-dir:%s" % (c.get("id") or ""),
        board_url=c.get("url") or "")


class Refused(Exception):
    """The API rejected the cursor itself: restart the walk."""


class SizeRejected(Exception):
    """The API rejected a request carrying a page-size candidate."""


def fetch(s, token, size_name=None):
    params = {"query": "", "location": LOCATION}
    if token:
        params["pageToken"] = token
    if size_name:
        params[size_name] = SIZE
    r = s.get(API, params=params, timeout=40)
    if r.status_code == 200:
        try:
            d = r.json()
        except ValueError:
            return None, "non-json 200"
        if not isinstance(d, dict) or not isinstance(d.get("jobs"), list):
            return None, "200 without jobs"
        return d, ""
    # Checked BEFORE Refused: a candidate the API dislikes must cost one bare
    # retry, not the part file.  If the token really is stale, the bare retry
    # raises Refused as before.
    if size_name and r.status_code in (400, 404, 410, 422):
        raise SizeRejected("HTTP %d: %s" % (
            r.status_code, " ".join((r.text or "")[:200].split())))
    if token and r.status_code in (400, 404, 410, 422):
        raise Refused("HTTP %d on a page token" % r.status_code)
    ra = (r.headers.get("Retry-After") or "").strip()
    return None, "HTTP %d%s" % (r.status_code,
                                " retry-after=%s" % ra if ra else "")


def _retry_after(err):
    """Seconds from a 'retry-after=N' tag in fetch()'s error, else None."""
    _, _, tail = err.partition("retry-after=")
    return float(tail) if tail.isdigit() else None


def _when(ts):
    return time.strftime("%Y-%m-%d %H:%M:%S %Z", time.localtime(ts))


def size_candidate(st):
    """The page-size param name to send on the next page, or None."""
    if SIZE <= PAGE:
        return None
    name = st.get("size_param")
    if name is not None:
        return name or None               # "" = settled: none is honored
    tried = st.get("size_tried") or []
    return next((n for n in SIZE_NAMES if n not in tried), None)


def size_drop(st, name, why):
    """Mark `name` as not working; settle on "" once every name has failed."""
    tried = st.setdefault("size_tried", [])
    if name not in tried:
        tried.append(name)
    if st.get("size_param") == name:
        del st["size_param"]
    print("  page size: %s=%d %s" % (name, SIZE, why), flush=True)
    if all(n in tried for n in SIZE_NAMES):
        st["size_param"] = ""
        print("  page size: no candidate honored -- staying at %d a page"
              % PAGE, flush=True)


def take_lock():
    """(open lock file, "") when this process may walk, else (None, holder)."""
    f = open(LOCK_PATH, "a+")
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.seek(0)
        holder = f.read().strip() or "?"
        f.close()
        return None, holder
    f.seek(0)
    f.truncate()
    f.write(str(os.getpid()))
    f.flush()
    return f, ""


def main():
    lock, holder = take_lock()
    if lock is None:
        # run_all's summary greps this into its `capped:` list.
        print("INCOMPLETE: walk held by pid %s (a standalone walk), skipped"
              % holder, flush=True)
        return 0
    try:
        return _main()
    finally:
        lock.close()


def _main():
    t0 = time.time()
    budget = BUDGET
    st = load_json(STATE_JSON, {})
    token = st.get("token")
    bu = float(st.get("blocked_until") or 0)
    wake = bu + WAIT_MARGIN
    if bu > t0 and not WAIT_OUT and bu - t0 <= BAN_WAIT_MAX \
            and wake - t0 < budget:
        # Never a request before blocked_until (+ the margin): sleep the rest of
        # the window out against the wall clock, in short naps (see the
        # WAIT_OUT loop below for why), then walk with what is left of the budget.
        print("workable_dir_fetch: rate window closed until %s; waiting it out "
              "(%.0fs) inside the budget" % (_when(bu), wake - t0), flush=True)
        while time.time() < wake:
            time.sleep(min(60.0, max(0.0, wake - time.time())))
    elif bu > t0 and not WAIT_OUT:
        # A request inside the window only reads back the time left (and
        # spends nothing useful), so don't send one.
        print("workable_dir_fetch: rate window closed until %s; no request "
              "sent" % _when(bu), flush=True)
        print("INCOMPLETE: walk still pending at page %d, resumes next run "
              "(window reopens %s)" % (st.get("pages", 0), _when(bu)),
              flush=True)
        return 0
    if not token and os.path.exists(PART):
        os.remove(PART)                       # a stale half walk
    covered = covered_companies()
    ids, cos = part_state() if token else (set(), {})
    if not token:
        st.update({"token": None, "pages": 0, "rows_seen": 0,
                   "gen_started": time.strftime("%Y-%m-%d")})
    sp = st.get("size_param")
    print("workable_dir_fetch: %s walk at page %d; %d covered employer "
          "name(s); budget %.0fs; page size %s%s%s"
          % ("resuming" if token else "starting a", st.get("pages", 0),
             len(covered), budget,
             "%s=%d" % (sp, SIZE) if sp and SIZE > PAGE else
             "%d (probing)" % SIZE if size_candidate(st) else str(PAGE),
             " [wait-out]" if WAIT_OUT else "",
             " [SMOKE %d pages]" % SMOKE if SMOKE else ""), flush=True)

    s = requests.Session()
    s.headers.update({"User-Agent": cc.UA, "Accept": "application/json",
                      "Referer": "https://jobs.workable.com/"})
    writer = cc.Writer(PART)
    wrote = skipped = fails = 0
    waited = 0.0          # seconds the CURRENT page has spent backing off
    slow_left = 0         # clean pages still to walk at a doubled gap
    finished = stopped = False
    pages_run = 0
    last_n = 0            # jobs on the last page, for the progress line
    # (name, error) of a size candidate the API just refused.  The page is
    # retried bare and the name is only marked rejected once the bare retry
    # succeeds: a STALE TOKEN would fail every candidate too, and must not
    # settle size_param to "" for good.
    bare_retry = None

    def checkpoint():
        writer.f.flush()
        save_json(STATE_JSON, st)
        write_companies(cos)
        n_up = _upsert_part()
        if n_up:
            print("  upserted the walk so far into %s: %d rows"
                  % (os.path.basename(OUT), n_up), flush=True)

    try:
        while True:
            if time.time() - t0 > budget:
                stopped = True
                break
            if SMOKE and pages_run >= SMOKE:
                stopped = True
                break
            bu = float(st.get("blocked_until") or 0)
            if WAIT_OUT and bu > time.time():
                wake = bu + WAIT_MARGIN
                if wake - t0 > budget:
                    print("  budget ends before the window reopens at %s"
                          % _when(bu), flush=True)
                    stopped = True
                    break
                checkpoint()
                print("  waiting out the rate window: page %d, %d of ~%d "
                      "postings walked; resuming %s (%.0fs)"
                      % (st.get("pages", 0), st.get("rows_seen", 0),
                         st.get("total", 0), _when(wake),
                         wake - time.time()), flush=True)
                # Short naps against the WALL clock: one long time.sleep() on
                # macOS does not count time the machine spends asleep, so a
                # lid-close would push the resume back by the nap's length.
                while time.time() < wake:
                    time.sleep(min(60.0, max(0.0, wake - time.time())))
                fails, waited, slow_left = 0, 0.0, 0
                continue
            time.sleep(GAP * (2 if slow_left else 1))
            size_name = None if bare_retry else size_candidate(st)
            try:
                d, err = fetch(s, token, size_name)
            except SizeRejected as e:
                bare_retry = (size_name, str(e))
                print("  page size: %s=%d refused (%s) -- retrying the page "
                      "without it" % (size_name, SIZE, e), flush=True)
                continue
            except Refused as e:
                if bare_retry:
                    print("  page size: the cursor was refused, not %s"
                          % bare_retry[0], flush=True)
                    bare_retry = None
                print("  cursor refused (%s) -- restarting the walk" % e,
                      flush=True)
                writer.close()
                os.remove(PART)
                writer = cc.Writer(PART)
                token, ids, cos = None, set(), {}
                st.update({"token": None, "pages": 0, "rows_seen": 0,
                           "gen_started": time.strftime("%Y-%m-%d")})
                continue
            except requests.RequestException as e:
                d, err = None, type(e).__name__
            if d is None:
                fails += 1
                ra = _retry_after(err)
                if ra and err.startswith("HTTP 429"):
                    st["blocked_until"] = time.time() + ra
                    save_json(STATE_JSON, st)
                    if WAIT_OUT:
                        print("  HTTP 429 at page %d: retry-after=%.0f"
                              % (st["pages"], ra), flush=True)
                        continue          # the loop top sleeps it out
                wait = ra or BACKOFF[min(fails, len(BACKOFF)) - 1]
                left = budget - (time.time() - t0)
                if waited + wait > PATIENCE or wait >= left:
                    print("  giving up at page %d after %.0fs of backoff: %s"
                          % (st["pages"], waited, err), flush=True)
                    stopped = True
                    break
                print("  fail at page %d: %s -- waiting %.0fs"
                      % (st["pages"], err, wait), flush=True)
                time.sleep(wait)
                waited += wait
                if err.startswith("HTTP 429"):
                    slow_left = SLOW_PAGES
                continue
            if fails:
                print("  page %d answered again after %.0fs of backoff"
                      % (st["pages"], waited), flush=True)
            fails, waited = 0, 0.0
            slow_left = max(0, slow_left - 1)
            st.pop("blocked_until", None)
            if bare_retry:
                size_drop(st, bare_retry[0], "rejected (%s)" % bare_retry[1])
                bare_retry = None
            last_n = len(d["jobs"])
            if size_name and st.get("size_param") is None:   # probing it
                if last_n > PAGE:
                    st["size_param"] = size_name
                    print("  page size: %s=%d honored -- %d jobs on this "
                          "page" % (size_name, SIZE, last_n), flush=True)
                elif d.get("nextPageToken"):
                    size_drop(st, size_name, "ignored -- %d jobs on this page"
                              % last_n)
            pages_run += 1
            st["pages"] = st.get("pages", 0) + 1
            st["total"] = d.get("totalSize") or st.get("total") or 0
            for j in d["jobs"]:
                st["rows_seen"] = st.get("rows_seen", 0) + 1
                c = j.get("company") or {}
                cid = c.get("id") or ""
                name = c.get("title") or ""
                is_cov = norm_co(name) in covered
                e = cos.setdefault(cid, {"id": cid, "title": name,
                                         "website": c.get("website") or "",
                                         "n_us_jobs": 0,
                                         "covered": int(is_cov)})
                e["n_us_jobs"] = int(e.get("n_us_jobs") or 0) + 1
                if is_cov:
                    skipped += 1
                    continue
                jid = j.get("id")
                if not jid or jid in ids:
                    continue
                ids.add(jid)
                writer.write(norm_row(j))
                wrote += 1
            token = d.get("nextPageToken")
            st["token"] = token
            if pages_run % 50 == 0:
                writer.f.flush()
                save_json(STATE_JSON, st)
                write_companies(cos)
                print("  page %d | %d/%d seen | %d/page | +%d rows, %d "
                      "skipped as covered | %.0fs"
                      % (st["pages"], st["rows_seen"], st["total"], last_n,
                         wrote, skipped, time.time() - t0), flush=True)
            if not token:
                finished = True
                break
    finally:
        writer.close()
        write_companies(cos)
        save_json(STATE_JSON, st)

    total = st.get("total") or 0
    seen = st.get("rows_seen") or 0
    if finished:
        if total and seen < MIN_SHARE * total:
            print("INCOMPLETE: walk ended at %d of %d postings (%.0f%%); "
                  "not promoted, the next run starts over"
                  % (seen, total, 100.0 * seen / total), flush=True)
            os.remove(PART)
            st.update({"token": None, "pages": 0, "rows_seen": 0})
            save_json(STATE_JSON, st)
            return 1
        n = sum(1 for _ in open(PART, encoding="utf-8"))
        os.replace(PART, OUT)
        st.update({"token": None, "pages": 0, "rows_seen": 0,
                   "last_complete": time.strftime("%Y-%m-%d"),
                   "rows_last": n})
        save_json(STATE_JSON, st)
        print("workable_dir_fetch done: walk complete, %d rows -> %s "
              "(%d of %d postings seen; %d skipped as covered)"
              % (n, os.path.basename(OUT), seen, total, skipped), flush=True)
        return 0
    n_up = _upsert_part()
    if n_up:
        print("  upserted the walk so far into %s: %d rows"
              % (os.path.basename(OUT), n_up), flush=True)
    print("workable_dir_fetch: +%d rows this run, %d skipped as covered; "
          "page %d, %d of ~%d postings walked"
          % (wrote, skipped, st.get("pages", 0), seen, total), flush=True)
    if stopped and not SMOKE:
        # run_all's summary greps this into its `capped:` list.
        print("INCOMPLETE: walk still pending at page %d, resumes next run"
              % st.get("pages", 0), flush=True)
    return 0 if wrote or not fails else 1


def _upsert_part():
    """Fold the walk-in-progress into OUT now, this walk's copy of a job winning.

    Added 2026-11-10.  The part file replaced OUT only when a walk FINISHED,
    and a walk is ~3,600 pages against a host that answers 429 retry-after=
    86400 after ~400 -- about nine runs.  So OUT froze between walks (last
    written 10-28, 9,745 rows) while the part file held 5,556 fresher ones the
    master never saw.  Upserting keeps every row OUT already had (a posting is
    only retired when a COMPLETE walk replaces the file, as before) and adds or
    refreshes what this walk has seen.  Atomic: tmp + os.replace.
    """
    if not os.path.exists(PART):
        return 0
    rows, order = {}, []

    def key(line):
        try:
            r = json.loads(line)
        except ValueError:
            return None
        return r.get("job_id") or r.get("apply_url") or r.get("job_url")

    for path in (PART, OUT):              # PART first: its copy wins
        if not os.path.exists(path):
            continue
        with open(path, encoding="utf-8") as f:
            for line in f:
                k = key(line)
                if k and k not in rows:
                    rows[k] = line if line.endswith("\n") else line + "\n"
                    order.append(k)
    tmp = OUT + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        for k in order:
            f.write(rows[k])
    os.replace(tmp, OUT)
    return len(order)


if __name__ == "__main__":
    sys.exit(main())
