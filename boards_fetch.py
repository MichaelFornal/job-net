#!/usr/bin/env python3
"""
boards_fetch.py — harvest roles from open marketplace, remote-board, and RSS
sources (all unauthenticated, verified 2026-07-19).  Each source writes into
one shared contract_norm/boards.jsonl.

Sources:
  freelancer     marketplace   projects/0.1/projects/active (all freelance)
  braintrust     marketplace   app.usebraintrust.com/api/jobs (contract net)
  remotive       remote_board  remotive.com/api/remote-jobs   (job_type)
  remoteok       remote_board  remoteok.com/api               (tags)
  himalayas      remote_board  himalayas.app/jobs/api         (employmentType)
  jobicy         remote_board  jobicy.com/api/v2/remote-jobs  (jobType)
  workingnomads  remote_board  workingnomads.com/api          (title-only)
  arbeitnow      remote_board  arbeitnow.com/api/job-board-api(job_types)
  weworkremotely remote_board  weworkremotely.com/*.rss       (title-only)
  problogger     remote_board  problogger.com/jobs/feed       (freelance)

BOARDS_KEEP_ALL=1 keeps FULL-TIME roles too, the same way ATS_KEEP_ALL does for
ats_fetch.py and PHENOM_KEEP_ALL for phenom_fetch.py.  Without it every one of
these boards is filtered down to its contingent slice — which is why the eight
remote boards together contributed only 256 rows to all_jobs_master.csv while
their APIs carry tens of thousands of postings, nearly all of them remote.
run_all.py passes the flag; a bare run stays contract-only for the legacy
Contract_Gigs workbooks.
"""
import fcntl
import json
import os
import time
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

import defusedxml.ElementTree as ET  # hardened against XXE / billion-laughs
import requests

import contract_common as cc

BASE = os.path.dirname(os.path.abspath(__file__))
KEEP_ALL = os.environ.get("BOARDS_KEEP_ALL") == "1"
CLASSIFY = cc.classify_any if KEEP_ALL else cc.classify
OUT = os.path.join(cc.NORM_DIR,
                   "boards_all.jsonl" if KEEP_ALL else "boards.jsonl")

# ---- himalayas: a resumable CURSOR walk (rewritten 2026-11-12) -------------
# The offset walk this replaced could not finish the board any more: the
# 2026-11-12 runs stopped at 51%, 27% and 11% of totalCount on 429s, and every
# stop was a loss because run_all truncates boards_all.jsonl before the step.
# Three facts from https://himalayas.app/docs/remote-jobs-api fix it:
#   * ?cursor= (since 2026-08-21) is keyset pagination on pubDate: it "will
#     never return the same job twice" (offset repeated ~25% of pages under
#     churn) and a saved cursor is still valid days later, so a walk RESUMES.
#   * Unkeyed callers "share one public allowance with every other caller" --
#     that is why the 429s land at random depths.  A free key gets its own
#     60/min and 10,000/UTC day; a full walk is ~6,000 requests.
#   * Answers served from Cloudflare's cache are free and do not count, and
#     cursor pages are mostly cache HITs (s-maxage=7200), so only MISSes pace.
# Walk state lives in a dot-dir (outside every contract_norm/*.jsonl glob).
HIMALAYAS_API = "https://himalayas.app/jobs/api"
HIMALAYAS_DIR = os.environ.get("HIMALAYAS_WALK_DIR") or os.path.join(
    cc.NORM_DIR, ".himalayas_walk")
# Wall-clock budget for the whole himalayas step; the walk pauses (and resumes
# next run) when it runs out.  A full keyed walk now takes ~95 min (~1.05 s a request), so it spans ~2 runs at 60.
HIMALAYAS_BUDGET_MIN = float(os.environ.get("HIMALAYAS_BUDGET_MIN") or 150)
# Continuous blocked time (429/5xx/transport) before the walk pauses.  Pausing
# costs nothing now -- the cursor is saved and unreached rows are carried.
HIMALAYAS_BLOCK_MAX_MIN = float(os.environ.get("HIMALAYAS_BLOCK_MAX_MIN") or 30)
# Spacing after an answer that reached the origin (60/min is the keyed and the
# documented unkeyed rate) and after a free cache answer.
HIMALAYAS_SLEEP = float(os.environ.get("HIMALAYAS_SLEEP") or 1.05)
HIMALAYAS_HIT_SLEEP = float(os.environ.get("HIMALAYAS_HIT_SLEEP") or 0.05)
# Backstop only: an unfinished walk older than this starts over from the head.
HIMALAYAS_WALK_MAX_AGE_H = float(os.environ.get("HIMALAYAS_WALK_MAX_AGE_H")
                                 or 168)
# Loop guard (~6,000 pages today); not a depth cap.
HIMALAYAS_MAX_PAGES = int(os.environ.get("HIMALAYAS_MAX_PAGES") or 30000)
# Below this fraction of totalCount (distinct jobs walked), a FINISHED walk is
# still reported INCOMPLETE -- run_all surfaces the last line as the summary.
HIMALAYAS_MIN_COVERAGE = float(os.environ.get("HIMALAYAS_MIN_COVERAGE") or 0.9)
HIMALAYAS_KEY_FILE = os.environ.get("HIMALAYAS_API_KEY_FILE") or \
    os.path.expanduser("~/.config/jb/himalayas_api_key")

# Boards that ended short of their own advertised total.  A silently-truncated
# board looked exactly like a healthy one before 2026-08-25.
SHORTFALL = []
ARBEITNOW_MAX_PAGE = int(os.environ.get("ARBEITNOW_MAX_PAGE")
                         or (400 if KEEP_ALL else 60))


def num(v):
    try:
        f = float(v)
        return round(f) if f else ""
    except (TypeError, ValueError):
        return ""


def jsn(s, url, err_out=None, **kw):
    """cc.get_json, but a transport failure is LOUD instead of empty.

    Pass err_out={} to also learn *why* the answer was empty.  Printing the
    reason was never enough: a caller that pages a feed has to tell "the board
    is throttling me" from "the board has no more jobs", and both arrive here
    as {}.  himalayas ended its 2026-08-24 walk at 18% of the board because it
    could not.

    cc.get_json hands back {"__error__": ...} / {"__status__": 404}, and every
    caller here reads it as d.get("jobs") or [] — so a timeout, a 403 or a
    DNS blip is indistinguishable from "this board has no jobs today" and the
    source silently reports 0.  That is exactly how the 2026-07-28 keep-all run
    recorded jobicy/workingnomads/arbeitnow/problogger as 0 while all four APIs
    were in fact healthy when re-probed minutes later.
    """
    d = cc.get_json(s, url, **kw)
    if err_out is not None:
        err_out.clear()
    if isinstance(d, dict) and ("__error__" in d or "__status__" in d):
        why = d.get("__error__") or f"HTTP {d.get('__status__')}"
        print(f"    ! {url} -> {why}", flush=True)
        if err_out is not None:
            err_out.update(status=d.get("__status__"),
                           error=d.get("__error__"), why=why)
        return {}
    return d


def do_freelancer(s, out):
    n = 0
    off = 0
    while off < 8000:
        d = jsn(
            s, "https://www.freelancer.com/api/projects/0.1/projects/active/"
               f"?limit=100&offset={off}&compact=true")
        res = (d.get("result") or {})
        projs = res.get("projects") or []
        if not projs:
            break
        for p in projs:
            b = p.get("budget") or {}
            cur = (p.get("currency") or {}).get("code") or ""
            hourly = p.get("type") == "hourly"
            out.write(cc.row(
                source="freelancer", source_type="marketplace",
                company="(Freelancer.com client)", title=p.get("title"),
                employment_type="Freelance", work_mode="Remote", remote=True,
                location="Remote / Online",
                salary_min=num(b.get("minimum")), salary_max=num(b.get("maximum")),
                salary_currency=cur,
                salary_period="Hour" if hourly else "Project",
                posted=cc.ymd(ts=p.get("time_submitted")),
                apply_url="https://www.freelancer.com/projects/"
                          + (p.get("seo_url") or ""),
                job_id=p.get("id"), board="freelancer",
                board_url="https://www.freelancer.com/jobs"))
            n += 1
        off += 100
        if off >= (res.get("total_count") or 0):
            break
    print(f"  freelancer: {n}", flush=True)


def do_braintrust(s, out):
    n = 0
    page = 1
    while page <= 60:
        d = jsn(s, f"https://app.usebraintrust.com/api/jobs/?page={page}")
        results = d.get("results") or []
        if not results:
            break
        for j in results:
            loc = j.get("locations") or j.get("location") or ""
            if isinstance(loc, list):
                loc = "; ".join(str(x) for x in loc)
            out.write(cc.row(
                source="braintrust", source_type="marketplace",
                company=(j.get("employer") or {}).get("name") or "",
                title=j.get("title"), employment_type="Contract",
                work_mode="Remote", remote=True,
                location=loc or "Remote",
                salary_min=num(j.get("budget_minimum_usd")),
                salary_max=num(j.get("budget_maximum_usd")),
                salary_currency="USD",
                salary_period="Hour" if j.get("payment_type") == "hourly"
                else "",
                apply_url="https://app.usebraintrust.com/jobs/"
                          f"{j.get('id')}/",
                job_id=j.get("id"), board="braintrust",
                board_url="https://app.usebraintrust.com/jobs/"))
            n += 1
        if not d.get("next"):
            break
        page += 1
    print(f"  braintrust: {n}", flush=True)


def do_remotive(s, out):
    d = jsn(s, "https://remotive.com/api/remote-jobs")
    n = 0
    for j in (d.get("jobs") or []):
        et = CLASSIFY((j.get("job_type") or "").replace("_", " "),
                      j.get("title"))
        if not et:
            continue
        out.write(cc.row(
            source="remotive", source_type="remote_board",
            company=j.get("company_name"), title=j.get("title"),
            employment_type=et, work_mode="Remote", remote=True,
            location=j.get("candidate_required_location") or "Remote",
            salary_min="", salary_max="",
            posted=cc.ymd(iso=j.get("publication_date")),
            apply_url=j.get("url"), job_id=j.get("id"), board="remotive",
            board_url="https://remotive.com/remote-jobs"))
        n += 1
    print(f"  remotive: {n}", flush=True)


# remoteok.com/api caps at 100 rows and silently IGNORES ?offset= and ?limit=
# (measured 2026-07-28: byte-identical 450,789-byte body for every variant).
# ?tags=<tag> is the only thing that returns a different 100, so the tag sweep
# below is the entire pagination story.  Yields measured per tag on the same
# date; the union came to 669 unique ids against 100 for the bare feed.
RO_TAGS = ["dev", "python", "product", "data", "non tech", "crypto",
           "javascript", "engineer", "sales", "marketing", "senior",
           "finance", "design", "support"]


def do_remoteok(s, out):
    n = 0
    seen = set()
    for tag in [None] + RO_TAGS:
        url = "https://remoteok.com/api"
        if tag:
            url += "?tags=" + quote(tag)
        d = jsn(s, url)
        for j in (d if isinstance(d, list) else []):
            # Element [0] of the array is NOT a job — it is remoteok's legal
            # notice object.  Keying on position skips it.
            if not isinstance(j, dict) or not j.get("position"):
                continue
            jid = str(j.get("id") or j.get("slug") or j.get("url") or "")
            if jid in seen:
                continue
            seen.add(jid)
            tags = " ".join(j.get("tags") or [])
            et = CLASSIFY(tags, j.get("position"))
            if not et:
                continue
            out.write(cc.row(
                source="remoteok", source_type="remote_board",
                company=j.get("company"), title=j.get("position"),
                employment_type=et, work_mode="Remote", remote=True,
                location=j.get("location") or "Remote",
                salary_min=num(j.get("salary_min")),
                salary_max=num(j.get("salary_max")),
                salary_currency="USD",
                posted=cc.ymd(iso=j.get("date")), apply_url=j.get("url"),
                job_id=j.get("id"), board="remoteok",
                board_url="https://remoteok.com"))
            n += 1
        time.sleep(1.0)
    print(f"  remoteok: {n} (union of {len(RO_TAGS) + 1} tag feeds)",
          flush=True)


def drop_utm(url):
    # himalayas started appending ?utm_source=api to every applicationLink
    # around 2026-10-19.  apply_url is what the master's job_key is built
    # from, so the tracking tag re-keyed all 114,045 postings at once: 74,324
    # jobs already fetched on 10-15 came back as "newly discovered" and their
    # triage cards were re-minted.  Strip utm_* only — any other parameter
    # may identify the job and is kept.
    if not url or "utm_" not in url:
        return url
    p = urlsplit(url)
    q = [(k, v) for k, v in parse_qsl(p.query, keep_blank_values=True)
         if not k.lower().startswith("utm_")]
    return urlunsplit(p._replace(query=urlencode(q)))


_HZ_CACHED = {"HIT", "STALE", "UPDATING", "REVALIDATED"}


def himalayas_key():
    """The free API key from $HIMALAYAS_API_KEY or the key file; '' = unkeyed.

    Unkeyed callers share ONE public allowance with every other caller of the
    API, which is why 429s arrive at random depths.  A key (free, from
    https://himalayas.app/signup/developer, keys at /api-keys) gets the account its own 60/min and
    10,000/UTC day -- more than the ~6,000 requests of a full walk."""
    k = (os.environ.get("HIMALAYAS_API_KEY") or "").strip()
    if k:
        return k
    try:
        with open(HIMALAYAS_KEY_FILE, encoding="utf-8") as f:
            return f.read().strip()
    except OSError:
        return ""


def _ts(v):
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def _hz_iso(t):
    return time.strftime("%Y-%m-%d %H:%M", time.gmtime(t)) if t else "?"


class _HzWalk:
    """One run's walker: paced fetching with back-off, plus the state paths."""

    def __init__(self, s):
        self.s = s
        self.key = himalayas_key()
        self.deadline = time.time() + HIMALAYAS_BUDGET_MIN * 60
        self.state_path = os.path.join(HIMALAYAS_DIR, "state.json")
        self.walk_path = os.path.join(HIMALAYAS_DIR, "walk.jsonl")
        self.done_path = os.path.join(HIMALAYAS_DIR, "complete.jsonl")
        self.requests = self.hits = self.throttled = 0
        self.stopped = ""          # why the walk paused; "" = it did not
        self.bad_cursor = False
        self.total = None

    def page(self, cursor):
        """One feed page, retried through throttles.  None = the walk pauses
        (self.stopped says why).  A throttle is never read as the end of the
        feed: only an answer WITHOUT nextCursor ends a walk."""
        params = {"limit": 20}
        if cursor:
            params["cursor"] = cursor
        blocked_since = None
        backoff = 0
        while True:
            now = time.time()
            if now >= self.deadline:
                self.stopped = f"budget of {HIMALAYAS_BUDGET_MIN:g} min spent"
                return None
            hdr = {"Authorization": f"Bearer {self.key}"} if self.key else {}
            why, retry_after, status = "", None, None
            t_start = time.time()
            try:
                r = self.s.get(HIMALAYAS_API, params=params, headers=hdr,
                               timeout=30)
                status = r.status_code
                self.requests += 1
                cached = ((r.headers.get("cf-cache-status") or "").upper()
                          in _HZ_CACHED)
                if status == 200:
                    d = r.json()
                    if isinstance(d, dict) and isinstance(d.get("jobs"), list):
                        self.hits += cached
                        if d.get("totalCount"):
                            self.total = int(d["totalCount"])
                        # Cache answers are free; only origin answers count
                        # against the 60/min.
                        # START-to-start pacing (2026-11-25): the interval is
                        # measured from when this request was SENT, so the
                        # ~0.45 s of server latency is part of it.  Sleeping
                        # the full interval after the response made every
                        # request ~1.5 s (about 135 of this fetcher's 143.5
                        # min on 11-24) for a 60/min allowance.
                        gap = (HIMALAYAS_HIT_SLEEP if cached
                               else HIMALAYAS_SLEEP)
                        time.sleep(max(0.0, gap - (time.time() - t_start)))
                        return d
                    why = "HTTP 200 without a jobs list"
                else:
                    why = f"HTTP {status}"
                    retry_after = _ts(r.headers.get("Retry-After"))
            except (requests.RequestException, ValueError) as e:
                why = type(e).__name__
            if status == 401 and self.key:
                print("    ! himalayas: the API key was rejected (401) -- "
                      "continuing UNKEYED; replace the key", flush=True)
                self.key = ""
                continue
            if status in (400, 404, 410) and cursor:
                # The docs call the cursor opaque and changeable.  A cursor the
                # API no longer takes means "start this walk over", not
                # "throttled".
                self.bad_cursor = True
                self.stopped = f"cursor rejected ({why})"
                return None
            self.throttled += 1
            if blocked_since is None:
                blocked_since = now
            if now - blocked_since >= HIMALAYAS_BLOCK_MAX_MIN * 60:
                self.stopped = (f"blocked for {HIMALAYAS_BLOCK_MAX_MIN:g} min "
                                f"({why})")
                return None
            # Measured 2026-11-12: the UNKEYED allowance is a daily pool shared
            # by every caller, and its 429 says Retry-After = seconds to 00:00
            # UTC.  By the time the chain runs (~16:00 UTC) the pool can be
            # empty, and the old walk slept 2 h on it for 0 rows.  A wait that
            # outlasts the block window cannot succeed inside it: pause now.
            if retry_after and (
                    now + retry_after > blocked_since
                    + HIMALAYAS_BLOCK_MAX_MIN * 60
                    or now + retry_after > self.deadline):
                self.stopped = (f"{why}, allowance spent until "
                                f"{_hz_iso(now + retry_after)} UTC "
                                f"(Retry-After {retry_after}s)")
                return None
            wait = retry_after or min(30 * 2 ** backoff, 300)
            backoff += 1
            wait = max(0.0, min(wait, 900, self.deadline - time.time()))
            print(f"    ! himalayas {'cursor page' if cursor else 'head page'}"
                  f" -> {why}; retrying the SAME page in {wait:.0f}s",
                  flush=True)
            time.sleep(wait)


def _hz_rec(j):
    """A walk record: the row (employment type left for CLASSIFY at emission,
    so a contract-only run can share the walk) plus pub/expiry for ordering."""
    locs = j.get("locationRestrictions") or []
    slug = j.get("guid") or j.get("slug") or ""
    pub = j.get("pubDate") or j.get("publishedAt")
    row = cc.row(
        source="himalayas", source_type="remote_board",
        company=j.get("companyName"), title=j.get("title"),
        employment_type="", work_mode="Remote", remote=True,
        location="; ".join(locs) if locs else "Remote",
        salary_min=num(j.get("minSalary")),
        salary_max=num(j.get("maxSalary")),
        salary_currency=(j.get("currency") or "").upper(),
        salary_period=(j.get("salaryPeriod") or "").title(),
        posted=cc.ymd(ts=pub),
        apply_url=drop_utm(j.get("applicationLink") or j.get("url")
                           or (f"https://himalayas.app/jobs/{slug}"
                               if slug else "")),
        job_id=slug, board="himalayas",
        board_url="https://himalayas.app/jobs")
    return {"id": slug or row["apply_url"], "pub": _ts(pub),
            "exp": _ts(j.get("expiryDate")),
            "etype": j.get("employmentType"), "row": row}


def _hz_append(f, recs):
    for r in recs:
        f.write(json.dumps(r) + "\n")
    f.flush()


def _hz_state_load(path):
    try:
        with open(path, encoding="utf-8") as f:
            st = json.load(f)
        return st if isinstance(st, dict) else {}
    except (OSError, ValueError):
        return {}


def _hz_state_save(path, st):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f)
    os.replace(tmp, path)


def _hz_iter(path):
    """(line number, record) for every parseable line.  Line numbers count
    unparseable lines too, so two passes over one file agree; a torn last line
    from a hard kill is skipped, not fatal."""
    try:
        f = open(path, encoding="utf-8", errors="replace")
    except FileNotFoundError:
        return
    with f:
        for i, line in enumerate(f):
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            if isinstance(rec, dict) and rec.get("id"):
                yield i, rec


def _hz_catchup(w, st, walk):
    """A RESUMED walk is missing everything published since it started, which
    sits above its head.  Walk down from the top until the pages reach the old
    head.  Returns None when it joined up, else the (lo, +inf) pub span it
    did cover, which counts as covered for this run's emission only."""
    cursor, hi, lo, pages, joined = None, None, None, 0, False
    while pages < HIMALAYAS_MAX_PAGES:
        d = w.page(cursor)
        if d is None:
            break
        recs = [_hz_rec(j) for j in d["jobs"]]
        _hz_append(walk, recs)
        pages += 1
        pubs = [r["pub"] for r in recs if r["pub"] is not None]
        if pubs:
            hi = max(pubs) if hi is None else max(hi, max(pubs))
            lo = min(pubs) if lo is None else min(lo, min(pubs))
        nxt = d.get("nextCursor")
        if (lo is not None and lo <= st["head"]) or not nxt:
            joined = True
            break
        if nxt == cursor:
            # Not joined, so the deep walk must not run on and promote a
            # "complete" walk with an unread gap above its old head.
            w.stopped = "catch-up cursor did not advance"
            break
        cursor = nxt
    if not joined and not w.stopped:
        w.stopped = f"catch-up hit the {HIMALAYAS_MAX_PAGES}-page cap"
    if joined and hi is not None:
        st["head"] = max(st["head"], hi)
        _hz_state_save(w.state_path, st)
    print(f"    himalayas: head catch-up read {pages} page(s) and "
          f"{'joined the walk' if joined else 'did NOT reach the walk'}",
          flush=True)
    return None if joined or lo is None else (lo, float("inf"))


def _hz_deep(w, st, walk):
    """Continue the walk from its saved cursor, checkpointing every page."""
    cursor = st.get("cursor")
    while st["pages"] < HIMALAYAS_MAX_PAGES:
        d = w.page(cursor)
        if d is None:
            if w.bad_cursor:
                st["restart"] = True
                _hz_state_save(w.state_path, st)
            return
        recs = [_hz_rec(j) for j in d["jobs"]]
        _hz_append(walk, recs)
        pubs = [r["pub"] for r in recs if r["pub"] is not None]
        if pubs:
            if st.get("head") is None:
                st["head"] = max(pubs)
            st["frontier"] = (min(pubs) if st.get("frontier") is None
                              else min(st["frontier"], min(pubs)))
        st["pages"] += 1
        st["total"] = w.total
        nxt = d.get("nextCursor")
        if not nxt:                    # documented end of the walk
            st["done"] = True
            st["cursor"] = None
            st["finished"] = time.time()
            _hz_state_save(w.state_path, st)
            return
        if nxt == cursor:
            w.stopped = "cursor did not advance"
            st["restart"] = True
            _hz_state_save(w.state_path, st)
            return
        cursor = st["cursor"] = nxt
        _hz_state_save(w.state_path, st)
        if st["pages"] % 500 == 0:
            print(f"    himalayas: {st['pages']} pages, frontier "
                  f"{_hz_iso(st.get('frontier'))}, {w.requests} requests "
                  f"({w.hits} cache hits), {w.throttled} throttled",
                  flush=True)
    w.stopped = f"page cap {HIMALAYAS_MAX_PAGES} reached"


def _hz_walk(w):
    st = _hz_state_load(w.state_path)
    if st.get("done"):
        # A hard kill landed between finishing a walk and promoting it.
        if os.path.exists(w.walk_path):
            os.replace(w.walk_path, w.done_path)
        st = {}
    age_h = (time.time() - (st.get("started") or 0)) / 3600 if st else 0.0
    why_fresh = ("HIMALAYAS_FRESH=1" if os.environ.get("HIMALAYAS_FRESH") == "1"
                 else "its cursor stopped working" if st.get("restart")
                 else f"it is {age_h:.0f}h old"
                 if age_h > HIMALAYAS_WALK_MAX_AGE_H else "")
    if st and why_fresh:
        print(f"    himalayas: dropping the unfinished walk ({why_fresh}); "
              "starting again at the head", flush=True)
        st = {}
    if not st:
        open(w.walk_path, "w").close()
        st = {"started": time.time(), "cursor": None, "head": None,
              "frontier": None, "pages": 0, "total": None}
        _hz_state_save(w.state_path, st)
    else:
        print(f"    himalayas: RESUMING the walk started {age_h:.1f}h ago "
              f"({st['pages']} pages in, frontier {_hz_iso(st['frontier'])})",
              flush=True)
    # head_open: the walk's covered ground runs up to the live head -- true
    # for a walk that started this run, or one whose catch-up joined.  A
    # snapshot job published ABOVE such a head would have been on the first
    # page; it is not, so it has closed.  A catch-up that did not join leaves
    # a real gap above the old head, so the span is closed there.
    extra = None
    head_open = st.get("head") is None
    with open(w.walk_path, "a", encoding="utf-8") as walk:
        if not head_open:
            extra = _hz_catchup(w, st, walk)
            head_open = extra is None and not w.stopped
        if not w.stopped:
            _hz_deep(w, st, walk)
    return st, extra, head_open


def _hz_write(out, rec):
    row = rec.get("row")
    if not row:
        return False
    et = CLASSIFY(rec.get("etype"), row.get("title"))
    if not et:
        return False
    out.write(dict(row, employment_type=et))
    return True


def do_himalayas(s, out):
    """Resumable cursor walk of the whole board, then ONE block of rows.

    Emission = this walk's jobs + (when the walk paused) the last COMPLETE
    walk's jobs that lie beyond the ground this walk has covered.  A job of
    the old snapshot inside the covered pub range that this walk did not see
    has closed, so it is not carried; anything past its expiryDate is never
    written.  A paused walk therefore costs freshness, not rows -- before
    2026-11-12 every pause deleted the unreached part of the board."""
    os.makedirs(HIMALAYAS_DIR, exist_ok=True)
    w = _HzWalk(s)
    lock = open(os.path.join(HIMALAYAS_DIR, "lock"), "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        lock.close()
        lock = None
        w.stopped = "another himalayas walk holds the lock"
        print(f"    himalayas: {w.stopped} -- writing from its files without "
              "walking", flush=True)
    try:
        print(f"    himalayas: cursor walk, "
              f"{'KEYED' if w.key else 'UNKEYED (shared public allowance)'}",
              flush=True)
        if lock:
            st, extra, head_open = _hz_walk(w)
        else:
            st, extra, head_open = _hz_state_load(w.state_path), None, False
        now = time.time()

        def live(rec):
            return rec.get("exp") is None or rec["exp"] >= now

        last = {}
        for i, rec in _hz_iter(w.walk_path):
            last[rec["id"]] = i
        n = expired = carried = 0
        for i, rec in _hz_iter(w.walk_path):
            if last.get(rec["id"]) != i:
                continue
            if not live(rec):
                expired += 1
            elif _hz_write(out, rec):
                n += 1
        walked = len(last)
        done = bool(st.get("done"))
        if not done:
            spans = []
            if st.get("frontier") is not None and st.get("head") is not None:
                spans.append((st["frontier"], float("inf") if head_open
                              else st["head"]))
            if extra:
                spans.append(extra)
            seen = set(last)
            for _, rec in _hz_iter(w.done_path):
                if rec["id"] in seen or not live(rec):
                    continue
                p = rec.get("pub")
                if p is not None and any(lo <= p <= hi for lo, hi in spans):
                    continue           # inside covered ground: it has closed
                seen.add(rec["id"])
                carried += _hz_write(out, rec)
        if done and lock:
            os.replace(w.walk_path, w.done_path)
            os.remove(w.state_path)
    finally:
        if lock:
            lock.close()
    total = w.total or st.get("total")
    cov = f"{walked / total:.0%}" if total else "?"
    print(f"    himalayas: {w.requests} requests ({w.hits} served from cache), "
          f"{w.throttled} throttled answer(s)", flush=True)
    if done:
        print(f"  himalayas: {n} rows; walk COMPLETE -- {walked:,} distinct "
              f"jobs of totalCount {total} ({cov}) over {st['pages']} pages"
              + (f", {expired} expired dropped" if expired else ""),
              flush=True)
        if total and walked < total * HIMALAYAS_MIN_COVERAGE:
            SHORTFALL.append(f"himalayas walk finished with only {walked}/"
                             f"{total} distinct jobs ({cov})")
    else:
        print(f"  himalayas: {n + carried} rows = {n} from this walk "
              f"({walked:,} of totalCount {total}, {cov}) + {carried} carried "
              f"from the last complete walk; PAUSED: {w.stopped}", flush=True)
        SHORTFALL.append(f"himalayas walk paused at {walked}/{total} ({cov}) "
                         f"[{w.stopped}{'' if w.key else ', UNKEYED'}], "
                         f"{carried} rows carried, resumes next run")


# jobicy has NO offset/page parameter (?offset= and ?page= return a BLANK
# body, not an error, not JSON) and count= silently clamps to 100 — count=500
# answers with 100 rows and echoes {'count': 100} in appliedFilters, so a
# fetcher that trusts the parameter believes it has the whole board.  geo and
# industry are the only partitions, and these slug lists are the ones that
# actually answered 200 when swept on 2026-07-28; the invalid ones ('anywhere',
# 'worldwide', 'design', 'asia', 'india', 'latin-america') return HTTP 400.
JOBICY_GEOS = [
    "apac", "australia", "china", "hong-kong", "japan", "new-zealand",
    "philippines", "singapore", "south-korea", "thailand", "vietnam", "emea",
    "europe", "austria", "belgium", "bulgaria", "croatia", "cyprus", "czechia",
    "denmark", "germany", "sweden", "switzerland", "uk", "ukraine", "israel",
    "turkiye", "united-arab-emirates", "latam", "argentina", "brazil",
    "costa-rica", "mexico", "canada", "usa"]
JOBICY_INDUSTRIES = [
    "supporting", "marketing", "engineering", "business", "legal",
    "data-science", "technical-support", "admin", "healthcare",
    "cybersecurity", "education", "project-management", "hr", "copywriting",
    "seo"]


def do_jobicy(s, out):
    n = 0
    seen = set()
    queries = ["https://jobicy.com/api/v2/remote-jobs?count=100"]
    queries += [f"https://jobicy.com/api/v2/remote-jobs?count=100&geo={g}"
                for g in JOBICY_GEOS]
    queries += [f"https://jobicy.com/api/v2/remote-jobs?count=100&industry={i}"
                for i in JOBICY_INDUSTRIES]
    for url in queries:
        d = jsn(s, url)
        for j in (d.get("jobs") or []):
            jid = str(j.get("id") or j.get("url") or "")
            if jid in seen:
                continue
            seen.add(jid)
            jt = j.get("jobType")
            jt = " ".join(jt) if isinstance(jt, list) else (jt or "")
            et = CLASSIFY(jt.replace("-", " "), j.get("jobTitle"))
            if not et:
                continue
            out.write(cc.row(
                source="jobicy", source_type="remote_board",
                company=j.get("companyName"), title=j.get("jobTitle"),
                employment_type=et, work_mode="Remote", remote=True,
                location=j.get("jobGeo") or "Remote",
                salary_min=num(j.get("annualSalaryMin")),
                salary_max=num(j.get("annualSalaryMax")),
                salary_currency=(j.get("salaryCurrency") or "").upper(),
                salary_period="Year",
                posted=cc.ymd(iso=j.get("pubDate")), apply_url=j.get("url"),
                job_id=j.get("id"), board="jobicy",
                board_url="https://jobicy.com"))
            n += 1
        time.sleep(0.8)
    print(f"  jobicy: {n} (union of {len(queries)} geo/industry feeds)",
          flush=True)


def do_workingnomads(s, out):
    d = jsn(s, "https://www.workingnomads.com/api/exposed_jobs/")
    n = 0
    for j in (d if isinstance(d, list) else []):
        et = CLASSIFY((j.get("category_name") or "") + " "
                         + (j.get("tags") or ""), j.get("title"))
        if not et:
            continue
        out.write(cc.row(
            source="workingnomads", source_type="remote_board",
            company=j.get("company_name"), title=j.get("title"),
            employment_type=et, work_mode="Remote", remote=True,
            location=j.get("location") or "Remote",
            posted=cc.ymd(iso=j.get("pub_date")), apply_url=j.get("url"),
            job_id=j.get("url"), board="workingnomads",
            board_url="https://www.workingnomads.com"))
        n += 1
    print(f"  workingnomads: {n}", flush=True)


def do_arbeitnow(s, out):
    # arbeitnow 429s from about page 11 when paged flat out (measured
    # 2026-07-28), and an unpaced loop reads that as "no more data" and stops
    # ~1k rows in.  One retry after a pause recovers it; the pace between
    # pages keeps it from happening in the first place.
    n = 0
    page = 1
    while page <= ARBEITNOW_MAX_PAGE:
        url = ("https://www.arbeitnow.com/api/job-board-api"
               f"?page={page}")
        d = jsn(s, url)
        data = d.get("data") or []
        if not data:
            time.sleep(20)
            d = jsn(s, url)
            data = d.get("data") or []
        if not data:
            break
        for j in data:
            jt = " ".join(j.get("job_types") or [])
            et = CLASSIFY(jt.replace("_", " "), j.get("title"))
            if not et:
                continue
            out.write(cc.row(
                source="arbeitnow", source_type="remote_board",
                company=j.get("company_name"), title=j.get("title"),
                employment_type=et,
                work_mode="Remote" if j.get("remote") else "",
                remote=bool(j.get("remote")),
                location=j.get("location") or "",
                posted=cc.ymd(ts=j.get("created_at")),
                apply_url=j.get("url"), job_id=j.get("slug"),
                board="arbeitnow", board_url="https://www.arbeitnow.com"))
            n += 1
        links = d.get("links") or {}
        if not links.get("next"):
            break
        page += 1
        time.sleep(0.7)
    print(f"  arbeitnow: {n}", flush=True)


def _rss_items(s, url):
    r = s.get(url, timeout=25)
    root = ET.fromstring(r.content)
    return root.findall(".//item")


# The documented main feed is hard-capped at 100 items.  The 11 per-category
# feeds are not, and their union came to 752 unique links when measured
# 2026-07-28 — 7.5x the main feed.  They overlap heavily (naive summation gives
# 793), so the walk dedupes on <link>.  Slugs scraped live from the homepage's
# href="/categories/..." links; that is the complete set.
WWR_FEEDS = ["https://weworkremotely.com/remote-jobs.rss"] + [
    f"https://weworkremotely.com/categories/{slug}.rss" for slug in (
        "remote-programming-jobs", "remote-back-end-programming-jobs",
        "remote-front-end-programming-jobs",
        "remote-full-stack-programming-jobs", "remote-devops-sysadmin-jobs",
        "remote-design-jobs", "remote-product-jobs",
        "remote-customer-support-jobs", "remote-sales-and-marketing-jobs",
        "remote-management-and-finance-jobs", "all-other-remote-jobs")]


def do_wwr(s, out):
    n = 0
    items = []
    for url in WWR_FEEDS:
        try:
            items += _rss_items(s, url)
        except Exception as e:  # noqa: BLE001 — one dead category is not fatal
            print(f"    ! {url} -> {type(e).__name__}", flush=True)
        time.sleep(0.5)
    seen = set()
    for it in items:
        link = (it.findtext("link") or "").strip()
        if link in seen:
            continue
        seen.add(link)
        title = (it.findtext("title") or "").strip()
        region = (it.findtext("region") or "").strip()
        # There is no company element; company is prefixed into <title> before
        # the colon ("Toptal: SharePoint & Microsoft 365 Consultant").
        company, role = (title.split(":", 1) + [""])[:2] if ":" in title \
            else ("", title)
        et = CLASSIFY(None, role or title)
        if not et:
            continue
        out.write(cc.row(
            source="weworkremotely", source_type="remote_board",
            company=company.strip(), title=(role or title).strip(),
            employment_type=et, work_mode="Remote", remote=True,
            location=region or "Remote",
            posted=cc.ymd(iso=it.findtext("pubDate")),
            apply_url=it.findtext("link"), job_id=it.findtext("link"),
            board="weworkremotely",
            board_url="https://weworkremotely.com"))
        n += 1
    print(f"  weworkremotely: {n}", flush=True)


def do_problogger(s, out):
    n = 0
    try:
        items = _rss_items(s, "https://problogger.com/jobs/feed/")
    except Exception:
        print("  problogger: fetch error", flush=True)
        return
    for it in items:
        title = (it.findtext("title") or "").strip()
        et = CLASSIFY(None, title) or "Freelance"  # board is freelance
        out.write(cc.row(
            source="problogger", source_type="remote_board",
            company="", title=title, employment_type=et,
            work_mode="Remote", remote=True, location="Remote",
            posted=cc.ymd(iso=it.findtext("pubDate")),
            apply_url=it.findtext("link"), job_id=it.findtext("link"),
            board="problogger", board_url="https://problogger.com/jobs/"))
        n += 1
    print(f"  problogger: {n}", flush=True)


SOURCES = {
    "freelancer": do_freelancer, "braintrust": do_braintrust,
    "remotive": do_remotive, "remoteok": do_remoteok,
    "himalayas": do_himalayas, "jobicy": do_jobicy,
    "workingnomads": do_workingnomads, "arbeitnow": do_arbeitnow,
    # problogger dropped 2026-11-10: 0 rows on all 54 logged runs (the feed
    # is gone).  do_problogger is kept; re-add it here to probe again.
    "weworkremotely": do_wwr,
}


def main():
    # BOARDS_ONLY=a,b,c re-runs just those sources.  The writer APPENDS, so
    # re-running one source on top of an existing file would leave TWO copies
    # of it -- which is the trap in the recovery path for a throttled board:
    # you re-fetch himalayas to repair it and silently double what survived.
    # Strip exactly the sources about to be rewritten, keep everything else.
    only = [x for x in os.environ.get("BOARDS_ONLY", "").split(",") if x]
    for name in only:
        if name not in SOURCES:
            raise SystemExit(f"unknown source {name!r} (choose from "
                             f"{', '.join(SOURCES)})")
    #
    # Stage, THEN swap (2026-11-12).  This used to strip OUT first and then
    # append for the whole walk, so for the hours a himalayas re-walk takes
    # the file held a stripped board -- a crash left it that way, and any
    # os.replace() of the file meanwhile (norm_dedupe does one) would orphan
    # the writer's inode and lose every row it fetched.  Now this run's rows
    # go to a part file and the swap is one read-filter-replace at the end.
    # A source that raised keeps its old rows instead of being stripped.
    target = OUT + ".only.part" if only else OUT    # not *.jsonl: no glob
    if only:
        open(target, "w").close()
    out = cc.Writer(target)
    s = cc.session()
    failed = set()
    for name, fn in SOURCES.items():
        if only and name not in only:
            continue
        try:
            fn(s, out)
        except Exception as e:  # noqa: BLE001
            failed.add(name)
            print(f"  {fn.__name__}: ERROR {type(e).__name__}: {e}",
                  flush=True)
    out.close()
    s.close()
    if only:
        swap = set(only) - failed
        kept = dropped = added = 0
        tmp = OUT + ".tmp"
        with open(tmp, "w", encoding="utf-8") as g:
            if os.path.exists(OUT):
                with open(OUT, encoding="utf-8", errors="replace") as f:
                    for line in f:
                        if not line.strip():
                            continue
                        try:
                            src = json.loads(line).get("source")
                        except ValueError:
                            continue
                        if src in swap:
                            dropped += 1
                            continue
                        g.write(line if line.endswith("\n") else line + "\n")
                        kept += 1
            with open(target, encoding="utf-8", errors="replace") as f:
                for line in f:
                    try:
                        src = json.loads(line).get("source")
                    except ValueError:
                        continue
                    if src in swap:
                        g.write(line)
                        added += 1
        os.replace(tmp, OUT)
        os.remove(target)
        print(f"  BOARDS_ONLY={','.join(only)}: replaced {dropped} old row(s) "
              f"with {added} new, kept {kept} from the rest"
              + (f"; KEPT the old rows of {', '.join(sorted(failed))} "
                 "(fetch raised)" if failed else ""), flush=True)
    # run_all reports the LAST non-=== line of this log as the step's summary,
    # so the health signal has to live there or nobody sees it.
    if SHORTFALL:
        print("DONE boards_fetch — INCOMPLETE: " + "; ".join(SHORTFALL),
              flush=True)
    else:
        print("DONE boards_fetch", flush=True)


if __name__ == "__main__":
    main()
