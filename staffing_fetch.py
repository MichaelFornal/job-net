#!/usr/bin/env python3
"""
staffing_fetch.py — AI-titled remote roles from two staffing marketplaces
that no other pipe reaches, one JSONL: contract_norm/staffing.jsonl.

  dice        www.dice.com/jobs/q-<term>-jobs   Next.js flight data (self.__next_f)
  roberthalf  www.roberthalf.com/us/en/... aemSettings.rh_job_search JSON

WHY THESE TWO.  The 2026-09-29 web sweep (jb/websweep/) found 69 remote AI
builder roles run_all misses; 24 of them came off Dice and 2 off Robert Half,
and almost none of those employers exist anywhere else in the corpus.  Most
are staffing resellers (C2C / W2 / contract-to-hire), which is why the rows
land beside the contract feed's other agencies rather than in a lane of their
own.  Both are QUERY-SCOPED to AI terms: all of Dice is ~80k generic staffing
reqs, and a whole-site crawl would drown the corpus in them.

TRAPS MEASURED 2026-09-30:
 1. Dice ignores pageSize (always 30/page) and ignores filters.isRemote — the
    same query returned 6-8k rows with it vs 225 with
    filters.workplaceTypes=Remote, which is the filter that works.  The page
    has no __NEXT_DATA__; the search result is inside the App-Router flight
    chunks, "data":[{"id":...}] next to "pageCount"/"totalResults".
 2. Dice's JSON API (job-search-api.svc.dhigroupinc.com) wants an x-api-key
    the page no longer embeds — the HTML route is the keyless one.
 3. Robert Half's search API answers 403 "Missing Authentication Token"; each
    /us/en/jobs/all/<slug> page embeds initialResults as a JS string literal
    (\\x22, \\u002D, \\\\" …) that must be JS-unescaped in ONE pass before
    json.loads.  The keywords= query param is ignored; only the path slug
    filters, and it filters by FULL TEXT (see RH_AI).  postedwithin= is
    ignored too, so retention does the windowing.

RETENTION.  Each run fetches a 7-day window (Dice filters.postedDate=SEVEN),
so a missed day loses nothing; rows are merged by (source, job_id) into the
existing file and kept while seen_on (else posted) is within STAFF_KEEP_DAYS (45).  The file
is rewritten via a temp + os.replace, and a source that FAILS keeps its old
rows — a 403 must never read as "the board emptied out".

Env:
  STAFF_ONLY=dice,roberthalf   run only these sources
  STAFF_KEEP_DAYS=45           retention window for merged rows
"""
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from urllib.parse import quote_plus

import requests

import contract_common as cc

BASE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(cc.NORM_DIR, "staffing.jsonl")
STATE = os.path.join(BASE, "staffing_fetch_state.json")
TODAY = datetime.now(timezone.utc).strftime("%Y-%m-%d")
KEEP_DAYS = int(os.environ.get("STAFF_KEEP_DAYS") or 45)
PACE = float(os.environ.get("STAFF_PACE") or 1.5)

DICE_Q = ["generative ai", "llm", "ai engineer", "agentic", "ai agent",
          "forward deployed", "prompt engineer", "rag", "ai developer",
          "copilot", "ai automation", "machine learning engineer",
          "applied ai", "claude", "openai"]
# Robert Half slugs are FULL-TEXT keyword matches over its whole US book, which
# is mostly legal/finance/admin.  "llm" matched 474 reqs, nearly all of them
# attorneys (an LL.M. is a law degree), so every slug's rows must also pass
# RH_AI on the title or functional_role before they are kept.
RH_SLUGS = ["artificial-intelligence", "ai-engineer", "generative-ai",
            "machine-learning", "machine-learning-engineer", "prompt-engineer",
            "ai-developer", "artificial-intelligence-engineer", "ai"]
RH_AI = re.compile(r"\b(ai|a\.i\.|gen ?ai|generative|llms?|agent(ic)?|"
                   r"machine learning|ml|prompt|rag|nlp|copilot|"
                   r"artificial intelligence|chatbot|conversational)\b", re.I)


class Fail(Exception):
    """A transport/validation failure — NOT 'this source has no jobs'."""


class Http:
    def __init__(self):
        self.s = cc.session()
        self.s.headers["Accept"] = "text/html,application/xhtml+xml,*/*;q=0.8"
        self._next = 0.0

    def get(self, url, tries=4):
        last = None
        for i in range(tries):
            d = self._next - time.time()
            if d > 0:
                time.sleep(d)
            self._next = time.time() + PACE
            try:
                r = self.s.get(url, timeout=45)
            except requests.RequestException as e:
                last = f"{type(e).__name__}: {e}"
                time.sleep(3 * (i + 1))
                continue
            if r.status_code == 200:
                return r
            last = f"HTTP {r.status_code}"
            time.sleep((30 if r.status_code == 429 else 3) * (i + 1))
        raise Fail(f"{url} -> {last}")


_SAL = re.compile(r"([A-Z]{3})?\s*([\d,]+(?:\.\d+)?)\s*(?:-\s*([\d,]+(?:\.\d+)?))?"
                  r"\s*(?:per\s+(\w+))?", re.I)


def dice_salary(s):
    m = _SAL.search(s or "")
    if not m or not m.group(2):
        return "", "", "", ""
    f = lambda v: round(float(v.replace(",", ""))) if v else ""  # noqa: E731
    per = (m.group(4) or "").lower()
    return (f(m.group(2)), f(m.group(3)), (m.group(1) or "").upper(),
            {"year": "Year", "hour": "Hour", "month": "Month"}.get(per, ""))


FLIGHT = re.compile(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)', re.S)


def dice_url(q, page):
    """The robots-ALLOWED search URL.

    dice.com/robots.txt has `Disallow: /jobs?q*` (and `/jobs/?q*`), which is
    longer than its `Allow: /jobs` and so wins for the /jobs?q=<term> form this
    used from 2026-09-30 to 2026-12-20.  The path form /jobs/q-<term>-jobs --
    the page's own canonical, e.g. /jobs/q-ai+engineer-jobs -- matches only
    `Allow: /jobs` (and the shorter `Disallow: /job`), so it is allowed, and it
    serves the same self.__next_f payload (pageCount, totalResults, data).
    """
    return (f"https://www.dice.com/jobs/q-{quote_plus(q)}-jobs?countryCode=US"
            f"&filters.postedDate=SEVEN&filters.workplaceTypes=Remote"
            f"&page={page}")


def dice_page(h, q, page):
    url = dice_url(q, page)
    t = h.get(url).text
    try:
        big = "".join(json.loads('"' + c + '"') for c in FLIGHT.findall(t))
    except json.JSONDecodeError as e:
        raise Fail(f"{url}: flight chunk not JSON: {e}") from e
    m = re.search(r'"pageCount":(\d+),"totalResults":(\d+)', big)
    if not m:
        raise Fail(f"{url}: no pageCount/totalResults (layout changed or "
                   f"blocked?) {len(t)}B")
    k = big.find('"data":[')
    data = []
    if k >= 0 and int(m.group(2)):
        data, _ = json.JSONDecoder().raw_decode(big, k + 7)
    return data, int(m.group(1)), int(m.group(2))


def do_dice(h, rows):
    n = 0
    for q in DICE_Q:
        page, pages, got = 1, 1, 0
        while page <= min(pages, 40):
            data, pages, total = dice_page(h, q, page)
            for j in data:
                gid = j.get("guid") or j.get("id")
                if not gid:
                    continue
                wt = j.get("workplaceTypes") or []
                rem = "Remote" in wt
                loc = (j.get("jobLocation") or {})
                lo, hi, cur, per = dice_salary(j.get("salary"))
                ctry = "United States" if loc.get("country") in (
                    "USA", "US", None) else loc.get("country")
                rows[("dice", gid)] = cc.row(
                    source="dice", source_type="staffing_board",
                    company=j.get("companyName"), title=j.get("title"),
                    employment_type=cc.classify_any(j.get("employmentType"),
                                                    j.get("title")),
                    work_mode="Remote" if rem else "/".join(wt),
                    remote=rem,
                    location=loc.get("displayName") or ("Remote" if rem
                                                        else ""),
                    city=loc.get("city") or "",
                    state=loc.get("region") or "", country=ctry,
                    salary_min=lo, salary_max=hi, salary_currency=cur,
                    salary_period=per,
                    posted=cc.ymd(iso=(j.get("postedDate") or "")[:19]),
                    apply_url=j.get("detailsPageUrl") or
                    f"https://www.dice.com/job-detail/{gid}",
                    job_id=gid, board="dice",
                    board_url="https://www.dice.com/jobs")
                got += 1
            if not data:
                break
            page += 1
        print(f"    dice {q!r}: {got} rows ({pages} pages, "
              f"{total} advertised)", flush=True)
        n += got
    return n


_ESC = re.compile(r"\\(x[0-9a-fA-F]{2}|u[0-9a-fA-F]{4}|.)", re.S)


def js_unescape(s):
    def f(m):
        g = m.group(1)
        if g[0] in "xu" and len(g) > 1:
            return chr(int(g[1:], 16))
        return {"n": "\n", "t": "\t", "r": "\r"}.get(g, g)
    return _ESC.sub(f, s)


RH_INIT = re.compile(r"initialResults = JSON\.parse\('(.*?)'\);", re.S)


def do_roberthalf(h, rows):
    n = skipped = 0
    for slug in RH_SLUGS:
        page = 1
        while page <= 20:
            url = (f"https://www.roberthalf.com/us/en/jobs/all/{slug}"
                   f"?postedwithin=PAST_WEEK&pagenumber={page}")
            m = RH_INIT.search(h.get(url).text)
            if not m:
                raise Fail(f"{url}: no rh_job_search.initialResults")
            d = json.loads(js_unescape(m.group(1))).get("data") or {}
            jobs = d.get("jobs") or []
            for j in jobs:
                jid = j.get("unique_job_number")
                if not jid or not RH_AI.search(" ".join(
                        str(j.get(k) or "") for k in
                        ("jobtitle", "functional_role"))):
                    skipped += 1
                    continue
                rem = (j.get("remote") or "").lower() == "yes"
                per = (j.get("payrate_period") or "").lower()
                rows[("roberthalf", jid)] = cc.row(
                    source="roberthalf", source_type="staffing_board",
                    company="Robert Half", title=j.get("jobtitle"),
                    employment_type=cc.classify_any(
                        {"temp": "Contract", "temp to perm":
                         "Contract to Hire", "perm": "Full-time"}.get(
                            (j.get("emptype") or "").lower(),
                            j.get("emptype")), j.get("jobtitle")),
                    work_mode="Remote" if rem else "", remote=rem,
                    location=", ".join(x for x in (
                        j.get("city"), j.get("stateprovince")) if x)
                    or ("Remote" if rem else ""),
                    city=j.get("city") or "",
                    state=j.get("stateprovince") or "",
                    country="United States",
                    salary_min=j.get("payrate_min") or "",
                    salary_max=j.get("payrate_max") or "",
                    salary_currency=j.get("salary_currency") or "USD",
                    salary_period={"hourly": "Hour", "yearly": "Year",
                                   "annual": "Year"}.get(per, ""),
                    posted=cc.ymd(iso=(j.get("date_posted") or "")[:19]),
                    apply_url=j.get("job_detail_url") or url,
                    job_id=jid, board="roberthalf",
                    board_url="https://www.roberthalf.com/us/en/jobs")
                n += 1
            if len(jobs) < 25:
                break
            page += 1
    print(f"    roberthalf: {n} AI rows over {len(RH_SLUGS)} slugs "
          f"({skipped} non-AI keyword hits dropped)", flush=True)
    return n


SOURCES = {"dice": do_dice, "roberthalf": do_roberthalf}


def main():
    only = [x for x in os.environ.get("STAFF_ONLY", "").split(",") if x]
    for name in only:
        if name not in SOURCES:
            raise SystemExit(f"unknown source {name!r}")
    st = cc.load_state(STATE)
    h = Http()
    new, failed = {}, []
    for name, fn in SOURCES.items():
        if only and name not in only:
            continue
        t0 = time.time()
        try:
            n = fn(h, new)
            st[name] = {"status": "ok", "rows": n, "day": TODAY,
                        "sec": round(time.time() - t0, 1)}
        except Exception as e:  # noqa: BLE001 — one dead source is not fatal
            msg = f"{type(e).__name__}: {e}"[:300]
            st[name] = {"status": "error", "rows": 0, "day": TODAY,
                        "error": msg, "sec": round(time.time() - t0, 1)}
            failed.append(name)
            print(f"  {name}: ERROR {msg}", flush=True)
        cc.save_state(STATE, st)
    n_new, n_kept, n_drop = cc.keep_window_merge(
        OUT, list(new.values()), keep_days=KEEP_DAYS, today=TODAY)
    print(f"DONE staffing_fetch: {n_new} fetched, {n_kept} old kept, "
          f"{n_drop} dropped (>{KEEP_DAYS}d) -> {OUT}"
          + (f" | FAILED: {', '.join(failed)}" if failed else ""), flush=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
