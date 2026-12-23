#!/usr/bin/env python3
"""bigtech_fetch.py -- Amazon and Apple careers: every US state plus a virtual pass.

  BIGTECH_BUDGET_MIN=30 python3 bigtech_fetch.py [--out contract_norm/bigtech.jsonl]
                                                 [--only amazon|apple] [--limit-pages N]

Amazon: GET www.amazon.jobs/en/search.json?normalized_country_code[]=USA
  &normalized_state_name[]=<State>&result_limit=100&offset=N&sort=recent, one
  slice per state (hits stop at 10,000), plus a "virtual" slice
  (normalized_country_code[]=USA&base_query=virtual, ~308 hits) that catches the
  nationwide "US, Virtual" jobs (no state, never in a state slice).  Facet filters
  (normalized_location[], location[]) do not work for virtual.  Remote is flagged from
  locations[].type (VIRTUAL/REMOTE) or a location/city of "Virtual".  Spacing 1.0 s.
Apple: GET jobs.apple.com/en-us/search?location=united-states-USA&page=N, jobs read
  from the embedded __staticRouterHydrationData (20 a page).  Search pages only,
  never detail pages.  Spacing 4.0 s.  Apple publishes no robots.txt (301 -> 404),
  so only the search route is fetched.
robots.txt is read first; an employer whose search path is disallowed or whose
robots cannot be read fetches nothing (rc 1).  Microsoft is piped through eightfold;
Google and Meta are robots-excluded and are not here.

Budget BIGTECH_BUDGET_MIN (default 30) splits 60/40 Amazon/Apple.  State
{"<emp>:<slice>": {next_page, last_attempt, done}} sits beside the output; a walk the
budget cuts resumes at its cursor (restarting at page 1 when the last attempt is
over a day old); slices rotate least-recently-attempted first.  Rows merge with a
14-day keep window.  Exit 1 when a host refused 3x, a page was skipped, or robots
blocked/failed; 0 on a clean or budget stop.
"""
import argparse
import html as htmlmod
import json
import os
import re
import sys
import time
from datetime import date, datetime, timezone

import requests

import contract_common as cc

BASE = os.path.dirname(os.path.abspath(__file__))
AMAZON = "https://www.amazon.jobs"
AMAZON_SEARCH = "/en/search.json"
APPLE = "https://jobs.apple.com"
APPLE_SEARCH = "/en-us/search"
SPACING = {"amazon": 1.0, "apple": 4.0}
SHARE = {"amazon": 0.6, "apple": 0.4}
PAGE_SIZE = {"amazon": 100, "apple": 20}
AMAZON_HIT_CAP = 10000
APPLE_MAX_PAGES = 400
BACKOFF0 = 30
KEEP_DAYS = 14
FLUSH_EVERY = 10

STATES = ["Alabama", "Alaska", "Arizona", "Arkansas", "California", "Colorado", "Connecticut",
          "Delaware", "Florida", "Georgia", "Hawaii", "Idaho", "Illinois", "Indiana", "Iowa",
          "Kansas", "Kentucky", "Louisiana", "Maine", "Maryland", "Massachusetts", "Michigan",
          "Minnesota", "Mississippi", "Missouri", "Montana", "Nebraska", "Nevada",
          "New Hampshire", "New Jersey", "New Mexico", "New York", "North Carolina",
          "North Dakota", "Ohio", "Oklahoma", "Oregon", "Pennsylvania", "Rhode Island",
          "South Carolina", "South Dakota", "Tennessee", "Texas", "Utah", "Vermont",
          "Virginia", "Washington", "West Virginia", "Wisconsin", "Wyoming",
          "District of Columbia", "Puerto Rico"]
VIRTUAL = "virtual"
SLICES = {"amazon": STATES + [VIRTUAL], "apple": ["us"]}

# Apple's search rows carry a city name but no state; the common campus/store cities.
APPLE_CITY_STATE = {
    "cupertino": "CA", "sunnyvale": "CA", "santa clara": "CA", "san diego": "CA", "san jose": "CA",
    "culver city": "CA", "los angeles": "CA", "san francisco": "CA", "irvine": "CA", "milpitas": "CA",
    "mountain view": "CA", "palo alto": "CA", "campbell": "CA", "sacramento": "CA",
    "austin": "TX", "dallas": "TX", "houston": "TX", "seattle": "WA", "bellevue": "WA",
    "new york": "NY", "brooklyn": "NY", "boston": "MA", "cambridge": "MA", "chicago": "IL",
    "atlanta": "GA", "miami": "FL", "orlando": "FL", "denver": "CO", "boulder": "CO",
    "washington": "DC", "arlington": "VA", "reston": "VA", "portland": "OR", "phoenix": "AZ",
    "mesa": "AZ", "maiden": "NC", "raleigh": "NC", "durham": "NC", "las vegas": "NV",
    "salt lake city": "UT", "minneapolis": "MN", "pittsburgh": "PA", "philadelphia": "PA",
    "nashville": "TN", "detroit": "MI", "columbus": "OH", "honolulu": "HI", "newark": "NJ",
}


class Stop(Exception):
    """Budget spent or host gave up: stop this employer cleanly."""


# ---- robots ----------------------------------------------------------------
def robots_ok(text, path):
    """True when path may be fetched by User-agent *.  An empty/missing robots.txt allows.
    Delegates to cc.robots_checker (longest match, '*' / '$' wildcards, grouped
    User-agent lines -- the grouping rule was ported there from here, 2026-11-18)."""
    return cc.robots_checker(text or "")(path)


# ---- parse -----------------------------------------------------------------
_COUNTRY = {"USA": "United States", "US": "United States"}


def _amazon_date(s):
    try:
        return datetime.strptime(str(s).strip(), "%B %d, %Y").strftime("%Y-%m-%d")
    except (ValueError, TypeError):
        return ""


def _virtual_job(j):
    loc = str(j.get("location") or "").strip().lower()
    if loc.endswith(", virtual") or str(j.get("city") or "").lower().startswith("virtual"):
        return True
    for raw in j.get("locations") or []:
        try:
            t = (json.loads(raw) if isinstance(raw, str) else raw).get("type") or ""
        except (ValueError, AttributeError):
            continue
        if str(t).upper() in ("VIRTUAL", "REMOTE"):
            return True
    return False


def _amazon_location(j, virt):
    """Every location of the job, "; "-joined: the primary first (location for a virtual
    job, else normalized_location), then each locations[] entry (a JSON string) not
    already named -- a multi-site posting lists every site, not just the first."""
    first = (j.get("location") if virt else j.get("normalized_location")) or j.get("location") or ""
    out = [first] if first else []
    for raw in j.get("locations") or []:
        try:
            x = json.loads(raw) if isinstance(raw, str) else raw
        except ValueError:
            continue
        if not isinstance(x, dict):
            continue
        vx = str(x.get("type") or "").upper() in ("VIRTUAL", "REMOTE")
        name = str((x.get("location") if vx else x.get("normalizedLocation")) or x.get("location") or "").strip()
        if name and name not in out:
            out.append(name)
    return "; ".join(out)


def parse_amazon(d):
    """Pure.  Rows for one search.json page."""
    rows = []
    for j in (d or {}).get("jobs") or []:
        jid = j.get("id_icims") or j.get("id")
        if not jid:
            continue
        url = j.get("url_next_step") or ""
        path = j.get("job_path") or ""
        job_url = AMAZON + path if path.startswith("/") else ""
        if not url.startswith("https://"):
            url = job_url
        cc_ = (j.get("country_code") or "").strip()
        country = _COUNTRY.get(cc_.upper(), cc_)
        state = (j.get("state") or "").strip() if country == "United States" else ""
        virt = _virtual_job(j)
        loc = _amazon_location(j, virt)
        r = cc.safe_row(cc.row(
            source="amazon", source_type="ats", job_id=str(jid), title=j.get("title") or "",
            company=j.get("company_name") or "Amazon", city=j.get("city") or "", state=state,
            country=country, location=loc, posted=_amazon_date(j.get("posted_date")),
            apply_url=url, job_url=job_url or url, board="amazon",
            remote=virt))
        if r:
            rows.append(r)
    return rows


_HYDRATE = re.compile(r'__staticRouterHydrationData\s*=\s*JSON\.parse\("((?:[^"\\]|\\.)*)"\)')


def _apple_search(src):
    """The loaderData.search dict from an Apple search page / hydration dict, or {}."""
    try:
        if isinstance(src, dict):
            d = src
        elif isinstance(src, str) and src.lstrip()[:1] == "{":
            d = json.loads(src)
        elif isinstance(src, str):
            m = _HYDRATE.search(src)
            if not m:
                return {}
            d = json.loads(json.loads('"' + m.group(1) + '"'))
        else:
            return {}
        s = d["loaderData"]["search"]
        return s if isinstance(s, dict) else {}
    except (ValueError, KeyError, TypeError):
        return {}


def apple_total(src):
    try:
        return int(_apple_search(src).get("totalRecords") or 0)
    except (TypeError, ValueError):
        return 0


def _apple_date(j):
    g = str(j.get("postDateInGMT") or "")[:10]
    if re.match(r"^\d{4}-\d\d-\d\d$", g):
        return g
    try:
        return datetime.strptime(str(j.get("postingDate") or "").strip(), "%b %d, %Y").strftime("%Y-%m-%d")
    except ValueError:
        return ""


def parse_apple(src):
    """Pure.  Rows for one Apple search page (html, JSON text, or hydration dict)."""
    rows = []
    for j in _apple_search(src).get("searchResults") or []:
        pid = j.get("positionId") or j.get("id")
        if not pid:
            continue
        locs = j.get("locations") or []
        loc0 = locs[0] if locs else {}
        name = (loc0.get("name") or "").strip()
        city = name if name and name != "United States" and (loc0.get("level") or 5) > 1 else ""
        state = APPLE_CITY_STATE.get(city.lower(), "")
        slug = j.get("transformedPostingTitle") or ""
        url = "%s/en-us/details/%s%s" % (APPLE, pid, "/" + slug if slug else "")
        r = cc.safe_row(cc.row(
            source="apple", source_type="ats", job_id=str(pid), title=htmlmod.unescape(j.get("postingTitle") or ""),
            company="Apple", city=city, state=state, country="United States",
            location=", ".join(x for x in (city, state) if x) or "United States",
            posted=_apple_date(j), apply_url=url, job_url=url, board="apple",
            remote=bool(j.get("homeOffice"))))
        if r:
            rows.append(r)
    return rows


# ---- cursor / rotation / walk ---------------------------------------------
def _age_days(last, today):
    try:
        return (date.fromisoformat(today) - date.fromisoformat(last[:10])).days
    except (ValueError, TypeError):
        return 99


def next_page_for(entry, today):
    """Resume page: 1 when unknown, finished, or last attempted over a day ago."""
    if not isinstance(entry, dict) or entry.get("done"):
        return 1
    if _age_days(entry.get("last_attempt") or "", today) > 1:
        return 1
    return max(1, int(entry.get("next_page") or 1))


def order_slices(slices, state):
    """Least-recently-attempted first (never attempted first), stable by list order."""
    def att(s):
        v = (state or {}).get(s)
        return v.get("last_attempt", "") if isinstance(v, dict) else ""
    return sorted(slices, key=lambda s: (att(s), slices.index(s)))


def walk_slice(emp, slice_, fetch, entry, today=None, limit_pages=None, page_size=None, info=None):
    """Page one slice.  Returns (rows, cursor, completed, n_skipped).  cursor is a
    resume point when cut short by the budget or limit_pages (else None).
    info, when given, receives {"capped": hits} for an Amazon slice whose hits exceed
    the 10,000 search cap (the tail past it cannot be fetched) and is logged."""
    today = today or datetime.now(timezone.utc).date().isoformat()
    size = page_size or PAGE_SIZE[emp]
    page = next_page_for(entry, today)
    out, seen = [], set()
    walked = skipped = run_skip = 0
    cut = incomplete = False
    while True:
        if limit_pages is not None and walked >= limit_pages:
            cut = True
            break
        try:
            payload = fetch(slice_, page)
        except Stop:
            cut = True
            break
        walked += 1
        if payload is None:
            skipped += 1
            run_skip += 1
            if run_skip >= 3:
                print("  bigtech: %s:%s ends incomplete: 3 consecutive skipped pages" % (emp, slice_), flush=True)
                incomplete = True
                break
            page += 1
            continue
        run_skip = 0
        if emp == "amazon":
            rows, hits = parse_amazon(payload), int((payload or {}).get("hits") or 0)
            total = min(hits, AMAZON_HIT_CAP)
            if hits > AMAZON_HIT_CAP and info is not None:
                info["capped"] = hits
        else:
            rows, total = parse_apple(payload), apple_total(payload)
        if not rows:
            if emp == "amazon" and hits > 0:
                print("  bigtech: amazon:%s empty page at offset %d with hits=%d" % (slice_, (page - 1) * size, hits), flush=True)
            break
        out.extend(r for r in rows if r["job_id"] not in seen and not seen.add(r["job_id"]))
        if page * size >= total or (emp == "apple" and page >= APPLE_MAX_PAGES):
            break
        page += 1
    if cut:
        return out, {"next_page": page, "last_attempt": today}, False, skipped
    if incomplete or skipped:
        return out, None, False, skipped
    if info and info.get("capped"):
        print("  bigtech: amazon:%s hits=%d exceeds %d cap; tail not fetched" % (slice_, info["capped"], AMAZON_HIT_CAP), flush=True)
    return out, None, True, 0


# ---- client ----------------------------------------------------------------
class Client:
    def __init__(self, emp, deadline, sess=None, sleep=time.sleep):
        self.emp = emp
        self.s = sess or cc.session()
        if emp == "apple":
            self.s.headers.update({"Accept": "text/html,application/xhtml+xml"})
        self.deadline = deadline
        self.sleep = sleep
        self.last = 0.0
        self.refusals = 0
        self.requests = 0
        self.gave_up = False

    def _refuse(self):
        self.refusals += 1
        if self.refusals >= 3:
            self.gave_up = True
            raise Stop("host refused 3x")
        self.sleep(BACKOFF0 * 2 ** (self.refusals - 1))

    def _get(self, url, params=None, want_json=False, robots=False):
        """Parsed JSON / body text; None for a skipped page; refusals back off and retry."""
        nerr = n5 = 0
        while True:
            if time.time() >= self.deadline:
                raise Stop("budget")
            gap = SPACING[self.emp] - (time.time() - self.last)
            if gap > 0:
                self.sleep(gap)
            self.last = time.time()
            self.requests += 1
            try:
                r = self.s.get(url, params=params, timeout=40)
            except requests.RequestException:
                nerr += 1
                if nerr > 2:
                    return None
                self.sleep(2 * nerr)
                continue
            st = r.status_code
            body = r.text
            if st in (403, 429, 503) or (st != 200 and cc.is_challenge(st, body)):
                self._refuse()
                continue
            if st == 200:
                if want_json:
                    try:
                        d = r.json()
                    except ValueError:
                        if cc.is_challenge(st, body):
                            self._refuse()
                            continue
                        return None
                    self.refusals = 0
                    return d
                if cc.is_challenge(st, body):
                    self._refuse()
                    continue
                self.refusals = 0
                return body
            if st == 404 and robots:
                self.refusals = 0
                return ""
            n5 += 1
            if n5 > 2:
                return None
            self.sleep(2 * n5)

    def fetch(self, slice_, page):
        if self.emp == "amazon":
            p = {"result_limit": PAGE_SIZE["amazon"], "offset": (page - 1) * PAGE_SIZE["amazon"], "sort": "recent"}
            p["normalized_country_code[]"] = "USA"
            if slice_ == VIRTUAL:
                p["base_query"] = "virtual"
            else:
                p["normalized_state_name[]"] = slice_
            return self._get(AMAZON + AMAZON_SEARCH, p, want_json=True)
        return self._get(APPLE + APPLE_SEARCH, {"location": "united-states-USA", "page": page})

    def robots(self):
        """robots.txt text; "" when the host publishes none (404); None when unreadable."""
        return self._get((AMAZON if self.emp == "amazon" else APPLE) + "/robots.txt", robots=True)


# ---- main ------------------------------------------------------------------
def main(argv=None, clients=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join(BASE, "contract_norm", "bigtech.jsonl"))
    ap.add_argument("--only", choices=["amazon", "apple"], default=None)
    ap.add_argument("--limit-pages", type=int, default=None)
    a = ap.parse_args(argv)
    budget = float(os.environ.get("BIGTECH_BUDGET_MIN", "30")) * 60
    t0 = time.time()
    out_dir = os.path.dirname(os.path.abspath(a.out))
    os.makedirs(out_dir, exist_ok=True)
    st_path = os.path.join(out_dir, "bigtech_state.json")
    st = cc.load_state(st_path)
    tot = {"new": 0, "kept": 0, "drop": 0, "done": 0, "req": 0, "skipped": 0}
    rc, notes, capped = 0, [], []

    for emp in ("amazon", "apple"):
        if a.only and a.only != emp:
            continue
        cl = (clients or {}).get(emp) or Client(emp, time.time() + budget * SHARE[emp])
        try:
            robots_txt = cl.robots()
        except Stop:
            robots_txt = None
        search_path = AMAZON_SEARCH if emp == "amazon" else APPLE_SEARCH
        if robots_txt is None:
            print("  bigtech: %s robots.txt unreadable; fetching nothing" % emp, flush=True)
            rc = 1
            notes.append("%s robots unreadable" % emp)
            continue
        if not robots_ok(robots_txt, search_path):
            print("  bigtech: %s disallowed by robots.txt; fetching nothing" % emp, flush=True)
            rc = 1
            notes.append("%s robots-disallowed" % emp)
            continue
        pending, since, skipped_total = [], 0, 0

        def flush():
            nonlocal pending
            n, k, dr = cc.keep_window_merge(a.out, pending, keep_days=KEEP_DAYS)
            tot["new"] += n
            tot["kept"] = k      # the last merge's figure: the final flush of the last employer
            tot["drop"] += dr
            pending = []
            cc.save_state(st_path, st)

        keys = {s: "%s:%s" % (emp, s) for s in SLICES[emp]}
        for sl in order_slices(SLICES[emp], {s: st.get(k) for s, k in keys.items()}):
            if time.time() >= cl.deadline or cl.gave_up:
                break
            k = keys[sl]
            info = {}
            rows, cur, completed, skipped = walk_slice(emp, sl, cl.fetch, st.get(k), limit_pages=a.limit_pages, info=info)
            if info.get("capped"):
                capped.append("%s=%d" % (sl, info["capped"]))
            pending.extend(rows)
            skipped_total += skipped
            today = datetime.now(timezone.utc).date().isoformat()
            if cur:
                st[k] = cur
            elif completed:
                st[k] = {"next_page": 1, "last_attempt": today, "done": True}
                if info.get("capped"):
                    st[k]["capped"] = info["capped"]
                tot["done"] += 1
            else:
                st[k] = {"next_page": 1, "last_attempt": today}
            print("  %-28s rows=%-5d %s%s" % (k, len(rows), "done" if completed else "partial",
                                              " skipped=%d" % skipped if skipped else ""), flush=True)
            since += 1
            if since >= FLUSH_EVERY:
                flush()
                since = 0
        flush()
        tot["req"] += cl.requests
        tot["skipped"] += skipped_total
        if cl.gave_up:
            rc = 1
            notes.append("%s refused 3x (gave up)" % emp)
        elif skipped_total:
            rc = 1
            notes.append("%s %d page(s) skipped" % (emp, skipped_total))
        elif time.time() >= cl.deadline:
            notes.append("%s budget stop" % emp)
    if capped:
        notes.append("capped slices (rc unaffected): " + ", ".join(capped))
    print("bigtech: %d rows this run, %d older kept, %d dropped; %d slices complete, %d requests, %.0fs; %s (rc=%d)"
          % (tot["new"], tot["kept"], tot["drop"], tot["done"], tot["req"], time.time() - t0,
             "; ".join(notes) or "clean", rc))
    return rc


if __name__ == "__main__":
    sys.exit(main())
