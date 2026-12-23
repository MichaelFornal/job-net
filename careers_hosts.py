#!/usr/bin/env python3
"""
careers_hosts.py — enumerate company-owned careers subdomains.

  python3 careers_hosts.py                     # corpus + common crawl
  python3 careers_hosts.py --corpus            # channel B only (fast, no download)
  python3 careers_hosts.py --cc                # channel A only
  python3 careers_hosts.py --cc --parts 1      # smoke test: one CC shard
  python3 careers_hosts.py --probe-releases    # is there a newer CC graph?

Writes careers_candidates.csv.  Candidates only ever GROW — the previous file
is read back and merged, the same contract slug_discover_boards.prev_slugs
enforces.  Nothing here probes the network for liveness; that is
careers_resolve.py's job.

CHANNEL A — COMMON CRAWL HOST VERTICES.  This is the one that matters, and it
is the only channel in this repo that can surface an employer no existing
source already handed us.  Every enterprise ATS family here (Workday, Oracle,
iCIMS, Taleo, Eightfold) gets its tenant list solely from ats_mine_tenants.py
mining the finished master — a closed loop.

Common Crawl publishes a host-level vertex list: every hostname it has seen,
one per line, written TLD-FIRST.

    0\taaa.1111
    ...
    <id>\tcom.netflix.jobs          <- jobs.netflix.com

so the careers label is the LAST label, and a `grep '\\.jobs$'` over the whole
file is a global sweep.  Measured 2026-08-25 on cc-main-2026-may-jun-jul:
48 shards, 1.87 GB gzipped; one shard (3.46M hosts, the com.bow..com.cat
slice) held 1,337 careers-style hosts — .careers 418, .jobs 326, .join 271,
.apply 124, .career 71 — which extrapolates to ~50-100k on the open web.

A VERTEX IS NOT A CRAWLED PAGE.  The host graph lists hosts seen as link
targets, including ones never fetched and long dead.  Expect a large dead
fraction and treat careers_resolve.py's probe, not this listing, as truth.

CHANNEL B — THE CORPUS.  Mine apply_url/job_url out of all_jobs_master.csv for
the same NAMEY hosts.  Measured: 2,922 hosts / 422,062 rows = 10% of the
corpus.  Cheap, and it carries the row counts and modal source that the
aggregator gate needs.  But it is inside the closed loop by construction.

CHANNEL C — WAYBACK CDX.  Wired but OFF by default.  It sweeps per-apex, so it
only helps once you already know which apexes are worth sweeping; channels A
and B are what tell you that.
"""
import argparse
import csv
import gzip
import io
import os
import sys
import time
from collections import Counter, defaultdict
from datetime import date

import requests

import careers_common as cx

BASE = os.path.dirname(os.path.abspath(__file__))
MASTER = os.environ.get("CAREERS_MASTER",
                        os.path.join(BASE, "all_jobs_master.csv"))
CAND_CSV = os.path.join(BASE, "careers_candidates.csv")
CC_STATE = os.path.join(BASE, "careers_cc_state.json")

# Verified live 2026-08-25.  There is NO machine-readable listing of graph
# releases (data.commoncrawl.org serves an HTML browser, and the S3 bucket
# refuses anonymous ListObjects), so this is a constant that a human bumps
# after running --probe-releases.  Guessing it silently would be worse: a
# wrong name is a 404 that reads exactly like an outage.
DEFAULT_RELEASE = os.environ.get("CAREERS_CC_RELEASE",
                                 "cc-main-2026-may-jun-jul")
CC_BASE = "https://data.commoncrawl.org"
CC_PATHS = (CC_BASE + "/projects/hyperlinkgraph/%(r)s/host/"
                      "%(r)s-host-vertices.paths.gz")

CAND_COLS = ["host", "board_id", "apex", "channel", "rows", "modal_source",
             "employers", "top_employers", "example_url", "first_seen"]


# ---------------------------------------------------------------------------
# channel A — Common Crawl host vertices
# ---------------------------------------------------------------------------
def unreverse(rev):
    """'com.netflix.jobs' -> 'jobs.netflix.com'."""
    return ".".join(reversed(rev.split(".")))


def cc_part_paths(release, sess):
    r = sess.get(CC_PATHS % {"r": release}, timeout=90)
    if r.status_code != 200:
        raise SystemExit(
            "no host-vertices manifest for release %r (HTTP %d).\n"
            "Run --probe-releases to find a live one, then pass --release."
            % (release, r.status_code))
    body = gzip.decompress(r.content).decode("utf-8", "replace")
    return [ln.strip() for ln in body.split("\n") if ln.strip()]


def cc_scan_part(path, sess, timeout=600):
    """Stream one gzipped vertices shard, yielding careers hosts.

    Streamed and filtered on the fly: a shard is ~26-220 MB gzipped and ~3.5M
    lines, and only ~1.3k of them survive, so there is no reason to land it on
    disk.  decode_content=False because the FILE is gzip — the transfer is not
    gzip-encoded, and letting urllib3 "helpfully" decode would corrupt it.
    """
    url = "%s/%s" % (CC_BASE, path)
    with sess.get(url, stream=True, timeout=timeout) as r:
        r.raise_for_status()
        r.raw.decode_content = False
        seen = kept = 0
        with gzip.GzipFile(fileobj=r.raw) as gz:
            for raw in io.TextIOWrapper(gz, encoding="utf-8", errors="replace"):
                seen += 1
                tab = raw.rfind("\t")
                if tab < 0:
                    continue
                rev = raw[tab + 1:].strip()
                if not rev:
                    continue
                # The careers label is the LAST label in TLD-first order.
                dot = rev.rfind(".")
                if dot < 0:
                    continue
                if not cx.NAMEY.search(rev[dot + 1:]):
                    continue
                host = unreverse(rev)
                if not cx.is_careers_host(host):
                    continue
                kept += 1
                yield host
    cc_scan_part.last = (seen, kept)


def channel_cc(release, max_parts=0, sess=None):
    """{host: 'cc'} for every careers host in the graph.  Resumable per shard."""
    own = sess is None
    s = sess or requests.Session()
    s.headers.update({"User-Agent": cx.UA})
    try:
        st = cx.load_state(CC_STATE)
        rel_st = st.setdefault(release, {})
        done = set(rel_st.get("parts_done") or [])
        hosts = set(rel_st.get("hosts") or [])

        parts = cc_part_paths(release, s)
        todo = [p for p in parts if p not in done]
        if max_parts:
            todo = todo[:max_parts]
        print("cc %s: %d shards, %d done, %d this run"
              % (release, len(parts), len(done), len(todo)), flush=True)

        for n, p in enumerate(todo, 1):
            t0 = time.time()
            try:
                found = set(cc_scan_part(p, s))
            except (requests.RequestException, OSError, EOFError) as e:
                # Transient: the shard stays PENDING and is retried next run.
                print("  [%d/%d] %s -- %s (will retry)"
                      % (n, len(todo), p.rsplit("/", 1)[-1][:28], e), flush=True)
                continue
            seen, kept = getattr(cc_scan_part, "last", (0, 0))
            hosts |= found
            done.add(p)
            rel_st["parts_done"] = sorted(done)
            rel_st["hosts"] = sorted(hosts)
            cx.save_state(CC_STATE, st)
            print("  [%d/%d] %s  %s hosts -> %d careers (%d total) %.0fs"
                  % (n, len(todo), p.rsplit("/", 1)[-1][:28], f"{seen:,}",
                     len(found), len(hosts), time.time() - t0), flush=True)
        return hosts
    finally:
        if own:
            s.close()


_MONTHS = ["jan", "feb", "mar", "apr", "may", "jun",
           "jul", "aug", "sep", "oct", "nov", "dec"]


def probe_releases(sess=None):
    """Print every live graph release, newest first.

    Names look like cc-main-2026-may-jun-jul, but the month triple is NOT
    strictly consecutive (cc-main-2024-feb-apr-may, cc-main-2025-feb-mar-apr
    both exist), so this walks 3-of-4-month windows rather than guessing.
    """
    own = sess is None
    s = sess or requests.Session()
    s.headers.update({"User-Agent": cx.UA})
    live = []
    try:
        year = date.today().year
        for y in (year, year - 1):
            cands = []
            for i in range(12):
                win = [_MONTHS[(i + k) % 12] for k in range(4)]
                for drop in range(4):
                    trip = [m for j, m in enumerate(win) if j != drop]
                    cands.append("cc-main-%d-%s" % (y, "-".join(trip)))
            for rel in sorted(set(cands)):
                u = CC_PATHS % {"r": rel}
                try:
                    if s.head(u, timeout=20).status_code == 200:
                        live.append(rel)
                        print("  LIVE  %s" % rel, flush=True)
                except requests.RequestException:
                    pass
        if not live:
            print("  no releases found (network?)")
        return live
    finally:
        if own:
            s.close()


# ---------------------------------------------------------------------------
# channel B — the corpus
# ---------------------------------------------------------------------------
def channel_corpus(master=MASTER):
    """{host: {rows, modal_source}} for careers hosts in all_jobs_master.csv."""
    if not os.path.exists(master):
        print("corpus: no master at %s — skipped" % master)
        return {}
    csv.field_size_limit(10 ** 7)
    rows = Counter()
    srcs = defaultdict(Counter)
    emps = defaultdict(Counter)
    example = {}
    n = 0
    with open(master, newline="", encoding="utf-8", errors="replace") as f:
        rd = csv.reader(f)
        head = next(rd)
        idx = {c: i for i, c in enumerate(head)}
        ia = idx.get("apply_url", -1)
        ij = idx.get("job_url", -1)
        isrc = idx.get("source", -1)
        icom = idx.get("company", -1)
        for row in rd:
            n += 1
            if n % 500000 == 0:
                print("  mined %s rows, %d careers hosts"
                      % (f"{n:,}", len(rows)), flush=True)
            src = row[isrc] if 0 <= isrc < len(row) else ""
            com = row[icom].strip()[:80] if 0 <= icom < len(row) else ""
            # apply_url FIRST, job_url only as fallback.  Counting both
            # double-counts the same posting -- the rule host_census.py
            # already follows.
            for i in (ia, ij):
                if not (0 <= i < len(row)):
                    continue
                h, _ = cx.host_of(row[i])
                if not h:
                    continue
                if cx.is_careers_host(h):
                    rows[h] += 1
                    if src:
                        srcs[h][src] += 1
                    # How many DIFFERENT employers a single host serves is the
                    # cheapest aggregator tell there is, and unlike the page
                    # markers it needs no fetch.  Measured: web3.career 250
                    # employers, careers.kula.ai 57, recruit.hirebridge.com 18
                    # -- all multi-employer platforms with no "post a job"
                    # furniture on the page.  A real employer board sits at 1-10
                    # (subsidiaries and aggregator mislabelling).
                    if com and len(emps[h]) < 500:
                        emps[h][com.lower()] += 1
                    # One real apply url per host.  This is the single best
                    # fingerprint available and it costs nothing: the POSTING
                    # url shape names the platform even when the board's root
                    # page does not.  Measured -- careers.axa.com's root page
                    # carries no Phenom marker at all, but its apply urls are
                    # /jobs/{id}?lang=..&previousLocale=.., which is Phenom
                    # unmistakably.
                    if h not in example:
                        example[h] = row[i][:300]
                break
    print("  mined %s rows total -> %d careers hosts" % (f"{n:,}", len(rows)))
    return {h: {"rows": c,
                "modal_source": (srcs[h].most_common(1)[0][0]
                                 if srcs[h] else ""),
                "employers": len(emps[h]),
                "top_employers": "|".join(
                    e for e, _ in emps[h].most_common(4)),
                "example_url": example.get(h, "")}
            for h, c in rows.items()}


# ---------------------------------------------------------------------------
# merge + write
# ---------------------------------------------------------------------------
def load_prev():
    if not os.path.exists(CAND_CSV):
        return {}
    out = {}
    with open(CAND_CSV, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            h = (r.get("host") or "").strip().lower()
            if h:
                out[h] = r
    return out


def write_candidates(cands):
    tmp = CAND_CSV + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CAND_COLS, extrasaction="ignore")
        w.writeheader()
        for h in sorted(cands):
            w.writerow(cands[h])
    os.replace(tmp, CAND_CSV)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--corpus", action="store_true")
    ap.add_argument("--cc", action="store_true")
    ap.add_argument("--cdx", action="store_true",
                    help="Wayback per-apex sweep (off by default)")
    ap.add_argument("--parts", type=int, default=0,
                    help="cap Common Crawl shards this run (0 = all)")
    ap.add_argument("--release", default=DEFAULT_RELEASE)
    ap.add_argument("--probe-releases", action="store_true")
    ap.add_argument("--master", default=MASTER)
    a = ap.parse_args()

    if a.probe_releases:
        probe_releases()
        return 0

    if not (a.corpus or a.cc or a.cdx):
        a.corpus = a.cc = True

    today = date.today().isoformat()
    cands = load_prev()
    print("previous candidates: %d" % len(cands), flush=True)
    before = len(cands)

    def admit(host, channel, rows=0, modal="", employers=0, top_emp="",
              example=""):
        h = host.strip().lower()
        rec = cands.get(h)
        if rec is None:
            rec = {"host": h, "board_id": cx.board_id(h),
                   "apex": cx.apex_of(h), "channel": channel,
                   "rows": rows, "modal_source": modal,
                   "employers": employers, "top_employers": top_emp,
                   "example_url": example, "first_seen": today}
            cands[h] = rec
            return
        # Grow-only: never downgrade a field a previous run established.
        chans = set((rec.get("channel") or "").split("+")) - {""}
        chans.add(channel)
        rec["channel"] = "+".join(sorted(chans))
        if rows:
            rec["rows"] = rows
        if modal and not rec.get("modal_source"):
            rec["modal_source"] = modal
        if employers:
            rec["employers"] = employers
        if top_emp:
            rec["top_employers"] = top_emp
        if example and not rec.get("example_url"):
            rec["example_url"] = example

    if a.corpus:
        print("\n-- channel B: corpus --", flush=True)
        for h, d in channel_corpus(a.master).items():
            admit(h, "corpus", d["rows"], d["modal_source"],
                  d["employers"], d["top_employers"], d["example_url"])
        write_candidates(cands)
        print("  candidates now %d" % len(cands), flush=True)

    if a.cc:
        print("\n-- channel A: common crawl --", flush=True)
        for h in channel_cc(a.release, a.parts):
            admit(h, "cc")
        write_candidates(cands)
        print("  candidates now %d" % len(cands), flush=True)

    if a.cdx:
        print("\n-- channel C: wayback cdx -- not enabled in this build",
              flush=True)

    write_candidates(cands)
    by_chan = Counter(c["channel"] for c in cands.values())
    print("\ncareers_candidates.csv: %d hosts (+%d this run)"
          % (len(cands), len(cands) - before))
    for k, v in by_chan.most_common():
        print("  %-12s %d" % (k, v))
    return 0


if __name__ == "__main__":
    sys.exit(main())
