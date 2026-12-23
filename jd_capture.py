#!/usr/bin/env python3
"""jd_capture.py — keep the job description text the fetchers already receive.

THE POINT.  greenhouse_fetch_jobs.py, lever_fetch_jobs.py and ashby_fetch_jobs.py
each define a STRIP tuple and pop the description off every job before writing.
The strip runs AFTER the response is parsed, on endpoints already being called:

    boards-api.greenhouse.io/v1/boards/{token}/jobs?content=true
    api.lever.co/v0/postings/{slug}
    api.ashbyhq.com/posting-api/job-board/{slug}

The text is on the wire and thrown away.  Keeping it costs ZERO additional HTTP
requests, and it is the single largest capability gain available to this repo:
no description text exists anywhere in the corpus today, so every angle that needs
it -- geo-restricted remote clauses, work-authorisation gates, days-in-office
cadence, clearance active-vs-obtainable, industry-domain mandates, years-of-
experience against rung -- is currently unbuildable rather than merely unbuilt.

OFF BY DEFAULT.  Set JB_CAPTURE_JD=1 to enable.  The nightly chain is unchanged
unless someone opts in, because this is a fetcher change and fetchers are where
this repo's expensive mistakes have historically lived.

DISK.  Text is zlib-compressed per row.  Greenhouse `content` alone averages ~18 KB
of HTML; 212k jobs uncompressed would be ~3.8 GB, which is why nothing here stores
raw.  Compressed it lands in the hundreds of MB.  Set JB_JD_DB to relocate it.

WHAT IS STORED AND WHAT IS NOT.  Raw text as the API returned it, un-de-boilerplated
on purpose: dropping EEO and accommodation language is a per-EMPLOYER decision (drop
sentences appearing on >30% of that employer's reqs) and it cannot be made one row
at a time at fetch time.  Consumers de-boilerplate; this module preserves.

Greenhouse `metadata` rides along in the same row.  It is non-null on ~53% of
greenhouse records and carries structured clearance / citizenship / sponsorship
answers that all_jobs_build's loader discards -- including explicit
"Clearance Level: None", which is the useful half and the half nobody keeps.
"""

import html
import json
import os
import re
import sqlite3
import threading
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get("JB_JD_DB", os.path.join(HERE, "jd_text.db"))

DDL = """
CREATE TABLE IF NOT EXISTS jd (
  key        TEXT PRIMARY KEY,   -- source:board:job_id, the fetcher's own identity
  source     TEXT,
  board      TEXT,
  job_id     TEXT,
  url        TEXT,
  jd_z       BLOB,               -- zlib(utf-8 text)
  n_chars    INTEGER,
  meta_json  TEXT,
  fetched_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_jd_board ON jd(source, board);
"""

_lock = threading.Lock()
_con = [None]
_buf = []
_BUF_MAX = 200


def enabled():
    return os.environ.get("JB_CAPTURE_JD", "") not in ("", "0", "no", "false")


def _con_get():
    if _con[0] is None:
        c = sqlite3.connect(DB, check_same_thread=False)
        c.executescript(DDL)
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA synchronous=OFF")
        _con[0] = c
    return _con[0]


def capture(source, board, job_id, url, texts, meta=None):
    """Buffer one posting's text.  Safe to call when disabled (returns at once).

    `texts` is an iterable of strings -- pass every description-ish field the
    payload carried and let the consumer decide which half it wants.  Called from
    fetcher worker THREADS, so the buffer is lock-guarded; the flush is batched
    because a commit per posting would dominate the fetch it is riding along with.
    """
    if not enabled():
        return
    body = "\n\n".join(t for t in texts if t and isinstance(t, str)).strip()
    if not body:
        return
    row = (f"{source}:{board}:{job_id}", source, str(board), str(job_id),
           url or "", zlib.compress(body.encode("utf-8", "replace"), 6),
           len(body), json.dumps(meta, separators=(",", ":")) if meta else None)
    with _lock:
        _buf.append(row)
        if len(_buf) >= _BUF_MAX:
            _flush_locked()


def _flush_locked():
    if not _buf:
        return
    con = _con_get()
    con.executemany(
        "INSERT INTO jd(key, source, board, job_id, url, jd_z, n_chars, meta_json,"
        " fetched_at) VALUES (?,?,?,?,?,?,?,?, datetime('now'))"
        " ON CONFLICT(key) DO UPDATE SET jd_z=excluded.jd_z,"
        " n_chars=excluded.n_chars, meta_json=excluded.meta_json,"
        " url=excluded.url, fetched_at=excluded.fetched_at", _buf)
    con.commit()
    _buf.clear()


def flush():
    """Call once at the end of a fetch run.  Losing the tail is losing rows."""
    if not enabled():
        return
    with _lock:
        _flush_locked()


def text_of(key):
    """Decompress one stored description, exactly as the API returned it."""
    r = _con_get().execute("SELECT jd_z FROM jd WHERE key = ?", (key,)).fetchone()
    return zlib.decompress(r[0]).decode("utf-8", "replace") if r and r[0] else None


def plain_text(raw):
    """HTML-ish description -> plain text.

    Greenhouse returns `content` DOUBLE-encoded: the payload is HTML whose angle
    brackets are themselves entity-escaped, so a stored row literally begins
    `&lt;div class=&quot;content-intro&quot;&gt;`.  Unescape first or every tag
    regex silently matches nothing and every parser downstream reads the markup as
    prose.  Verified against the anthropic board, 2026-09-04.

    Lever's descriptionPlain and Ashby's descriptionPlain are already plain and
    pass through this unharmed.
    """
    if not raw:
        return ""
    t = html.unescape(raw)
    if "<" in t:
        t = re.sub(r"(?is)<(script|style)\b.*?</\1>", " ", t)
        t = re.sub(r"(?i)<br\s*/?>|</p>|</li>|</h[1-6]>|</div>", "\n", t)
        t = re.sub(r"(?s)<[^>]+>", " ", t)
        t = html.unescape(t)
    t = re.sub(r"[ \t\xa0]+", " ", t)
    return re.sub(r"\n{3,}", "\n\n", t).strip()


def stats():
    con = _con_get()
    n, chars, z = con.execute(
        "SELECT COUNT(*), COALESCE(SUM(n_chars),0), COALESCE(SUM(LENGTH(jd_z)),0)"
        " FROM jd").fetchone()
    print(f"  jd rows        : {n:,}")
    print(f"  text           : {chars/1e6:,.1f} MB uncompressed")
    print(f"  stored         : {z/1e6:,.1f} MB compressed"
          f"  ({100*z/chars:.1f}%)" if chars else "")
    for src, c, m in con.execute(
            "SELECT source, COUNT(*), SUM(meta_json IS NOT NULL) FROM jd"
            " GROUP BY source ORDER BY 2 DESC"):
        print(f"    {src:<14}{c:>9,} rows, {m:>7,} with metadata")


if __name__ == "__main__":
    print(f"JB_CAPTURE_JD={'on' if enabled() else 'off'}  db={DB}")
    if os.path.exists(DB):
        stats()
    else:
        print("  (no db yet)")
