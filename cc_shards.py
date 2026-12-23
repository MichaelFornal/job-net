#!/usr/bin/env python3
"""
cc_shards.py -- read Common Crawl's URL index straight from data.commoncrawl.org.

  python3 cc_shards.py CC-MAIN-2026-51 'ats.rippling.com/*'        # prefix query
  python3 cc_shards.py CC-MAIN-2026-51 domain:bamboohr.com         # every subdomain

WHY (2026-12-20).  index.commoncrawl.org answered 504 to most queries on the
12-18 run and to 6 of 6 on 12-20, so CC-MAIN-2026-51 stayed unbanked for 10 of
alt_discover_boards' 13 families, for workday and for rippling -- and every CC
step still exited 0.  The index server is only a front end: the same index is
published on data.commoncrawl.org as `cluster.idx` (one line per ~3,000-line
gzip block of the sorted cdx-*.gz shards) plus the shards themselves, which take
HTTP Range requests.  Measured on CC-51: the whole harvest is ~90 range reads.

HOW.  A query is a SURT key range, the same one the index server (pywb) uses:
  host/path*            prefix: keys starting  "<rev,host>)/path"
  domain:host           domain: keys starting  "<rev,host>)" or "<rev,host>,"
`cluster.idx` is binary-searched ON DISK (no 1.2M-line list in memory) for the
blocks that can hold the range -- the block before the first key >= lo, then
every block whose first key < hi -- each block is Range-read and gunzipped, and
lines inside the range come back as the index server's output=json records:
{"urlkey", "timestamp", "url", "mime", "status", "digest", "length", "offset",
"filename", ...}.

COMPLETENESS.  query() returns (records, complete).  complete is False when any
block failed after retries, or `stop()` said the caller's time is up: callers
bank a crawl only when complete, the rule they already apply to the index
server.  query() returns None when the shard path is unavailable for this crawl
(cluster.idx cannot be had, or the crawl is older than the cached window, see
below); callers then use the index server, which stays the fallback.

DISK.  The disk is 95% full.  cluster.idx is ~110 MB per crawl, cached under
cc_index_cache/ (gitignored) for the KEEP newest crawls only.  A crawl older
than the KEEP newest already cached is not downloaded at all (None -> index
server): the monthly pulse is always the newest crawl, and old backfill crawls
must not thrash 110 MB files through a 95%-full disk.

ENV
  CC_SHARDS=0            off: query() always returns None (index server only)
  CC_SHARDS_KEEP=2       newest crawls whose cluster.idx is kept
  CC_SHARDS_GAP=0.3      seconds between range requests
"""
import fcntl
import gzip
import json
import os
import sys
import time
import urllib.error
import urllib.request

BASE = os.path.dirname(os.path.abspath(__file__))
DATA = "https://data.commoncrawl.org/cc-index/collections/%s/indexes/%s"
CACHE_DIR = os.path.join(BASE, "cc_index_cache")
KEEP = int(os.environ.get("CC_SHARDS_KEEP") or 2)
GAP = float(os.environ.get("CC_SHARDS_GAP") or 0.3)
ENABLED = os.environ.get("CC_SHARDS", "1") != "0"
UA = "cc-shards/1.0 (Common Crawl index reader)"
TRIES = 5
TIMEOUT = 120
_last = {"t": 0.0}
_told = set()


class Unavailable(Exception):
    """The shard path cannot serve this crawl (fall back to the index server)."""


# ------------------------------------------------------------------ SURT keys
def surt_host(host):
    """'boards.greenhouse.io' -> 'io,greenhouse,boards' (lower-cased, a leading
    www. dropped as SURT does, port dropped)."""
    h = (host or "").strip().lower().split(":")[0].strip(".")
    if h.startswith("www."):
        h = h[4:]
    return ",".join(reversed([x for x in h.split(".") if x]))


def key_range(target, match=None):
    """(lo, hi, prefixes) as bytes for a target in the callers' forms:
    'host/path*' or 'host/*' (prefix), 'domain:host', or a bare host with
    match='domain'.  A key is in the query iff lo <= key < hi and it starts with
    one of `prefixes`."""
    t = (target or "").strip()
    if t.startswith("domain:"):
        t, match = t[7:], "domain"
    t = t.split("://", 1)[-1]
    if match == "domain":
        h = surt_host(t.split("/", 1)[0]).encode()
        # pywb's domain range is [host, host + "-"): ")" ","  both sort below "-"
        return h + b")", h + b"-", (h + b")", h + b",")
    host, _, path = t.partition("/")
    path = path.rstrip("*").lower()
    p = (surt_host(host) + ")/" + path).encode()
    return p, p + b"\xff", (p,)


# ------------------------------------------------------------- cluster.idx
def _key_at(f, pos):
    """(urlkey, start) of the first whole line that starts at or after byte pos;
    (None, start) at EOF."""
    if pos > 0:
        f.seek(pos - 1)
        f.readline()
    else:
        f.seek(0)
    start = f.tell()
    line = f.readline()
    if not line:
        return None, start
    return line.split(b"\t", 1)[0].split(b" ", 1)[0], start


def _parse_idx_line(line):
    """b'<urlkey> <ts>\\t<cdx file>\\t<offset>\\t<length>\\t<seq>' ->
    (urlkey, file, offset, length), or None for a malformed line."""
    p = line.rstrip(b"\r\n").split(b"\t")
    if len(p) < 4:
        return None
    try:
        return (p[0].split(b" ", 1)[0], p[1].decode(), int(p[2]), int(p[3]))
    except ValueError:
        return None


def blocks_for(idx_path, lo, hi):
    """[(file, offset, length)] of every block that can hold a key in [lo, hi):
    the block before the first block key >= lo (its tail may hold lo-keys), then
    every block whose first key is < hi."""
    size = os.path.getsize(idx_path)
    with open(idx_path, "rb") as f:
        a, b = 0, size
        while a < b:                       # first line start whose key >= lo
            mid = (a + b) // 2
            k, _st = _key_at(f, mid)
            if k is None or k >= lo:
                b = mid
            else:
                a = mid + 1
        _k, st = _key_at(f, a)
        out = []
        if st > 0:                         # the line just before it
            back = max(0, st - 65536)
            f.seek(back)
            chunk = f.read(st - back)
            prev = chunk.rstrip(b"\n").rsplit(b"\n", 1)[-1]
            if back > 0 and b"\n" not in chunk.rstrip(b"\n"):
                prev = b""                 # a >64 KB line cannot happen; be safe
            e = _parse_idx_line(prev)
            if e:
                out.append(e[1:])
        f.seek(st)
        for line in f:
            e = _parse_idx_line(line)
            if e is None:
                continue
            if e[0] >= hi:
                break
            out.append(e[1:])
    return out


def _cached(crawl):
    return os.path.join(CACHE_DIR, "%s.cluster.idx" % crawl)


def _cached_crawls():
    try:
        names = os.listdir(CACHE_DIR)
    except OSError:
        return []
    return sorted(n[:-len(".cluster.idx")] for n in names if n.endswith(".cluster.idx"))


def _prune(keep):
    """Delete every cached cluster.idx (and stray .part) not in `keep`."""
    try:
        names = os.listdir(CACHE_DIR)
    except OSError:
        return
    for n in names:
        c = n.split(".cluster.idx", 1)[0]
        if c not in keep and (n.endswith(".cluster.idx") or n.endswith(".part")):
            try:
                os.remove(os.path.join(CACHE_DIR, n))
            except OSError:
                pass


def cluster_idx(crawl, _open=None):
    """Path of this crawl's cluster.idx, downloading it when absent.  Only the KEEP
    newest crawls (CC-MAIN-YYYY-WW sorts by date) are served: an older crawl raises
    Unavailable without a download.  Older copies are deleted on download."""
    have = _cached_crawls()
    if crawl in have:
        return _cached(crawl)
    newest = sorted(set(have) | {crawl}, reverse=True)[:KEEP]
    if crawl not in newest:
        raise Unavailable("%s is older than the %d cached crawl(s) %s"
                          % (crawl, KEEP, ", ".join(have)))
    os.makedirs(CACHE_DIR, exist_ok=True)
    # run_all runs the three CC steps side by side: one download, the others wait
    with open(os.path.join(CACHE_DIR, ".download.lock"), "w") as lk:
        fcntl.flock(lk, fcntl.LOCK_EX)
        try:
            if os.path.exists(_cached(crawl)):
                return _cached(crawl)
            return _download(crawl, newest, _open)
        finally:
            fcntl.flock(lk, fcntl.LOCK_UN)


def _download(crawl, newest, _open):
    path = _cached(crawl)
    part = path + ".%d.part" % os.getpid()
    url = DATA % (crawl, "cluster.idx")
    opener = _open or _urlopen
    last = None
    for attempt in range(TRIES):
        try:
            with opener(url, None) as r:
                want = int(r.headers.get("Content-Length") or 0)
                n = 0
                with open(part, "wb") as f:
                    while True:
                        buf = r.read(1 << 20)
                        if not buf:
                            break
                        f.write(buf)
                        n += len(buf)
            if want and n != want:
                raise IOError("short read %d of %d bytes" % (n, want))
            os.replace(part, path)
            _prune(set(newest))
            return path
        except Exception as e:                       # noqa: BLE001 - retried, then reported
            last = e
            try:
                os.remove(part)
            except OSError:
                pass
            if isinstance(e, urllib.error.HTTPError) and e.code == 404:
                break
            time.sleep(min(10 * (attempt + 1), 60))
    raise Unavailable("cluster.idx for %s: %s" % (crawl, str(last)[:120]))


# --------------------------------------------------------------- range reads
def _urlopen(url, rng):
    h = {"User-Agent": UA}
    if rng:
        h["Range"] = "bytes=%d-%d" % rng
    return urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=TIMEOUT)


def read_block(crawl, fname, offset, length, _open=None):
    """The gunzipped text of one cdx block, or None after TRIES failures.  A server
    that ignores Range (200, not 206) is refused before its body is read: that body
    would be the whole ~700 MB shard."""
    opener = _open or _urlopen
    url = DATA % (crawl, fname)
    for attempt in range(TRIES):
        wait = GAP - (time.time() - _last["t"])
        if wait > 0:
            time.sleep(wait)
        _last["t"] = time.time()
        try:
            with opener(url, (offset, offset + length - 1)) as r:
                if getattr(r, "status", 206) != 206:
                    raise IOError("HTTP %s, not 206: Range ignored" % getattr(r, "status", "?"))
                raw = r.read()
            if len(raw) != length:
                raise IOError("short block %d of %d bytes" % (len(raw), length))
            return gzip.decompress(raw).decode("utf-8", "replace")
        except Exception as e:                       # noqa: BLE001 - retried, then reported
            print("    cc_shards: %s @%d: %s" % (fname, offset, str(e)[:100]), flush=True)
            time.sleep(min(5 * 2 ** attempt, 60))
    return None


def query(crawl, target, match=None, stop=None, _open=None):
    """(records, complete) for one crawl and target, read from the shards; None when
    the shard path is off or unavailable for this crawl (use the index server).
    `stop()` returning True ends the read early with complete=False."""
    if not ENABLED:
        return None
    try:
        idx = cluster_idx(crawl, _open)
    except Unavailable as e:
        if crawl not in _told:            # once per crawl, not once per target
            _told.add(crawl)
            print("    cc_shards: %s -- index server instead" % e, flush=True)
        return None
    lo, hi, prefixes = key_range(target, match)
    blocks = blocks_for(idx, lo, hi)
    recs, complete = [], True
    for fname, off, ln in blocks:
        if stop is not None and stop():
            complete = False
            break
        txt = read_block(crawl, fname, off, ln, _open)
        if txt is None:
            complete = False
            continue
        for line in txt.splitlines():
            k, _, rest = line.partition(" ")
            kb = k.encode()
            if not (lo <= kb < hi) or not kb.startswith(prefixes):
                continue
            ts, _, js = rest.partition(" ")
            try:
                d = json.loads(js)
            except ValueError:
                continue
            rec = {"urlkey": k, "timestamp": ts}
            rec.update(d)
            recs.append(rec)
    return recs, complete


def main(argv=None):
    a = list(sys.argv[1:] if argv is None else argv)
    if len(a) < 2:
        print(__doc__.strip().splitlines()[2])
        return 2
    t0 = time.time()
    res = query(a[0], a[1])
    if res is None:
        print("unavailable")
        return 1
    recs, ok = res
    print("%s %s: %d records, complete=%s, %.1fs"
          % (a[0], a[1], len(recs), ok, time.time() - t0))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
