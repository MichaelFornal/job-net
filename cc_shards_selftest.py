#!/usr/bin/env python3
"""cc_shards_selftest.py -- offline proof for cc_shards.py (2026-12-20).

  python3 cc_shards_selftest.py

NO NETWORK.  A synthetic crawl is built in a temp dir: sorted cdx lines cut
into gzip blocks, concatenated into a shard, and a cluster.idx naming each
block's first key, file, offset and length -- the layout data.commoncrawl.org
publishes.  A fake opener serves byte ranges out of it.  The core check is the
index server's contract: for every target, query() returns exactly the lines
whose key lies in the target's SURT range, no more and no fewer, wherever the
range falls against block boundaries.
"""
import gzip
import io
import json
import os
import sys
import tempfile

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)

import cc_shards as C          # noqa: E402

FAILED = []


def check(label, got, want):
    if got == want:
        print("  ok   %s" % label)
    else:
        print("  FAIL %s\n       got  %r\n       want %r" % (label, got, want))
        FAILED.append(label)


class Resp(io.BytesIO):
    def __init__(self, data, status=206):
        super().__init__(data)
        self.status = status
        self.headers = {"Content-Length": str(len(data))}

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.close()


def build(keys, per_block=4):
    """cdx lines for `keys` (sorted), cut into gzip blocks of per_block lines."""
    lines = []
    for i, k in enumerate(sorted(keys)):
        host = k.split(")")[0].split(",")
        url = "https://%s%s" % (".".join(reversed(host)), k.split(")", 1)[1])
        lines.append("%s 2026120%d %s" % (k, i % 10, json.dumps(
            {"url": url, "mime": "text/html", "status": "200", "length": "1",
             "offset": str(i), "filename": "x.warc.gz"})))
    shard, idx = b"", []
    for i in range(0, len(lines), per_block):
        blk = lines[i:i + per_block]
        gz = gzip.compress(("\n".join(blk) + "\n").encode())
        first = " ".join(blk[0].split(" ")[:2])          # "<urlkey> <timestamp>"
        idx.append("%s\tcdx-00000.gz\t%d\t%d\t%d"
                   % (first, len(shard), len(gz), i // per_block + 1))
        shard += gz
    files = {"cluster.idx": ("\n".join(idx) + "\n").encode(), "cdx-00000.gz": shard}
    return lines, files


def opener_for(files, calls, status=206, fail=()):
    def op(url, rng):
        name = url.rsplit("/", 1)[1]
        calls.append((name, rng))
        data = files[name]
        if rng is None:
            return Resp(data, 200)
        if rng[0] in fail:
            raise IOError("simulated block failure")
        return Resp(data[rng[0]:rng[1] + 1], status)
    return op


def test_callers():
    """The three CC steps read the shards first and fall back to the index server."""
    print("callers: shards first, index server as the fallback")
    import alt_discover_boards as AD
    import rippling_cc_discover as R
    import workday_cc_discover as W
    saved = (C.query, AD.crawl_ids, AD._get, AD.bank, AD.save_state, W._get, R._get,
             dict(AD._DEADLINE))
    gh = [{"url": "https://boards.greenhouse.io/acme/jobs/1"},
          {"url": "https://boards.greenhouse.io/beta/jobs/2"}]
    server_calls = []

    def server(url, headers=None):
        server_calls.append(url)
        if "showNumPages" in url:
            return '{"pages": 1}'
        return '{"url": "https://boards.greenhouse.io/gamma/jobs/3"}\n'
    banked, saved_states = [], []
    try:
        AD.crawl_ids = lambda n, b=0: ["CC-MAIN-2026-51"]
        AD._get = server
        AD.bank = lambda fam, spec, got, dry: banked.append(sorted(got))
        AD.save_state = lambda st: saved_states.append(dict(st))
        AD._DEADLINE["family"] = None
        spec = dict(AD.FAMILIES["greenhouse"], cc_targets=["boards.greenhouse.io/*"])
        key = "cc:greenhouse:CC-MAIN-2026-51:boards.greenhouse.io/*"

        C.query = lambda cid, t, match=None, stop=None, _open=None: (gh, True)
        st = {}
        out = AD.cc_sweep("greenhouse", spec, st, False)
        check("alt: shards complete -> banked, index server never asked",
              (sorted(out), banked, st.get(key, {}).get("records"), server_calls),
              (["acme", "beta"], [["acme", "beta"]], 2, []))

        banked.clear()
        C.query = lambda cid, t, match=None, stop=None, _open=None: None
        st = {}
        out = AD.cc_sweep("greenhouse", spec, st, False)
        check("alt: shards unavailable -> the index server's pages are read and banked",
              (sorted(out), banked, key in st, len(server_calls) == 2), (["gamma"], [["gamma"]], True, True))

        banked.clear(); server_calls.clear()
        C.query = lambda cid, t, match=None, stop=None, _open=None: (gh[:1], False)
        AD._get = lambda url, headers=None: server_calls.append(url)    # meta None
        st = {}
        out = AD.cc_sweep("greenhouse", spec, st, False)
        check("alt: shards partial + server down -> slugs kept, nothing banked",
              (sorted(out), banked, st), (["acme"], [], {}))

        wd = [{"url": "https://acme.wd1.myworkdayjobs.com/External"},
              {"url": "https://boards.greenhouse.io/x"}]
        seen = []
        C.query = lambda cid, t, match=None, stop=None, _open=None: (
            seen.append((t, match)) or (wd, True))
        W._get = lambda url: (_ for _ in ()).throw(AssertionError("index server asked"))
        got = W.sweep("CC-MAIN-2026-51", "myworkdayjobs.com")
        check("workday: shards (domain match) -> tagged lines, complete",
              (got, seen), ((["workday-jobs\thttps://acme.wd1.myworkdayjobs.com/External"], 2, True),
                            [("myworkdayjobs.com", "domain")]))
        C.query = lambda cid, t, match=None, stop=None, _open=None: (wd, False)
        W._get = lambda url: '{"pages": 1}' if "showNumPages" in url else \
            '{"url": "https://beta.wd5.myworkdayjobs.com/Careers"}\n'
        got = W.sweep("CC-MAIN-2026-51", "myworkdayjobs.com")
        check("workday: shards partial -> the index server's answer",
              got, (["workday-jobs\thttps://beta.wd5.myworkdayjobs.com/Careers"], 1, True))

        rp = [{"url": "https://ats.rippling.com/en-US/acme-co/jobs/1"},
              {"url": "https://ats.rippling.com/beta/jobs"}, {"url": "https://ats.rippling.com/"}]
        C.query = lambda cid, t, match=None, stop=None, _open=None: (rp, True)
        R._get = lambda url: (_ for _ in ()).throw(AssertionError("index server asked"))
        check("rippling: shards -> org slugs, complete",
              R.sweep_crawl("CC-MAIN-2026-51"), ({"acme-co", "beta"}, 3, True))
        C.query = lambda cid, t, match=None, stop=None, _open=None: None
        R._get = lambda url: '{"pages": 1}' if "showNumPages" in url else \
            '{"url": "https://ats.rippling.com/gamma/jobs"}\n'
        check("rippling: shards unavailable -> the index server",
              R.sweep_crawl("CC-MAIN-2026-51"), ({"gamma"}, 1, True))
    finally:
        (C.query, AD.crawl_ids, AD._get, AD.bank, AD.save_state, W._get, R._get) = saved[:7]
        AD._DEADLINE.clear(); AD._DEADLINE.update(saved[7])


def main():
    tmp = tempfile.mkdtemp(prefix="cc_shards_selftest_")
    C.CACHE_DIR = os.path.join(tmp, "cache")
    C.GAP = 0.0
    C.TRIES = 2
    C.time.sleep = lambda s: None           # retries are instant here
    C.ENABLED = True

    print("SURT keys")
    check("host reversed, www dropped", C.surt_host("WWW.Boards.Greenhouse.io"),
          "io,greenhouse,boards")
    check("prefix target", C.key_range("boards.greenhouse.io/*")[0],
          b"io,greenhouse,boards)/")
    check("prefix target with a path, lower-cased",
          C.key_range("api.ashbyhq.com/posting-api/Job-Board/*")[0],
          b"com,ashbyhq,api)/posting-api/job-board/")
    check("domain: target", C.key_range("domain:bamboohr.com")[2],
          (b"com,bamboohr)", b"com,bamboohr,"))
    check("bare host + match=domain", C.key_range("myworkdayjobs.com", "domain")[:2],
          (b"com,myworkdayjobs)", b"com,myworkdayjobs-"))

    keys = (["com,aaa)/x%d" % i for i in range(5)]
            + ["com,bamboohr)/careers"]
            + ["com,bamboohr,%s)/careers/%d" % (t, i) for t in ("acme", "beta", "zeta") for i in range(3)]
            + ["com,bamboohr-other)/x", "com,bamboohrx,y)/z"]
            + ["io,greenhouse,boards)/%s/jobs/%d" % (t, i) for t in ("acme", "beta") for i in range(6)]
            + ["io,greenhouse,boards-api)/v1/boards/acme/jobs", "io,greenhouse,boardsx)/a"]
            + ["org,zzz)/%d" % i for i in range(5)])
    crawl = "CC-MAIN-2026-51"
    lines, files = build(keys, per_block=4)
    calls = []
    op = opener_for(files, calls)

    print("query() == the index server's key range, at every block alignment")
    targets = [("boards.greenhouse.io/*", None), ("boards.greenhouse.io/beta/*", None),
               ("domain:bamboohr.com", None), ("bamboohr.com", "domain"),
               ("boards-api.greenhouse.io/v1/boards/*", None), ("aaa.com/*", None),
               ("zzz.org/*", None), ("nothere.net/*", None), ("com/*", None)]
    # independent of key_range: how many fixture keys each target must return
    n_want = {"boards.greenhouse.io/*": 12, "boards.greenhouse.io/beta/*": 6,
              "domain:bamboohr.com": 10, "bamboohr.com": 10,
              "boards-api.greenhouse.io/v1/boards/*": 1, "aaa.com/*": 5,
              "zzz.org/*": 5, "nothere.net/*": 0, "com/*": 0}
    for t, m in targets:
        lo, hi, pre = C.key_range(t, m)
        want = sorted(l.split(" ")[0] for l in lines
                      if lo <= l.split(" ")[0].encode() < hi
                      and l.split(" ")[0].encode().startswith(pre))
        check("%s: the fixture holds %d matching keys" % (t, n_want[t]), len(want), n_want[t])
        for per in (1, 3, 4, 7):
            _l, fs = build(keys, per_block=per)
            for f in (os.listdir(C.CACHE_DIR) if os.path.isdir(C.CACHE_DIR) else []):
                os.remove(os.path.join(C.CACHE_DIR, f))
            res = C.query(crawl, t, m, _open=opener_for(fs, []))
            got = sorted(r["urlkey"] for r in res[0])
            check("%s%s, %d lines/block: %d records, complete"
                  % (t, " (domain)" if m else "", per, len(want)), (got, res[1]), (want, True))
    for f in os.listdir(C.CACHE_DIR):       # back to the 4-lines-per-block crawl
        os.remove(os.path.join(C.CACHE_DIR, f))
    res = C.query(crawl, "domain:bamboohr.com", _open=op)
    check("domain query over the 4-per-block crawl", (len(res[0]), res[1]), (10, True))
    r0 = res[0][0]
    check("records carry the server's json fields",
          sorted(r0), sorted(["urlkey", "timestamp", "url", "mime", "status", "length",
                              "offset", "filename"]))
    check("... and the url", r0["url"].startswith("https://bamboohr.com/") or
          r0["url"].startswith("https://acme.bamboohr.com/"), True)

    print("failures and guards")
    blocks = C.blocks_for(C._cached(crawl), *C.key_range("boards.greenhouse.io/*")[:2])
    bad = {blocks[1][1]}
    res = C.query(crawl, "boards.greenhouse.io/*", _open=opener_for(files, [], fail=bad))
    check("a block that keeps failing -> complete=False", res[1], False)
    calls200 = []
    res = C.query(crawl, "boards.greenhouse.io/*", _open=opener_for(files, calls200, status=200))
    check("a server that ignores Range is refused (never read as a block)",
          (res[0], res[1]), ([], False))
    n = [0]
    res = C.query(crawl, "boards.greenhouse.io/*", _open=op,
                  stop=lambda: (n.__setitem__(0, n[0] + 1) or n[0] > 1))
    check("stop() ends the read early, complete=False", res[1], False)
    C.ENABLED = False
    check("CC_SHARDS=0 -> None", C.query(crawl, "boards.greenhouse.io/*", _open=op), None)
    C.ENABLED = True

    print("cache: KEEP newest crawls, no download for an older one")
    C.KEEP = 2
    for f in os.listdir(C.CACHE_DIR):
        os.remove(os.path.join(C.CACHE_DIR, f))
    dl = []
    op2 = opener_for(files, dl)
    for c in ("CC-MAIN-2026-43", "CC-MAIN-2026-47"):
        C.query(c, "aaa.com/*", _open=op2)
    check("two crawls cached", C._cached_crawls(), ["CC-MAIN-2026-43", "CC-MAIN-2026-47"])
    dl.clear()
    check("an older crawl -> None, nothing downloaded",
          (C.query("CC-MAIN-2025-33", "aaa.com/*", _open=op2), dl), (None, []))
    C.query("CC-MAIN-2026-51", "aaa.com/*", _open=op2)
    check("a newer crawl evicts the oldest copy", C._cached_crawls(),
          ["CC-MAIN-2026-47", "CC-MAIN-2026-51"])
    dl.clear()
    C.query("CC-MAIN-2026-51", "zzz.org/*", _open=op2)
    check("a cached crawl is not downloaded again",
          [c for c in dl if c[0] == "cluster.idx"], [])

    def short(url, rng):
        r = Resp(files["cluster.idx"][:10], 200)
        r.headers = {"Content-Length": str(len(files["cluster.idx"]))}
        return r
    for f in os.listdir(C.CACHE_DIR):
        os.remove(os.path.join(C.CACHE_DIR, f))
    check("a short cluster.idx download -> None, nothing cached",
          (C.query(crawl, "aaa.com/*", _open=short), C._cached_crawls()), (None, []))

    test_callers()
    import shutil
    shutil.rmtree(tmp, ignore_errors=True)

    print()
    if FAILED:
        print("FAILED %d check(s): %s" % (len(FAILED), ", ".join(FAILED)))
        return 1
    print("all checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
