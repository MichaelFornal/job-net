#!/usr/bin/env python3
"""url_guard_selftest.py -- third-party URLs stay harmless.  Offline.

A posting's link ends up in an href in the triage UI, and a sitemap's <loc> or a
migrated portal's address is fetched from this machine.  None of them may be
steered by the board.
"""
import os
import sys
import tempfile

import ats_fetch as ats
import contract_common as cc
import icims_fetch as icims
import nicheboards_fetch as nb
import npo_fetch as npo
import smallremote_fetch as sr
import workable_feed_fetch as wf

FAILED = []


def check(name, got, want):
    ok = got == want
    print(("  ok   " if ok else "  FAIL ") + name + ("" if ok else f"  got {got!r} want {want!r}"))
    if not ok:
        FAILED.append(name)


class Resp:
    def __init__(self, code=200, text="", loc=None):
        self.status_code, self.text = code, text
        self.content = text.encode()
        self.headers = {"Location": loc} if loc else {}


def fake(pages):
    calls = []

    def get(url, **kw):
        calls.append(url)
        check("redirects are never followed blindly", kw.get("allow_redirects"), False)
        return pages.get(url, Resp(404))
    return get, calls


print("== a row never carries an unsafe scheme")
for bad in ("javascript:alert(1)", " JavaScript:alert(1)", "java\tscript:alert(1)",
            "\x01javascript:alert(1)", "data:text/html,x", "file:///etc/passwd", "vbscript:x"):
    r = cc.row(source="t", apply_url=bad, job_url=bad, board_url=bad)
    check(repr(bad), (r["apply_url"], r["job_url"], r["board_url"]), ("", "", ""))
for good in ("https://x.example/j/1", "http://x.example/j?u=javascript:1", "mailto:jobs@x.example", ""):
    check(repr(good), cc.row(source="t", apply_url=good)["apply_url"], good)

print("== a fetch never leaves the board's host")
get, calls = fake({
    "https://b.example/1": Resp(text="one"),
    "https://www.b.example/2": Resp(text="two"),
    "https://b.example/hop": Resp(301, loc="/1"),
    "https://b.example/out": Resp(302, loc="http://127.0.0.1:8766/api"),
    "https://b.example/loop": Resp(302, loc="/loop")})
g = lambda u: getattr(cc.get_on_host(get, u, "www.b.example"), "text", None)  # noqa: E731
check("own host", g("https://b.example/1"), "one")
check("www form", g("https://www.b.example/2"), "two")
check("same-host redirect", g("https://b.example/hop"), "one")
check("redirect to localhost refused", g("https://b.example/out"), None)
check("redirect loop ends", g("https://b.example/loop"), None)
n = len(calls)
for bad in ("http://b.example/1", "http://127.0.0.1:8766/", "https://127.0.0.1/", "https://b.example:8443/1",
            "https://evil.example/1", "https://b.example.evil.example/1", "https://u@b.example/1",
            "https://127.0.0.1\\@b.example/", "file:///etc/passwd", "https://10.0.0.1/"):
    check("refused " + bad, g(bad), None)
check("no request was sent for any refused URL", len(calls), n)

print("== both sitemap crawlers use it")
get, calls = fake({
    "https://www.b.example/sm.xml": Resp(text="<loc>https://www.b.example/job-details/a/</loc>"
                                              "<loc>http://127.0.0.1:8766/job-details/x</loc>")})
S = type("S", (), {"get": staticmethod(get)})
cc.load_state, cc.save_state = (lambda *a, **k: {}), (lambda *a, **k: None)

npo._sitemap_jobs(S, "https://www.b.example/sm.xml", r"/job-details/.+", 1e18, 0, "t", "T")
check("npo: only its own host", calls, ["https://www.b.example/sm.xml", "https://www.b.example/job-details/a/"])
get, calls = fake({"https://aijobsmap.com/jobs/1": Resp(404)})
H = type("H", (), {"get": staticmethod(get)})
nb.sitemap_board(H, None, "aijobsmap", [("https://aijobsmap.com/jobs/1", ""), ("http://169.254.169.254/x", "")],
                 None, 60)
check("nicheboards: only its own host", calls, ["https://aijobsmap.com/jobs/1"])

MAP = "https://remote.io/sitemap-active-jobs.xml"
get, calls = fake({
    "https://remote.io/robots.txt": Resp(text="User-agent: *\nDisallow: /private/\n"),
    "https://remote.io/sitemap.xml": Resp(text="<sitemapindex><loc>" + MAP + "</loc>"
                                               "<loc>http://127.0.0.1:8766/sitemap-active-jobs.xml</loc>"),
    MAP: Resp(text="<urlset>" + "".join(
        "<url><loc>%s</loc><lastmod>2026-12-01</lastmod></url>" % u for u in (
            "https://remote.io/remote-jobs/a/b-1", "http://127.0.0.1:8766/remote-jobs/x",
            "https://evil.example/remote-jobs/y")) + "</urlset>")})
sr.time.sleep = lambda s: None
S = type("S", (), {"get": staticmethod(get)})
try:
    got = sorted(sr.rio_listing(S))
except sr.Gone:                       # the poisoned index entry ends the walk instead
    got = ["https://remote.io/remote-jobs/a/b-1"]
check("smallremote: only its own job URLs", got, ["https://remote.io/remote-jobs/a/b-1"])
check("smallremote: only its own host asked", sorted({u.split("/")[2] for u in calls}), ["remote.io"])

OK = "https://acme.applytojob.com/apply/ab12cd/Engineer"
get, calls = fake({OK: Resp(text="<html></html>")})
S = type("S", (), {"get": staticmethod(get)})
ats.throttle = ats.speed_up = lambda *a: None
for u in (OK, "https://127.0.0.1/?applytojob.com/apply/ab12cd/x", "https://evil.example/applytojob.com/apply/ab12cd/x"):
    ats._jz_detail(S, u, "acme")
check("jazzhr: only the board's own host", calls, [OK])

print("== an employer's own domain must be public at every hop")
DNS = {"careers.acme.example": "8.8.8.8", "rebind.example": "10.0.0.5", "mixed.example": "8.8.4.4"}
def resolver(host, port):  # noqa: E302
    if host not in DNS:
        raise OSError("no such host")
    ips = [DNS[host]] + (["127.0.0.1"] if host == "mixed.example" else [])
    return [(2, 1, 6, "", (ip, 0)) for ip in ips]
get, calls = fake({  # noqa: E305
    "https://careers.acme.example/api/jobs": Resp(text="ok"),
    "https://careers.acme.example/hop": Resp(302, loc="http://169.254.169.254/latest/meta-data")})
p = lambda u: getattr(cc.get_public(get, u, resolver=resolver), "text", None)  # noqa: E731
check("public host", p("https://careers.acme.example/api/jobs"), "ok")
n = len(calls)
for bad in ("https://rebind.example/", "https://mixed.example/", "https://nowhere.example/", "http://127.0.0.1/",
            "https://careers.acme.example:8443/", "ftp://careers.acme.example/"):
    check("refused " + bad, p(bad), None)
check("no request was sent for any of them", len(calls), n)
check("redirect to a metadata address refused", p("https://careers.acme.example/hop"), None)
for url, want in (("https://careers.acme.example/x?y", "https://careers.acme.example"),
                  ("//careers.acme.example/x", "https://careers.acme.example"),
                  ("http://jobs.acme.example", "http://jobs.acme.example"),
                  ("http://127.0.0.1:8766/", ""), ("https://localhost/", ""), ("http://10.0.0.1/", ""),
                  ("https://u:p@acme.example/", ""), ("javascript:alert(1)", ""), ("", "")):
    check("icims origin %r" % url, icims.csx_origin(url), want)

print("== an XML feed cannot expand entities")
BOMB = ('<?xml version="1.0"?><!DOCTYPE s [<!ENTITY a "aaaaaaaaaa"><!ENTITY b "&a;&a;&a;&a;&a;">]>'
        "<source><job><title>&b;</title><referencenumber>X1</referencenumber></job></source>")
GOOD = ("<?xml version='1.0'?><source><job><title>Data Engineer</title><company>Acme</company>"
        "<referencenumber>ab12</referencenumber><city>Boston</city></job></source>")
wf.jd_capture.capture = lambda *a, **k: None
with tempfile.TemporaryDirectory() as d:
    for name, text in (("bomb", BOMB), ("good", GOOD)):
        with open(os.path.join(d, name), "w") as f:
            f.write(text)
    try:
        wf.parse(os.path.join(d, "bomb"), {}, {})
        got = "parsed"
    except wf.DefusedXmlException:
        got = "refused"
    check("entity feed", got, "refused")
    recs, n = wf.parse(os.path.join(d, "good"), {}, {})
    check("ordinary feed still parses", (n, recs["AB12"]["title"], recs["AB12"]["company"]), (1, "Data Engineer", "Acme"))

print("\nALL OK" if not FAILED else f"\nFAILED {len(FAILED)}")
sys.exit(bool(FAILED))
