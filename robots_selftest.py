#!/usr/bin/env python3
"""robots_selftest.py -- offline proof that contract_common.robots_checker's
wildcard matcher is linear-time and means what the regex it replaced meant
(2026-12-20).

    python3 robots_selftest.py        # no network

Until 2026-12-20 every robots rule became re.escape(v).replace(r"\\*", ".*")
run through backtracking re.match.  A hostile robots.txt with many wildcards
per rule (/a*a*a*a*a*a*a*b) costs polynomial-to-exponential time on a long
path, and feed_probe now calls robots_checker on hundreds of arbitrary
employer hosts a night.
"""
import os
import re
import sys
import time
from urllib import robotparser

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)
sys.dont_write_bytecode = True

import contract_common as cc  # noqa: E402

FAILED = []


def check(label, got, want):
    if got == want:
        print("  ok   %s" % label)
    else:
        print("  FAIL %s\n       got  %r\n       want %r" % (label, got, want))
        FAILED.append(label)


def old_checker(text):
    """robots_checker as it was before 2026-12-20 (the regex matcher), kept
    here as the reference the new matcher must agree with."""
    rp = robotparser.RobotFileParser()
    rp.parse((text or "").splitlines())
    rules = []
    for k, v in cc.star_rules(text):
        if k in ("allow", "disallow") and v:
            pat = re.escape(v).replace(r"\*", ".*")
            if pat.endswith(r"\$"):
                pat = pat[:-2] + "$"
            rules.append((len(v), k == "allow", re.compile(pat)))

    def allowed(path):
        best = None
        for n, allow, rx in rules:
            if rx.match(path) and (best is None or (n, allow) > best[:2]):
                best = (n, allow)
        mine = True if best is None else best[1]
        return mine and rp.can_fetch("*", "https://robots.invalid" + path)
    return allowed


PATTERNS = ["/jobs?q*", "/*.pdf$", "/search*", "/", "/a/*/b", "/a/**/b",
            "/*/secret", "/jobs*?search=", "/jobs/*dev-engineering/*sales",
            "/x$", "/*$", "$", "/a$b", "/a*$", "*", "/p", "/careers/",
            "/*?*sort=", "/api/*", "/a/*/b$", "/a$$"]
PATHS = ["/", "", "/jobs", "/jobs?q=1", "/jobs?q", "/jobsq", "/doc.pdf",
         "/a/doc.pdf", "/doc.pdf?x=1", "/doc.PDF", "/search", "/searches/1",
         "/a/x/b", "/a/x/y/b", "/a/b", "/a//b", "/a/x/bc", "/x", "/xy",
         "/a$b", "/a$bc", "/a/secret", "/jobs/remote/sales?search=x",
         "/jobs/remote/dev-engineering/sales-engineer", "/p/1", "/careers",
         "/careers/1", "/list?a=1&sort=asc", "/api/v1", "/a", "/a$"]


def test_glob_agrees_with_old_regex():
    print("the new matcher agrees with the old regex, rule by rule")
    bad = []
    for v in PATTERNS:
        pat = re.escape(v).replace(r"\*", ".*")
        if pat.endswith(r"\$"):
            pat = pat[:-2] + "$"
        rx = re.compile(pat)
        m = cc._robots_rule(v)
        for p in PATHS:
            if bool(rx.match(p)) != cc._robots_match(m, p):
                bad.append((v, p, bool(rx.match(p))))
    check("%d patterns x %d paths, 0 disagreements" % (len(PATTERNS),
                                                        len(PATHS)), bad, [])


FILES = {
    "real-world mix": "User-agent: *\nDisallow: /jobs?q*\nDisallow: /*.pdf$\n"
                      "Disallow: /search*\nAllow: /search/public\n"
                      "Disallow: /a/*/b\n",
    "allow-vs-disallow tie (Allow wins)": "User-agent: *\nDisallow: /page\n"
                                          "Allow: /page\n",
    "allow-vs-disallow tie, Allow first": "User-agent: *\nAllow: /page\n"
                                          "Disallow: /page\n",
    "longer disallow beats allow": "User-agent: *\nAllow: /a\n"
                                   "Disallow: /a/b\n",
    "longer allow beats disallow": "User-agent: *\nDisallow: /a\n"
                                   "Allow: /a/b\n",
    "wildcard tie": "User-agent: *\nDisallow: /*.php\nAllow: /x*.php\n",
    "disallow all": "User-agent: *\nDisallow: /\n",
    "allow all": "User-agent: *\nDisallow:\n",
    "grouped agents": "User-agent: Googlebot\nUser-agent: *\n"
                      "Disallow: /*/secret\n",
    "other agent only": "User-agent: Googlebot\nDisallow: /\n",
    "builtin": "User-agent: *\nDisallow: /jobs/office*\n"
               "Disallow: /jobs*?search=\nDisallow: /jobs/*other\n"
               "Disallow: /jobs/*dev-engineering/*sales-engineer\n",
}


def test_checker_agrees_with_old_on_files():
    print("robots_checker agrees with the old one on whole files "
          "(precedence, ties, the urllib AND)")
    bad = []
    for name, text in FILES.items():
        new, old = cc.robots_checker(text), old_checker(text)
        for p in PATHS + ["/page", "/a/b/c", "/search/public/1",
                          "/x1.php", "/y.php", "/jobs/office/1"]:
            if new(p) != old(p):
                bad.append((name, p, old(p)))
    check("%d files, 0 disagreements" % len(FILES), bad, [])
    ok = cc.robots_checker("User-agent: *\nAllow: /page\nDisallow: /page\n")
    check("Allow wins a tie", ok("/page"), True)
    ok = cc.robots_checker(FILES["allow-vs-disallow tie (Allow wins)"])
    check("... unless urllib (first match, ANDed, unchanged) reads the "
          "Disallow first", ok("/page"), False)
    ok = cc.robots_checker(FILES["real-world mix"])
    check("/*.pdf$ blocks /x.pdf, not /x.pdf?y",
          (ok("/x.pdf"), ok("/x.pdf?y")), (False, True))
    check("a longer Allow carves out of /search*",
          (ok("/search/1"), ok("/search/public/1")), (False, True))


def test_pathological_is_fast():
    print("a pathological rule on a 2,000-char path returns in ~ms")
    text = ("User-agent: *\nDisallow: /a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*"
            "a*a*a*a*a*b\n")
    path = "/" + "a" * 1999
    ok = cc.robots_checker(text)
    t0 = time.perf_counter()
    got = ok(path)
    dt = time.perf_counter() - t0
    check("allowed (no b in the path)", got, True)
    check("under 500 ms (took %.2f ms)" % (dt * 1000), dt < 0.5, True)
    # Many such rules at the caps: a whole file of 2,000 wildcard-heavy
    # rules still answers in well under a second.
    rule = "/" + "a*" * 200 + "b"
    text = "User-agent: *\n" + "".join("Disallow: %s%d\n" % (rule, i)
                                       for i in range(2000))
    ok = cc.robots_checker(text)
    t0 = time.perf_counter()
    got = ok(path)
    dt = time.perf_counter() - t0
    check("2,000 such rules: under 5 s (took %.0f ms)" % (dt * 1000),
          (got, dt < 5.0), (True, True))


def test_runs_of_stars_collapse():
    print("runs of '*' collapse")
    check("'/a/***/b' is '/a/*/b'", cc._robots_rule("/a/***/b"),
          cc._robots_rule("/a/*/b"))


def test_caps_drop_rules_conservatively():
    print("caps: rules past ROBOTS_MAX_RULES / over ROBOTS_MAX_RULE_LEN")
    check("caps", (cc.ROBOTS_MAX_RULES, cc.ROBOTS_MAX_RULE_LEN),
          (2000, 512))
    long_allow = "Allow: /" + "x" * 600 + "\n"
    ok = cc.robots_checker("User-agent: *\nDisallow: /private\n" + long_allow)
    check("an over-long Allow is skipped; the file is otherwise read",
          (ok("/public"), ok("/private/1")), (True, False))
    long_dis = "Disallow: /*" + "y" * 600 + "\n"
    ok = cc.robots_checker("User-agent: *\nDisallow: /private\n" + long_dis)
    check("an over-long Disallow is dropped -> every path is refused",
          (ok("/public"), ok("/")), (False, False))
    many = "User-agent: *\n" + "".join("Disallow: /d%d\n" % i
                                       for i in range(2001))
    ok = cc.robots_checker(many)
    check("Disallow #2,001 dropped -> every path is refused",
          (ok("/zzz"), ok("/d5")), (False, False))
    many = "User-agent: *\n" + "".join("Allow: /d%d\n" % i
                                       for i in range(2001))
    ok = cc.robots_checker(many + "Disallow: /zzz\n")
    check("... a Disallow behind 2,001 Allows is dropped too -> refused",
          ok("/a"), False)
    many = "User-agent: *\nDisallow: /zzz\n" + "".join(
        "Allow: /d%d\n" % i for i in range(2001))
    ok = cc.robots_checker(many)
    check("only Allows dropped -> read as usual", (ok("/a"), ok("/zzz")),
          (True, False))


def main():
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
            except Exception as e:          # noqa: BLE001
                import traceback
                traceback.print_exc()
                print("  FAIL %s raised %s: %s" % (name, type(e).__name__, e))
                FAILED.append(name)
    print("\n%s" % ("ALL OK" if not FAILED else
                    "%d FAILED: %s" % (len(FAILED), FAILED)))
    return 1 if FAILED else 0


if __name__ == "__main__":
    sys.exit(main())
