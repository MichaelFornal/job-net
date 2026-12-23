#!/usr/bin/env python3
"""Build company_aliases.json's "auto" table from the master (read-only).

A republisher (himalayas, jobgether, ...) often labels a job with a different
company string than the employer's own posting.  Two labels are the same employer
when they share >= 5 RARE (title, state) keys: a title is rare when at most 2
direct (non-republisher) folded companies use it.  Emits
auto[fold(republisher label)] = direct display name.  Never maps a direct label to
another direct label.  Keeps every existing `manual` and `deny` entry; `deny`
holds folded republisher labels, or "rep|direct" pairs, never to be emitted.

    python3 company_alias_build.py --master all_jobs_master.csv --out company_aliases.json
        [--max-rows N]      # stream only the first N rows (sampling / tests)
Two streaming passes; memory is one small tuple per (title, state) key.
"""
import argparse
import collections
import csv
import json
import os
import sys

import company_alias as CA
import republisher

MIN_SHARED = 5
RARE_MAX = 2
SHRINK_FLOOR = 0.5       # R17: refuse a rebuild whose auto table is < half the old one


def _words(name):
    toks = CA._TOK.findall(CA._plain(name))
    while len(toks) > 1 and toks[-1] in CA.SUFFIX_WORDS:
        toks.pop()
    if len(toks) > 1 and toks[0] == "the":
        toks = toks[1:]
    return toks


GENERIC_FIRST = frozenset("""
general american united boston national first bank global new north south east west
health medical the international data tech digital group capital community city state
university royal premier advanced applied alliance atlantic pacific central federal
insurance financial services solutions systems technologies technology partners
management healthcare hospital children childrens
washington texas california carolina florida massachusetts mass cambridge commonwealth
houston penn northwestern providence liberty blue saint st mount baptist
alabama alaska arizona arkansas colorado connecticut delaware georgia hawaii idaho
illinois indiana iowa kansas kentucky louisiana maine maryland michigan minnesota
mississippi missouri montana nebraska nevada jersey mexico york ohio oklahoma oregon
pennsylvania rhode island tennessee utah vermont virginia wisconsin wyoming
chicago philadelphia atlanta dallas denver seattle miami phoenix
""".split())
DATA_GENERIC_MIN = 3     # a first word opening >= 3 distinct direct folds is generic


def _is_prefix(a, b):
    return len(a) <= len(b) and b[:len(a)] == a


def name_evidence(rep_label, rf, direct_label, d, generic=frozenset()):
    """True when the two names are related on their face (R20-R22): the same fold;
    the shorter name's word list is a word-level PREFIX of the longer's and its
    first word is not generic (static list or derived from the data); or an
    initialism of >= 3 characters."""
    if rf == d:
        return True
    rw, dw = _words(rep_label), _words(direct_label)
    if not rw or not dw:
        return False
    sw, lw = (rw, dw) if len(rw) <= len(dw) else (dw, rw)
    if (_is_prefix(sw, lw) and sw[0] not in GENERIC_FIRST and sw[0] not in generic):
        return True
    lo, longer = (rf, dw) if len(rf) <= len(d) else (d, rw)
    return len(lo) >= 3 and len(longer) >= 2 and "".join(x[0] for x in longer) == lo


def _rows(path, max_rows):
    csv.field_size_limit(sys.maxsize // 4)
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        rd = csv.reader(f)
        hdr = next(rd)
        ix = {c: hdr.index(c) for c in
              ("company", "title", "state", "source", "apply_url", "job_url")}
        need = max(ix.values())
        n = 0
        for row in rd:
            if max_rows and n >= max_rows:
                return
            n += 1
            if len(row) <= need:
                continue
            company = row[ix["company"]].strip()
            title = " ".join(row[ix["title"]].split()).casefold()
            f_ = CA.fold(company)
            if not f_ or not title:
                continue
            rep = republisher.is_republished(
                row[ix["source"]], row[ix["apply_url"]], row[ix["job_url"]])
            yield rep, company, f_, hash((title, row[ix["state"]].strip().upper()))


def build(master, max_rows=0, prior=None):
    prior = prior or {}
    deny = set(prior.get("deny") or [])
    # pass 1: direct folded companies per key (capped at RARE_MAX+1) + display
    direct = {}
    display = {}
    direct_folds = set()
    rep_display = {}
    for rep, company, f_, k in _rows(master, max_rows):
        if rep:
            rep_display.setdefault(f_, company)
            continue
        direct_folds.add(f_)
        display.setdefault(f_, company)
        cur = direct.get(k)
        if cur is None:
            direct[k] = (f_,)
        elif f_ not in cur and len(cur) <= RARE_MAX:
            direct[k] = cur + (f_,)
    firsts = collections.defaultdict(set)
    for f_, disp in display.items():
        w = _words(disp)
        if w:
            firsts[w[0]].add(f_)
    generic = frozenset(w for w, fs in firsts.items() if len(fs) >= DATA_GENERIC_MIN)
    # pass 2: republisher labels sharing rare keys with a direct label
    pairs = collections.defaultdict(set)
    for rep, company, f_, k in _rows(master, max_rows):
        if not rep or f_ in direct_folds or len(f_) < 3:
            continue
        ds = direct.get(k)
        if not ds or len(ds) > RARE_MAX:
            continue
        for d in ds:
            if d != f_:
                pairs[(f_, d)].add(k)
    best = {}
    for (rf, d), ks in pairs.items():
        if len(ks) < MIN_SHARED or rf in deny or (rf + "|" + d) in deny:
            continue
        if not name_evidence(rep_display.get(rf, rf), rf, display[d], d, generic):
            continue
        if rf not in best or len(ks) > best[rf][0]:
            best[rf] = (len(ks), d)
    ranked = sorted(((n, rf, d) for rf, (n, d) in best.items()), reverse=True)
    auto = {rf: display[d] for n, rf, d in ranked}
    return auto, ranked, display


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--master", required=True)
    ap.add_argument("--out", default=CA.ALIAS_FILE)
    ap.add_argument("--max-rows", type=int, default=0)
    ap.add_argument("--allow-shrink", action="store_true",
                    help="write even when the auto table shrinks by more than half "
                         "(a deliberate cleanup, by hand)")
    a = ap.parse_args(argv)
    prior = {}
    if os.path.exists(a.out):
        try:
            with open(a.out, encoding="utf-8") as f:
                prior = json.load(f)
        except (OSError, ValueError) as e:
            # An unreadable file would cost its manual + deny tables on the rewrite.
            if not a.allow_shrink:
                print("REFUSED: %s is unreadable (%s); kept as it is -- fix it or pass "
                      "--allow-shrink" % (a.out, type(e).__name__), flush=True)
                return 1
            prior = {}
    auto, ranked, display = build(a.master, a.max_rows, prior)
    old_n = len(prior.get("auto") or {})
    if old_n and len(auto) < old_n * SHRINK_FLOOR and not a.allow_shrink:
        # R17: a truncated or half-written master, or a republisher label change, must
        # not take the tracked alias table down with it.
        print("REFUSED: auto aliases would shrink %d -> %d (more than %d%%); %s kept as "
              "it is.  Check the master; pass --allow-shrink for a deliberate cleanup."
              % (old_n, len(auto), round(100 * (1 - SHRINK_FLOOR)), a.out), flush=True)
        return 1
    out = {"manual": prior.get("manual") or {}, "auto": auto,
           "deny": prior.get("deny") or []}
    tmp = a.out + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1, sort_keys=True)
    os.replace(tmp, a.out)
    print("%d auto aliases -> %s" % (len(auto), a.out))
    print("top 40 pairs (shared rare keys | republisher label -> direct label):")
    for n, rf, d in ranked[:40]:
        print("  %4d  %s -> %s" % (n, rf, display[d]))
    return 0


CRASH_RC = 3


def cli(argv=None):
    """main(), except that an unexpected exception exits CRASH_RC (3) with its
    traceback.  Python's own crash code is 1, which run_all's ok_rc=(0, 1)
    records as a "tolerated" partial success."""
    try:
        return main(argv)
    except Exception:
        import traceback
        traceback.print_exc()
        return CRASH_RC


if __name__ == "__main__":
    sys.exit(cli())
