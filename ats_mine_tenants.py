#!/usr/bin/env python3
"""
ats_mine_tenants.py — extract per-family tenant/board ids for the ATS families
that have no fetcher yet, by parsing apply/job URLs out of all_jobs_master.csv.

These are boards Getro (and the other piped sources) ALREADY syndicate, so the
list is a floor on each platform's real tenant population, not a census — but
it is a floor that costs one pass over a file we already have, and it is the
only channel that works for platforms whose job URLs carry no discoverable
subdomain.

Writes tenants/<family>.csv with columns: tenant,example_url,n_rows
(each via <family>.csv.tmp + os.replace: never truncated in place).

Ranking note (measured 2026-07-28, see the unpiped-ats-census memory): rank
families by DISTINCT TENANTS, never by URL-occurrence count.  Eightfold shows
53,094 URL hits across just 10 tenants and Oracle 123k across 132 — both are
enterprise-concentrated, and ranking on hits inverts the build queue.
"""
import argparse
import contextlib
import csv
import glob
import json
import os
import re
import sys
from collections import defaultdict

BASE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(BASE, "all_jobs_master.csv")
OUT_DIR = os.path.join(BASE, "tenants")
# TRACKED seed lists (tenants/ is gitignored, generated and rewritten nightly).
# tenants_seed/<fam>.csv rows the corpus does not find this run are merged into
# tenants/<fam>.csv with src="seed" -- a floor the corpus cannot shrink -- and a
# seed's extra columns (company, resolver ids) fill blanks in corpus rows.
SEED_DIR = os.path.join(BASE, "tenants_seed")

# family -> compiled regex whose group(1) is the tenant id.
# Every pattern is anchored on the HOST where possible: matching on a path
# fragment alone picks up unrelated hosts that happen to share a path shape.
PATTERNS = {
    # {tenant}.wd{N}.myworkdayjobs.com/{...}/{site}/...  — the site segment is
    # captured separately because the CXS endpoint needs BOTH.
    # Named groups because the two Workday host shapes put tenant/pod/site in
    # a DIFFERENT order and both feed one tenants/workday.csv.
    # The tenant class allows "_".  It did not until 2026-09-15, and
    # careers_common.FINGERPRINTS["workday"] has used [\w-] the whole time --
    # the two regexes are meant to describe the same host and had silently
    # diverged.  This file is the SOLE producer of tenants/workday.csv, so the
    # stricter one won: 11 underscore tenants / 351 rows in the master, 10 of
    # them absent from tenants/workday.csv and therefore never fetched --
    # vhr_otsuka (96 rows), vhr_ringcontainer (51), cspire_telapex (36),
    # sallie_mae, osv_chegg, osv_edf.  The vhr_/osv_ prefixes are Workday's
    # own multi-tenant convention, so this is a whole shape, not a few typos.
    # slug_common.SLUG_OK already allows "_", so nothing downstream rejects it.
    "workday": re.compile(
        r"https?://(?P<tenant>[a-z0-9_-]+)\.(?P<pod>wd\d+)\.myworkdayjobs\.com/"
        r"(?:[a-z]{2}-[A-Z]{2}/)?(?P<site>[^/?#]+)", re.I),
    # Workday's second host, and the reason it was invisible: here the pod is
    # the leftmost LABEL and the tenant is a PATH segment, so the pattern
    # above -- which reads the leftmost label as the tenant -- matched nothing
    # at all and 3,756 rows across 34 tenants never entered any census.
    # ...and the same host takes an optional locale segment before
    # /recruiting/, exactly as the myworkdayjobs pattern above already allows.
    # Without it every /en-US/recruiting/<tenant>/ row was skipped.
    "workday_site": re.compile(
        r"https?://(?P<pod>(?:impl-)?wd\d+)\.myworkdaysite\.com/"
        r"(?:[a-z]{2}-[A-Z]{2}/)?recruiting/"
        r"(?P<tenant>[a-z0-9_-]+)/(?P<site>[^/?#]+)", re.I),
    "icims": re.compile(r"https?://([a-z0-9-]+)\.icims\.com", re.I),
    # ADP carries the tenant in a cid= query param, not the host.
    "adp": re.compile(r"workforcenow\.adp\.com/.*?[?&]cid=([0-9a-f-]{8,})", re.I),
    # Paycom's portal key is a 32-hex blob in the path.
    "paycom": re.compile(r"paycomonline\.net/v4/ats/web\.php/jobs?"
                         r"(?:/[^/?#]*)?\?.*?clientkey=([0-9A-F]{16,})", re.I),
    "paycom_path": re.compile(r"paycomonline\.net/.*?/portal/([0-9A-F]{16,})",
                              re.I),
    # comeet.com AND comeet.co both appear in the wild.
    "comeet": re.compile(r"https?://(?:www\.)?comeet\.co(?:m)?/jobs/"
                         r"([a-z0-9._-]+)/", re.I),
    # Oracle: the tenant is the LEFTMOST host label, not the whole host.
    "oracle": re.compile(r"https?://([a-z0-9-]+)\.fa\.[a-z0-9-]+\."
                         r"oraclecloud\.com", re.I),
    "jobvite": re.compile(r"https?://jobs\.jobvite\.com/([a-z0-9-]+)", re.I),
    "pinpoint": re.compile(r"https?://([a-z0-9-]+)\.pinpointhq\.com", re.I),
    "keka": re.compile(r"https?://([a-z0-9-]+)\.keka\.com", re.I),
    "taleo": re.compile(r"https?://([a-z0-9-]+)\.taleo\.net", re.I),
    "join": re.compile(r"https?://join\.com/companies/([a-z0-9-]+)", re.I),
    # Zoho runs eight regional data centres and the tenant slug is NOT unique
    # across them, so the captured id is the FULL HOST — the .com-only pattern
    # this replaced made every .in/.eu/.com.au/.sa board invisible to the
    # miner and held the seed list at 30 against 260 hosts in the corpus.
    # com.au must precede com in the alternation or it truncates to ".com".
    "zohorecruit": re.compile(
        r"https?://([a-z0-9-]+\.zohorecruit\."
        r"(?:com\.au|com|eu|in|jp|ca|sa|uk))", re.I),
    # L8-SF-PODKEY: the pod host (career4.successfactors.com) is shared by
    # hundreds of customers; the customer is the company= query value.  The old
    # pattern keyed on the host label alone and collapsed 6 "tenants" out of
    # thousands.  The board is (pod, company) and tenant_of writes
    # "<pod host>/<company>" (company keeps its case; it is a census only --
    # successfactors_fetch is inert and nothing fetches career{N} hosts).
    "successfactors": re.compile(
        r"https?://(?P<pod>(?:career|performancemanager|hcm)[a-z0-9-]*\."
        r"successfactors\.(?:com|eu))/[^\s?#]*\?(?:[^\s#]*&)?"
        r"company=(?P<company>[A-Za-z0-9_.-]+)", re.I),
    "gem": re.compile(r"https?://jobs\.gem\.com/([a-z0-9-]+)", re.I),
    "wttj": re.compile(r"welcometothejungle\.com/[a-z]{2}/companies/"
                       r"([a-z0-9-]+)", re.I),
    "eightfold": re.compile(r"https?://([a-z0-9-]+)\.eightfold\.ai", re.I),
    "phenom_cx": re.compile(r"https?://([a-z0-9-]+)\.phenompeople\.com", re.I),
    # ClearCompany: the tenant is the apply.clearcompany.com/<slug> slug, or the
    # FULL legacy hrmdirect host (those boards now serve the ClearCompany
    # widget).  Two patterns, one family: PATTERN_FAMILY folds
    # clearcompany_hrm into tenants/clearcompany.csv.
    "clearcompany": re.compile(
        r"https?://apply\.clearcompany\.com/([a-z0-9-]+)", re.I),
    "clearcompany_hrm": re.compile(
        r"https?://(?P<tenant>[a-z0-9-]+\.hrmdirect\.com)", re.I),
    # isolved Hire / ApplicantPro share one platform; the id is the FULL host
    # because the same subdomain can exist on both brands.
    "isolvedhire": re.compile(
        r"https?://([a-z0-9-]+\.(?:isolvedhire|applicantpro)\.com)", re.I),
    # HealthcareSource: the client code in pm.healthcaresource.com/cs/<client>.
    "healthcaresource": re.compile(
        r"https?://pm\.healthcaresource\.com/(?:cs|CS)/([A-Za-z0-9_-]+)", re.I),
    # UKG Ready: the board is (host, company id); the tenant column holds
    # "<host>/<cid>" (see tenant_of).  Mined for coverage; NOT fetched --
    # atstail_fetch.OUT_OF_SCOPE says why.
    "ukgready": re.compile(
        r"https?://(secure\d*\.saashr\.com)/ta/(\d+)\.careers", re.I),
    "ukgready_api": re.compile(
        r"https?://(secure\d*\.saashr\.com)/ta/rest/ui/recruitment/companies/"
        r"(?:%7C|\|)(\d+)", re.I),
    # ADP MyJobs (not WorkforceNow, which adp_fetch covers).
    "adpmyjobs": re.compile(
        r"https?://myjobs\.adp\.com/([a-z0-9-]+)/cx", re.I),
    # PeopleClick: client_<x> in careers.peopleclick.com/careerscp/client_<x>/.
    "peopleclick": re.compile(
        r"https?://careers\.peopleclick\.com/careerscp/(client_[a-z0-9_]+)/",
        re.I),
    # Cornerstone OnDemand: <tenant>.csod.com/ux/ats/careersite/<id>/... ; group 2
    # is the careersite id (one tenant can own several), kept in careersite_ids.
    "cornerstone": re.compile(
        r"https?://([a-z0-9-]+)\.csod\.com/ux/ats/careersite/(\d+)", re.I),
}

PATTERN_FAMILY = {"clearcompany_hrm": "clearcompany",
                  "ukgready_api": "ukgready"}


def tenant_of(fam, m):
    """The tenant id a PATTERNS match stands for."""
    if fam.startswith("ukgready"):
        return f"{m.group(1)}/{m.group(2)}".lower()
    if fam == "successfactors":
        return f"{m.group('pod').lower()}/{m.group('company')}"
    return (m.groupdict().get("tenant") or m.group(1)).lower()

# Columns APPENDED after the shared tenant,n_rows,example_url,src, per family.
# company is filled by non-corpus channels; the id column is a resolver cache
# written by atstail_fetch.persist_ids and preserved here across re-mines.
EXTRA_COLS = {"clearcompany": ["company", "site_id"],
              "isolvedhire": ["company", "domain_id"],
              "healthcaresource": ["company"],
              "ukgready": ["company"], "adpmyjobs": ["company"],
              "peopleclick": ["company"],
              "successfactors": ["pod", "company_id"],
              # tenants/cornerstone.csv was hand-built: its own column order
              # includes the shared three, which _extra_cols() dedupes.
              "cornerstone": ["tenant", "company", "careersite_ids", "n_rows",
                              "example_url"]}
BASE_COLS = ("tenant", "n_rows", "example_url", "src")


def _extra_cols(fam, old_header):
    """Declared EXTRA_COLS, minus the shared four, plus any column the existing
    CSV carries that the miner does not produce (a hand-built schema survives)."""
    out = [c for c in EXTRA_COLS.get(fam, []) if c not in BASE_COLS]
    out += [c for c in (old_header or []) if c and c not in BASE_COLS and c not in out]
    return out
# Families whose tenants the magap scouts' *.boards.jsonl notes can seed.
MAGAP_FAMILIES = tuple(f for f in EXTRA_COLS if f != "successfactors")

# Hosts that are the VENDOR's own marketing/demo tenant rather than a customer.
SKIP = {"www", "jobs", "careers", "apply", "api", "app", "my", "secure",
        "eu", "us", "demo", "test", "example", "sandbox"}


def magap_rows(finds_dir):
    """{family: {tenant: (employer, board_url)}} from the scouts'
    *.boards.jsonl notes, matched with the same PATTERNS (hrmdirect included)."""
    out = {f: {} for f in MAGAP_FAMILIES}
    for path in sorted(glob.glob(os.path.join(finds_dir, "*.boards.jsonl"))):
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    d = json.loads(line)
                except ValueError:
                    continue
                u = d.get("board_url") or ""
                for pf, rx in PATTERNS.items():
                    fam = PATTERN_FAMILY.get(pf, pf)
                    m = rx.search(u) if fam in out else None
                    if not m:
                        continue
                    t = tenant_of(fam, m)
                    if t.split(".")[0] in SKIP or len(t) < 2:
                        continue
                    out[fam].setdefault(t, (d.get("employer") or "", u))
    return out


@contextlib.contextmanager
def _atomic_out(path):
    """open(path, "w") that never truncates `path` in place (2026-11-25,
    spec B11).  It was a plain open(..., "w"): every tenant fetcher reads
    these files, and a miner killed or crashed mid-family left that
    family's list empty or cut short -- the next fetch then ran against it.
    Writes <path>.tmp (not a *.csv: no tenants/*.csv reader sees it) and
    os.replace()s it on a clean exit; on any exception the .tmp goes and
    the old file stays whole."""
    tmp = path + ".tmp"
    f = open(tmp, "w", newline="", encoding="utf-8")
    try:
        yield f
        f.close()
        os.replace(tmp, path)
    except BaseException:
        f.close()
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise


def seed_rows(seed_dir, fam):
    """Rows of seed_dir/<fam>.csv keyed by tenant ({} when there is none)."""
    path = os.path.join(seed_dir or "", f"{fam}.csv")
    if not seed_dir or not os.path.exists(path):
        return {}
    with open(path, newline="", encoding="utf-8") as f:
        return {r["tenant"].strip(): r for r in csv.DictReader(f)
                if (r.get("tenant") or "").strip()}


def output_files():
    """Every tenants/<fam>.csv basename main() may write: one per key of its
    `found` map -- each PATTERNS family, plus the magap-seeded families
    (records are filed under PATTERN_FAMILY.get(k, k), which is always one
    of those keys).  run_all snapshots and restores EXACTLY these around the
    prelude (spec 2026-11-25 B11): other channels own other lists --
    phenom_discover_boards writes tenants/phenom.csv from a background
    chain, during the miner's window -- and a failed miner must never
    revert them."""
    return sorted({f"{fam}.csv" for fam in (*PATTERNS, *MAGAP_FAMILIES)})


def main(argv=None):
    global OUT_DIR
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("src", nargs="?", default=SRC,
                    help="master CSV (read only); same as --master")
    ap.add_argument("--master", help="master CSV to scan (read only)")
    ap.add_argument("--out-dir", help="write tenants/*.csv here, not %s" % OUT_DIR)
    ap.add_argument("--only", help="comma list of families to write")
    ap.add_argument("--magap", help="dir of scout *.boards.jsonl; adds "
                    "src=magap rows for the families that take them")
    ap.add_argument("--seed-dir", default=SEED_DIR,
                    help="tracked seed tenant lists merged as src=seed "
                    "(default %(default)s)")
    args = ap.parse_args(argv)
    src = args.master or args.src
    if args.out_dir:
        OUT_DIR = args.out_dir
    only = set(filter(None, (args.only or "").split(",")))
    if not os.path.exists(src):
        raise SystemExit(f"missing {src}")
    os.makedirs(OUT_DIR, exist_ok=True)
    mg = magap_rows(args.magap) if args.magap else {}
    found = {fam: defaultdict(lambda: [0, ""]) for fam in PATTERNS}
    wd_sites = defaultdict(lambda: defaultdict(int))
    cos = defaultdict(lambda: defaultdict(int))   # (family, tenant) -> company
    cs_ids = defaultdict(set)                     # cornerstone tenant -> careersite ids

    kept_n = {}
    n = 0
    with open(src, newline="", encoding="utf-8", errors="replace") as f:
        rd = csv.reader(f)
        head = next(rd)
        ci = head.index("company") if "company" in head else -1
        idx = [i for i, c in enumerate(head)
               if c in ("apply_url", "job_url")]
        for row in rd:
            n += 1
            for i in idx:
                if i >= len(row):
                    continue
                u = row[i]
                if not u or "://" not in u:
                    continue
                for fam, rx in PATTERNS.items():
                    m = rx.search(u)
                    if not m:
                        continue
                    gd = m.groupdict()
                    tenant = tenant_of(fam, m)
                    # SKIP names a leftmost host label.  A family whose id is
                    # a FULL host (zohorecruit, which needs the data centre)
                    # has to be tested on that label rather than on the whole
                    # string, or "www.zohorecruit.com" sails straight through.
                    if tenant.split(".")[0] in SKIP or len(tenant) < 2:
                        continue
                    # Both workday patterns write into ONE family so the
                    # tenant list stays a single file with a single schema.
                    key = "workday" if fam.startswith("workday") else \
                        PATTERN_FAMILY.get(fam, fam)
                    rec = found[key][tenant]
                    rec[0] += 1
                    if 0 <= ci < len(row) and row[ci].strip() \
                            and "company" in EXTRA_COLS.get(key, ()):
                        cos[(key, tenant)][row[ci].strip()] += 1
                    if not rec[1]:
                        rec[1] = u
                    if fam == "cornerstone":
                        cs_ids[tenant].add(m.group(2))
                    if key == "workday":
                        dom = ("myworkdaysite.com" if fam == "workday_site"
                               else "myworkdayjobs.com")
                        wd_sites[tenant][(gd["pod"].lower(), gd["site"],
                                          dom)] += 1
            if n % 200000 == 0:
                print(f"  scanned {n:,} rows", flush=True)

    print(f"scanned {n:,} rows of {os.path.basename(src)}\n", flush=True)
    summary = []
    for fam in MAGAP_FAMILIES:
        if mg.get(fam) and fam not in found:
            found[fam] = defaultdict(lambda: [0, ""])
    for fam, d in found.items():
        if only and fam not in only:
            continue
        seeds = seed_rows(args.seed_dir, fam) if fam != "workday" else {}
        if not d and not mg.get(fam) and not seeds:
            continue
        path = os.path.join(OUT_DIR, f"{fam}.csv")
        # PRESERVE ROWS THIS SCRIPT DID NOT PRODUCE.  It is the "sole producer"
        # of tenants/*.csv only for the corpus-mining CHANNEL; workday now also
        # has a Wayback/CXS channel (workday_discover_boards.py), and on
        # 2026-08-20 this function silently deleted 3,293 probed-live Workday
        # boards it had merged 4 minutes earlier -- run_all's prelude runs
        # between discovery and the fetch, so the fetch then ran against 1,869
        # boards instead of 5,176.  A row is kept when its `src` says another
        # channel found it.
        keep = []
        old_rows = []
        old_header = []
        hand_schema = False
        if os.path.exists(path):
            with open(path, newline="", encoding="utf-8") as f:
                rd_old = csv.DictReader(f)
                old_header = list(rd_old.fieldnames or [])
                # A hand-built CSV (blank/missing src) whose header has columns
                # the miner does not produce is kept row for row: its src says
                # "not mined", not "mined".
                hand_schema = any(c and c not in BASE_COLS for c in old_header)
                for r in rd_old:
                    old_rows.append(r)
                    s_ = (r.get("src") or "").strip()
                    if (s_ or "corpus") != "corpus" or (not s_ and hand_schema):
                        keep.append(r)
        with _atomic_out(path) as out:
            w = csv.writer(out)
            mine = set()
            if fam == "workday":
                # wd_domain is APPENDED, so every existing reader that
                # asks for tenant/wd_host/site by name keeps working.
                w.writerow(["tenant", "wd_host", "site", "n_rows",
                            "example_url", "wd_domain", "src"])
                for t, (cnt, ex) in sorted(d.items(),
                                           key=lambda kv: -kv[1][0]):
                    # One tenant can host several career SITES (External,
                    # Campus, ...); each needs its own CXS call, so emit them
                    # all rather than collapsing to the most common one.
                    #
                    # The SITE is matched case-insensitively by Workday's CXS
                    # API (measured 2026-10-10: CVS_Health_Careers and
                    # cvs_health_careers return the same 18,794 postings), and
                    # the master carries apply URLs in both spellings -- which
                    # wrote 1,900 case-only twin rows that workday_fetch then
                    # fetched in full twice.  Collapse on the lowercased site,
                    # summing the counts and keeping the most-seen spelling.
                    folded = {}
                    for (wd, site, dom), c in sorted(wd_sites[t].items(),
                                                     key=lambda kv: -kv[1]):
                        fk = (wd, site.lower(), dom)
                        if fk in folded:
                            folded[fk][1] += c
                        else:
                            folded[fk] = [site, c]
                    for (wd, _fs, dom), (site, c) in sorted(
                            folded.items(), key=lambda kv: -kv[1][1]):
                        mine.add((t, wd, site.lower(), dom))
                        w.writerow([t, wd, site, c, ex, dom, "corpus"])
                for r in keep:
                    k = (r.get("tenant", ""), r.get("wd_host", ""),
                         r.get("site", "").lower(),
                         r.get("wd_domain") or "myworkdayjobs.com")
                    if k in mine:
                        continue          # corpus found it too; one row is enough
                    mine.add(k)           # and two channel rows that differ only by case
                    w.writerow([r.get("tenant", ""), r.get("wd_host", ""),
                                r.get("site", ""), r.get("n_rows", ""),
                                r.get("example_url", ""),
                                r.get("wd_domain", ""), r.get("src", "")])
                kept_n[fam] = len(keep)
            else:
                extra = _extra_cols(fam, old_header)
                w.writerow(["tenant", "n_rows", "example_url", "src"] + extra)
                # A re-mine must not wipe the resolver cache (site_id /
                # domain_id) or the company a non-corpus channel supplied.
                prev = {r.get("tenant"): r for r in old_rows}
                seen_t = set()
                for t, (cnt, ex) in sorted(d.items(),
                                           key=lambda kv: -kv[1][0]):
                    seen_t.add(t)
                    # company: a hand/other-channel value wins, else the
                    # tenant's most common corpus company.
                    top = max(cos[(fam, t)].items(), key=lambda kv: kv[1],
                              default=("", 0))[0]
                    sf = dict(zip(("pod", "company_id"), t.split("/", 1))) \
                        if fam == "successfactors" else {}
                    # Provenance survives a find: a hand / other-channel row the
                    # corpus also sees stays non-corpus (blank -> "hand"), or the
                    # next mine whose master lacks it would drop it as mined.
                    ps = ((prev.get(t) or {}).get("src") or "").strip()
                    src_out = ps if ps else ("hand" if (t in prev and hand_schema) else "corpus")
                    w.writerow([t, cnt, ex, src_out]
                               + [((prev.get(t) or {}).get(c, "")
                                   or (seeds.get(t) or {}).get(c, "")
                                   or sf.get(c, "")
                                   or ("|".join(sorted(cs_ids[t], key=int))
                                       if c == "careersite_ids" else "")
                                   or (top if c == "company" else ""))
                                  for c in extra])
                for r in keep:
                    if r.get("tenant") in seen_t:
                        continue
                    seen_t.add(r.get("tenant"))
                    w.writerow([r.get("tenant", ""), r.get("n_rows", ""),
                                r.get("example_url", ""), r.get("src", "")]
                               + [r.get(c, "") for c in extra])
                for t, (emp, u) in sorted(mg.get(fam, {}).items()):
                    if t in seen_t:
                        continue
                    seen_t.add(t)
                    p = prev.get(t) or {}
                    w.writerow([t, 0, u, "magap"]
                               + [emp if c == "company" else p.get(c, "")
                                  for c in extra])
                for t, r in seeds.items():
                    if t in seen_t:
                        continue
                    seen_t.add(t)
                    p = prev.get(t) or {}
                    w.writerow([t, r.get("n_rows", "") or 0,
                                r.get("example_url", ""), "seed"]
                               + [p.get(c, "") or r.get(c, "") for c in extra])
                kept_n[fam] = len(keep)
        rows = sum(v[0] for v in d.values())
        summary.append((len(d), rows, fam, path))

    if any(kept_n.values()):
        print("  preserved from other discovery channels: "
              + ", ".join(f"{k}={v}" for k, v in sorted(kept_n.items()) if v))
    print(f"{'family':18}{'tenants':>9}{'url hits':>11}")
    for ntenant, rows, fam, path in sorted(summary, reverse=True):
        print(f"{fam:18}{ntenant:9d}{rows:11d}   -> {os.path.relpath(path)}")


if __name__ == "__main__":
    main()
