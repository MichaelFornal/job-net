#!/usr/bin/env python3
"""date_basis.py — who actually produced the `posted` date on a row.

The bug this exists to stop: on 2026-08-18, 57% of the rows stamped
`posted = 2026-08-18` were not posted that day.  The date was the day some
INTERMEDIARY first saw the job — Getro's talent network, an aggregator's
crawler, or ours.  The underlying posting can be arbitrarily old, so a queue
sorted `posted DESC` puts stale and already-filled roles at the very top.

Measured over the 3,748 triage rows dated 2026-08-18:

    employer's own ATS published it              1,625   43%
    Getro created_at (network ingest)            1,001   27%
    aggregator ingest (himalayas/jobgether/...)    868   23%
    our crawler's first sight                      253    7%

Two places in this repo say so outright:

  * getro_build_sheet.py:84-86 sets posted from `job.created_at`, and its own
    legend at :284 calls the column "First-seen posting date (UTC)".  Getro is
    87.7% of the master corpus.
  * workday_fetch.py:397-400 falls back to TODAY_S when `postedOn` carries no
    signal.  Same shape in icims_fetch.py:443 and atstail_fetch.posted_for().

The fetchers ALREADY know which dates are real: every *_posted_ledger.json
carries a `precision` per job.  `precision` is not a column in
all_jobs_master.csv, so it dies at the fetcher.  date_basis_index.py recovers
it for the mixed sources; this module holds the per-source part.

DO NOT REUSE startup_build.EXCL_SRC FOR THIS.
That set is imported as AGGREGATORS by triage/lanes.py:52-55 and
triage_load.py:442, and it is wrong here twice over: it lists workday, oracle,
icims and adp (employer ATSes, not republishers) and it does NOT list getro —
the single largest mis-dated bucket.  Reusing it would mark 1,001 rows
trustworthy and 585 rows untrustworthy, both backwards.  EXCL_SRC denies a
startup TIER; it was never a statement about dates.
"""

# ---------------------------------------------------------------------------
# The four bases.  Ordered by how much the date can be trusted to mean "this
# role opened on this day".
# ---------------------------------------------------------------------------
EMPLOYER = "employer"      # the employer's own ATS/board published this date
NETWORK = "network"        # a talent network's ingest date (Getro created_at)
AGGREGATOR = "aggregator"  # a republisher's listing date
FIRST_SEEN = "first_seen"  # the day OUR crawler first saw it; not a real date

# Everything except EMPLOYER means "this is not when the employer posted it".
WEAK = frozenset((NETWORK, AGGREGATOR, FIRST_SEEN))

# Human-readable pill text for the triage card.
LABEL = {
    EMPLOYER: "",                    # the normal case needs no pill
    NETWORK: "network ingest date",
    AGGREGATOR: "aggregator listing date",
    FIRST_SEEN: "first-seen date",
}

# ---------------------------------------------------------------------------
# Sources whose `posted` comes from the employer's own posting record.  A blank
# date here means the ATS published none — which is honest, and the
# `(posted = '') ASC` guard in lanes.posted_terms() already handles it.
# ---------------------------------------------------------------------------
_EMPLOYER_SRC = {
    # verified: real ISO/epoch date straight off the employer's ATS
    "greenhouse", "lever", "ashby", "smartrecruiters", "breezy", "workable",
    "recruitee", "oracle", "adp", "jazzhr", "teamtailor", "bullhorn",
    "eightfold",
    # Plan 3 (2026-11-18): bigtech_fetch's Amazon / Apple career sites, the
    # sitemap_jobs fetcher (JobPosting JSON-LD on the employer's own page) and the
    # five atstail families added in Plan 3.  ukgready is registered for the day
    # it is fetched; it is OUT_OF_SCOPE (robots.txt) today.
    "amazon", "apple", "clearcompany", "isolvedhire", "healthcaresource",
    "ukgready", "adpmyjobs", "peopleclick", "sitemap",
    # MMA publishes an employer date twice over: the listing's schema.org
    # JobPosting carries `datePosted`, and the sitemap <lastmod> IS the publish
    # date (ads auto-expire at 30 days, so the sitemap holds only live ads and
    # its dates span exactly that window).  Registered here or DEFAULT =
    # AGGREGATOR marks the whole lane date_weak and the `date_weak ASC` leg of
    # MAGOV_TERMS goes inert — the failure this module records for aigig.
    "magov-mma",
    # CivicPlus /Jobs.aspx carries a machine-readable <span id="jobStartDate_N"
    # style="display:none">5/14/2026 12:00:00 AM</span> beside every listing --
    # the employer's own posting date, not a first-seen guess.  Verified on
    # a live town site 2026-09-03.
    "magov-civicplus",
    # verified via their ledgers' `precision` — a real upstream field, frozen
    # only so it cannot drift forward on a re-run
    "paycom",   # datePosted
    "gem",      # firstPublished
    "comeet",   # time_updated
    "notion",   # created_time on the company's own Notion board
    "dover",    # created
    "yc",       # relative text ("about 2 months"), coarse but employer-derived
    # bamboohr leaves posted BLANK unless the per-job detail call is enabled
    # (ats_fetch.py:688-692) — undated, never fabricated.
    "bamboohr",
    "phenom",   # postedDate off the employer's own Phenom career site
    # 2026-10-23: workable_feed_fetch.py, Workable's XML syndication feed.
    # Its <date> equals ats-workable's published_on for 46,664 of 53,884
    # shared shortcodes; the earliest of a multi-location posting's dates is
    # kept, which matches 9,678 of 10,374.  Unlike `workable-dir` below (the
    # directory re-dates its listings) this IS the employer's date.
    "workable-feed",
    "usajobs",  # positionOpenDate / PublicationStartDate, published by the agency
    # 2026-08-20 additions.  All three read a real upstream field and keep NO
    # ledger, so there is nothing to fall back to and nothing to demote:
    "ukg",          # PostedDate off the UKG Pro board (496 distinct dates)
    "neogov",       # PostingDate, published by the agency (436 distinct)
    "cornerstone",  # postingEffectiveDate (689 distinct)
    # 2026-09-01: aigig_fetch.py's vendor-board door.  These are the SAME five
    # ATS APIs already listed above, fetched under their own source names so
    # the AI-gig pipe can run without run_all.py -- the date field read is
    # identical in each case (ashby publishedAt, lever createdAt, workable
    # published_on, smartrecruiters releasedDate, greenhouse first_published).
    #
    # They must be named here and not left to DEFAULT.  DEFAULT is AGGREGATOR,
    # so an unregistered source is stamped date_weak=1 -- which would demote
    # Scale AI's real publish dates (spanning 2023-06 to 2026-08) to the same
    # rank as a crawl date, and make `date_weak ASC` in AIGIG_TERMS inert
    # because every row in the lane would be weak.
    "aigig-ashby", "aigig-greenhouse", "aigig-lever", "aigig-workable",
    "aigig-smartrecruiters",
    # 2026-09-03: fellowship_build's doors.  `fellow-roster` is a human reading
    # the operator's OWN programme page and writing the cohort date down with
    # the day they checked it; `fellow-page` is fellow_fetch reading the same
    # page.  Either way the date is a deadline the operator published, with no
    # intermediary -- employer-clean by construction, and the most trustworthy
    # date in this repo rather than the least.
    #
    # REGISTERING THESE IS NOT OPTIONAL.  DEFAULT is AGGREGATOR, so an
    # unregistered source stamps date_weak=1 on every row it contributes and
    # the `date_weak ASC` leg of lanes.FELLOW_TERMS goes inert across the whole
    # lane -- the same failure the aigig-* and npo-* blocks above were added to
    # prevent.
    "fellow-roster", "fellow-page",
    # A cohort run on the operator's own ATS -- Anthropic Fellows is on
    # Anthropic's own board.  Fetched under its own source name so this pipe
    # can run without run_all.py, the aigig-* precedent.
    "fellow-greenhouse", "fellow-ashby", "fellow-lever",
    # ---- aiconsult (2026-09-22) -------------------------------------------
    # The AI-consultancy roster hits each firm's OWN board by slug and keeps the
    # date that board publishes, so these are employer-clean for exactly the
    # reason the bare vendor names above are.  REGISTERING THEM IS NOT OPTIONAL:
    # triage_load.py:718-722 calls basis_of() at load time and DEFAULT is
    # AGGREGATOR, so an unregistered source stamps date_weak=1 on every row and
    # the aiconsult lane's `date_weak ASC` leg would sort an axis that is 1
    # everywhere -- inert, and silently so.  These were first written into
    # _AGGREGATOR_SRC by mistake (it also ends in a "workable-*" entry); the
    # check that caught it is basis_of("acon-greenhouse") == EMPLOYER, which is
    # worth keeping in the selftest for whoever adds the next family.
    "acon-greenhouse", "acon-lever", "acon-ashby", "acon-smartrecruiters",
    "acon-workable", "acon-recruitee", "acon-rippling", "acon-breezy",
    "acon-bamboohr",
    # A careers page that publishes a real date on the posting itself.
    "acon-site",
    # websweep/build.py: a verify agent read the date off the employer's own
    # posting/ATS record (or the employer's own HN/Reddit post).  A "N days ago"
    # reading off a republisher card is filed as websweep-relative (NETWORK).
    "websweep",
    # ffadj/: read straight off the employer's ATS, or off the employer's page by a
    # sweep agent.  A relative date off a card is filed as ffadj-relative (NETWORK).
    "ffadj",
    # maai/offpipe.py: the MA AI off-pipe sweep read the date off the employer's own
    # posting.  A relative "N days ago" off a card is maweb-relative (NETWORK).
    "maweb",
    # magap/load.py: the MA gap sweep read the date off the employer's own posting
    # or ATS record.  A relative "N days ago" off a card is magap-relative (NETWORK).
    "magap",
}

# ---------------------------------------------------------------------------
# Talent networks.  Not republishers in the aggregator sense — these are real
# curated boards — but the date is when the job entered the NETWORK, not when
# the employer opened it.  A company joining a Getro network gets every one of
# its already-open roles stamped with the day it joined.
# ---------------------------------------------------------------------------
# The nonprofit sector's own boards.  NETWORK and not EMPLOYER because the
# date is the BOARD's record of the posting, not the employer's ATS: 80,000
# Hours' Algolia index carries `posted_at` as an epoch, Foundation List
# publishes schema.org `datePosted` on each job page, and both Chronicles put
# an RFC-822 pubDate in their Madgex RSS.  All real dates, none of them
# straight off the employer -- exactly getro's shape.
#
# REGISTERING THESE IS NOT OPTIONAL.  date_basis.DEFAULT is AGGREGATOR, so an
# unregistered source stamps date_weak=1 on every row it contributes and the
# `date_weak ASC` leg of NPO_TERMS goes inert across the whole lane.
_NETWORK_SRC = {"getro",
                "npo-80000hours", "npo-foundationlist", "npo-chronicle",
                "npo-philanthropy", "npo-workforgood", "npo-impactpool",
                # Idealist's `published` is an epoch set when the EMPLOYER
                # posts; measured 100% coverage over 2,382 rows, spread
                # 2026-01-21..2026-09-03.  Not a crawl date, not a cluster.
                "npo-idealist", "npo-insidehighered",
                # websweep/build.py: a relative "N days ago" read off a card.
                "websweep-relative",
                "ffadj-relative", "maweb-relative", "magap-relative"}

# ---------------------------------------------------------------------------
# Republishers and job boards: the date is when THAT platform listed the job.
# Most are already is_agg=1 via EXCL_SRC and therefore already sort last; they
# are enumerated anyway so the basis pill is right and so `--audit` can tell a
# deliberate classification from an unseen source.
# ---------------------------------------------------------------------------
_AGGREGATOR_SRC = {
    "himalayas", "jobgether", "careerjet", "torre", "remoteleaf", "themuse",
    "adzuna", "jobicy", "remoteio", "hubstafftalent", "powertofly",
    "braintrust", "arbeitsagentur", "web3career", "cryptojobslist",
    "cryptocurrencyjobs", "remoteok", "weworkremotely", "remotive",
    "workingnomads", "justremote", "dynamitejobs", "jobspresso", "nofluffjobs",
    "getonbrd", "arbeitnow", "pythonorg", "larajobs", "vuejobs", "dribbble",
    "mindtheproduct", "elixirjobs", "authenticjobs", "landingjobs",
    # 2026-09-01: aigig_fetch.py's AI-tagged marketplace slices.  Same
    # platforms as the untagged entries above and the same listing-date
    # semantics; named separately only because they are a different query.
    "remoteok-ai", "remoteok-ml", "remotive-ai", "jobicy-eng", "jobicy-data",
    "braintrust-mkt",
    # 2026-09-30: web-sweep channels wired as pipes.  aijobs = JBoard
    # posted_at; aijobsmap's datePosted is ITS first-seen date for an
    # Indeed/LinkedIn job and re-surfaces months-old reqs; aiengineerjobs
    # datePosted == sitemap lastmod; dice postedDate / roberthalf date_posted
    # are the staffing listing's date, often a repost.
    "aijobs", "aijobsmap", "aiengineerjobs", "dice", "roberthalf",
    # 2026-09-16: workable_dir_fetch.py, Workable's own US job directory.  Its
    # `created` is the DIRECTORY's listing date, not the employer's: measured
    # against apply.workable.com for the same postings, directory 2026-09-15
    # vs published_on 2026-04-21 / 2026-05-06 / 2026-05-11.  Same platform as
    # `workable` above, different -- and much weaker -- date field.
    "workable-dir",
    # Plan 3 (2026-11-18): NLX / Built In / Wellfound are republishers, and
    # Simplify's `posted` is Simplify's own listing date, not the employer's.
    "nlx", "builtin", "wellfound", "simplify",
}

# ---------------------------------------------------------------------------
# Sources with NO upstream date at all — the ledger date IS the crawl date.
# rippling_build_sheet.py:13 and personio_build_sheet.py:24 both say so in as
# many words ("first-seen date ... NOT blank").
# ---------------------------------------------------------------------------
# rippling LEFT this set 2026-08-24: rippling_fetch_jobs.py now reads the
# per-job detail endpoint, which publishes the employer's createdOn (present
# on 60/60 sampled postings).  It is MIXED, not employer-clean -- the
# *.rippling-ats.com tenant boards publish no date at all -- and
# date_basis_index.py resolves that per row from the master's
# posted_precision column.
_FIRST_SEEN_SRC = {"personio", "jobvite",
                   # focus/extra.py: corpus-only and sweeper-only fit jobs; posted is the day
                   # fresh.db / the corpus first saw the row, not an employer date.
                   "focus-extra",
                   # aiconsult: a consultancy careers page that lists a title
                   # and a link and no date at all -- the same honest weakness
                   # as magov-town below, and marked for it rather than dressed
                   # up with a crawl date pretending to be a posting date.
                   "acon-undated",
                   # CivicPlus /Jobs.aspx renders a title and a link and
                   # no date at all, so a town row is dated the day we
                   # first saw it and is honestly marked weak for it.
                   # The generic sitemap fallback, for towns on a CMS with no
                   # dated job module.  Honestly weak; magov-civicplus is not.
                   "magov-town",
                   # Greenhouse returns first_published AND updated_at, and
                   # they disagree by weeks.  aigig_fetch.p_greenhouse prefers
                   # the real one and re-labels the row to this source name
                   # when only updated_at exists, because updated_at moves
                   # whenever anyone edits the req -- it is an edit date
                   # wearing a posting date's clothes.
                   "aigig-greenhouse-updated",
                   # A programme page that publishes no date at all -- the
                   # magov-town case.  The row is dated the day we first saw
                   # it and is honestly marked weak for it.  `fellow-page`,
                   # which reads a published deadline, is not.
                   "fellow-undated"}

# ---------------------------------------------------------------------------
# Mixed sources: a real date when the board publishes one, our crawl date when
# it does not.  Per-ROW resolution only — date_basis_index.py rebuilds the set
# of job ids that fell back, straight out of the ledgers' `precision` field.
#
#   workday  workday_fetch.py:385-408   ledger, precision relative|30plus|first_seen
#   icims    icims_fetch.py:443         ledger, precision portal|api|first_seen
#   the rest atstail_fetch.posted_for() real date wins, else the ledger; a job
#            is only WRITTEN to that ledger when the real date was missing, so
#            presence alone means the date was fabricated.
# ---------------------------------------------------------------------------
MIXED_SRC = {"workday", "icims", "pinpoint", "keka", "join", "zohorecruit",
             "taleo", "wttj",
             # 2026-08-20.  Each keeps a *_posted_ledger.json whose `precision`
             # says per row whether the date was published or invented:
             #   manatal  first_seen 850 / date_posted 89   (90% fabricated)
             #   radancy  rss_feed 30,901 / list_date 10,708 /
             #            first_seen 28,491                 (41% fabricated)
             #   dayforce first_seen when the portal publishes none
             # Without these here they would read as clean employer dates.
             "manatal", "radancy", "dayforce",
             # 2026-08-24: real createdOn from the job detail endpoint where
             # there is one, ledger crawl date for the tenant boards and for
             # any posting whose detail fetch failed.  Unlike the others this
             # one states its precision as a COLUMN in rippling_jobs_master
             # .csv, which is the pair date_basis_index.MASTER_PRECISION reads.
             "rippling"}

# A source nobody has classified is assumed to be a republisher.  This fails in
# the safe direction: an unclassified source gets demoted rather than promoted
# into the fresh cuts, and the basis pill makes it visible so it gets fixed.
DEFAULT = AGGREGATOR

_MAP = {}
for _s in _EMPLOYER_SRC:
    _MAP[_s] = EMPLOYER
for _s in _NETWORK_SRC:
    _MAP[_s] = NETWORK
for _s in _AGGREGATOR_SRC:
    _MAP[_s] = AGGREGATOR
for _s in _FIRST_SEEN_SRC:
    _MAP[_s] = FIRST_SEEN

SOURCE_BASIS = dict(_MAP)


def basis_of(source, posted="", fabricated=False):
    """-> one of EMPLOYER / NETWORK / AGGREGATOR / FIRST_SEEN.

    `fabricated` is the per-row answer for a MIXED_SRC source, from
    date_basis_index: True means the ledger shows this job id fell back to a
    crawl date.  It is ignored for every other source, whose basis is a
    property of the source itself.

    A blank `posted` is left EMPLOYER-clean on purpose: blank is not a wrong
    date, it is the absence of one, and lanes.posted_terms() already sorts
    those out separately.  Marking blanks weak would double-penalise them.
    """
    src = (source or "").strip().lower()
    if src in MIXED_SRC:
        return FIRST_SEEN if fabricated else EMPLOYER
    return _MAP.get(src, DEFAULT)


def is_weak(basis):
    """1 when the date is not the employer's, for the int column lanes sort on."""
    return 1 if basis in WEAK else 0


def audit(sources):
    """-> sorted list of source names with no deliberate classification.

    Drift check: a new fetcher lands, its source falls to DEFAULT, and nothing
    complains.  run_all can call this and print what it finds.
    """
    known = set(_MAP) | MIXED_SRC
    return sorted({(s or "").strip().lower() for s in sources} - known - {""})


if __name__ == "__main__":
    import os
    import sqlite3
    import sys

    db = sys.argv[1] if len(sys.argv) > 1 else os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "triage.db")
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    srcs = [r[0] for r in con.execute("SELECT DISTINCT source FROM jobs")]
    missing = audit(srcs)
    print(f"{len(srcs)} sources in {os.path.basename(db)}; "
          f"{len(srcs) - len(missing)} classified")
    counts = dict(con.execute(
        "SELECT source, COUNT(*) FROM jobs GROUP BY source"))
    for b in (EMPLOYER, NETWORK, AGGREGATOR, FIRST_SEEN):
        n = sum(counts.get(s, 0) for s in srcs
                if s and basis_of(s) == b and s not in MIXED_SRC)
        print(f"  {b:11s} {n:>8,} rows")
    print(f"  {'mixed':11s} {sum(counts.get(s, 0) for s in MIXED_SRC):>8,} rows"
          f"  (per-row, via date_basis_index.py)")
    if missing:
        print(f"\nUNCLASSIFIED (falling back to {DEFAULT}):")
        for s in missing:
            print(f"  {s:24s} {counts.get(s, 0):>7,} rows")
