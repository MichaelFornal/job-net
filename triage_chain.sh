#!/bin/bash
# Load the feeds, then let each builder fill the one score column it owns.
cd "$(dirname "$0")" || exit 1
set -x
# Must precede the load: it re-joins the posted-date ledgers to contract_norm/*.jsonl
# and writes date_basis_index.json, which is how triage_load tells a real workday/icims
# date from our own crawl date. Skip it and those rows load as employer-published.
python3 date_basis_index.py             || exit 1
python3 triage_load.py --feed main      || exit 1
# --days 90, not the built-in 21: at 21 days every tag lane is window-starved
# between 2.3x and 4.7x (measured 2026-08-25), and lanes.ORDER_TERMS already
# sorts older rows behind fresher ones.  --per-company 8, not 3: a cap of 3 hid
# large local employers with over a thousand live rows each.
python3 lanes_build.py --days 90 --per-company 8  || exit 1
python3 ai_agency_build.py              || exit 1
python3 geo_lane.py                     || exit 1
python3 level.py                        || exit 1
# Last main-feed builder: it carries the ANALYZE.  Without sqlite_stat1 the
# partial score indexes are inert and every lane COUNT(*) is a full scan.
python3 ai_startup_build.py             || exit 1
python3 contract_pool.py                || exit 1
python3 triage_load.py --feed contract  || exit 1
echo "TRIAGE CHAIN COMPLETE"
