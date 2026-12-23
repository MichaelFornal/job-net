#!/usr/bin/env python3
"""
getro_fetch_jobs.py
Fetch EVERY job from every live Getro board listed in getro_job_boards.csv.

API (learned 2026-07-19; limits changed 2026-12-10 -- see getro_api.py):
    POST https://api.getro.com/api/v2/collections/{collection_id}/search/jobs
    body: {"hits_per_page": 50, "page": N}   # snake_case; 50 is now the ceiling (422 above)
    resp: {"results": {"jobs": [...], "count": <total>}}
    - 600 requests/minute per IP; getro_api.Client paces and handles 429s.
    - Python-urllib UA gets 403; browser UA is fine.

At 50 per page a full pass is ~32k requests (1000/page needed ~2.4k), so
GETRO_WORKERS threads (default 4) fetch boards in parallel, largest first by
the api_jobs count getro_check_live writes, all through one Client and its one
limiter (GETRO_RPS, default 9/s).  Each worker pages its own board serially.

Resumable: per-board state in getro_fetch_state.json; a board's jobs are only
written to getro_all_jobs.jsonl after the whole board fetched cleanly, so the
JSONL never contains partial boards. Re-run to retry failed/pending boards.

GETRO_DATA_DIR (default: this repo) relocates the boards CSV, the JSONL and
the state file -- the selftest and live smoke runs use it.

Output line: {"board_id", "board_name", "board_url", "job": {raw job minus location_details}}
"""

import csv
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from getro_api import HPP, Client

BASE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("GETRO_DATA_DIR") or BASE
BOARDS_CSV = os.path.join(DATA_DIR, "getro_job_boards.csv")
OUT_JSONL = os.path.join(DATA_DIR, "getro_all_jobs.jsonl")
STATE_JSON = os.path.join(DATA_DIR, "getro_fetch_state.json")


def load_state():
    if os.path.exists(STATE_JSON):
        with open(STATE_JSON, encoding="utf-8") as f:
            return json.load(f)
    return {}


def save_state(state):
    tmp = STATE_JSON + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f)
    os.replace(tmp, STATE_JSON)


def fetch_board(client, cid):
    """Fetch all jobs for one collection. Returns (jobs, reported_count)."""
    jobs = []
    page = 0
    count = None
    while True:
        data = client.post(cid, "search/jobs",
                           {"hits_per_page": HPP, "page": page})
        res = data.get("results", {})
        batch = res.get("jobs", [])
        if count is None:
            count = res.get("count", 0)
        for j in batch:
            j.pop("location_details", None)  # geo points, bulky, unused
        jobs.extend(batch)
        page += 1
        if not batch or len(jobs) >= count:
            break
    return jobs, count


def _api_jobs(board):
    """getro_check_live's job count for ordering; blank or junk sorts as 0."""
    try:
        return int(board.get("api_jobs") or 0)
    except ValueError:
        return 0


def main(client=None, workers=None):
    with open(BOARDS_CSV, encoding="utf-8") as f:
        boards = [r for r in csv.DictReader(f) if r["status"] == "live"]
    # Largest first, so a 100k-job board is not the last thing running.
    boards.sort(key=lambda r: (-_api_jobs(r), int(r["collection_id"])))

    state = load_state()
    done = {k for k, v in state.items() if v.get("status") == "done"}
    todo = [b for b in boards if b["collection_id"] not in done]
    print(f"{len(boards)} live boards, {len(done)} already done, {len(todo)} to fetch",
          flush=True)

    if client is None:
        client = Client()
    if workers is None:
        workers = int(os.environ.get("GETRO_WORKERS") or 4)

    total_jobs = sum(v.get("fetched", 0) for v in state.values()
                     if v.get("status") == "done")
    failed = []
    t0 = time.time()
    lock = threading.Lock()   # the JSONL, the state file and stdout

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futs = {pool.submit(fetch_board, client, int(b["collection_id"])): b
                for b in todo}
        for i, fut in enumerate(as_completed(futs), 1):
            # pop, not index: a finished future holds its board's rows, and a
            # full pass is ~1.58M rows (~6.8 GB parsed) if none is released.
            b = futs.pop(fut)
            cid = b["collection_id"]
            name = b["name"].strip()
            with lock:
                try:
                    jobs, count = fut.result()
                except Exception as e:
                    print(f"[{i}/{len(todo)}] FAIL {name} ({cid}): {e}",
                          flush=True)
                    state[cid] = {"status": "failed", "error": str(e)}
                    save_state(state)
                    failed.append(name)
                    continue

                with open(OUT_JSONL, "a", encoding="utf-8") as out:
                    for j in jobs:
                        out.write(json.dumps({
                            "board_id": int(cid),
                            "board_name": name,
                            "board_url": b["board_url"],
                            "job": j,
                        }, ensure_ascii=False) + "\n")

                total_jobs += len(jobs)
                state[cid] = {"status": "done", "count": count,
                              "fetched": len(jobs), "name": name}
                save_state(state)
                note = "" if len(jobs) == count else f"  (reported {count})"
                rate = (time.time() - t0) / i
                eta_min = rate * (len(todo) - i) / 60
                print(f"[{i}/{len(todo)}] {name} ({cid}): {len(jobs)} jobs{note}"
                      f"  | total {total_jobs}  | eta {eta_min:.0f}m", flush=True)

    print(client.stats_line(), flush=True)
    print(f"\nDone. {total_jobs} job rows in {OUT_JSONL}", flush=True)
    if failed:
        print(f"{len(failed)} boards failed (re-run to retry): "
              + ", ".join(failed[:20]), flush=True)


if __name__ == "__main__":
    main()
