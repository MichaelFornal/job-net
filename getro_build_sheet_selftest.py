#!/usr/bin/env python3
"""getro_build_sheet_selftest.py -- temp dirs only; the live JSONL/CSVs are never opened.

    python3 getro_build_sheet_selftest.py

getro_jobs_master.csv (all_jobs_build reads it) is always written;
Getro_All_Jobs_<date>.xlsx and its overflow file getro_jobs_pdl_only.csv
(no reader, 2026-12-20) only with GETRO_XLSX=1.
"""
import csv
import json
import os
import shutil
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import getro_build_sheet as G  # noqa: E402


def _job(jid, title, board, created=1765000000):
    return {"board_name": board, "board_url": f"https://{board.lower().replace(' ', '')}.example",
            "job": {"id": jid, "title": title, "slug": f"s{jid}", "url": f"https://acme.example/{jid}",
                    "created_at": created, "organization": {"name": "Acme", "slug": "acme"},
                    "locations": ["Boston, MA, USA"], "work_mode": "remote"}}


def _setup(d):
    with open(os.path.join(d, "getro_all_jobs.jsonl"), "w") as fh:
        fh.write(json.dumps(_job(1, "FDE", "Board A")) + "\n")
        fh.write(json.dumps(_job(1, "FDE", "Board B")) + "\n")          # same id: merged
        fh.write(json.dumps(_job(2, "AI Engineer", G.PDL_BOARD)) + "\n")
        fh.write('{"truncated\n')                                       # killed writer's tail
    with open(os.path.join(d, "getro_job_boards.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["name", "board_url", "host_type"])
        w.writerow(["Board A", "https://boarda.example", "getro"])
    G.IN_JSONL = os.path.join(d, "getro_all_jobs.jsonl")
    G.BOARDS_CSV = os.path.join(d, "getro_job_boards.csv")
    G.STATE_JSON = os.path.join(d, "getro_fetch_state.json")
    G.OUT_CSV = os.path.join(d, "getro_jobs_master.csv")
    G.PDL_CSV = os.path.join(d, "getro_jobs_pdl_only.csv")
    G.OUT_XLSX = os.path.join(d, "Getro_All_Jobs_2026-12-20.xlsx")


def _master_rows(d):
    with open(os.path.join(d, "getro_jobs_master.csv"), newline="") as fh:
        return list(csv.DictReader(fh))


def xlsx_off_by_default():
    d = tempfile.mkdtemp()
    old, cap = os.environ.pop("GETRO_XLSX", None), G.XLSX_ROW_CAP
    try:
        _setup(d)
        G.XLSX_ROW_CAP = 1                          # would split, if the workbook ran
        G.main()
        rows = _master_rows(d)
        assert sorted(r["getro_job_id"] for r in rows) == ["1", "2"], rows
        assert [r["board_count"] for r in rows if r["getro_job_id"] == "1"] == ["2"], rows
        assert sorted(os.listdir(d)) == ["getro_all_jobs.jsonl", "getro_job_boards.csv",
                                         "getro_jobs_master.csv"], os.listdir(d)
    finally:
        G.XLSX_ROW_CAP = cap
        if old is not None:
            os.environ["GETRO_XLSX"] = old
        shutil.rmtree(d)


def xlsx_on_with_env():
    d = tempfile.mkdtemp()
    old, cap = os.environ.get("GETRO_XLSX"), G.XLSX_ROW_CAP
    try:
        _setup(d)
        os.environ["GETRO_XLSX"] = "1"
        G.XLSX_ROW_CAP = 1
        G.main()
        left = set(os.listdir(d))
        assert {"getro_jobs_master.csv", "Getro_All_Jobs_2026-12-20.xlsx",
                "getro_jobs_pdl_only.csv"} <= left, left
        assert len(_master_rows(d)) == 2
    finally:
        G.XLSX_ROW_CAP = cap
        if old is None:
            os.environ.pop("GETRO_XLSX", None)
        else:
            os.environ["GETRO_XLSX"] = old
        shutil.rmtree(d)


TESTS = [xlsx_off_by_default, xlsx_on_with_env]

if __name__ == "__main__":
    fails = 0
    for t in TESTS:
        try:
            t()
            print(f"PASS {t.__name__}")
        except BaseException as e:  # noqa: BLE001
            import traceback
            fails += 1
            print(f"FAIL {t.__name__}: {type(e).__name__}: {e}")
            traceback.print_exc()
    print(f"{len(TESTS) - fails}/{len(TESTS)} passed")
    sys.exit(1 if fails else 0)
