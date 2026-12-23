#!/usr/bin/env python3
"""baseline_io.py -- one reader for baseline_job_keys_<date>.jsonl[.gz].

Baselines are written plain (.jsonl) by extract_baseline_keys.py and gzipped by
chain_retention.py once they are older than the newest three.  Every reader goes
through here so a .gz and its .jsonl are interchangeable.

content_sha() hashes the DECOMPRESSED bytes: a .gz has the same sha as the
.jsonl it came from, so panel_build's content-hash dedupe (and the sha already
stored in panel.db's snapshots table) is unchanged by compression.
"""
import gzip
import hashlib
import json
import os
import re

FILE_RE = re.compile(r"^baseline_job_keys_(\d{4}-\d{2}-\d{2})\.jsonl(\.gz)?$")


def _open_text(path):
    if path.endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8", errors="replace")
    return open(path, encoding="utf-8", errors="replace")


def open_keys(path):
    """Yield job_keys.  Each line is a JSON string, so strip the quotes rather
    than paying json.loads on ~4.7M lines per snapshot (panel_build's parsing)."""
    with _open_text(path) as fh:
        for line in fh:
            line = line.strip()
            if len(line) > 2 and line[0] == '"' and line[-1] == '"':
                yield line[1:-1].replace('\\"', '"').replace("\\\\", "\\")
            elif line:
                yield line


def open_json_keys(path):
    """Yield keys via json.loads -- the exact (slower) parse new_jobs_build has
    always used; correct for \\n and unicode escapes that open_keys leaves raw."""
    with _open_text(path) as fh:
        for ln in fh:
            if ln.strip():
                yield json.loads(ln)


def content_sha(path, blocks=None):
    """sha256 of the decompressed bytes (full file)."""
    h = hashlib.sha256()
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 22), b""):
            h.update(chunk)
    return h.hexdigest()


def list_baselines(base):
    """[(date, path)] ascending by date, both suffixes, one entry per date
    (.jsonl preferred over .jsonl.gz)."""
    by_date = {}
    for name in os.listdir(base):
        m = FILE_RE.match(name)
        if not m:
            continue
        day, gz = m.group(1), bool(m.group(2))
        if day not in by_date or (by_date[day].endswith(".gz") and not gz):
            by_date[day] = os.path.join(base, name)
    return sorted(by_date.items())
