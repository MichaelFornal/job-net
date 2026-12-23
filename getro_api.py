#!/usr/bin/env python3
"""getro_api.py — the one api.getro.com client getro_fetch_jobs.py and
getro_fetch_pdl.py share.

Two limits shape it (measured 2026-12-10, spec
docs/superpowers/specs/2026-12-10-getro-rate-limited-fetch-design.md):

  * hits_per_page <= 50 on search/jobs and search/companies.  Above it every
    request answers HTTP 422 "hits_per_page: must be less than or equal to 50"
    (1000 worked through 2026-12-07).  HPP is that ceiling; post() refuses a
    bigger body before sending it.
  * 600 requests a minute per IP.  Past it: HTTP 429 "You exceeded the request
    limit of 600rpm.", no rate-limit headers.  One Limiter per process hands
    out send slots 1/rate apart (GETRO_RPS, default 9 = 540/min), and a 429
    pauses EVERY worker: the shared next slot moves out by a cooldown (15 s,
    doubling on consecutive 429s, at most 60 s) and the rate drops 10% (floor
    3/s, never raised again in a run).  The budget is per IP and shared with
    anything else hitting Getro, so the client adapts rather than assuming it
    owns all 600.

Retries: a 429 waits and retries without spending a try (at most max_429 per
request).  422 means the request itself is wrong and raises at once.
Anything else -- 5xx, 403, a timeout, a dropped connection, a 200 that is not
JSON -- spends one of `tries` (4), backing off 5 / 15 / 45 s.
"""

from __future__ import annotations

import json
import os
import threading
import time

HPP = 50
URL = "https://api.getro.com/api/v2/collections/{cid}/{path}"
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
      "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36")
RATE_FLOOR = 3.0
COOLDOWN_S = 15.0
COOLDOWN_MAX_S = 60.0


class GetroError(RuntimeError):
    pass


class Limiter:
    """Send slots 1/rate apart, shared by every thread of the process."""

    def __init__(self, rate: float, clock=time.monotonic, sleep=time.sleep):
        self.rate = float(rate)
        self._clock = clock
        self._sleep = sleep
        self._lock = threading.Lock()
        self._next = None
        self._penalized_at = float("-inf")
        self._epoch = 0             # bumped by every applied penalty

    def acquire(self) -> None:
        """Wait for this caller's send slot.  A slot reserved before a
        penalty that lands while the caller sleeps would fall inside the
        cooldown, so the caller reserves again past it (and the send it would
        have made cannot draw a 429 that reads as a second burst)."""
        while True:
            with self._lock:
                now = self._clock()
                slot = now if self._next is None else max(now, self._next)
                self._next = slot + 1.0 / self.rate
                epoch = self._epoch
            wait = slot - self._clock()
            if wait > 0:
                self._sleep(wait)
            with self._lock:
                if self._epoch == epoch:
                    return

    def penalize(self, cooldown_s: float, sent_at: float | None = None) -> bool:
        """A 429: push the next slot out by cooldown_s and cut the rate 10%.

        Returns False, changing nothing, when the 429 answers a request sent
        before the current penalty began: that request was already in flight
        (up to one per worker), so its 429 is the same burst, and counting it
        again would stack cooldowns and cut the rate once per worker.
        """
        with self._lock:
            if sent_at is not None and sent_at < self._penalized_at:
                return False
            now = self._clock()
            base = now if self._next is None else self._next
            self._next = max(base, now + cooldown_s)
            self.rate = max(RATE_FLOOR, self.rate * 0.9)
            self._penalized_at = now
            self._epoch += 1
            return True


_local = threading.local()


def _requests_transport(url: str, body: dict, timeout: float):
    """(status, text) over one keep-alive requests.Session per thread.
    A requests exception comes back as status 0 with its name and message."""
    import requests
    s = getattr(_local, "session", None)
    if s is None:
        s = requests.Session()
        s.headers.update({"User-Agent": UA, "Accept": "application/json"})
        _local.session = s
    try:
        r = s.post(url, json=body, timeout=timeout)
        return r.status_code, r.text
    except requests.RequestException as e:
        return 0, f"{type(e).__name__}: {e}"


class Client:
    def __init__(self, rate: float | None = None, transport=None,
                 tries: int = 4, backoffs=(5, 15, 45), max_429: int = 10,
                 timeout: float = 40, clock=time.monotonic, sleep=time.sleep):
        if rate is None:
            rate = float(os.environ.get("GETRO_RPS") or 9.0)
        self.limiter = Limiter(rate, clock=clock, sleep=sleep)
        self._transport = transport or _requests_transport
        self.tries = tries
        self.backoffs = tuple(backoffs)
        self.max_429 = max_429
        self.timeout = timeout
        self._clock = clock
        self._sleep = sleep
        self._lock = threading.Lock()
        self._consec_429 = 0
        self.stats = {"requests": 0, "r429": 0, "retries": 0}

    def _count(self, key: str) -> None:
        with self._lock:
            self.stats[key] += 1

    def post(self, cid, path: str, body: dict) -> dict:
        if (body.get("hits_per_page") or 0) > HPP:
            raise ValueError(f"hits_per_page {body['hits_per_page']} > {HPP}: "
                             "api.getro.com answers 422 above 50")
        url = URL.format(cid=cid, path=path)
        failures = 0
        n429 = 0
        while True:
            self.limiter.acquire()
            sent = self._clock()
            status, text = self._transport(url, body, self.timeout)
            self._count("requests")
            if status == 200:
                try:
                    data = json.loads(text)
                except ValueError:
                    last = "HTTP 200 with a body that is not JSON"
                else:
                    with self._lock:
                        self._consec_429 = 0
                    return data
            elif status == 429:
                n429 += 1
                self._count("r429")
                if n429 > self.max_429:
                    raise GetroError(f"{url}: HTTP 429 x{n429} "
                                     "(rate limit never cleared)")
                with self._lock:
                    cooldown = min(COOLDOWN_MAX_S,
                                   COOLDOWN_S * 2 ** self._consec_429)
                    if self.limiter.penalize(cooldown, sent_at=sent):
                        self._consec_429 += 1
                continue
            elif status == 422:
                raise GetroError(f"{url}: HTTP 422: {text[:200]}")
            else:
                last = f"HTTP {status}" if status else text
            failures += 1
            if failures >= self.tries:
                raise GetroError(f"{url}: {last}")
            self._count("retries")
            self._sleep(self.backoffs[min(failures - 1, len(self.backoffs) - 1)])

    def stats_line(self) -> str:
        s = self.stats
        return (f"getro_api: {s['requests']} requests, r429={s['r429']}, "
                f"retries={s['retries']}, rate {self.limiter.rate:.1f}/s")
