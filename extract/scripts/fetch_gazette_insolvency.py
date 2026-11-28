#!/usr/bin/env python3
"""The Gazette — newest UK insolvency notices.

Notices form company-distress event streams; the feed also exposes its retained parsing
error count. Verified live 2026-09-03 at
``https://www.thegazette.co.uk/insolvency/notice/data.json``. Colon-bearing keys and
HTML notice content are source fields, not parsing mistakes. Individual notices link to
richer JSON-LD. The public feed is distinct from the paid tailored-data service. Poll
at most every 15–60 minutes and follow the notice-specific reuse rights.

Stdlib only.

The CDN in front of the Gazette intermittently rejects requests with HTTP 403
(observed 2026-11-28: a scheduled run failed with 403 while live probes to the
same URL seconds later returned 200). Such WAF flaps, like 429s, 5xx and
connection errors, are transient: they are retried a bounded number of times
rather than losing the whole run.
"""
import argparse
import json
import os
import sys
import urllib.parse
import urllib.request
import time
from datetime import datetime, timezone
SOURCE = "uk_gazette_insolvency_notices"
URL = "https://www.thegazette.co.uk/insolvency/notice/data.json"
USER_AGENT = os.environ.get("EXTRACT_USER_AGENT") or "vintage-data/0.1 (+https://github.com/cdlethem/vintage-data)"

# Bounded retry budget for transient failures (see module docstring).
MAX_ATTEMPTS = 4
RETRY_BASE_DELAY = 5.0
MAX_RETRY_DELAY = 30.0
RETRYABLE_HTTP_CODES = frozenset({403, 429, 500, 502, 503, 504})


def _retry_delay(error: urllib.error.HTTPError, fallback: float) -> float:
    """Return a courteous bounded delay from an HTTP Retry-After header."""
    value = error.headers.get("Retry-After") if error.headers is not None else None
    if value is not None:
        try:
            delay = float(value)
        except (TypeError, ValueError):
            delay = None
        if delay is not None and delay >= 0:
            return min(delay, MAX_RETRY_DELAY)
    return min(fallback, MAX_RETRY_DELAY)


def _load_document(query: str, timeout: int) -> dict:
    """Fetch one feed document, retrying transient failures in a bounded way.

    Transient failures -- WAF 403s, 429, 5xx, and connection errors -- retry
    with 5s/10s/20s backoff (at most ~35 seconds of sleeping, well inside the
    ten-minute task timeout). A persistent outage still fails the run after
    the bounded attempts with its status surfaced; other HTTP errors (e.g.
    404) fail immediately.
    """
    # Sending an explicit Accept header currently makes this endpoint return HTTP 500.
    request = urllib.request.Request(f"{URL}?{query}", headers={"User-Agent": USER_AGENT})
    for attempt in range(MAX_ATTEMPTS):
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return json.load(response)
        except urllib.error.HTTPError as exc:
            if exc.code not in RETRYABLE_HTTP_CODES or attempt == MAX_ATTEMPTS - 1:
                raise
            reason = f"HTTP {exc.code}"
            delay = _retry_delay(exc, RETRY_BASE_DELAY * (2 ** attempt))
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            if attempt == MAX_ATTEMPTS - 1:
                raise
            reason = str(exc.reason if isinstance(exc, urllib.error.URLError) else exc)
            delay = min(RETRY_BASE_DELAY * (2 ** attempt), MAX_RETRY_DELAY)
        print(f"gazette_insolvency: transient failure ({reason}); retrying in {delay:.0f}s "
              f"(attempt {attempt + 1} of {MAX_ATTEMPTS - 1})", file=sys.stderr)
        time.sleep(delay)


def fetch_notices(limit: int = 100, timeout: int = 30):
    if limit <= 0:
        return
    query = urllib.parse.urlencode({
        "results-page-size": max(2, min(limit, 100)),
        "results-page": 1,
    })
    document = _load_document(query, timeout)
    fetched_at = datetime.now(timezone.utc).isoformat()

    rows = document.get("entry")
    if not isinstance(rows, list):
        raise ValueError("Gazette response is missing its entry list")
    for row in rows[:limit]:
        notice_id = row.get("id")
        if not notice_id:
            raise ValueError("Gazette notice is missing id")
        record = dict(row)
        record.update({
            "source": SOURCE,
            "fetched_at": fetched_at,
            "id": notice_id,
            "feed_updated_at": document.get("updated"),
            "feed_total": document.get("f:total"),
            "feed_total_errors": document.get("f:total-errors"),
        })
        yield record


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--timeout", type=int, default=30)
    args = parser.parse_args()
    for record in fetch_notices(args.limit, args.timeout):
        print(json.dumps(record, ensure_ascii=False))


if __name__ == "__main__":
    main()
