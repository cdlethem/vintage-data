#!/usr/bin/env python3
"""Danish Maritime Authority Niord — every published navigational warning and notice.

The public collection returns the complete active set (237 messages when verified live
2026-09-04) with stable UUIDs, create/update times, series, type, status, areas, charts,
publish and follow-up dates, localized text, references, and geometry. Successive
snapshots recover warning lifetime, revisions, and publish-to-cancel transitions.

The public API exposes published messages only and ignores status/limit filters, so this
takes the whole collection in one request. The single request per run is retried in a
bounded way on transient 5xx/429/connection failures (see ``_get``) before the run is
allowed to fail. Danish Maritime Authority terms apply. The production host is used
deliberately; the alpha sibling contains junk data.

Stdlib only.
"""

import argparse
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone

SOURCE = "niord_navigational_warnings"
URL = "https://niord.dma.dk/rest/public/v1/messages"
USER_AGENT = os.environ.get("EXTRACT_USER_AGENT") or "vintage-data/0.1 (+https://github.com/cdlethem/vintage-data)"

# The niord.dma.dk edge intermittently 502s (observed live 2026-12-03: a Bad Gateway
# window outlived the task's single Airflow retry). Retry transient failures in a
# bounded way so a brief flap does not lose a whole run.
MAX_ATTEMPTS = 4
RETRY_BASE_DELAY = 5.0
MAX_RETRY_DELAY = 30.0
RETRYABLE_HTTP_CODES = frozenset({429, 500, 502, 503, 504})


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


def _get(timeout: int):
    """Fetch one JSON document, with bounded retries on transient failures.

    Transient failures -- 5xx, 429, and connection errors -- retry with
    5s/10s/20s backoff (at most ~35 seconds of sleeping, well inside the
    fifteen-minute task timeout). A persistent outage still fails the run
    after the bounded attempts with its status surfaced; other HTTP errors
    (e.g. 404) fail immediately.
    """
    request = urllib.request.Request(URL, headers={"User-Agent": USER_AGENT})
    for attempt in range(MAX_ATTEMPTS):
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.read()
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
        print(f"niord_warnings: transient failure ({reason}); retrying in {delay:.0f}s "
              f"(attempt {attempt + 1} of {MAX_ATTEMPTS - 1})", file=sys.stderr)
        time.sleep(delay)


def fetch_warnings(main_type=None, timeout: int = 120):
    fetched_at = datetime.now(timezone.utc).isoformat()
    rows = json.loads(_get(timeout))
    if not isinstance(rows, list) or not rows:
        raise ValueError("Niord response is not a non-empty list")
    for row in rows:
        warning_id = row.get("id")
        if not warning_id or not row.get("status"):
            raise ValueError("Niord message is missing id or status")
        if main_type and row.get("mainType") != main_type:
            continue
        record = dict(row)
        record.update({"source": SOURCE, "fetched_at": fetched_at, "id": warning_id})
        yield record


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--main-type", choices=("NM", "NW"), help="omit to emit both notices and warnings")
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    for record in fetch_warnings(args.main_type, args.timeout):
        print(json.dumps(record, ensure_ascii=False))


if __name__ == "__main__":
    main()
