#!/usr/bin/env python3
"""ECDC ERVISS weekly ILI/ARI consultation-rate snapshot changes.

The European Centre for Disease Prevention and Control (ECDC) publishes the
ERVISS (European Respiratory Virus Surveillance System) weekly data as a
complete CSV snapshot in the ``EU-ECDC/Respiratory_viruses_weekly_data``
GitHub repository, one commit per week (verified 2026-12-02: commits on
2026-10-30, 11-06, 11-13, 11-20 and 11-27, the latest covering ISO week
2026-W47).  This extractor retrieves the complete snapshot each run and
compares it to an atomic local baseline, emitting additions, revisions,
and removals.  Weekly data may be retrospectively revised by ECDC, so the
diff-based design (not a watermark) is required to capture revisions.

The source-natural identifier is ``countryname/yearweek/indicator/age/survtype``.
Schedule no more often than daily: the upstream commits weekly.

Licence: EUPL-1.2 (European Union Public Licence v1.2), per the repository
``LICENSE.txt``.  ECDC cautions that data are subject to continuous
verification and retrospective updates.  Attribution: European Centre for
Disease Prevention and Control (ECDC), ERVISS, https://erviss.org/ and
https://github.com/EU-ECDC/Respiratory_viruses_weekly_data.

Verified against the official endpoint on 2026-12-02: HTTP 200, 2,627,684
bytes, 37,391 rows, 28 countries, weeks 2022-W25..2026-W47, two indicators
(``ILIconsultationrate``, ``ARIconsultationrate``), five age bands, no
duplicate keys, no blank fields, all values numeric; ``If-None-Match`` with
the served ETag returns HTTP 304 (no ``Last-Modified`` header is served).
Python standard library only.
"""
import argparse
import csv
import hashlib
import io
import json
import math
import os
import pathlib
import re
import sys
import tempfile
import urllib.error
import urllib.request
from datetime import datetime, timezone

SOURCE = "ecdc_ili_surveillance"
URL = "https://raw.githubusercontent.com/EU-ECDC/Respiratory_viruses_weekly_data/main/data/ILIARIRates.csv"
USER_AGENT = os.environ.get("EXTRACT_USER_AGENT") or "vintage-data/0.1 (+https://github.com/cdlethem/vintage-data)"
DEFAULT_DATA_ROOT = "~/.local/share/vintage-data/extract"
STATE_VERSION = 1

REQUIRED_COLUMNS = ("survtype", "countryname", "yearweek", "indicator", "age", "value")
YEARWEEK = re.compile(r"^\d{4}-W(0[1-9]|1\d|2\d|3\d|4\d|5[0-3])$")

# Loud guard against an unbounded snapshot, not a truncation: the verified
# 2026-12-02 snapshot had 37,391 rows and grows by ~180 rows per week.
MAX_ROWS = 100_000
SUMMARY_PREFIX = "VINTAGE_RUN_SUMMARY\t"


def state_path(explicit: str | None) -> pathlib.Path:
    if explicit:
        return pathlib.Path(explicit).expanduser()
    root = os.environ.get("EXTRACT_DATA_ROOT") or DEFAULT_DATA_ROOT
    return pathlib.Path(root).expanduser() / "state" / f"{SOURCE}.json"


def load_state(path: pathlib.Path) -> dict:
    try:
        with path.open(encoding="utf-8") as handle:
            state = json.load(handle)
    except FileNotFoundError:
        return {"version": STATE_VERSION, "source": SOURCE, "records": {}}
    if not isinstance(state, dict):
        raise ValueError(f"malformed state in {path}: expected object")
    if state.get("version") != STATE_VERSION or state.get("source") != SOURCE:
        raise ValueError(f"malformed state in {path}: incompatible version or source")
    etag = state.get("etag")
    if etag is not None and not isinstance(etag, str):
        raise ValueError(f"malformed state in {path}: etag must be a string")
    records = state.get("records")
    if not isinstance(records, dict) or not all(
        isinstance(record_id, str) and isinstance(row, dict)
        for record_id, row in records.items()
    ):
        raise ValueError(f"malformed state in {path}: records must map ids to objects")
    return state


def save_state(path: pathlib.Path, state: dict) -> None:
    """Atomically publish a baseline only after stdout has accepted every record."""
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(state, handle, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_name, path)
    except BaseException:
        try:
            os.unlink(temporary_name)
        except FileNotFoundError:
            pass
        raise


def response_context(body: bytes) -> str:
    return body[:500].decode("utf-8", errors="replace").replace("\n", " ")


def fetch_snapshot(timeout: int, etag: str | None) -> tuple[bytes, str | None] | None:
    """Return (body, etag) or None when the server answers 304."""
    headers = {"User-Agent": USER_AGENT}
    if etag:
        # raw.githubusercontent.com serves ETag (verified 2026-12-02) but no
        # Last-Modified, so If-None-Match is the working conditional header.
        headers["If-None-Match"] = etag
    request = urllib.request.Request(URL, headers=headers)
    try:
        response = urllib.request.urlopen(request, timeout=timeout)
    except urllib.error.HTTPError as error:
        if error.code == 304:
            return None
        raise RuntimeError(
            f"ECDC ILI request failed: endpoint={URL} status={error.code} "
            f"body={response_context(error.read())!r}"
        ) from error
    except urllib.error.URLError as error:
        raise RuntimeError(f"ECDC ILI request failed: endpoint={URL} error={error.reason}") from error
    with response:
        body = response.read()
        etag = response.headers.get("ETag")
    return body, etag


def parse_snapshot(body: bytes) -> tuple[str, dict[str, dict]]:
    """Validate the CSV snapshot and index rows by source-natural id."""
    text = body.decode("utf-8-sig")
    rows = list(csv.DictReader(io.StringIO(text)))
    if not rows:
        raise ValueError(f"ECDC ILI snapshot has no rows: endpoint={URL}")
    columns = list(rows[0].keys())
    if columns != list(REQUIRED_COLUMNS):
        raise ValueError(f"ECDC ILI snapshot columns changed: endpoint={URL} columns={columns}")
    if len(rows) > MAX_ROWS:
        raise ValueError(f"ECDC ILI snapshot has {len(rows)} rows, above the {MAX_ROWS} sanity bound")
    indexed: dict[str, dict] = {}
    for number, row in enumerate(rows):
        for column in REQUIRED_COLUMNS:
            value = row.get(column)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(
                    f"ECDC ILI row {number} has a blank or missing {column!r}: endpoint={URL}"
                )
        if not YEARWEEK.match(row["yearweek"]):
            raise ValueError(f"ECDC ILI row {number} has invalid yearweek {row['yearweek']!r}")
        try:
            parsed_value = float(row["value"])
        except ValueError as error:
            raise ValueError(
                f"ECDC ILI row {number} has non-numeric value {row['value']!r}: endpoint={URL}"
            ) from error
        if not math.isfinite(parsed_value) or parsed_value < 0:
            raise ValueError(f"ECDC ILI row {number} has out-of-range value {row['value']!r}")
        record_id = "/".join((row["countryname"], row["yearweek"], row["indicator"],
                              row["age"], row["survtype"]))
        if record_id in indexed:
            raise ValueError(f"ECDC ILI snapshot has duplicate id {record_id!r}: endpoint={URL}")
        indexed[record_id] = {column: row[column] for column in REQUIRED_COLUMNS}
    return max(row["yearweek"] for row in indexed.values()), indexed


def canonical(row: dict) -> str:
    return json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def changed_records(current: dict[str, dict], previous: dict[str, dict], fetched_at: str,
                    snapshot_sha256: str, latest_week: str):
    metadata = {
        "source": SOURCE,
        "fetched_at": fetched_at,
        "snapshot_sha256": snapshot_sha256,
        "latest_week": latest_week,
    }
    for record_id in sorted(current):
        row = current[record_id]
        old = previous.get(record_id)
        if old is not None and canonical(old) == canonical(row):
            continue
        record = dict(row)
        record.update(metadata)
        record["id"] = record_id
        record["change"] = "new" if old is None else "updated"
        yield record
    for record_id in sorted(previous.keys() - current.keys()):
        record = dict(previous[record_id])
        record.update(metadata)
        record["id"] = record_id
        record["change"] = "removed"
        yield record


def run(timeout: int, state_file: str | None, use_state: bool) -> dict:
    print(
        "Source: European Centre for Disease Prevention and Control (ECDC), ERVISS "
        f"weekly ILI/ARI consultation rates; EUPL-1.2. {URL}",
        file=sys.stderr,
    )
    path = None if not use_state else state_path(state_file)
    previous_state = {"records": {}} if path is None else load_state(path)
    result = fetch_snapshot(timeout, None if path is None else previous_state.get("etag"))
    if result is None:
        return {"records": 0, "latest_week": None, "not_modified": True}
    body, etag = result
    latest_week, current = parse_snapshot(body)
    snapshot_sha256 = hashlib.sha256(body).hexdigest()
    fetched_at = datetime.now(timezone.utc).isoformat()
    previous = previous_state["records"]

    records = changed_records(current, {}, fetched_at, snapshot_sha256, latest_week) \
        if path is None else changed_records(current, previous, fetched_at, snapshot_sha256, latest_week)
    emitted = 0
    for record in records:
        print(json.dumps(record, ensure_ascii=False, sort_keys=True))
        emitted += 1
    sys.stdout.flush()

    if path is not None:
        save_state(
            path,
            {
                "version": STATE_VERSION,
                "source": SOURCE,
                "etag": etag,
                "snapshot_sha256": snapshot_sha256,
                "latest_week": latest_week,
                "records": current,
            },
        )
    return {"records": emitted, "latest_week": latest_week, "not_modified": False}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--state-file", help="baseline file; defaults under $EXTRACT_DATA_ROOT/state")
    parser.add_argument("--no-state", action="store_true",
                        help="emit the complete current snapshot without reading or writing state")
    parser.add_argument("--timeout", type=int, default=60)
    args = parser.parse_args()
    if args.no_state and args.state_file:
        parser.error("--no-state and --state-file cannot be combined")
    if args.timeout <= 0:
        parser.error("--timeout must be positive")

    try:
        metrics = run(args.timeout, args.state_file, not args.no_state)
    except BaseException as error:
        print(SUMMARY_PREFIX + json.dumps(
            {"health": "failed", "completeness": "failed", "records": 0,
             "error": f"{type(error).__name__}: {error}"[:1024]},
            separators=(",", ":")), file=sys.stderr)
        raise
    print(SUMMARY_PREFIX + json.dumps(
        {"health": "healthy", "completeness": "complete", "records": metrics["records"],
         "not_modified": metrics["not_modified"], "latest_week": metrics["latest_week"]},
        separators=(",", ":")), file=sys.stderr)


if __name__ == "__main__":
    main()
