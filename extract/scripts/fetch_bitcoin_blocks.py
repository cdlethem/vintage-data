#!/usr/bin/env python3
"""Bitcoin — new blocks and fee estimates from the mempool.space public API.

Each run pulls the latest ten blocks (``GET /api/blocks``, compact objects
without the transaction array) plus one fee-estimate snapshot
(``GET /api/fee-estimates``). Blocks arrive roughly every ten minutes, so a
ten-minute poll is at the data's own rate; the rolling ten-block window makes
that cadence gap-free under normal operation.

A block-height watermark under ``$EXTRACT_DATA_ROOT/state`` bounds the run:
only blocks with a height above the last emitted tip are emitted, ascending.
The first run (no state) baselines on the newest ``--lookback`` blocks (the
API returns at most ten). The watermark is written atomically only after every
record is printed, so an aborted run re-emits its tail (at-least-once) instead
of skipping blocks.

Fee estimates are a per-run snapshot of the current mempool fee market
(sat/vB per confirmation target), id-tagged with the tip height so runs at an
unchanged tip re-emit the same id — the same snapshot pattern other
snapshot sources use.

Integrity note: the API serves only the ten most recent blocks, so if the
fetcher is down long enough for more than ten blocks to pass the stored
watermark, those blocks are no longer reachable through this endpoint and the
run reports ``gap: true`` in its summary. A one-block reorg at the tip leaves
the replaced block in the raw stream and is otherwise invisible: the height
watermark only ever advances.

No key or registration. Public on-chain data; the mempool project is open
source (AGPL-3.0), and on-chain facts carry no redistribution restriction.
Keep the cadence modest: two requests per poll, ~288/day.

Stdlib only.
"""

import argparse
import json
import math
import os
import pathlib
import sys
import time
from datetime import datetime, timezone
from typing import Any, Sequence
import urllib.error
import urllib.request


SOURCE = "bitcoin_blocks"
API_BASE = "https://mempool.space/api"
DEFAULT_TIMEOUT = 30
MAX_TIMEOUT = 120
DEFAULT_RETRIES = 2
MAX_RETRIES = 5
DEFAULT_RETRY_DELAY = 5.0
MAX_RETRY_DELAY = 300
DEFAULT_LOOKBACK = 10
MAX_LOOKBACK = 10  # the /api/blocks endpoint returns at most ten blocks
DEFAULT_DATA_ROOT = "~/.local/share/vintage-data/extract"
USER_AGENT = os.environ.get("EXTRACT_USER_AGENT") or (
    "vintage-data/0.1 (+https://github.com/cdlethem/vintage-data)"
)
SUMMARY_PREFIX = "VINTAGE_RUN_SUMMARY\t"
RETRIABLE_STATUSES = frozenset({429, 500, 502, 503, 504})
SHA256_HEX = set("0123456789abcdef")


def state_path(explicit: str | None = None) -> pathlib.Path:
    """Where the height watermark lives: outside the repo, beside the raw data."""
    if explicit:
        return pathlib.Path(explicit).expanduser()
    root = os.environ.get("EXTRACT_DATA_ROOT") or DEFAULT_DATA_ROOT
    return pathlib.Path(root).expanduser() / "state" / f"{SOURCE}.json"


def load_state(path: pathlib.Path) -> dict:
    """Return {"height": <int>}; an absent file means the first run."""
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    if not isinstance(state, dict):
        raise ValueError(f"malformed watermark state in {path}")
    return state


def save_state(path: pathlib.Path, state: dict):
    """Publish the watermark atomically so a crash can't leave it half-written."""
    path.parent.mkdir(parents=True, exist_ok=True)
    staged = path.with_name(path.name + ".tmp")
    staged.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(staged, path)


def _http_get_json(
    url: str,
    timeout: int,
    retries: int,
    retry_delay: float,
) -> Any:
    """GET one JSON document, retrying only transient HTTP failures."""
    request = urllib.request.Request(
        url, headers={"Accept": "application/json", "User-Agent": USER_AGENT}
    )
    last_error: Exception | None = None
    for attempt in range(retries + 1):
        try:
            # 2xx (including 203 from fee-estimates) is success for urlopen.
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return json.load(response)
        except urllib.error.HTTPError as exc:
            last_error = exc
            if exc.code not in RETRIABLE_STATUSES or attempt == retries:
                break
            print(
                f"mempool.space request for {url} failed with HTTP {exc.code}; "
                f"retry {attempt + 1}/{retries} in {retry_delay:g}s",
                file=sys.stderr,
            )
            time.sleep(retry_delay)
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_error = exc
            if attempt == retries:
                break
            print(
                f"mempool.space request for {url} failed ({exc!r}); "
                f"retry {attempt + 1}/{retries} in {retry_delay:g}s",
                file=sys.stderr,
            )
            time.sleep(retry_delay)

    raise RuntimeError(
        f"mempool.space request for {url} failed: {last_error!r} "
        f"after {retries + 1} attempt(s)"
    ) from last_error


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_finite_number(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    return isinstance(value, (int, float)) and math.isfinite(value)


def _is_sha256_hex(value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(char in SHA256_HEX for char in value)
    )


def normalize_block(block: Any, fetched_at: str) -> dict[str, Any]:
    """Validate one mempool.space block object without changing source values."""
    if not isinstance(block, dict):
        raise ValueError("mempool.space block list contains a non-object entry")

    block_id = block.get("id")
    if not _is_sha256_hex(block_id):
        raise ValueError("block entry is missing a 64-hex-char block id")

    height = block.get("height")
    if not _is_int(height) or height <= 0:
        raise ValueError(f"block {block_id[:16]} has a missing or non-positive height")

    for field in ("version", "timestamp", "mediantime", "nonce", "bits"):
        value = block.get(field)
        if not _is_int(value):
            raise ValueError(f"block {block_id[:16]} has a non-integer {field!r}")

    for field in ("size", "weight"):
        value = block.get(field)
        if not _is_int(value) or value <= 0:
            raise ValueError(f"block {block_id[:16]} has a non-positive {field!r}")

    tx_count = block.get("tx_count")
    if not _is_int(tx_count) or tx_count < 0:
        raise ValueError(f"block {block_id[:16]} has a negative tx_count")

    difficulty = block.get("difficulty")
    if not _is_finite_number(difficulty) or difficulty <= 0:
        raise ValueError(f"block {block_id[:16]} has a non-positive difficulty")

    for field in ("merkle_root", "previousblockhash"):
        value = block.get(field)
        if not _is_sha256_hex(value):
            raise ValueError(f"block {block_id[:16]} has an invalid {field!r}")

    return {
        "source": SOURCE,
        "id": block_id,
        "fetched_at": fetched_at,
        "kind": "block",
        "height": height,
        "version": block["version"],
        "timestamp": block["timestamp"],
        "mediantime": block["mediantime"],
        "size": block["size"],
        "weight": block["weight"],
        "tx_count": tx_count,
        "merkle_root": block["merkle_root"],
        "previousblockhash": block["previousblockhash"],
        "nonce": block["nonce"],
        "bits": block["bits"],
        "difficulty": difficulty,
    }


def normalize_fee_estimates(
    estimates: Any, tip_height: int, fetched_at: str
) -> dict[str, Any]:
    """Validate one fee-estimate snapshot (sat/vB per confirmation target)."""
    if not isinstance(estimates, dict) or not estimates:
        raise ValueError("fee-estimates response is not a non-empty object")
    for target, rate in estimates.items():
        if not isinstance(target, str) or not target.isdigit() or int(target) <= 0:
            raise ValueError(f"fee-estimates has a non-numeric target {target!r}")
        if not _is_finite_number(rate) or rate <= 0:
            raise ValueError(
                f"fee-estimates target {target!r} has a non-positive rate"
            )
    return {
        "source": SOURCE,
        "id": f"fee-estimates-{tip_height}",
        "fetched_at": fetched_at,
        "kind": "fee_estimates",
        "tip_height": tip_height,
        "estimates": {
            str(int(target)): rate for target, rate in sorted(
                estimates.items(), key=lambda item: int(item[0])
            )
        },
    }


def fetch_latest_blocks(
    timeout: int,
    retries: int,
    retry_delay: float,
    fetched_at: str,
) -> list[dict[str, Any]]:
    """Return the latest ten blocks, normalized and ascending by height."""
    document = _http_get_json(
        f"{API_BASE}/blocks", timeout=timeout, retries=retries, retry_delay=retry_delay
    )
    if not isinstance(document, list) or not document:
        raise ValueError("mempool.space /api/blocks did not return a non-empty list")
    if len(document) > MAX_LOOKBACK:
        raise ValueError(
            f"mempool.space /api/blocks returned {len(document)} blocks; expected at most {MAX_LOOKBACK}"
        )
    blocks = [normalize_block(block, fetched_at) for block in document]
    return sorted(blocks, key=lambda record: record["height"])


def fetch_fee_estimates(
    tip_height: int,
    timeout: int,
    retries: int,
    retry_delay: float,
    fetched_at: str,
) -> dict[str, Any]:
    return normalize_fee_estimates(
        _http_get_json(
            f"{API_BASE}/fee-estimates",
            timeout=timeout,
            retries=retries,
            retry_delay=retry_delay,
        ),
        tip_height,
        fetched_at,
    )


def _run_summary(
    records: list[dict[str, Any]], tip_height: int, gap: bool
) -> None:
    payload = {
        "rows": len(records),
        "first_id": records[0]["id"] if records else None,
        "last_id": records[-1]["id"] if records else None,
        "tip_height": tip_height,
        "gap": gap,
    }
    if gap:
        print(
            f"WARNING: tip advanced past the stored watermark by more than "
            f"{MAX_LOOKBACK} blocks; the gap is no longer reachable via /api/blocks",
            file=sys.stderr,
        )
    print(SUMMARY_PREFIX + json.dumps(payload, separators=(",", ":")), file=sys.stderr)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT)
    parser.add_argument("--retries", type=int, default=DEFAULT_RETRIES)
    parser.add_argument("--retry-delay", type=float, default=DEFAULT_RETRY_DELAY)
    parser.add_argument(
        "--lookback",
        type=int,
        default=DEFAULT_LOOKBACK,
        help="blocks to baseline on the first run (API returns at most ten)",
    )
    parser.add_argument(
        "--state-file", help="watermark file; defaults under $EXTRACT_DATA_ROOT/state"
    )
    parser.add_argument(
        "--no-state",
        action="store_true",
        help="ignore and do not write the watermark (one-off pull)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)

    if (
        isinstance(args.timeout, bool)
        or not isinstance(args.timeout, int)
        or not 1 <= args.timeout <= MAX_TIMEOUT
    ):
        raise ValueError(f"timeout must be between 1 and {MAX_TIMEOUT} seconds")
    if (
        isinstance(args.retries, bool)
        or not isinstance(args.retries, int)
        or not 0 <= args.retries <= MAX_RETRIES
    ):
        raise ValueError(f"retries must be between 0 and {MAX_RETRIES}")
    if (
        not isinstance(args.retry_delay, (int, float))
        or isinstance(args.retry_delay, bool)
        or not math.isfinite(args.retry_delay)
        or not 0 <= args.retry_delay <= MAX_RETRY_DELAY
    ):
        raise ValueError(
            f"retry_delay must be a finite number between 0 and {MAX_RETRY_DELAY}"
        )
    if (
        isinstance(args.lookback, bool)
        or not isinstance(args.lookback, int)
        or not 1 <= args.lookback <= MAX_LOOKBACK
    ):
        raise ValueError(f"lookback must be between 1 and {MAX_LOOKBACK}")
    if args.no_state and args.state_file:
        raise ValueError("--no-state and --state-file cannot be combined")

    path = None if args.no_state else state_path(args.state_file)
    state = {} if path is None else load_state(path)
    watermark = None
    if state:
        stored = state.get("height")
        if not _is_int(stored) or stored <= 0:
            raise ValueError(f"malformed watermark state in {path}")
        watermark = stored

    fetched_at = datetime.now(timezone.utc).isoformat()
    blocks = fetch_latest_blocks(
        timeout=args.timeout,
        retries=args.retries,
        retry_delay=args.retry_delay,
        fetched_at=fetched_at,
    )
    tip_height = blocks[-1]["height"]
    gap = watermark is not None and tip_height - watermark > MAX_LOOKBACK
    if watermark is None:
        new_blocks = blocks[-args.lookback:]
    else:
        new_blocks = [block for block in blocks if block["height"] > watermark]

    records = list(new_blocks)
    records.append(
        fetch_fee_estimates(
            tip_height=tip_height,
            timeout=args.timeout,
            retries=args.retries,
            retry_delay=args.retry_delay,
            fetched_at=fetched_at,
        )
    )

    for record in records:
        print(json.dumps(record, ensure_ascii=False))

    # Only after every record is written: an aborted run re-emits its tail
    # instead of skipping blocks.
    if path is not None and tip_height > (watermark or 0):
        save_state(path, {"height": tip_height})

    _run_summary(records, tip_height, gap)


if __name__ == "__main__":
    main()
