#!/usr/bin/env python3
"""Docker Hub popular-image registry metadata, keyless.

A daily snapshot of a fixed basket of high-traffic Docker Hub images. Each run
makes one bounded request per image against Docker Hub's public v2 registry API
(``https://hub.docker.com/v2/repositories/{namespace}/{name}/``) and emits one
NDJSON record per image. Records carry the stable registry identity
(``namespace/name``) plus the gauge fields that move on a daily cadence
(``pull_count``, ``star_count``, ``last_updated``, ``storage_size``), so the
loaded table is a per-image time series of registry popularity and freshness.

This is the container-image counterpart to the package-registry sources the
project already collects (PyPI, crates.io, Hugging Face); the interesting
property is watching pull counts and tag freshness drift for the images the
ecosystem actually runs.

Fault handling: a single image that 404s (removed/renamed) is skipped with a
stderr diagnostic, and a single image that hits a transient HTTP/network error
is recorded and the run continues, so one flaky upstream cannot discard the
other twenty-one images. The run only fails outright when it produced no
records at all (endpoint down, whole basket gone). A ``VINTAGE_RUN_SUMMARY``
stderr line reports fetched/skipped/failed counts for every run.

Stdlib only.
"""
import argparse
import json
import math
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from typing import Any, Iterator, Sequence

SOURCE = "docker_hub"
BASE = "https://hub.docker.com/v2/repositories"
DEFAULT_TIMEOUT = 30
MAX_TIMEOUT = 120
REQUEST_DELAY_SECONDS = 0.25
SUMMARY_PREFIX = "VINTAGE_RUN_SUMMARY\t"
USER_AGENT = os.environ.get("EXTRACT_USER_AGENT") or (
    "vintage-data/0.1 (+https://github.com/cdlethem/vintage-data)"
)

# Fixed basket of long-lived, high-traffic images: the official ``library/``
# set plus a few of the largest third-party images. Deliberately small and
# stable — add images on purpose, not as a popularity race.
IMAGES = (
    "library/nginx",
    "library/postgres",
    "library/redis",
    "library/python",
    "library/ubuntu",
    "library/node",
    "library/golang",
    "library/mariadb",
    "library/mongo",
    "library/mysql",
    "library/rabbitmq",
    "library/memcached",
    "library/alpine",
    "library/debian",
    "library/httpd",
    "library/wordpress",
    "library/php",
    "library/traefik",
    "library/haproxy",
    "grafana/grafana",
    "prom/prometheus",
    "bitnami/postgresql",
)


def _validate_timeout(timeout: Any) -> None:
    if isinstance(timeout, bool) or not isinstance(timeout, int) or timeout <= 0:
        raise ValueError("timeout must be a positive integer number of seconds")
    if timeout > MAX_TIMEOUT:
        raise ValueError(f"timeout must be at most {MAX_TIMEOUT} seconds")


def _validate_delay(delay: Any) -> None:
    if isinstance(delay, bool) or not isinstance(delay, (int, float)):
        raise ValueError("delay must be a number of seconds")
    if not math.isfinite(delay) or delay < 0:
        raise ValueError("delay must be a finite, non-negative number of seconds")


def _get_json(url: str, timeout: int) -> Any:
    request = urllib.request.Request(
        url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"}
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)


def normalize_repository(image: str, document: Any, fetched_at: str) -> dict[str, Any]:
    """Validate one Docker Hub repository document without changing source values."""
    if not isinstance(document, dict):
        raise ValueError(f"Docker Hub repository {image!r} response is not a JSON object")
    namespace = document.get("namespace")
    name = document.get("name")
    if not isinstance(namespace, str) or not namespace:
        raise ValueError(f"Docker Hub repository {image!r} is missing a string namespace")
    if not isinstance(name, str) or not name:
        raise ValueError(f"Docker Hub repository {image!r} is missing a string name")
    return {
        "source": SOURCE,
        "id": f"{namespace}/{name}",
        "fetched_at": fetched_at,
        "namespace": namespace,
        "name": name,
        "pull_count": document.get("pull_count"),
        "star_count": document.get("star_count"),
        "last_updated": document.get("last_updated"),
        "last_modified": document.get("last_modified"),
        "date_registered": document.get("date_registered"),
        "status": document.get("status"),
        "status_description": document.get("status_description"),
        "is_automated": document.get("is_automated"),
        "description": document.get("description"),
        "storage_size": document.get("storage_size"),
    }


def fetch_image(image: str, timeout: int, fetched_at: str) -> dict[str, Any]:
    """Fetch and normalize one image. Raises on any HTTP/network/shape error."""
    document = _get_json(f"{BASE}/{image}/", timeout)
    return normalize_repository(image, document, fetched_at)


def fetch_images(
    images: Sequence[str] = IMAGES,
    timeout: int = DEFAULT_TIMEOUT,
    delay: float = REQUEST_DELAY_SECONDS,
) -> Iterator[dict[str, Any]]:
    """Yield one record per image with a single run-wide ``fetched_at``.

    This generator has no fault tolerance: it exists so tests can assert the
    happy path and error propagation. ``main`` adds the per-image tolerance.
    """
    if not images:
        return
    _validate_timeout(timeout)
    _validate_delay(delay)
    fetched_at = datetime.now(timezone.utc).isoformat()
    for index, image in enumerate(images):
        yield fetch_image(image, timeout, fetched_at)
        if index < len(images) - 1 and delay > 0:
            time.sleep(delay)


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Snapshot popular Docker Hub image metadata as NDJSON."
    )
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT)
    parser.add_argument(
        "--delay", type=float, default=REQUEST_DELAY_SECONDS,
        help="pause between image requests, in seconds",
    )
    parser.add_argument(
        "--image", action="append", default=None,
        help="image to fetch (namespace/name); repeatable; defaults to the built-in basket",
    )
    args = parser.parse_args(argv)
    images = tuple(args.image) if args.image else IMAGES
    if not images:
        return
    _validate_timeout(args.timeout)
    _validate_delay(args.delay)
    fetched_at = datetime.now(timezone.utc).isoformat()

    records: list[dict[str, Any]] = []
    skipped: list[str] = []
    failed: list[str] = []
    for index, image in enumerate(images):
        try:
            record = fetch_image(image, args.timeout, fetched_at)
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                print(
                    f"docker_hub: {image}: 404 Not Found (image removed/renamed); skipping",
                    file=sys.stderr,
                )
                skipped.append(image)
            else:
                print(
                    f"docker_hub: {image}: HTTP {exc.code}; continuing",
                    file=sys.stderr,
                )
                failed.append(image)
        except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
            print(
                f"docker_hub: {image}: {type(exc).__name__}: {exc}; continuing",
                file=sys.stderr,
            )
            failed.append(image)
        else:
            records.append(record)
        if index < len(images) - 1 and args.delay > 0:
            time.sleep(args.delay)

    for record in records:
        print(json.dumps(record, ensure_ascii=False))

    payload = {
        "source": SOURCE,
        "fetched": len(records),
        "skipped": len(skipped),
        "failed": len(failed),
        "skipped_images": skipped,
        "failed_images": failed,
    }
    print(SUMMARY_PREFIX + json.dumps(payload, separators=(",", ":")), file=sys.stderr)

    if not records and (skipped or failed):
        raise RuntimeError(
            f"docker_hub: no records fetched ({len(skipped)} skipped, {len(failed)} failed)"
        )


if __name__ == "__main__":
    main()
