#!/usr/bin/env python3
"""NASA EPIC (Earth Polychromatic Imaging Camera) — daily Earth images from DSCOVR.

Lead #??. The DSCOVR satellite, orbiting the Sun-Earth L1 Lagrange point ~1.5 million
km from Earth, carries the EPIC instrument that images the full sunlit face of Earth
every ~45 minutes in ten spectral channels. The NASA API at
`https://epic.gsfc.nasa.gov/api/natural` returns all recent images as a simple JSON
array — no authentication, no rate limit published.

**Verified live 2026-12-03:** `epic.gsfc.nasa.gov/api/natural` returned **200,
12 images** spanning `2026-12-02 00:13:03` → `2026-12-02 21:49:30`, centroid
coordinates over the South Pacific.

Endpoints (base `https://epic.gsfc.nasa.gov/api`):
    GET /natural                              → full array of recent images (keyless)
    GET /archive/natural/YYYY/MM/DD/jpg/{id}  → the JPEG image itself (keyless)

Why it makes a good time series:
    * **The Earth's appearance changes daily** — cloud cover, vegetation, seasonal
      patterns, aerosol loads — all captured in a single composite per snapshot.
    * **Centroid coordinates shift** as DSCOVR's orbit adjusts and the Sun-angle
      changes, giving you a spatial tracking dataset alongside the imagery.
    * **Sun and lunar positions** in J2000 coordinates are recorded per image,
      enabling lighting/illumination models.
    * Volume: ~32 images/day (one per ~45 minutes), ~12 KB per record in JSON.

Quirks that will cost someone an afternoon:
    * The API returns the **most recent ~12–32 images** in a single response with
      no pagination. It does not expose historical images from before the current
      retention window (~90 days) via the /api endpoint — use the `/archive/`
      directory structure with date paths for that.
    * The `date` field is a plain string (`YYYY-MM-DD HH:MM:SS`), not ISO-8601.
      Parse with `strptime` or slice manually.
    * All image metadata is nested under `coords` which duplicates
      `centroid_coordinates`, `dscovr_j2000_position`, `lunar_j2000_position`,
      `sun_j2000_position`, and `attitude_quaternions` — deduplicate or pick the
      top-level keys.
    * The `identifier` is a timestamp-derived string (`YYYYMMDDHHmmss`), which is
      globally unique for each image. Use it as the `id` field.

Etiquette: keyless, no published rate limit. The endpoint is static infrastructure
run by NASA/NOAA; one request per run is trivially polite.

Stdlib only.
"""
import json
import os
import sys
import urllib.request
from datetime import datetime, timezone

SOURCE = "nasa_epic"
BASE_URL = "https://epic.gsfc.nasa.gov/api"
USER_AGENT = os.environ.get("EXTRACT_USER_AGENT") or (
    "vintage-data/0.1 (+https://github.com/cdlethem/vintage-data)"
)


def _get(path: str) -> list[dict]:
    """Fetch a JSON array from the EPIC API."""
    url = f"{BASE_URL}{path}"
    req = urllib.request.Request(url, headers={
        "User-Agent": USER_AGENT,
        "Accept": "application/json",
    })
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.load(resp)


def fetch_latest() -> list[dict]:
    """All recent EPIC images from the /api/natural endpoint."""
    return _get("/natural")


def normalize_image(raw: dict, fetched_at: str) -> dict:
    """One EPIC image → one NDJSON row with flattened fields."""
    centroid = raw.get("centroid_coordinates") or {}
    sun_pos = raw.get("sun_j2000_position") or {}
    moon_pos = raw.get("lunar_j2000_position") or {}
    dscovr_pos = raw.get("dscovr_j2000_position") or {}
    quat = raw.get("attitude_quaternions") or {}

    return {
        "source": SOURCE,
        "fetched_at": fetched_at,
        "id": raw.get("identifier", ""),
        "date": raw.get("date"),
        "image": raw.get("image"),
        "version": raw.get("version"),
        "caption": raw.get("caption"),
        "centroid_latitude": centroid.get("lat"),
        "centroid_longitude": centroid.get("lon"),
        "sun_x": sun_pos.get("x"),
        "sun_y": sun_pos.get("y"),
        "sun_z": sun_pos.get("z"),
        "moon_x": moon_pos.get("x"),
        "moon_y": moon_pos.get("y"),
        "moon_z": moon_pos.get("z"),
        "dscovr_x": dscovr_pos.get("x"),
        "dscovr_y": dscovr_pos.get("y"),
        "dscovr_z": dscovr_pos.get("z"),
        "quat_q0": quat.get("q0"),
        "quat_q1": quat.get("q1"),
        "quat_q2": quat.get("q2"),
        "quat_q3": quat.get("q3"),
    }


if __name__ == "__main__":
    fetched_at = datetime.now(timezone.utc).isoformat()
    images = fetch_latest()
    for img in images:
        print(json.dumps(normalize_image(img, fetched_at), ensure_ascii=False))
