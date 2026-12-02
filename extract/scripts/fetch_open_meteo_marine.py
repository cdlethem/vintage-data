#!/usr/bin/env python3
"""Fetch recent hourly ocean conditions from Open-Meteo's keyless Marine API.

Each run queries a bounded lookback window (``past_days`` of model history plus
``forecast_days``) for an explicit, maintained basket of open-ocean points. A
per-location watermark records the last emitted model-valid hour, so a routine
daily run emits only the hours that have advanced since the previous run, while a
first run (or ``--no-state``) emits the full window as a backfill. The window
lookback is what lets a run that was delayed by an outage backfill the hours it
missed instead of skipping them.

One emitted row is one location and one model-valid hour. ``id`` is stable for a
location and valid hour (it does not include ``fetched_at``), so a re-emitted
hour is an exact duplicate that downstream can deduplicate. Open-Meteo's Marine
API is model output (wave model + sea-surface-temperature model), not direct
sensor observation; ``fetched_at`` is collection time and must not be presented
as a provider issuance time.

Ocean data are licensed CC BY 4.0. Attribute Open-Meteo and its upstream model
providers. The public endpoint is intended for non-commercial use and publishes
access limits; this extractor's conservative daily schedule and single batched
request stay far below those limits. Stdlib only.
"""
import argparse
import hashlib
import json
import math
import os
import re
import tempfile
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

SOURCE = "open_meteo_marine"
API_URL = "https://marine-api.open-meteo.com/v1/marine"
PROVIDER_URL = "https://open-meteo.com/"
USER_AGENT = os.environ.get("EXTRACT_USER_AGENT") or (
    "vintage-data/0.1 (+https://github.com/cdlethem/vintage-data)"
)

STATE_VERSION = 1
DEFAULT_DATA_ROOT = "~/.local/share/vintage-data/extract"

MAX_LOCATIONS = 20
MAX_BATCH_SIZE = 10
MAX_PAST_DAYS = 14
MAX_FORECAST_DAYS = 7
DEFAULT_PAST_DAYS = 7
DEFAULT_FORECAST_DAYS = 1
DEFAULT_BATCH_SIZE = 10

HOURLY_VARIABLES = (
    "sea_surface_temperature",
    "wave_height",
    "wave_period",
    "wave_direction",
    "swell_wave_height",
    "swell_wave_period",
    "swell_wave_direction",
    "wind_wave_height",
    "wind_wave_period",
)
HOURLY_VARIABLE_ALLOWLIST = frozenset(HOURLY_VARIABLES)
LOCATION_ID_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")


@dataclass(frozen=True)
class Location:
    """One explicitly configured open-ocean point."""

    id: str
    name: str
    latitude: float
    longitude: float


DEFAULT_LOCATIONS = (
    Location("north_atlantic", "North Atlantic (Azores)", 40.0, -30.0),
    Location("north_pacific", "North Pacific", 40.0, -150.0),
    Location("south_pacific", "South Pacific", -30.0, -130.0),
    Location("south_atlantic", "South Atlantic", -30.0, -10.0),
    Location("indian_ocean", "Indian Ocean", -20.0, 80.0),
    Location("north_sea", "North Sea", 57.0, 3.0),
    Location("mediterranean", "Mediterranean Sea", 36.0, 15.0),
    Location("arabian_sea", "Arabian Sea", 15.0, 60.0),
    Location("gulf_alaska", "Gulf of Alaska", 50.0, -165.0),
    Location("coral_sea", "Coral Sea", -18.0, 150.0),
)


class OpenMeteoAPIError(RuntimeError):
    """An error document returned by Open-Meteo."""


def _finite_number(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{field} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{field} must be a finite number")
    return number


def validate_locations(locations: Sequence[Location]) -> tuple[Location, ...]:
    """Validate the request's explicit, bounded location list."""
    if isinstance(locations, (str, bytes)):
        raise TypeError("locations must be a sequence of Location objects")
    requested = tuple(locations)
    if not requested:
        raise ValueError("at least one location is required")
    if len(requested) > MAX_LOCATIONS:
        raise ValueError(f"at most {MAX_LOCATIONS} locations may be requested per run")

    seen = set()
    normalized = []
    for index, location in enumerate(requested):
        if not isinstance(location, Location):
            raise TypeError(f"location {index} must be a Location")
        location_id = location.id.strip() if isinstance(location.id, str) else ""
        name = location.name.strip() if isinstance(location.name, str) else ""
        if LOCATION_ID_RE.fullmatch(location_id) is None:
            raise ValueError(f"location {index} has invalid id {location.id!r}")
        if location_id in seen:
            raise ValueError(f"duplicate location id {location_id!r}")
        if not name:
            raise ValueError(f"location {location_id!r} must have a non-empty name")
        latitude = _finite_number(location.latitude, f"location {location_id!r} latitude")
        longitude = _finite_number(location.longitude, f"location {location_id!r} longitude")
        if not -90 <= latitude <= 90:
            raise ValueError(f"location {location_id!r} latitude must be between -90 and 90")
        if not -180 <= longitude <= 180:
            raise ValueError(f"location {location_id!r} longitude must be between -180 and 180")
        seen.add(location_id)
        normalized.append(Location(location_id, name, latitude, longitude))
    return tuple(normalized)


def validate_variables(variables: Sequence[str]) -> tuple[str, ...]:
    """Validate an explicit, duplicate-free subset of maintained hourly variables."""
    if isinstance(variables, (str, bytes)):
        raise TypeError("variables must be a sequence of hourly variable names")
    requested = tuple(variables)
    if not requested:
        raise ValueError("at least one hourly variable is required")
    if not all(isinstance(variable, str) for variable in requested):
        raise TypeError("hourly variable names must be strings")
    if len(set(requested)) != len(requested):
        raise ValueError("hourly variables must not contain duplicates")
    unsupported = sorted(set(requested) - HOURLY_VARIABLE_ALLOWLIST)
    if unsupported:
        raise ValueError(f"hourly variables are not allowlisted: {', '.join(unsupported)}")
    return requested


def _positive_number(value: Any, field: str) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        raise ValueError(f"{field} must be positive")
    return float(value)


def _utc_timestamp(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty ISO date/time string")
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"{field} is not a valid ISO date/time: {value!r}") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat()


def _collection_timestamp(value: str | None) -> str:
    if value is None:
        return datetime.now(timezone.utc).isoformat()
    return _utc_timestamp(value, "fetched_at")


def _stable_id(location_id: str, valid_at: str) -> str:
    identity = f"{SOURCE}|{location_id}|{valid_at}".encode("utf-8")
    return hashlib.sha256(identity).hexdigest()


def state_path(explicit: str | None = None) -> Path:
    """Where the watermarks live: outside the repo, beside the raw data."""
    if explicit:
        return Path(explicit).expanduser()
    root = os.environ.get("EXTRACT_DATA_ROOT") or DEFAULT_DATA_ROOT
    return Path(root).expanduser() / "state" / f"{SOURCE}.json"


def load_state(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"version": STATE_VERSION, "source": SOURCE, "watermarks": {}}
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"state file {path} is unreadable: {exc}") from exc
    if not isinstance(state, dict) or state.get("version") != STATE_VERSION:
        raise ValueError(f"state file {path} has unsupported version")
    if state.get("source") != SOURCE:
        raise ValueError(f"state file {path} belongs to source {state.get('source')!r}, not {SOURCE!r}")
    watermarks = state.get("watermarks")
    if not isinstance(watermarks, dict):
        raise ValueError(f"state file {path} is missing its watermarks object")
    return {"version": STATE_VERSION, "source": SOURCE, "watermarks": dict(watermarks)}


def save_state(path: Path, state: dict[str, Any]) -> None:
    """Durably replace state without exposing a partially written JSON file."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as output:
            json.dump(state, output, ensure_ascii=False, indent=2)
            output.write("\n")
        os.replace(temporary, path)
    except BaseException:
        try:
            os.unlink(temporary)
        except OSError:
            pass
        raise


def _request_document(
    locations: Sequence[Location], variables: Sequence[str],
    past_days: int, forecast_days: int, timeout: float,
) -> Any:
    parameters = {
        "latitude": ",".join(str(location.latitude) for location in locations),
        "longitude": ",".join(str(location.longitude) for location in locations),
        "hourly": ",".join(variables),
        "past_days": str(past_days),
        "forecast_days": str(forecast_days),
        "timezone": "UTC",
    }
    request = urllib.request.Request(
        API_URL + "?" + urllib.parse.urlencode(parameters),
        headers={"Accept": "application/json", "User-Agent": USER_AGENT},
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)


def _response_documents(document: Any, expected: int) -> list[dict[str, Any]]:
    if isinstance(document, dict) and document.get("error") is True:
        reason = document.get("reason")
        raise OpenMeteoAPIError(f"Open-Meteo request failed: {reason or 'unknown error'}")
    if expected == 1 and isinstance(document, dict):
        documents = [document]
    elif isinstance(document, list):
        documents = document
    else:
        raise TypeError("Open-Meteo batch response must be a JSON list")
    if len(documents) != expected:
        raise ValueError(
            f"Open-Meteo returned {len(documents)} location responses; expected {expected}"
        )
    for index, item in enumerate(documents):
        if not isinstance(item, dict):
            raise TypeError(f"Open-Meteo location response {index} must be an object")
        if item.get("error") is True:
            reason = item.get("reason")
            raise OpenMeteoAPIError(
                f"Open-Meteo location response {index} failed: {reason or 'unknown error'}"
            )
    return documents


def _response_coordinate(document: dict[str, Any], field: str, low: float, high: float) -> float:
    if field not in document:
        raise ValueError(f"Open-Meteo response is missing {field}")
    value = _finite_number(document[field], f"Open-Meteo response {field}")
    if not low <= value <= high:
        raise ValueError(f"Open-Meteo response {field} is outside valid bounds")
    return value


def _validate_unit(value: Any, variable: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Open-Meteo hourly_units[{variable!r}] must be a non-empty string")
    return value.strip()


def _normalize_location_response(
    document: dict[str, Any],
    location: Location,
    variables: Sequence[str],
    watermark: str,
    fetched_at: str,
) -> tuple[list[dict[str, Any]], str]:
    """Normalize one location response; return (emitted rows, last emitted valid_at)."""
    hourly = document.get("hourly")
    if not isinstance(hourly, dict):
        raise TypeError("Open-Meteo response is missing hourly object")
    hourly_units = document.get("hourly_units")
    if not isinstance(hourly_units, dict):
        raise TypeError("Open-Meteo response is missing hourly_units object")
    times = hourly.get("time")
    if not isinstance(times, list):
        raise TypeError("Open-Meteo hourly.time must be a list")
    if not times:
        raise ValueError("Open-Meteo hourly.time is empty")

    # Validate every configured unit and complete series before yielding anything.
    units = {variable: _validate_unit(hourly_units.get(variable), variable) for variable in variables}
    series = {}
    for variable in variables:
        values = hourly.get(variable)
        if not isinstance(values, list):
            raise TypeError(f"Open-Meteo hourly.{variable} must be a list")
        if len(values) != len(times):
            raise ValueError(
                f"Open-Meteo hourly.{variable} has {len(values)} values; expected {len(times)}"
            )
        for index, value in enumerate(values):
            if value is not None:
                _finite_number(value, f"Open-Meteo hourly.{variable}[{index}]")
        series[variable] = values

    valid_times = [
        _utc_timestamp(value, f"Open-Meteo hourly.time[{index}]")
        for index, value in enumerate(times)
    ]
    for index in range(1, len(valid_times)):
        if valid_times[index] <= valid_times[index - 1]:
            raise ValueError("Open-Meteo hourly.time must be strictly increasing")

    latitude = _response_coordinate(document, "latitude", -90, 90)
    longitude = _response_coordinate(document, "longitude", -180, 180)
    utc_offset_seconds = document.get("utc_offset_seconds")
    if isinstance(utc_offset_seconds, bool) or not isinstance(utc_offset_seconds, int):
        raise TypeError("Open-Meteo response utc_offset_seconds must be an integer")
    if utc_offset_seconds != 0:
        raise ValueError("Open-Meteo response is not UTC despite timezone=UTC request")

    provider = {"name": "Open-Meteo", "url": PROVIDER_URL, "model": "marine"}
    rows = []
    last_emitted = watermark
    for index, valid_at in enumerate(valid_times):
        if valid_at <= watermark:
            continue
        marine = {variable: series[variable][index] for variable in variables}
        rows.append(
            {
                "id": _stable_id(location.id, valid_at),
                "source": SOURCE,
                "fetched_at": fetched_at,
                "valid_at": valid_at,
                "location_id": location.id,
                "location_name": location.name,
                "requested_latitude": location.latitude,
                "requested_longitude": location.longitude,
                "latitude": latitude,
                "longitude": longitude,
                "provider": dict(provider),
                "units": dict(units),
                "marine": marine,
            }
        )
        last_emitted = valid_at
    return rows, last_emitted


def collect(
    locations: Sequence[Location] = DEFAULT_LOCATIONS,
    variables: Sequence[str] = HOURLY_VARIABLES,
    *,
    past_days: int = DEFAULT_PAST_DAYS,
    forecast_days: int = DEFAULT_FORECAST_DAYS,
    batch_size: int = DEFAULT_BATCH_SIZE,
    timeout: float = 30,
    request_delay: float = 1.0,
    watermarks: dict[str, str] | None = None,
    fetched_at: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Fetch explicit locations in bounded batches.

    Returns the emitted rows (newer than each location's watermark) and the
    updated watermark map. The returned watermarks only advance, so a partial or
    unchanged run leaves the watermark untouched for the affected locations.
    """
    requested_locations = validate_locations(locations)
    requested_variables = validate_variables(variables)
    if isinstance(past_days, bool) or not isinstance(past_days, int):
        raise ValueError("past_days must be an integer")
    if not 0 <= past_days <= MAX_PAST_DAYS:
        raise ValueError(f"past_days must be between 0 and {MAX_PAST_DAYS}")
    if isinstance(forecast_days, bool) or not isinstance(forecast_days, int):
        raise ValueError("forecast_days must be an integer")
    if not 0 <= forecast_days <= MAX_FORECAST_DAYS:
        raise ValueError(f"forecast_days must be between 0 and {MAX_FORECAST_DAYS}")
    if past_days == 0 and forecast_days == 0:
        raise ValueError("at least one of past_days or forecast_days must be positive")
    if isinstance(batch_size, bool) or not isinstance(batch_size, int):
        raise ValueError("batch_size must be an integer")
    if not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise ValueError(f"batch_size must be between 1 and {MAX_BATCH_SIZE}")
    timeout = _positive_number(timeout, "timeout")
    if isinstance(request_delay, bool) or not isinstance(request_delay, (int, float)):
        raise ValueError("request_delay must be a non-negative number")
    if not math.isfinite(request_delay) or request_delay < 0:
        raise ValueError("request_delay must be a non-negative number")

    current_watermarks = dict(watermarks or {})
    collection_time = _collection_timestamp(fetched_at)
    records: list[dict[str, Any]] = []
    new_watermarks: dict[str, str] = dict(current_watermarks)
    for start in range(0, len(requested_locations), batch_size):
        if start and request_delay:
            time.sleep(request_delay)
        batch = requested_locations[start : start + batch_size]
        document = _request_document(batch, requested_variables, past_days, forecast_days, timeout)
        responses = _response_documents(document, len(batch))
        for location, response in zip(batch, responses):
            rows, last_emitted = _normalize_location_response(
                response, location, requested_variables,
                current_watermarks.get(location.id, ""), collection_time,
            )
            records.extend(rows)
            if last_emitted:
                new_watermarks[location.id] = last_emitted
    return records, new_watermarks


def _location_argument(value: str) -> Location:
    parts = value.split(",")
    if len(parts) != 4:
        raise argparse.ArgumentTypeError("location must be ID,NAME,LATITUDE,LONGITUDE")
    location_id, name, latitude, longitude = parts
    try:
        location = Location(location_id, name, float(latitude), float(longitude))
        return validate_locations((location,))[0]
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--location",
        action="append",
        type=_location_argument,
        metavar="ID,NAME,LATITUDE,LONGITUDE",
        help="open-ocean point; repeat for multiple points (defaults to the maintained location list)",
    )
    parser.add_argument(
        "--variable",
        action="append",
        choices=HOURLY_VARIABLES,
        help="hourly variable; repeat for multiple variables (defaults to the maintained list)",
    )
    parser.add_argument("--past-days", type=int, default=DEFAULT_PAST_DAYS)
    parser.add_argument("--forecast-days", type=int, default=DEFAULT_FORECAST_DAYS)
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--timeout", type=float, default=30)
    parser.add_argument("--request-delay", type=float, default=1.0)
    parser.add_argument("--state-file", help="watermark file; defaults under $EXTRACT_DATA_ROOT/state")
    parser.add_argument(
        "--no-state",
        action="store_true",
        help="emit the full window without reading or writing watermarks (one-off pull)",
    )
    args = parser.parse_args(argv)
    if args.no_state and args.state_file:
        parser.error("--no-state and --state-file cannot be combined")

    path = None if args.no_state else state_path(args.state_file)
    try:
        watermarks = {} if path is None else load_state(path).get("watermarks", {})
        records, new_watermarks = collect(
            locations=args.location or DEFAULT_LOCATIONS,
            variables=args.variable or HOURLY_VARIABLES,
            past_days=args.past_days,
            forecast_days=args.forecast_days,
            batch_size=args.batch_size,
            timeout=args.timeout,
            request_delay=args.request_delay,
            watermarks=watermarks,
        )
        for record in records:
            print(json.dumps(record, ensure_ascii=False, separators=(",", ":")))
        # Commit only after every record is written: an aborted run re-fetches
        # instead of skipping. Watermarks only ever advance.
        if path is not None:
            save_state(path, {"version": STATE_VERSION, "source": SOURCE, "watermarks": new_watermarks})
    except (TypeError, ValueError, OpenMeteoAPIError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
