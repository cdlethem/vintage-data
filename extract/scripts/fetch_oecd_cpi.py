#!/usr/bin/env python3
"""Fetch OECD monthly consumer price index (CPI) year-over-year growth.

Pulls one bounded SDMX-JSON 2.0.0 data request from the OECD Data
Explorer REST API and writes NDJSON to stdout:

    OECD.SDD.TPS,DSD_PRICES@DF_PRICES_ALL,1.0  /  .M.N.CPI.PA._T.N.GY

which is the all-countries series: monthly frequency (FREQ=M), national
methodology (METHODOLOGY=N), CPI (MEASURE=CPI), percent per annum
(UNIT_MEASURE=PA), total expenditure (EXPENDITURE=_T), unadjusted
(ADJUSTMENT=N), year-over-year growth rate (TRANSFORMATION=GY).

The default window is the current UTC month plus the five months before
it. Every explicit window is limited to 24 inclusive months so one run
stays bounded. The complete response is validated before anything is
written so a malformed response cannot produce a partial artifact. The
data never requires credentials.

SDMX-JSON 2.0.0 compact structure (per the OECD response):
- meta: id, prepared, sender
- data.structures[0]: observation-level dimensions (series dimensions
  all folded into the observation level under
  dimensionAtObservation=AllDimensions), observation attributes
- data.dataSets[0]: observations keyed by nine canonical indices
  (i0..i8), each value [value, obsStatusIndex, decimalsIndex]
"""
import argparse
import hashlib
import json
import math
import os
import re
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from typing import Any, Mapping, Sequence

SOURCE = "oecd_cpi"
API_BASE = "https://sdmx.oecd.org/public/rest/data"
DATASET_REF = "OECD.SDD.TPS,DSD_PRICES@DF_PRICES_ALL,1.0"
SERIES_KEY = ".M.N.CPI.PA._T.N.GY"
ACCEPT = "application/vnd.sdmx.data+json;version=2.0.0"
USER_AGENT = os.environ.get("EXTRACT_USER_AGENT") or (
    "vintage-data/0.1 (+https://github.com/cdlethem/vintage-data)"
)
MAX_WINDOW_MONTHS = 24
DEFAULT_WINDOW_MONTHS = 7
PERIOD_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
AREA_RE = re.compile(r"^[A-Z0-9_]{1,16}$")

OBSERVATION_DIMENSIONS = (
    "REF_AREA",
    "FREQ",
    "METHODOLOGY",
    "MEASURE",
    "UNIT_MEASURE",
    "EXPENDITURE",
    "ADJUSTMENT",
    "TRANSFORMATION",
    "TIME_PERIOD",
)
FIXED_CODES = {
    "FREQ": "M",
    "METHODOLOGY": "N",
    "MEASURE": "CPI",
    "UNIT_MEASURE": "PA",
    "EXPENDITURE": "_T",
    "ADJUSTMENT": "N",
    "TRANSFORMATION": "GY",
}
ATtribution = (
    "OECD, Consumer price indices (CPIs, HICPs) COICOP 1999, "
    "https://data-explorer.oecd.org/ (OECD Open-by-Default, CC BY 4.0)"
)


def default_month_window(now: datetime | None = None) -> tuple[str, str]:
    """Return the (start, end) YYYY-MM months: current UTC month plus the
    five months before it."""
    today = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).date()
    cur = today.year * 12 + (today.month - 1)
    start = cur - (DEFAULT_WINDOW_MONTHS - 1)
    end = cur
    return (
        f"{start // 12:04d}-{start % 12 + 1:02d}",
        f"{end // 12:04d}-{end % 12 + 1:02d}",
    )


def _month_ordinal(period: str) -> int:
    year, month = period.split("-")
    return int(year) * 12 + int(month) - 1


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"OECD response contains duplicate JSON key {key!r}")
        result[key] = value
    return result


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"OECD response contains invalid JSON number {value}")


def load_response(response: Any) -> Mapping[str, Any]:
    """Decode JSON while rejecting duplicate keys and non-finite constants."""
    return json.load(
        response, object_pairs_hook=_reject_duplicate_keys, parse_constant=_reject_json_constant
    )


def _required_object(mapping: Mapping[str, Any], field: str, context: str) -> Mapping[str, Any]:
    value = mapping.get(field)
    if not isinstance(value, Mapping):
        raise ValueError(f"OECD {context} is missing required object {field!r}")
    return value


def _required_string(mapping: Mapping[str, Any], field: str, context: str) -> str:
    value = mapping.get(field)
    if value is None or not isinstance(value, str) or not value:
        raise ValueError(f"OECD {context} is missing required string {field!r}")
    return value


def _validate_period(period: str, start_period: str, end_period: str) -> None:
    if not PERIOD_RE.match(period):
        raise ValueError(f"OECD period {period!r} is not a YYYY-MM month")
    if not (start_period <= period <= end_period):
        raise ValueError(f"OECD period {period!r} is outside the requested window")


def parse_response(
    document: Mapping[str, Any],
    start_period: str,
    end_period: str,
    fetched_at: str,
) -> list[dict[str, Any]]:
    """Validate a complete OECD SDMX-JSON 2.0.0 response and return
    (period, area)-ordered records."""
    if not isinstance(document, Mapping):
        raise ValueError("OECD response must be a JSON object")
    meta = _required_object(document, "meta", "response")
    data = _required_object(document, "data", "response")
    response_id = _required_string(meta, "id", "response")
    prepared = _required_string(meta, "prepared", "response header")
    sender = _required_object(meta, "sender", "response header")
    sender_id = _required_string(sender, "id", "response header sender")
    try:
        datetime.fromisoformat(prepared.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("OECD response header prepared must be a timestamp") from exc

    structures = data.get("structures")
    if not isinstance(structures, Sequence) or isinstance(structures, (str, bytes)) or len(structures) != 1:
        raise ValueError("OECD response must contain exactly one structure")
    structure = structures[0]
    if not isinstance(structure, Mapping):
        raise ValueError("OECD structure must be an object")

    dimensions = _required_object(structure, "dimensions", "structure")
    observation_dims = dimensions.get("observation")
    if not isinstance(observation_dims, Sequence) or isinstance(observation_dims, (str, bytes)) or not observation_dims:
        raise ValueError("OECD structure is missing observation dimensions")
    if len(observation_dims) != len(OBSERVATION_DIMENSIONS):
        raise ValueError(
            f"OECD response has {len(observation_dims)} observation dimensions, "
            f"expected {len(OBSERVATION_DIMENSIONS)}"
        )
    dim_ids = []
    areas: dict[str, str] = {}
    for dim in observation_dims:
        if not isinstance(dim, Mapping):
            raise ValueError("OECD observation dimension must be an object")
        dim_id = _required_string(dim, "id", "observation dimension")
        dim_ids.append(dim_id)
        values = dim.get("values")
        if not isinstance(values, Sequence) or isinstance(values, (str, bytes)) or not values:
            raise ValueError(f"OECD dimension {dim_id!r} must list at least one value")
        for value in values:
            code = _required_string(value, "id", f"dimension {dim_id} value")
            if dim_id == "REF_AREA":
                if not AREA_RE.match(code):
                    raise ValueError(f"OECD area identifier {code!r} is not a code")
                if code in areas:
                    raise ValueError(f"OECD area identifier {code!r} appears twice")
                name = value.get("name")
                if isinstance(name, Mapping):
                    areas[code] = name.get("en") or code
                elif isinstance(name, str) and name:
                    areas[code] = name
                else:
                    areas[code] = code
            elif dim_id == "TIME_PERIOD":
                _validate_period(code, start_period, end_period)
            else:
                expected = FIXED_CODES.get(dim_id)
                if expected is None:
                    raise ValueError(f"OECD dimension {dim_id!r} is unexpected")
                if code != expected:
                    raise ValueError(
                        f"OECD dimension {dim_id!r} has code {code!r}, "
                        f"requested code {expected!r}"
                    )
    if dim_ids != list(OBSERVATION_DIMENSIONS):
        raise ValueError("OECD observation dimension identifiers do not match the expected order")
    if not areas:
        raise ValueError("OECD response lists no reference areas")

    attributes = (structure.get("attributes") or {}).get("observation")
    if not isinstance(attributes, Sequence) or isinstance(attributes, (str, bytes)):
        attributes = []

    data_sets = data.get("dataSets")
    if not isinstance(data_sets, Sequence) or isinstance(data_sets, (str, bytes)) or len(data_sets) != 1:
        raise ValueError("OECD response must contain exactly one dataset")
    data_set = data_sets[0]
    if not isinstance(data_set, Mapping):
        raise ValueError("OECD dataset must be an object")
    if data_set.get("structure") != 0:
        raise ValueError("OECD dataset must reference structure 0")

    raw_observations = data_set.get("observations")
    if not isinstance(raw_observations, Mapping) or not raw_observations:
        raise ValueError("OECD response contains no observations for the requested window")

    n_dims = len(OBSERVATION_DIMENSIONS)
    records: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for key, raw in raw_observations.items():
        parts = key.split(":")
        if len(parts) != n_dims or not all(
            part.isdigit() and int(part) < 10**9 for part in parts
        ):
            raise ValueError(f"OECD observation index {key!r} is invalid")
        indexes = [int(part) for part in parts]
        if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)) or len(raw) < 1:
            raise ValueError(f"OECD observation {key!r} must be a non-empty list")
        if len(raw) - 1 != len(attributes):
            raise ValueError(
                f"OECD observation {key!r} carries {len(raw) - 1} attribute indexes, "
                f"expected {len(attributes)}"
            )
        value = raw[0]
        if isinstance(value, str):
            if value != ":NaN":
                raise ValueError(
                    f"OECD observation {key!r} value {value!r} is not a finite number"
                )
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ValueError(f"OECD observation {key!r} value must be a finite number")
        for attr_index in raw[1:]:
            if (
                not isinstance(attr_index, int)
                or isinstance(attr_index, bool)
                or not (0 <= attr_index < len(attributes))
            ):
                raise ValueError(f"OECD observation {key!r} carries an invalid attribute index")
        area_code = _dimension_code(observation_dims, "REF_AREA", indexes[0], "area")
        period = _dimension_code(observation_dims, "TIME_PERIOD", indexes[8], "period")
        obs_status = "A"
        for attr_index, attr in zip(raw[1:], attributes):
            if attr.get("id") == "OBS_STATUS":
                values = attr.get("values") or []
                if 0 <= attr_index < len(values):
                    obs_status = _required_string(values[attr_index], "id", "OBS_STATUS value")
        observation_id = f"{area_code}:{period}"
        if observation_id in seen_ids:
            raise ValueError(f"OECD response repeats observation {observation_id!r}")
        seen_ids.add(observation_id)
        records.append(
            {
                "source": SOURCE,
                "fetched_at": fetched_at,
                "id": hashlib.sha256(
                    f"{SOURCE}|{SERIES_KEY}|{area_code}|{period}".encode("utf-8")
                ).hexdigest(),
                "ref_area": area_code,
                "ref_area_name": areas[area_code],
                "period": period,
                "value": value,
                "obs_status": obs_status,
                "series": {
                    "freq": FIXED_CODES["FREQ"],
                    "methodology": FIXED_CODES["METHODOLOGY"],
                    "measure": FIXED_CODES["MEASURE"],
                    "unit_measure": FIXED_CODES["UNIT_MEASURE"],
                    "expenditure": FIXED_CODES["EXPENDITURE"],
                    "adjustment": FIXED_CODES["ADJUSTMENT"],
                    "transformation": FIXED_CODES["TRANSFORMATION"],
                },
                "source_metadata": {
                    "provider": "OECD",
                    "attribution": ATtribution,
                    "response_id": response_id,
                    "prepared_at": prepared,
                    "sender_id": sender_id,
                },
            }
        )
    records.sort(key=lambda record: (record["period"], record["ref_area"]))
    return records


def _dimension_code(dimensions: Sequence[Mapping[str, Any]], dim_id: str, index: int, what: str) -> str:
    for dim in dimensions:
        if dim.get("id") == dim_id:
            values = dim.get("values") or []
            if not (0 <= index < len(values)):
                raise ValueError(f"OECD observation has an invalid {what} index {index}")
            return _required_string(values[index], "id", f"dimension {dim_id} value")
    raise ValueError(f"OECD dimension {dim_id!r} is missing")


def fetch_observations(
    start_period: str | None,
    end_period: str | None,
    timeout: int,
) -> list[dict[str, Any]]:
    """Make one bounded request and fully validate its response."""
    if bool(start_period) != bool(end_period):
        raise ValueError("start_period and end_period must be supplied together")
    if start_period is None or end_period is None:
        start_period, end_period = default_month_window()
    if not PERIOD_RE.match(start_period) or not PERIOD_RE.match(end_period):
        raise ValueError("periods must be formatted YYYY-MM")
    if start_period > end_period:
        raise ValueError("start_period must be before end_period")
    if _month_ordinal(end_period) - _month_ordinal(start_period) + 1 > MAX_WINDOW_MONTHS:
        raise ValueError(
            f"the window spans more than {MAX_WINDOW_MONTHS} months; "
            "the request must stay bounded"
        )
    if not isinstance(timeout, int) or isinstance(timeout, bool) or timeout <= 0:
        raise ValueError("timeout must be a positive integer number of seconds")

    url = (
        f"{API_BASE}/{urllib.parse.quote(DATASET_REF, safe=',.@')}/"
        f"{urllib.parse.quote(SERIES_KEY, safe='.')}"
        f"?startPeriod={urllib.parse.quote(start_period)}"
        f"&endPeriod={urllib.parse.quote(end_period)}"
        f"&dimensionAtObservation=AllDimensions"
    )
    request = urllib.request.Request(
        url,
        headers={
            "Accept": ACCEPT,
            "Accept-Encoding": "identity",
            "User-Agent": USER_AGENT,
        },
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        document = load_response(response)
    fetched_at = datetime.now(timezone.utc).isoformat()
    return parse_response(document, start_period, end_period, fetched_at)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("start_period", nargs="?", default=None, help="first YYYY-MM month")
    parser.add_argument("end_period", nargs="?", default=None, help="last YYYY-MM month")
    parser.add_argument("--timeout", type=int, default=60, help="request timeout in seconds")
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    records = fetch_observations(args.start_period, args.end_period, args.timeout)
    lines = [json.dumps(record, ensure_ascii=False, separators=(",", ":")) for record in records]
    sys.stdout.write("\n".join(lines) + ("\n" if lines else ""))


if __name__ == "__main__":
    main()
