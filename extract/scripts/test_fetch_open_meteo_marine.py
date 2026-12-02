#!/usr/bin/env python3
"""Offline behavioral tests for the Open-Meteo Marine extractor."""
import contextlib
import importlib.util
import io
import json
import pathlib
import re
import tempfile
import unittest
from unittest.mock import patch

SCRIPT = pathlib.Path(__file__).with_name("fetch_open_meteo_marine.py")
SPEC = importlib.util.spec_from_file_location("fetch_open_meteo_marine", SCRIPT)
module = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(module)
CONFIG = SCRIPT.parents[1] / "sources" / "open_meteo_marine.yml"

TIMES = [
    "2026-12-01T00:00:00+00:00",
    "2026-12-01T01:00:00+00:00",
    "2026-12-01T02:00:00+00:00",
]


class Response(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()


def _unit_for(variable):
    if variable == "sea_surface_temperature":
        return "\u00b0C"
    if variable.endswith("height"):
        return "m"
    if variable.endswith("period"):
        return "s"
    return "\u00b0"


def make_locations(count):
    return [
        module.Location(f"loc_{i}", f"Location {i}", 40.0 + i, -30.0 - i)
        for i in range(count)
    ]


def make_document(locations, times, sst=18.0, wh=1.5, period=9.0, direction=282.0):
    """Build a valid Open-Meteo Marine batch document for the given locations."""
    documents = []
    for location in locations:
        hourly = {"time": list(times)}
        hourly_units = {"time": "iso8601"}
        for variable in module.HOURLY_VARIABLES:
            if variable == "sea_surface_temperature":
                hourly[variable] = [sst] * len(times)
            elif variable.endswith("height"):
                hourly[variable] = [wh] * len(times)
            elif variable.endswith("period"):
                hourly[variable] = [period] * len(times)
            elif variable.endswith("direction"):
                hourly[variable] = [direction] * len(times)
            else:
                hourly[variable] = [wh] * len(times)
            hourly_units[variable] = _unit_for(variable)
        documents.append(
            {
                "latitude": location.latitude,
                "longitude": location.longitude,
                "utc_offset_seconds": 0,
                "hourly": hourly,
                "hourly_units": hourly_units,
            }
        )
    return documents


class MarineFetcherTests(unittest.TestCase):
    def run_extractor(self, document, *args):
        stdout, stderr = io.StringIO(), io.StringIO()
        with (
            patch.object(
                module.urllib.request,
                "urlopen",
                return_value=Response(json.dumps(document).encode("utf-8")),
            ),
            contextlib.redirect_stdout(stdout),
            contextlib.redirect_stderr(stderr),
        ):
            result = module.main(list(args))
        return result, stdout.getvalue().splitlines(), stderr.getvalue().splitlines()

    def location_args(self, count):
        args = []
        for location in make_locations(count):
            args.extend(
                ["--location", f"{location.id},{location.name},{location.latitude},{location.longitude}"]
            )
        return args

    def base_args(self, *extra):
        return ["--past-days", "1", "--forecast-days", "0", "--request-delay", "0", *extra]

    def test_success_emits_records_and_advances_watermarks(self):
        locations = make_locations(2)
        document = make_document(locations, TIMES)
        with tempfile.TemporaryDirectory() as directory:
            state = pathlib.Path(directory) / "state.json"
            result, output, errors = self.run_extractor(
                document,
                *self.location_args(2),
                *self.base_args("--state-file", str(state)),
            )
            self.assertEqual(result, None)
            self.assertEqual(len(output), 6)
            first = json.loads(output[0])
            self.assertEqual(first["source"], module.SOURCE)
            self.assertEqual(first["valid_at"], TIMES[0])
            self.assertEqual(first["location_id"], "loc_0")
            self.assertEqual(first["marine"]["wave_height"], 1.5)
            self.assertEqual(first["units"]["wave_height"], "m")
            self.assertTrue(first["id"])
            self.assertTrue(first["fetched_at"])
            self.assertFalse(first["id"].endswith(first["fetched_at"]))
            saved = json.loads(state.read_text(encoding="utf-8"))
            self.assertEqual(saved["version"], module.STATE_VERSION)
            self.assertEqual(saved["source"], module.SOURCE)
            self.assertEqual(saved["watermarks"]["loc_0"], TIMES[2])
            self.assertEqual(saved["watermarks"]["loc_1"], TIMES[2])

    def test_id_is_stable_across_fetched_at(self):
        locations = make_locations(1)
        document = make_document(locations, TIMES)
        _, output, _ = self.run_extractor(
            document,
            *self.location_args(1),
            *self.base_args("--no-state"),
        )
        id_by_time = {json.loads(line)["valid_at"]: json.loads(line)["id"] for line in output}
        self.assertEqual(len(id_by_time), 3)
        # Recomputing the id from the same (location, valid_at) matches.
        self.assertEqual(
            id_by_time[TIMES[0]],
            module._stable_id("loc_0", TIMES[0]),
        )

    def test_second_run_emits_only_new_hours(self):
        locations = make_locations(2)
        document = make_document(locations, TIMES)
        with tempfile.TemporaryDirectory() as directory:
            state = pathlib.Path(directory) / "state.json"
            state.write_text(
                json.dumps(
                    {
                        "version": module.STATE_VERSION,
                        "source": module.SOURCE,
                        "watermarks": {"loc_0": TIMES[0], "loc_1": TIMES[0]},
                    }
                )
            )
            _, output, _ = self.run_extractor(
                document,
                *self.location_args(2),
                *self.base_args("--state-file", str(state)),
            )
            # Only the two hours strictly after the watermark, for both locations.
            self.assertEqual(len(output), 4)
            emitted = {json.loads(line)["valid_at"] for line in output}
            self.assertEqual(emitted, {TIMES[1], TIMES[2]})

    def test_no_state_emits_full_window_and_writes_nothing(self):
        locations = make_locations(2)
        document = make_document(locations, TIMES)
        with tempfile.TemporaryDirectory() as directory:
            state = pathlib.Path(directory) / "state.json"
            _, output, _ = self.run_extractor(
                document,
                *self.location_args(2),
                *self.base_args("--no-state"),
            )
            self.assertEqual(len(output), 6)
            self.assertFalse(state.exists())

    def test_backfills_hours_missed_after_delay(self):
        # Watermark is two hours behind the latest, so a delayed run backfills both.
        locations = make_locations(1)
        document = make_document(locations, TIMES)
        with tempfile.TemporaryDirectory() as directory:
            state = pathlib.Path(directory) / "state.json"
            state.write_text(
                json.dumps(
                    {
                        "version": module.STATE_VERSION,
                        "source": module.SOURCE,
                        "watermarks": {"loc_0": TIMES[0]},
                    }
                )
            )
            _, output, _ = self.run_extractor(
                document,
                *self.location_args(1),
                *self.base_args("--state-file", str(state)),
            )
            self.assertEqual(
                {json.loads(line)["valid_at"] for line in output},
                {TIMES[1], TIMES[2]},
            )

    def test_api_error_document_fails_without_emitting(self):
        document = {"error": True, "reason": "boom"}
        with tempfile.TemporaryDirectory() as directory:
            state = pathlib.Path(directory) / "state.json"
            with self.assertRaises(SystemExit):
                self.run_extractor(document, *self.location_args(1), *self.base_args("--state-file", str(state)))
            self.assertFalse(state.exists())

    def test_location_error_document_fails(self):
        locations = make_locations(1)
        document = [{"error": True, "reason": "no data here"}]
        with self.assertRaises(SystemExit):
            self.run_extractor(document, *self.location_args(1), *self.base_args("--no-state"))

    def test_mismatched_series_length_fails(self):
        locations = make_locations(1)
        document = make_document(locations, TIMES)
        document[0]["hourly"]["wave_height"] = document[0]["hourly"]["wave_height"][:-1]
        with self.assertRaises(SystemExit):
            self.run_extractor(document, *self.location_args(1), *self.base_args("--no-state"))

    def test_non_increasing_times_fail(self):
        locations = make_locations(1)
        document = make_document(locations, [TIMES[0], TIMES[0], TIMES[1]])
        with self.assertRaises(SystemExit):
            self.run_extractor(document, *self.location_args(1), *self.base_args("--no-state"))

    def test_non_utc_offset_fails(self):
        locations = make_locations(1)
        document = make_document(locations, TIMES)
        document[0]["utc_offset_seconds"] = 3600
        with self.assertRaises(SystemExit):
            self.run_extractor(document, *self.location_args(1), *self.base_args("--no-state"))

    def test_unreadable_state_fails(self):
        locations = make_locations(1)
        document = make_document(locations, TIMES)
        with tempfile.TemporaryDirectory() as directory:
            state = pathlib.Path(directory) / "state.json"
            state.write_text("not json")
            with patch.object(module, "_request_document", side_effect=AssertionError("unexpected")) as request:
                with self.assertRaises(SystemExit):
                    self.run_extractor(document, *self.location_args(1), *self.base_args("--state-file", str(state)))
                request.assert_not_called()

    def test_default_variables_are_all_requestable(self):
        # No --variable: the full maintained set is requested and normalized.
        locations = make_locations(1)
        document = make_document(locations, TIMES)
        _, output, _ = self.run_extractor(*[document], *self.location_args(1), *self.base_args("--no-state"))
        record = json.loads(output[0])
        for variable in module.HOURLY_VARIABLES:
            self.assertIn(variable, record["marine"])
            self.assertIn(variable, record["units"])

    def test_source_configuration_documents_conservative_disabled_cadence_and_attribution(self):
        config = CONFIG.read_text(encoding="utf-8")
        # Daily, five-field UTC cron; disabled until a first live run is checked.
        self.assertRegex(config, r'(?m)^schedule:\s*"\d{1,2} \d{1,2} \* \* \*"')
        self.assertRegex(config, r"(?m)^enabled:\s*false\s*$")
        self.assertIn("CC BY 4.0", config)
        self.assertRegex(config, r"(?m)^attribution_required:\s*true\s*$")
        self.assertIn("10,000 calls/day", config)

if __name__ == "__main__":
    unittest.main()
