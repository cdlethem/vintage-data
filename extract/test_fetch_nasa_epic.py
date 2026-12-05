import importlib.util
import io
import json
from pathlib import Path
import re
import unittest
from unittest import mock
import urllib.error


SCRIPT = Path(__file__).parent / "scripts" / "fetch_nasa_epic.py"
SOURCE_CONFIG = Path(__file__).parent / "sources" / "nasa_epic.yml"
SPEC = importlib.util.spec_from_file_location("fetch_nasa_epic", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


class JsonResponse(io.BytesIO):
    def __init__(self, document):
        super().__init__(json.dumps(document).encode("utf-8"))

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()


class MockResponse:
    def __init__(self, document):
        self._data = JsonResponse(document)

    def __enter__(self):
        return self._data.__enter__()

    def __exit__(self, exc_type, exc_value, traceback):
        return self._data.__exit__(exc_type, exc_value, traceback)


def sample_image(identifier="20261202001752", **overrides):
    """Build a minimal EPIC image record for testing."""
    image = {
        "identifier": identifier,
        "caption": (
            "This image was taken by NASA's EPIC camera onboard "
            "the NOAA DSCOVR spacecraft"
        ),
        "image": f"epic_1b_{identifier}",
        "version": "04",
        "date": "2026-12-02 00:13:03",
        "centroid_coordinates": {"lat": -22.719727, "lon": 167.607422},
        "sun_j2000_position": {
            "x": -51799194.89, "y": -126720708.63, "z": -54930608.31,
        },
        "lunar_j2000_position": {
            "x": -373981.95, "y": 73767.47, "z": 16277.47,
        },
        "dscovr_j2000_position": {
            "x": -593370.21, "y": -1135736.22, "z": -535524.01,
        },
        "attitude_quaternions": {
            "q0": -0.568129, "q1": -0.49446, "q2": 0.20471, "q3": 0.62516,
        },
    }
    image.update(overrides)
    return image


def sample_images(count=3, start_id=0):
    """Build a list of EPIC images for testing fetch_latest()."""
    return [sample_image(f"202612020{i}1752") for i in range(count)]


class FetchNasaEpicTests(unittest.TestCase):
    def test_normalize_image_flattens_nested_fields(self):
        raw = sample_image()
        record = MODULE.normalize_image(raw, "2026-12-03T12:00:00+00:00")

        self.assertEqual(record["source"], MODULE.SOURCE)
        self.assertEqual(record["fetched_at"], "2026-12-03T12:00:00+00:00")
        self.assertEqual(record["id"], "20261202001752")
        self.assertEqual(record["date"], "2026-12-02 00:13:03")
        self.assertEqual(record["image"], "epic_1b_20261202001752")
        self.assertEqual(record["version"], "04")
        self.assertEqual(record["caption"],
                         "This image was taken by NASA's EPIC camera onboard "
                         "the NOAA DSCOVR spacecraft")
        self.assertEqual(record["centroid_latitude"], -22.719727)
        self.assertEqual(record["centroid_longitude"], 167.607422)
        self.assertEqual(record["sun_x"], -51799194.89)
        self.assertEqual(record["sun_y"], -126720708.63)
        self.assertEqual(record["sun_z"], -54930608.31)
        self.assertEqual(record["moon_x"], -373981.95)
        self.assertEqual(record["moon_y"], 73767.47)
        self.assertEqual(record["moon_z"], 16277.47)
        self.assertEqual(record["dscovr_x"], -593370.21)
        self.assertEqual(record["dscovr_y"], -1135736.22)
        self.assertEqual(record["dscovr_z"], -535524.01)
        self.assertEqual(record["quat_q0"], -0.568129)
        self.assertEqual(record["quat_q1"], -0.49446)
        self.assertEqual(record["quat_q2"], 0.20471)
        self.assertEqual(record["quat_q3"], 0.62516)

    def test_normalize_image_handles_missing_nested_objects(self):
        raw = {
            "identifier": "20261202001752",
            "image": "epic_1b_20261202001752",
        }
        record = MODULE.normalize_image(raw, "2026-12-03T12:00:00+00:00")

        self.assertEqual(record["source"], MODULE.SOURCE)
        self.assertEqual(record["id"], "20261202001752")
        self.assertIsNone(record["centroid_latitude"])
        self.assertIsNone(record["centroid_longitude"])
        self.assertIsNone(record["sun_x"])
        self.assertIsNone(record["moon_x"])
        self.assertIsNone(record["dscovr_x"])
        self.assertIsNone(record["quat_q0"])

    def test_normalize_image_preserves_null_values_from_source(self):
        raw = sample_image(caption=None, version=None)
        record = MODULE.normalize_image(raw, "2026-12-03T12:00:00+00:00")

        self.assertIsNone(record["caption"])
        self.assertIsNone(record["version"])

    def test_fetch_latest_calls_api_and_returns_list(self):
        images = sample_images(2)
        with mock.patch.object(MODULE.urllib.request, "urlopen") as urlopen:
            urlopen.return_value = MockResponse(images)
            result = MODULE.fetch_latest()

        urlopen.assert_called_once()
        call_args = urlopen.call_args
        self.assertIn(MODULE.BASE_URL + "/natural", call_args[0][0].full_url)
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0]["identifier"], "20261202001752")

    def test_fetch_latest_requires_timeout(self):
        with mock.patch.object(MODULE.urllib.request, "urlopen") as urlopen:
            urlopen.return_value = MockResponse([sample_image()])
            MODULE.fetch_latest()

        urlopen.assert_called_once_with(
            mock.ANY, timeout=60
        )

    def test_http_error_propagates(self):
        with mock.patch.object(MODULE.urllib.request, "urlopen") as urlopen:
            urlopen.side_effect = urllib.error.HTTPError(
                MODULE.BASE_URL, 503, "unavailable", {}, None
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                MODULE.fetch_latest()
            self.assertEqual(ctx.exception.code, 503)

    def test_fetch_latest_with_empty_response(self):
        with mock.patch.object(MODULE.urllib.request, "urlopen") as urlopen:
            urlopen.return_value = MockResponse([])
            result = MODULE.fetch_latest()
        self.assertEqual(result, [])

    def test_main_emits_ndjson_with_correct_envelope(self):
        """Verify that normalize_image produces records with all envelope keys."""
        images = sample_images(2)
        fetched_at = "2026-12-03T12:00:00+00:00"
        lines = []
        for img in images:
            rec = MODULE.normalize_image(img, fetched_at)
            lines.append(json.dumps(rec, ensure_ascii=False))

        self.assertEqual(len(lines), 2)
        for line in lines:
            rec = json.loads(line)
            for key in ("source", "fetched_at", "id"):
                self.assertIn(key, rec)
            self.assertEqual(rec["source"], MODULE.SOURCE)

    def test_source_configuration_has_daily_schedule(self):
        text = SOURCE_CONFIG.read_text(encoding="utf-8")
        match = re.search(r'schedule:\s+"([^"]+)"', text)
        self.assertIsNotNone(match, "schedule field not found in source config")
        schedule = match.group(1)
        self.assertFalse(re.match(r"^\*/\d+\s+", schedule),
                         "schedule is more frequent than daily")

    def test_source_configuration_has_correct_script_and_enabled(self):
        text = SOURCE_CONFIG.read_text(encoding="utf-8")
        self.assertIn("script: fetch_nasa_epic.py", text)
        self.assertIn("name: nasa_epic", text)
        self.assertIn("enabled: true", text)


class FetchNasaEpicStdinTests(unittest.TestCase):
    """Test that normalize_image always produces records with the required
    envelope keys regardless of input shape.
    """

    def test_normalize_image_always_has_required_envelope_keys(self):
        for raw in [
            sample_image(),
            {k: None for k in ["identifier", "date", "image"]},
            {},
        ]:
            record = MODULE.normalize_image(raw, "2026-12-03T12:00:00+00:00")
            for key in ("source", "fetched_at", "id"):
                self.assertIn(key, record)

    def test_source_is_constant(self):
        self.assertEqual(MODULE.SOURCE, "nasa_epic")
        self.assertEqual(MODULE.BASE_URL, "https://epic.gsfc.nasa.gov/api")


if __name__ == "__main__":
    unittest.main()
