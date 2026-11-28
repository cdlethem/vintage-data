import importlib.util
import io
import json
import pathlib
import unittest
import urllib.error
from unittest import mock


SCRIPT = pathlib.Path(__file__).parent / "scripts" / "fetch_gazette_insolvency.py"
SPEC = importlib.util.spec_from_file_location("fetch_gazette_insolvency", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


class Response(io.BytesIO):
    def __init__(self, body, *, status=200, headers=None):
        super().__init__(body)
        self.status = status
        self.headers = {} if headers is None else headers

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()


def response(document):
    return Response(json.dumps(document).encode("utf-8"))


def http_transient(code, retry_after=None):
    headers = {} if retry_after is None else {"Retry-After": retry_after}
    return urllib.error.HTTPError(MODULE.URL, code, "error", headers, io.BytesIO(b"origin failure"))


def notice(notice_id="n1", **overrides):
    row = {"id": notice_id, "title": "Receivership appointed", "content": "<p>notice</p>"}
    row.update(overrides)
    return row


def feed(*rows, **overrides):
    document = {"entry": list(rows), "updated": "2026-11-28T21:30:11", "f:total": "42", "f:total-errors": "1"}
    document.update(overrides)
    return document


class FetchGazetteInsolvencyTests(unittest.TestCase):
    def test_yields_normalized_records_from_feed(self):
        with mock.patch.object(
            MODULE.urllib.request, "urlopen",
            return_value=response(feed(notice("n1"), notice("n2", title="Second")))
        ) as urlopen, mock.patch.object(MODULE.time, "sleep") as sleep:
            records = list(MODULE.fetch_notices(limit=100))
        self.assertEqual(urlopen.call_count, 1)
        self.assertEqual(len(records), 2)
        for record in records:
            self.assertEqual(record["source"], "uk_gazette_insolvency_notices")
            self.assertTrue(record["fetched_at"].endswith("+00:00"))
            self.assertEqual(record["feed_updated_at"], "2026-11-28T21:30:11")
            self.assertEqual(record["feed_total"], "42")
            self.assertEqual(record["feed_total_errors"], "1")
        self.assertEqual([r["id"] for r in records], ["n1", "n2"])
        sleep.assert_not_called()

    def test_limit_bounds_yielded_records(self):
        with mock.patch.object(MODULE.urllib.request, "urlopen", return_value=response(feed(notice("n1"), notice("n2")))):
            self.assertEqual([r["id"] for r in MODULE.fetch_notices(limit=1)], ["n1"])

    def test_page_size_is_clamped_to_feed_bounds(self):
        for limit, expected_size in ((0, None), (1, "2"), (100, "100"), (1000, "100")):
            with self.subTest(limit=limit):
                if limit == 0:
                    with mock.patch.object(MODULE.urllib.request, "urlopen") as urlopen:
                        self.assertEqual(list(MODULE.fetch_notices(limit=limit)), [])
                    urlopen.assert_not_called()
                    continue
                with mock.patch.object(MODULE.urllib.request, "urlopen", return_value=response(feed())) as urlopen:
                    list(MODULE.fetch_notices(limit=limit))
                url = urlopen.call_args_list[0].args[0].full_url
                self.assertEqual(url, MODULE.URL + f"?results-page-size={expected_size}&results-page=1")

    def test_recovers_from_transient_http_failures(self):
        for code in (403, 429, 500, 502, 503, 504):
            with self.subTest(code=code), mock.patch.object(
                MODULE.urllib.request, "urlopen",
                side_effect=[http_transient(code), response(feed(notice()))]
            ) as urlopen, mock.patch.object(MODULE.time, "sleep") as sleep:
                self.assertEqual(len(list(MODULE.fetch_notices())), 1)
                self.assertEqual(sleep.call_args_list, [mock.call(MODULE.RETRY_BASE_DELAY)])
                self.assertEqual(urlopen.call_count, 2)

    def test_retries_with_bounded_retry_after_values(self):
        cases = (
            (None, MODULE.RETRY_BASE_DELAY),
            ("not-a-delay", MODULE.RETRY_BASE_DELAY),
            ("2", 2),
            ("900", MODULE.MAX_RETRY_DELAY),
        )
        for retry_after, expected_delay in cases:
            with self.subTest(retry_after=retry_after), mock.patch.object(
                MODULE.urllib.request, "urlopen",
                side_effect=[http_transient(403, retry_after), response(feed(notice()))]
            ) as urlopen, mock.patch.object(MODULE.time, "sleep") as sleep:
                self.assertEqual(len(list(MODULE.fetch_notices())), 1)
                self.assertEqual(sleep.call_args_list, [mock.call(expected_delay)])
                self.assertEqual(urlopen.call_count, 2)

    def test_stops_after_finite_transient_attempts(self):
        with mock.patch.object(
            MODULE.urllib.request, "urlopen",
            side_effect=[http_transient(403, "1")] * MODULE.MAX_ATTEMPTS
        ) as urlopen, mock.patch.object(MODULE.time, "sleep") as sleep:
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                list(MODULE.fetch_notices())
            self.assertEqual(ctx.exception.code, 403)
        self.assertEqual(urlopen.call_count, MODULE.MAX_ATTEMPTS)
        self.assertEqual(sleep.call_count, MODULE.MAX_ATTEMPTS - 1)

    def test_recovers_from_transient_connection_failures(self):
        with mock.patch.object(
            MODULE.urllib.request, "urlopen",
            side_effect=[urllib.error.URLError("connection reset by peer"), response(feed(notice()))]
        ) as urlopen, mock.patch.object(MODULE.time, "sleep") as sleep:
            self.assertEqual(len(list(MODULE.fetch_notices())), 1)
            self.assertEqual(sleep.call_args_list, [mock.call(MODULE.RETRY_BASE_DELAY)])
            self.assertEqual(urlopen.call_count, 2)

    def test_stops_after_finite_connection_failures(self):
        with mock.patch.object(
            MODULE.urllib.request, "urlopen",
            side_effect=[TimeoutError("The read operation timed out")] * MODULE.MAX_ATTEMPTS
        ) as urlopen, mock.patch.object(MODULE.time, "sleep") as sleep:
            with self.assertRaises(TimeoutError):
                list(MODULE.fetch_notices())
        self.assertEqual(urlopen.call_count, MODULE.MAX_ATTEMPTS)
        self.assertEqual(sleep.call_count, MODULE.MAX_ATTEMPTS - 1)

    def test_fails_immediately_for_non_retryable_http_errors(self):
        error = urllib.error.HTTPError(MODULE.URL, 404, "Not Found", {}, io.BytesIO(b"down"))
        with mock.patch.object(MODULE.urllib.request, "urlopen", side_effect=error) as urlopen, mock.patch.object(
            MODULE.time, "sleep"
        ) as sleep:
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                list(MODULE.fetch_notices())
            self.assertEqual(ctx.exception.code, 404)
        self.assertEqual(urlopen.call_count, 1)
        sleep.assert_not_called()

    def test_missing_entry_list_fails_without_retrying(self):
        with mock.patch.object(MODULE.urllib.request, "urlopen", return_value=response({"entry": "nope"})) as urlopen:
            with self.assertRaises(ValueError):
                list(MODULE.fetch_notices())
        self.assertEqual(urlopen.call_count, 1)

    def test_notice_without_id_fails(self):
        with mock.patch.object(MODULE.urllib.request, "urlopen", return_value=response(feed(notice("n1"), {"title": "no id"}))):
            with self.assertRaises(ValueError):
                list(MODULE.fetch_notices())


if __name__ == "__main__":
    unittest.main()
