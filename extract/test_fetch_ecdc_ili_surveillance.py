import contextlib
import importlib.util
import io
import json
import os
import pathlib
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from unittest import mock


SCRIPT = pathlib.Path(__file__).parent / "scripts" / "fetch_ecdc_ili_surveillance.py"
SPEC = importlib.util.spec_from_file_location("fetch_ecdc_ili_surveillance", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


class Response(io.BytesIO):
    def __init__(self, body: bytes, etag: str | None = '"abc123"'):
        super().__init__(body)
        self.headers = {"ETag": etag} if etag else {}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class FixedDateTime:
    @classmethod
    def now(cls, tz=None):
        return datetime(2026, 12, 2, 6, 28, 0, tzinfo=timezone.utc)


def body_csv(*rows: str) -> bytes:
    lines = ["survtype,countryname,yearweek,indicator,age,value", *rows]
    return "\n".join(lines).encode("utf-8")


BASE_ROWS = [
    "primary care syndromic,Austria,2026-W46,ILIconsultationrate,total,3120.9",
    "primary care syndromic,Germany,2026-W46,ARIconsultationrate,65+,1000",
]

MODIFIED_ROWS = [
    "primary care syndromic,Austria,2026-W46,ILIconsultationrate,total,3144.2",
    "primary care syndromic,Germany,2026-W47,ARIconsultationrate,65+,1100",
    "primary care syndromic,France,2026-W47,ILIconsultationrate,total,2500.5",
]


def run_main(tmp: pathlib.Path, argv: list[str], bodies: list[bytes],
             not_modified_from_run: int | None = None):
    """Run main() against a sequence of bodies; return (exit, stdout, stderr)."""
    if not_modified_from_run is not None:
        sequence = [
            (urllib.error.HTTPError(MODULE.URL, 304, "Not Modified", {}, None)
             if index == not_modified_from_run else Response(body))
            for index, body in enumerate(bodies)
        ]
        urlopen_calls = iter(sequence)
    else:
        urlopen_calls = iter(bodies)

    def fake_urlopen(request, timeout=None):
        item = next(urlopen_calls)
        if isinstance(item, Exception):
            raise item
        if isinstance(item, (bytes, bytearray)):
            item = Response(bytes(item))
        return item

    stdout, stderr = io.StringIO(), io.StringIO()
    with mock.patch.object(MODULE.urllib.request, "urlopen", side_effect=fake_urlopen), \
            mock.patch.object(MODULE, "datetime", FixedDateTime), \
            mock.patch.object(sys, "argv", ["fetch_ecdc_ili_surveillance.py", *argv]), \
            contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        try:
            MODULE.main()
            exit_code = 0
        except SystemExit as error:
            exit_code = error.code if isinstance(error.code, int) else 1
        except BaseException:
            exit_code = 1
    return exit_code, stdout.getvalue(), stderr.getvalue()


def records(stdout_text: str) -> list[dict]:
    return [json.loads(line) for line in stdout_text.splitlines() if line]


def summary(stderr_text: str) -> dict:
    for line in stderr_text.splitlines():
        if line.startswith(MODULE.SUMMARY_PREFIX):
            return json.loads(line[len(MODULE.SUMMARY_PREFIX):])
    raise AssertionError(f"no summary line in stderr: {stderr_text!r}")


def test_stateless_run_emits_full_snapshot_with_envelope():
    tmp = pathlib.Path(os.environ.get("TMPDIR", "/tmp")) / "ecdc_test_stateless"
    if tmp.exists():
        tmp.rmdir()
    try:
        exit_code, out, err = run_main(tmp, ["--no-state"], [body_csv(*BASE_ROWS)])
        assert exit_code == 0
        got = records(out)
        assert len(got) == 2
        first = got[0]
        assert first["id"] == "Austria/2026-W46/ILIconsultationrate/total/primary care syndromic"
        assert first["source"] == "ecdc_ili_surveillance"
        assert first["fetched_at"] == "2026-12-02T06:28:00+00:00"
        assert all(rec["fetched_at"] == first["fetched_at"] for rec in got)
        assert all(rec["change"] == "new" for rec in got)
        # Source values are preserved verbatim (strings, as published).
        assert first["value"] == "3120.9"
        assert first["latest_week"] == "2026-W46"
        assert summary(err) == {
            "health": "healthy", "completeness": "complete", "records": 2,
            "not_modified": False, "latest_week": "2026-W46",
        }
    finally:
        if tmp.exists():
            tmp.rmdir()


def test_stateful_diff_emits_new_updated_and_removed():
    import tempfile
    state = pathlib.Path(tempfile.mkdtemp(prefix="ecdc-test-")) / "state.json"
    try:
        exit_code, out, err = run_main(
            state.parent, ["--state-file", str(state)], [body_csv(*BASE_ROWS)])
        assert exit_code == 0
        assert len(records(out)) == 2
        assert all(rec["change"] == "new" for rec in records(out))
        assert state.exists()
        baseline_bytes = state.read_bytes()

        exit_code, out, err = run_main(
            state.parent, ["--state-file", str(state)], [body_csv(*MODIFIED_ROWS)])
        assert exit_code == 0
        got = records(out)
        by_id = {rec["id"]: rec for rec in got}
        assert len(got) == 4
        assert by_id["Austria/2026-W46/ILIconsultationrate/total/primary care syndromic"]["change"] == "updated"
        assert by_id["Austria/2026-W46/ILIconsultationrate/total/primary care syndromic"]["value"] == "3144.2"
        assert by_id["Germany/2026-W46/ARIconsultationrate/65+/primary care syndromic"]["change"] == "removed"
        assert by_id["Germany/2026-W47/ARIconsultationrate/65+/primary care syndromic"]["change"] == "new"
        assert by_id["France/2026-W47/ILIconsultationrate/total/primary care syndromic"]["change"] == "new"
        assert all(rec["latest_week"] == "2026-W47" for rec in got)
        assert summary(err)["records"] == 4
        state_after_diff = state.read_bytes()

        # Unchanged snapshot: nothing is emitted and state is untouched.
        exit_code, out, err = run_main(
            state.parent, ["--state-file", str(state)], [body_csv(*MODIFIED_ROWS)])
        assert exit_code == 0
        assert records(out) == []
        assert state.read_bytes() == state_after_diff
        assert summary(err)["records"] == 0
    finally:
        state.unlink(missing_ok=True)
        state.parent.rmdir()


def test_304_short_circuits_without_touching_state():
    import tempfile
    state = pathlib.Path(tempfile.mkdtemp(prefix="ecdc-test-")) / "state.json"
    try:
        run_main(state.parent, ["--state-file", str(state)], [body_csv(*BASE_ROWS)])
        baseline_bytes = state.read_bytes()
        exit_code, out, err = run_main(
            state.parent, ["--state-file", str(state)], [body_csv(*BASE_ROWS)],
            not_modified_from_run=0)
        assert exit_code == 0
        assert out == ""
        assert state.read_bytes() == baseline_bytes
        assert summary(err) == {
            "health": "healthy", "completeness": "complete", "records": 0,
            "not_modified": True, "latest_week": None,
        }
    finally:
        state.unlink(missing_ok=True)
        state.parent.rmdir()


def test_state_is_rewritten_after_diff_run():
    import tempfile
    state = pathlib.Path(tempfile.mkdtemp(prefix="ecdc-test-")) / "state.json"
    try:
        run_main(state.parent, ["--state-file", str(state)], [body_csv(*BASE_ROWS)])
        before = json.loads(state.read_text())
        assert before["source"] == "ecdc_ili_surveillance"
        assert before["version"] == 1
        assert before["etag"] == '"abc123"'
        assert before["latest_week"] == "2026-W46"
        assert set(before["records"]) == {
            "Austria/2026-W46/ILIconsultationrate/total/primary care syndromic",
            "Germany/2026-W46/ARIconsultationrate/65+/primary care syndromic",
        }
    finally:
        state.unlink(missing_ok=True)
        state.parent.rmdir()


def test_malformed_state_is_rejected():
    import tempfile
    state = pathlib.Path(tempfile.mkdtemp(prefix="ecdc-test-")) / "state.json"
    try:
        state.write_text(json.dumps({"version": 1, "source": "other", "records": {}}))
        exit_code, out, err = run_main(
            state.parent, ["--state-file", str(state)], [body_csv(*BASE_ROWS)])
        assert exit_code == 1
        assert out == ""
        assert "incompatible version or source" in err
        assert summary(err)["health"] == "failed"
    finally:
        state.unlink(missing_ok=True)
        state.parent.rmdir()


def test_http_failure_propagates_with_context():
    import tempfile
    state = pathlib.Path(tempfile.mkdtemp(prefix="ecdc-test-")) / "state.json"
    try:
        exit_code, out, err = run_main(
            state.parent, ["--no-state"],
            [urllib.error.HTTPError(MODULE.URL, 503, "unavailable", {}, io.BytesIO(b"oops"))])
        assert exit_code == 1
        assert out == ""
        assert "status=503" in err
        assert summary(err)["health"] == "failed"
    finally:
        state.parent.rmdir()


def test_rejects_malformed_snapshots():
    import tempfile
    state_dir = pathlib.Path(tempfile.mkdtemp(prefix="ecdc-test-"))
    cases = [
        ("survtype,countryname,yearweek,indicator,age\nprimary care syndromic,Austria,2026-W46,ILIconsultationrate,total",
         "columns changed"),
        ("survtype,countryname,yearweek,indicator,age,value\nprimary care syndromic,,2026-W46,ILIconsultationrate,total,1",
         "blank"),
        ("survtype,countryname,yearweek,indicator,age,value\nprimary care syndromic,Austria,2026-W54,ILIconsultationrate,total,1",
         "invalid yearweek"),
        ("survtype,countryname,yearweek,indicator,age,value\nprimary care syndromic,Austria,2026-W46,ILIconsultationrate,total,abc",
         "non-numeric value"),
        ("survtype,countryname,yearweek,indicator,age,value\nprimary care syndromic,Austria,2026-W46,ILIconsultationrate,total,-2",
         "out-of-range value"),
        ("survtype,countryname,yearweek,indicator,age,value\nprimary care syndromic,Austria,2026-W46,ILIconsultationrate,total,inf",
         "out-of-range value"),
        ("survtype,countryname,yearweek,indicator,age,value\nprimary care syndromic,Austria,2026-W46,ILIconsultationrate,total,1\n"
         "primary care syndromic,Austria,2026-W46,ILIconsultationrate,total,2",
         "duplicate id"),
    ]
    try:
        for body_text, message in cases:
            exit_code, out, err = run_main(state_dir, ["--no-state"], [body_text.encode("utf-8")])
            assert exit_code == 1, (body_text, err)
            assert out == ""
            assert message in err, (body_text, err)
            assert summary(err)["health"] == "failed"
    finally:
        for child in state_dir.iterdir():
            child.unlink()
        state_dir.rmdir()


def test_empty_snapshot_is_rejected():
    import tempfile
    state_dir = pathlib.Path(tempfile.mkdtemp(prefix="ecdc-test-"))
    try:
        exit_code, out, err = run_main(
            state_dir, ["--no-state"], [b"survtype,countryname,yearweek,indicator,age,value\n"])
        assert exit_code == 1
        assert out == ""
        assert "no rows" in err
    finally:
        state_dir.rmdir()


def test_rejects_non_positive_timeout_without_a_request():
    import tempfile
    state_dir = pathlib.Path(tempfile.mkdtemp(prefix="ecdc-test-"))
    try:
        for timeout in ("0", "-5"):
            with mock.patch.object(MODULE.urllib.request, "urlopen") as urlopen, \
                    mock.patch.object(sys, "argv", ["fetch_ecdc_ili_surveillance.py",
                                                    "--no-state", "--timeout", timeout]), \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                try:
                    MODULE.main()
                    raised = None
                except SystemExit as error:
                    raised = error
            assert raised is not None and raised.code == 2, timeout
            urlopen.assert_not_called()
    finally:
        state_dir.rmdir()
