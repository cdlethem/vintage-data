import contextlib
import importlib.util
import io
import json
import urllib.error
import urllib.request
from pathlib import Path
import re
from unittest import mock

import pytest


SCRIPT = Path(__file__).parent / "scripts" / "fetch_docker_hub.py"
SOURCE_CONFIG = Path(__file__).parent / "sources" / "docker_hub.yml"
SPEC = importlib.util.spec_from_file_location("fetch_docker_hub", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


def repo_document(namespace="library", name="nginx", **overrides):
    document = {
        "namespace": namespace,
        "name": name,
        "pull_count": 13_655_254_026,
        "star_count": 21_438,
        "last_updated": "2026-11-26T01:52:28.413351Z",
        "last_modified": "2026-11-23T20:14:11.247132Z",
        "date_registered": "2014-06-05T19:14:45Z",
        "status": 1,
        "status_description": "active",
        "is_automated": False,
        "description": "Official build of Nginx.",
        "storage_size": 264_588_199_102,
    }
    document.update(overrides)
    return document


class JsonResponse(io.BytesIO):
    def __init__(self, document):
        super().__init__(json.dumps(document).encode("utf-8"))

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()


def script_open(script):
    """Build a urlopen stand-in that pops one scripted result per call."""
    def fake_urlopen(request, timeout=None):
        result = script.pop(0)
        if isinstance(result, Exception):
            raise result
        return JsonResponse(result)
    return fake_urlopen


def test_records_carry_envelope_and_source_fields():
    with mock.patch.object(MODULE.urllib.request, "urlopen", side_effect=script_open([repo_document()])):
        records = list(MODULE.fetch_images(["library/nginx"], timeout=17, delay=0))

    assert len(records) == 1
    record = records[0]
    assert record["source"] == "docker_hub"
    assert record["id"] == "library/nginx"
    assert record["namespace"] == "library"
    assert record["name"] == "nginx"
    assert record["pull_count"] == 13_655_254_026
    assert record["star_count"] == 21_438
    assert record["last_updated"] == "2026-11-26T01:52:28.413351Z"
    assert record["storage_size"] == 264_588_199_102
    assert re.search(r"\+00:00$", record["fetched_at"])


def test_single_fetch_timestamp_across_basket():
    script = [repo_document(name="nginx"), repo_document(namespace="grafana", name="grafana")]
    with mock.patch.object(MODULE.urllib.request, "urlopen", side_effect=script_open(script)):
        records = list(MODULE.fetch_images(["library/nginx", "grafana/grafana"], timeout=17, delay=0))

    assert [r["id"] for r in records] == ["library/nginx", "grafana/grafana"]
    assert records[0]["fetched_at"] == records[1]["fetched_at"]


def test_empty_basket_emits_nothing():
    with mock.patch.object(MODULE.urllib.request, "urlopen") as urlopen:
        assert list(MODULE.fetch_images([])) == []
    urlopen.assert_not_called()


def test_makes_one_request_per_image_with_configured_headers():
    script = [repo_document(), repo_document(name="redis")]
    with mock.patch.object(MODULE.urllib.request, "urlopen", side_effect=script_open(script)) as urlopen:
        records = list(MODULE.fetch_images(["library/nginx", "library/redis"], timeout=23, delay=0))

    assert len(records) == 2
    assert urlopen.call_count == 2
    first = urlopen.call_args_list[0]
    request = first.args[0]
    assert request.full_url == "https://hub.docker.com/v2/repositories/library/nginx/"
    assert request.get_header("Accept") == "application/json"
    assert request.get_header("User-agent") == MODULE.USER_AGENT
    assert first.kwargs == {"timeout": 23}


@pytest.mark.parametrize("timeout", [True, 0, -1, 1.5, MODULE.MAX_TIMEOUT + 1, "30"])
def test_invalid_timeout_fails_before_http(timeout):
    with mock.patch.object(MODULE.urllib.request, "urlopen") as urlopen:
        with pytest.raises(ValueError, match="timeout"):
            list(MODULE.fetch_images(["library/nginx"], timeout=timeout, delay=0))
    urlopen.assert_not_called()


@pytest.mark.parametrize("delay", [True, -0.1, float("nan"), float("inf"), "0.25"])
def test_invalid_delay_fails_before_http(delay):
    with mock.patch.object(MODULE.urllib.request, "urlopen") as urlopen:
        with pytest.raises(ValueError, match="delay"):
            list(MODULE.fetch_images(["library/nginx"], timeout=17, delay=delay))
    urlopen.assert_not_called()


@pytest.mark.parametrize("document", [None, [], "repository", 5, True])
def test_rejects_non_object_documents(document):
    with mock.patch.object(MODULE.urllib.request, "urlopen", return_value=JsonResponse(document)):
        with pytest.raises(ValueError, match="not a JSON object"):
            list(MODULE.fetch_images(["library/nginx"], timeout=17, delay=0))


@pytest.mark.parametrize("missing", ["namespace", "name"])
def test_rejects_missing_namespace_or_name(missing):
    document = repo_document()
    del document[missing]
    with mock.patch.object(MODULE.urllib.request, "urlopen", return_value=JsonResponse(document)):
        with pytest.raises(ValueError, match=f"missing a string {missing}"):
            list(MODULE.fetch_images(["library/nginx"], timeout=17, delay=0))


def test_generator_propagates_http_errors():
    error = urllib.error.HTTPError(
        "https://hub.docker.com/v2/repositories/library/nginx/", 503, "unavailable", {}, None
    )
    with mock.patch.object(MODULE.urllib.request, "urlopen", side_effect=error):
        with pytest.raises(urllib.error.HTTPError) as caught:
            list(MODULE.fetch_images(["library/nginx"], timeout=17, delay=0))
    assert caught.value.code == 503


def run_main(argv, script):
    stdout, stderr = io.StringIO(), io.StringIO()
    with mock.patch.object(MODULE.urllib.request, "urlopen", side_effect=script_open(script)), \
         mock.patch.object(MODULE.time, "sleep"), \
         contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        MODULE.main(argv)
    return stdout.getvalue().splitlines(), stderr.getvalue()


def test_main_skips_404_and_continues():
    script = [
        repo_document(name="nginx"),
        urllib.error.HTTPError("url", 404, "Not Found", {}, None),
        repo_document(namespace="grafana", name="grafana"),
    ]
    lines, err = run_main(
        ["--image", "library/nginx", "--image", "library/ghost",
         "--image", "grafana/grafana", "--timeout", "17", "--delay", "0"],
        script,
    )

    assert [json.loads(line)["id"] for line in lines] == ["library/nginx", "grafana/grafana"]
    summary = [line for line in err.splitlines() if line.startswith("VINTAGE_RUN_SUMMARY\t")]
    assert len(summary) == 1
    payload = json.loads(summary[0].split("\t", 1)[1])
    assert payload["fetched"] == 2
    assert payload["skipped"] == 1
    assert payload["failed"] == 0
    assert payload["skipped_images"] == ["library/ghost"]


def test_main_continues_past_transient_failure():
    script = [
        urllib.error.HTTPError("url", 503, "unavailable", {}, None),
        repo_document(name="redis"),
    ]
    lines, err = run_main(
        ["--image", "library/nginx", "--image", "library/redis", "--timeout", "17", "--delay", "0"],
        script,
    )

    assert [json.loads(line)["id"] for line in lines] == ["library/redis"]
    payload = json.loads([l for l in err.splitlines() if l.startswith("VINTAGE_RUN_SUMMARY\t")][0].split("\t", 1)[1])
    assert payload["fetched"] == 1
    assert payload["failed"] == 1
    assert payload["failed_images"] == ["library/nginx"]


def test_main_fails_when_every_image_fails():
    script = [
        urllib.error.HTTPError("url", 404, "Not Found", {}, None),
        urllib.error.HTTPError("url", 500, "server error", {}, None),
    ]
    with mock.patch.object(MODULE.urllib.request, "urlopen", side_effect=script_open(script)), \
         mock.patch.object(MODULE.time, "sleep"), \
         contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        with pytest.raises(RuntimeError, match="no records fetched"):
            MODULE.main(["--image", "library/nginx", "--image", "library/redis",
                         "--timeout", "17", "--delay", "0"])


def test_main_uses_full_basket_by_default():
    script = [repo_document(name=image.split("/")[-1]) for image in MODULE.IMAGES]
    lines, _ = run_main(["--timeout", "17", "--delay", "0"], script)
    assert len(lines) == len(MODULE.IMAGES)
    assert len(script) == 0


def test_source_configuration_is_daily_and_enabled():
    text = SOURCE_CONFIG.read_text(encoding="utf-8")

    assert re.search(r'(?m)^schedule: "18 4 \* \* \*"', text)
    assert re.search(r"(?m)^enabled: true$", text)
    assert 'args: ["--timeout", "30"]' in text
    assert "retries: 1" in text
    assert "timeout_minutes: 5" in text
    assert "once a day" in text
    assert "Docker Hub" in text
    assert "attribution_required: true" in text
