import contextlib
from datetime import datetime, timezone
import importlib.util
import io
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import subprocess
import sys
import threading
from types import ModuleType, SimpleNamespace
import urllib.error
import urllib.parse
import unittest
from unittest import mock

import yaml


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = Path(__file__).parent / "scripts" / "fetch_oecd_cpi.py"
SOURCE_CONFIG = Path(__file__).parent / "sources" / "oecd_cpi.yml"
DAG_FACTORY = ROOT / "orchestration" / "dags" / "extract_dags.py"
SPEC = importlib.util.spec_from_file_location("fetch_oecd_cpi", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


def definition(identifier, values, name=None):
    return {
        "id": identifier,
        "name": name or identifier,
        "values": [
            {"id": value_id, "name": {"en": value_name}} for value_id, value_name in values
        ],
    }


def dimension(identifier, values):
    return definition(identifier, [(value, value) for value in values])


def fixture_document():
    return {
        "meta": {
            "id": "fixture-response-1",
            "prepared": "2026-12-01T09:37:00Z",
            "sender": {"id": "Disseminate_Final_DMZ"},
        },
        "data": {
            "structures": [
                {
                    "dimensions": {
                        "observation": [
                            definition(
                                "REF_AREA",
                                [("USA", "United States of America"), ("DEU", "Germany")],
                            ),
                            dimension("FREQ", ["M"]),
                            dimension("METHODOLOGY", ["N"]),
                            dimension("MEASURE", ["CPI"]),
                            dimension("UNIT_MEASURE", ["PA"]),
                            dimension("EXPENDITURE", ["_T"]),
                            dimension("ADJUSTMENT", ["N"]),
                            dimension("TRANSFORMATION", ["GY"]),
                            dimension("TIME_PERIOD", ["2026-10", "2026-11"]),
                        ]
                    },
                    "attributes": {
                        "observation": [
                            definition(
                                "OBS_STATUS",
                                [("A", "Normal value"), ("P", "Provisional")],
                            ),
                            definition("DECIMALS", [("2", "Two")]),
                        ]
                    },
                }
            ],
            "dataSets": [
                {
                    "structure": 0,
                    "observations": {
                        "0:0:0:0:0:0:0:0:0": [3.2, 0, 0],
                        "0:0:0:0:0:0:0:0:1": [3.1, 0, 0],
                        "1:0:0:0:0:0:0:0:0": [2.4, 1, 0],
                        "1:0:0:0:0:0:0:0:1": [":NaN", 0, 0],
                    },
                }
            ],
        },
    }


class JsonResponse(io.BytesIO):
    def __init__(self, document):
        super().__init__(json.dumps(document, separators=(",", ":")).encode("utf-8"))

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()


def fetched(document=None, **overrides):
    arguments = {"start_period": None, "end_period": None, "timeout": 17}
    arguments.update(overrides)
    with mock.patch.object(
        MODULE, "default_month_window", return_value=("2026-10", "2026-11")
    ), mock.patch.object(
        MODULE.urllib.request,
        "urlopen",
        return_value=JsonResponse(document if document is not None else fixture_document()),
    ) as urlopen:
        records = MODULE.fetch_observations(**arguments)
    return records, urlopen


def parse(document):
    return MODULE.parse_response(
        document, "2026-10", "2026-11", "2026-12-01T09:37:00+00:00"
    )


def swap_first_two(document):
    dims = document["data"]["structures"][0]["dimensions"]["observation"]
    dims[0], dims[1] = dims[1], dims[0]


class FixtureHandler(BaseHTTPRequestHandler):
    document = fixture_document()
    requests = []

    def do_GET(self):
        type(self).requests.append(
            {"path": self.path, "accept": self.headers.get("Accept")}
        )
        body = json.dumps(type(self).document, separators=(",", ":")).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", MODULE.ACCEPT)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass


class DagStub:
    active = None

    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)
        self.tasks = []

    def __enter__(self):
        type(self).active = self
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        type(self).active = None
        return False


def child_failure(completed, secrets=()):
    stderr = completed.stderr
    for secret in secrets:
        stderr = stderr.replace(secret, "<redacted>")
    stderr = stderr[-2000:]
    return f"child exited {completed.returncode}; stderr: {stderr}"


class OecdCpiTests(unittest.TestCase):
    def test_normalizes_complete_fixture_in_period_area_order(self):
        records, _ = fetched()

        self.assertEqual(
            [(record["period"], record["ref_area"]) for record in records],
            [("2026-10", "DEU"), ("2026-10", "USA"), ("2026-11", "USA")],
        )
        first = records[1]
        self.assertEqual(first["source"], "oecd_cpi")
        self.assertEqual(first["ref_area"], "USA")
        self.assertEqual(first["ref_area_name"], "United States of America")
        self.assertEqual(first["period"], "2026-10")
        self.assertEqual(first["value"], 3.2)
        self.assertEqual(first["obs_status"], "A")
        self.assertEqual(
            first["series"],
            {
                "freq": "M",
                "methodology": "N",
                "measure": "CPI",
                "unit_measure": "PA",
                "expenditure": "_T",
                "adjustment": "N",
                "transformation": "GY",
            },
        )
        self.assertEqual(records[0]["obs_status"], "P")
        self.assertEqual(first["source_metadata"]["response_id"], "fixture-response-1")
        self.assertEqual(
            first["source_metadata"]["prepared_at"], "2026-12-01T09:37:00Z"
        )
        self.assertIn("OECD", first["source_metadata"]["attribution"])
        self.assertEqual(len(first["id"]), 64)
        self.assertEqual({record["fetched_at"] for record in records}.__len__(), 1)
        self.assertEqual(
            datetime.fromisoformat(first["fetched_at"]).tzinfo,
            timezone.utc,
        )

    def test_ids_are_deterministic_across_value_and_revision_changes(self):
        first, _ = fetched()
        changed = fixture_document()
        changed["meta"]["id"] = "revision-2"
        changed["data"]["dataSets"][0]["observations"]["0:0:0:0:0:0:0:0:0"][0] = 9.99
        second, _ = fetched(changed)

        self.assertEqual(first[1]["id"], second[1]["id"])
        self.assertNotEqual(first[1]["value"], second[1]["value"])
        self.assertNotEqual(first[0]["id"], first[1]["id"])

    def test_request_is_exact_bounded_json_and_uses_timeout_and_user_agent(self):
        _, urlopen = fetched(timeout=23)

        request = urlopen.call_args.args[0]
        parsed = urllib.parse.urlsplit(request.full_url)
        self.assertEqual(
            parsed.path,
            "/public/rest/data/OECD.SDD.TPS,DSD_PRICES@DF_PRICES_ALL,1.0/.M.N.CPI.PA._T.N.GY",
        )
        self.assertEqual(
            urllib.parse.parse_qs(parsed.query),
            {
                "startPeriod": ["2026-10"],
                "endPeriod": ["2026-11"],
                "dimensionAtObservation": ["AllDimensions"],
            },
        )
        self.assertEqual(request.get_header("Accept"), MODULE.ACCEPT)
        self.assertEqual(request.get_header("Accept-encoding"), "identity")
        self.assertEqual(request.get_header("User-agent"), MODULE.USER_AGENT)
        self.assertEqual(urlopen.call_args.kwargs, {"timeout": 23})

    def test_default_window_is_current_month_plus_five(self):
        self.assertEqual(
            MODULE.default_month_window(datetime(2026, 12, 1, 23, 59, tzinfo=timezone.utc)),
            ("2026-06", "2026-12"),
        )
        self.assertEqual(
            MODULE.default_month_window(datetime(2027, 1, 31, 0, 0, tzinfo=timezone.utc)),
            ("2026-07", "2027-01"),
        )
        self.assertEqual(
            MODULE.default_month_window(datetime(2026, 3, 1, 0, 0, tzinfo=timezone.utc)),
            ("2025-09", "2026-03"),
        )

    def test_request_validation_rejects_invalid_bounds_before_http(self):
        cases = [
            ({"start_period": "2026-11", "end_period": "2026-10"}, "before end_period"),
            ({"start_period": "2024-01", "end_period": "2026-12"}, "24"),
            ({"start_period": "2026-1", "end_period": "2026-11"}, "YYYY-MM"),
            ({"end_period": None}, "supplied together"),
            ({"timeout": 0}, "positive"),
        ]
        for overrides, message in cases:
            with self.subTest(overrides=overrides):
                arguments = {
                    "start_period": "2026-10",
                    "end_period": "2026-11",
                    "timeout": 17,
                }
                arguments.update(overrides)
                with mock.patch.object(MODULE.urllib.request, "urlopen") as urlopen:
                    with self.assertRaisesRegex(ValueError, message):
                        MODULE.fetch_observations(**arguments)
                urlopen.assert_not_called()

    def test_rejects_malformed_dimensions_areas_and_periods(self):
        observation = lambda document: document["data"]["structures"][0]["dimensions"][
            "observation"
        ]
        mutations = [
            (
                lambda document: observation(document).append(
                    dimension("EXTRA", ["X"])
                ),
                "observation dimensions",
            ),
            (
                lambda document: observation(document).__setitem__(2, None),
                "observation dimension",
            ),
            (swap_first_two, "identifiers do not match"),
            (
                lambda document: observation(document)[1]["values"][0].update(
                    {"id": "A"}
                ),
                "requested code",
            ),
            (
                lambda document: observation(document)[8]["values"][1].update(
                    {"id": "2026-12"}
                ),
                "outside the requested window",
            ),
            (
                lambda document: observation(document)[8]["values"][0].update(
                    {"id": "2026-9"}
                ),
                "YYYY-MM",
            ),
            (
                lambda document: observation(document)[0]["values"].append(
                    {"id": "USA", "name": {"en": "duplicate"}}
                ),
                "appears twice",
            ),
            (
                lambda document: observation(document)[0]["values"][0].update(
                    {"id": "usa!"}
                ),
                "not a code",
            ),
        ]
        for mutation, message in mutations:
            with self.subTest(message=message):
                document = fixture_document()
                mutation(document)
                with self.assertRaisesRegex(ValueError, message):
                    parse(document)

    def test_accepts_string_area_names(self):
        document = fixture_document()
        document["data"]["structures"][0]["dimensions"]["observation"][0][
            "values"
        ][0]["name"] = "United States of America"
        records = parse(document)
        self.assertEqual(records[1]["ref_area_name"], "United States of America")

    def test_rejects_invalid_structures_datasets_and_headers(self):
        mutations = [
            (
                lambda document: document["meta"].pop("prepared"),
                "prepared",
            ),
            (
                lambda document: document["meta"].__setitem__("prepared", "not-a-time"),
                "timestamp",
            ),
            (
                lambda document: document["meta"]["sender"].pop("id"),
                "sender",
            ),
            (
                lambda document: document["data"]["structures"].append(
                    {"dimensions": {"observation": []}}
                ),
                "exactly one structure",
            ),
            (
                lambda document: document["data"]["dataSets"].append(
                    {"structure": 0, "observations": {"0:0:0:0:0:0:0:0:0": [1, 0, 0]}}
                ),
                "exactly one dataset",
            ),
            (
                lambda document: document["data"]["dataSets"][0].__setitem__(
                    "structure", 1
                ),
                "structure 0",
            ),
        ]
        for mutation, message in mutations:
            with self.subTest(message=message):
                document = fixture_document()
                mutation(document)
                with self.assertRaisesRegex(ValueError, message):
                    parse(document)

    def test_rejects_invalid_values_and_observation_indexes(self):
        obs = lambda document: document["data"]["dataSets"][0]["observations"]
        mutations = [
            (
                lambda document: obs(document).__setitem__(
                    "0:0:0:0:0:0:0:0:0", [float("nan"), 0, 0]
                ),
                "finite number",
            ),
            (
                lambda document: obs(document).__setitem__(
                    "0:0:0:0:0:0:0:0:0", ["3.2", 0, 0]
                ),
                "finite number",
            ),
            (
                lambda document: obs(document).__setitem__(
                    "0:0:0:0:0:0:0:0:0", [True, 0, 0]
                ),
                "finite number",
            ),
            (
                lambda document: obs(document).__setitem__(
                    "0:0:0:0:0:0:0:0:0", [3.2, 9, 0]
                ),
                "invalid attribute index",
            ),
            (
                lambda document: obs(document).__setitem__(
                    "0:0:0:0:0:0:0:0:0", [3.2, 0, 0, 0]
                ),
                "attribute indexes",
            ),
            (
                lambda document: obs(document).update(
                    {"0:0:0:0:0:0:0:0": [3.2, 0, 0]}
                ),
                "invalid",
            ),
            (
                lambda document: obs(document).__setitem__("0:0:0:0:0:0:0:0:0", []),
                "non-empty list",
            ),
            (
                lambda document: obs(document).clear(),
                "no observations",
            ),
        ]
        for mutation, message in mutations:
            with self.subTest(message=message):
                document = fixture_document()
                mutation(document)
                with self.assertRaisesRegex(ValueError, message):
                    parse(document)

    def test_json_decoder_rejects_duplicate_keys_and_nonfinite_constants(self):
        payloads = [
            b'{"meta":{},"meta":{}}',
            b'{"rate":NaN}',
            b'{"rate":Infinity}',
        ]
        for payload in payloads:
            with self.subTest(payload=payload):
                with self.assertRaises(ValueError):
                    MODULE.load_response(io.BytesIO(payload))

    def test_http_and_network_failures_propagate_without_stdout(self):
        failures = [
            urllib.error.HTTPError(MODULE.API_BASE, 503, "unavailable", {}, None),
            urllib.error.URLError("offline"),
        ]
        for failure in failures:
            with self.subTest(failure=type(failure).__name__):
                stdout = io.StringIO()
                with mock.patch.object(
                    MODULE.urllib.request, "urlopen", side_effect=failure
                ), contextlib.redirect_stdout(stdout):
                    with self.assertRaises(type(failure)):
                        MODULE.main(["2026-10", "2026-11"])
                self.assertEqual(stdout.getvalue(), "")

    def test_late_malformed_observation_cannot_emit_partial_output(self):
        document = fixture_document()
        document["data"]["dataSets"][0]["observations"]["1:0:0:0:0:0:0:0:0"] = [
            "bad",
            0,
            0,
        ]
        stdout = io.StringIO()
        with mock.patch.object(
            MODULE.urllib.request, "urlopen", return_value=JsonResponse(document)
        ), contextlib.redirect_stdout(stdout):
            with self.assertRaisesRegex(ValueError, "finite number"):
                MODULE.main(["2026-10", "2026-11"])
        self.assertEqual(stdout.getvalue(), "")

    def test_fixture_http_to_subprocess_ndjson_execution(self):
        FixtureHandler.requests = []
        server = ThreadingHTTPServer(("127.0.0.1", 0), FixtureHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            local_base = f"http://127.0.0.1:{server.server_port}/rest"
            child_code = (
                "import importlib.util,sys;"
                "s=importlib.util.spec_from_file_location('oecd',sys.argv.pop(1));"
                "m=importlib.util.module_from_spec(s);s.loader.exec_module(m);"
                "m.API_BASE=sys.argv.pop(1);m.main(sys.argv[1:])"
            )
            completed = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    child_code,
                    str(SCRIPT),
                    local_base,
                    "2026-10",
                    "2026-11",
                    "--timeout",
                    "10",
                ],
                cwd=ROOT,
                text=True,
                capture_output=True,
                timeout=30,
                check=False,
            )
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        if completed.returncode:
            self.fail(child_failure(completed, secrets=(str(ROOT), local_base)))
        self.assertEqual(completed.stderr, "")
        records = [json.loads(line) for line in completed.stdout.splitlines()]
        self.assertEqual(len(records), 3)
        self.assertEqual(
            [(record["period"], record["ref_area"]) for record in records],
            [("2026-10", "DEU"), ("2026-10", "USA"), ("2026-11", "USA")],
        )
        self.assertEqual(len(FixtureHandler.requests), 1)
        self.assertEqual(FixtureHandler.requests[0]["accept"], MODULE.ACCEPT)
        self.assertIn(
            "/rest/OECD.SDD.TPS,DSD_PRICES@DF_PRICES_ALL,1.0/.M.N.CPI.PA._T.N.GY?",
            FixtureHandler.requests[0]["path"],
        )
        query = urllib.parse.parse_qs(FixtureHandler.requests[0]["path"].split("?", 1)[1])
        self.assertEqual(query["startPeriod"], ["2026-10"])
        self.assertEqual(query["endPeriod"], ["2026-11"])

    def test_subprocess_failure_reporting_keeps_status_bounds_and_redacts(self):
        completed = subprocess.CompletedProcess(
            ["fixture"], 7, "", "x" * 2500 + " secret-token"
        )
        report = child_failure(completed, secrets=("secret-token",))
        self.assertIn("exited 7", report)
        self.assertIn("<redacted>", report)
        self.assertNotIn("secret-token", report)
        self.assertLessEqual(len(report), 2030)

    def test_source_config_drives_bounded_disabled_extractor_invocation(self):
        config = yaml.safe_load(SOURCE_CONFIG.read_text(encoding="utf-8"))
        self.assertEqual(config["name"], MODULE.SOURCE)
        self.assertEqual(config["script"], SCRIPT.name)
        self.assertFalse(config["enabled"])
        self.assertEqual(config["schedule"].count(" "), 4)
        self.assertEqual(config["cadence"], {"auto": False})
        self.assertIn("CC BY 4.0", config["licence"])
        self.assertIn("OECD", config["attribution"])

        args = MODULE.build_parser().parse_args(config["args"])
        self.assertIsNone(args.start_period)
        self.assertIsNone(args.end_period)
        self.assertEqual(args.timeout, 60)
        with mock.patch.object(
            MODULE, "default_month_window", return_value=("2026-06", "2026-12")
        ), mock.patch.object(
            MODULE.urllib.request,
            "urlopen",
            return_value=JsonResponse(fixture_document()),
        ) as urlopen:
            records = MODULE.fetch_observations(
                args.start_period, args.end_period, args.timeout
            )
        self.assertEqual(
            [(record["period"], record["ref_area"]) for record in records],
            [("2026-10", "DEU"), ("2026-10", "USA"), ("2026-11", "USA")],
        )
        query = urllib.parse.parse_qs(
            urllib.parse.urlsplit(urlopen.call_args.args[0].full_url).query
        )
        self.assertEqual(query["startPeriod"], ["2026-06"])
        self.assertEqual(query["endPeriod"], ["2026-12"])

    def test_actual_dag_factory_discovers_source_with_runtime_stubs(self):
        airflow = ModuleType("airflow")
        airflow.DAG = DagStub
        providers = ModuleType("airflow.providers")
        standard = ModuleType("airflow.providers.standard")
        operators = ModuleType("airflow.providers.standard.operators")
        python_operator = ModuleType("airflow.providers.standard.operators.python")

        def make_operator(**kwargs):
            dag = DagStub.active
            if dag is None:
                raise RuntimeError("operator created outside a DAG context")
            task = SimpleNamespace(**{**dag.default_args, **kwargs})
            dag.tasks.append(task)
            return task

        python_operator.PythonOperator = make_operator
        pendulum = ModuleType("pendulum")
        pendulum.datetime = lambda *args, **kwargs: (args, kwargs)
        cadence_plan = ModuleType("cadence_plan")
        cadence_plan.plan_sources = lambda: {}
        cadence_plan.effective_schedule = lambda config, plan: (
            config["schedule"],
            "fixture schedule",
        )
        extract_runner = ModuleType("extract_runner")
        extract_runner.SCRIPTS_DIR = SCRIPT.parent
        extract_runner.run = lambda cfg: cfg
        stubs = {
            "airflow": airflow,
            "airflow.providers": providers,
            "airflow.providers.standard": standard,
            "airflow.providers.standard.operators": operators,
            "airflow.providers.standard.operators.python": python_operator,
            "pendulum": pendulum,
            "cadence_plan": cadence_plan,
            "extract_runner": extract_runner,
        }
        dag_spec = importlib.util.spec_from_file_location(
            "fixture_extract_dags", DAG_FACTORY
        )
        dag_module = importlib.util.module_from_spec(dag_spec)
        assert dag_spec.loader is not None
        with mock.patch.dict(sys.modules, stubs):
            dag_spec.loader.exec_module(dag_module)

        dag = getattr(dag_module, "extract__oecd_cpi")
        self.assertEqual(dag.schedule, "37 9 12 * *")
        self.assertTrue(dag.is_paused_upon_creation)
        self.assertEqual(dag.max_active_runs, 1)
        self.assertIn("fetch_oecd_cpi.py", dag.doc_md)
        self.assertEqual(len(dag.tasks), 1)
        self.assertEqual(dag.tasks[0].task_id, "run")
        self.assertEqual(dag.tasks[0].retries, 1)


if __name__ == "__main__":
    unittest.main()
