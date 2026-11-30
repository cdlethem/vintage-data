import contextlib
import importlib.util
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType
from unittest import mock


SCRIPT = Path(__file__).parent / "scripts" / "fetch_bitcoin_blocks.py"
SOURCE_CONFIG = Path(__file__).parent / "sources" / "bitcoin_blocks.yml"
REPO_ROOT = Path(__file__).resolve().parents[1]
DAG_FACTORY = REPO_ROOT / "orchestration" / "dags" / "extract_dags.py"
INCLUDE_DIR = DAG_FACTORY.parent.parent / "include"

SPEC = importlib.util.spec_from_file_location("fetch_bitcoin_blocks", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


TIP = 978158


def make_block(height, block_id=None):
    return {
        "id": block_id or f"{height:064x}",
        "height": height,
        "version": 536870912,
        "timestamp": 1796016662 + height,
        "mediantime": 1796014045 + height,
        "size": 1524025,
        "weight": 3992959,
        "tx_count": 2358,
        "merkle_root": "91e3b8ab8bd26694a7fb9d0601d0d3c72304b131002e725920a2b07b2ea3d5ce",
        "previousblockhash": "00000000000000000000ad450842d72bc1cb31a0e5ac8a488cfca610a83c19e4",
        "nonce": 3421547703,
        "bits": 386003107,
        "difficulty": 145088938867954.28,
    }


def block_list(*heights):
    """The API serves the ten most recent blocks, newest first."""
    return [make_block(height) for height in heights]


FEE_ESTIMATES = {
    "1": 1.501,
    "2": 1.501,
    "3": 0.812,
    "144": 0.12,
    "504": 0.107,
    "1008": 0.1,
}

class JsonResponse(io.BytesIO):
    def __init__(self, document):
        super().__init__(json.dumps(document).encode("utf-8"))

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()


class FetchBitcoinBlocksTests(unittest.TestCase):
    def run_main(self, blocks_document, fee_document, *args, state=None):
        """Run main() against the two mocked endpoints; return (records, state, stderr)."""
        if state is None and "--state-file" in args:
            raise AssertionError("a temp state file is required when main uses --state-file")
        urlopen_side_effect = [
            JsonResponse(blocks_document),
            JsonResponse(fee_document),
        ]
        stdout = io.StringIO()
        stderr = io.StringIO()
        with mock.patch.object(
            MODULE.urllib.request,
            "urlopen",
            side_effect=urlopen_side_effect,
        ) as urlopen:
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                MODULE.main(list(args))
        records = [json.loads(line) for line in stdout.getvalue().splitlines()]
        state_value = None
        if state is not None:
            self.assertTrue(state.exists(), "watermark was not written")
            state_value = json.loads(state.read_text(encoding="utf-8"))
        return records, state_value, stderr.getvalue(), urlopen

    def test_first_run_baselines_on_latest_ten_blocks_and_writes_watermark(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory) / "state.json"
            records, state_value, _, urlopen = self.run_main(
                block_list(*range(TIP, TIP - 10, -1)), FEE_ESTIMATES,
                "--state-file", str(state),
                state=state,
            )

        self.assertEqual(len(records), 11)
        self.assertEqual(
            [record["height"] for record in records[:10]],
            list(range(TIP - 9, TIP + 1)),
        )
        self.assertEqual(
            [record["id"] for record in records[:10]],
            [f"{height:064x}" for height in range(TIP - 9, TIP + 1)],
        )
        fee = records[-1]
        self.assertEqual(fee["id"], f"fee-estimates-{TIP}")
        self.assertEqual(fee["kind"], "fee_estimates")
        self.assertEqual(fee["tip_height"], TIP)
        self.assertEqual(state_value, {"height": TIP})
        self.assertEqual(urlopen.call_count, 2)

    def test_watermark_filters_already_emitted_blocks(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory) / "state.json"
            state.write_text(json.dumps({"height": TIP}), encoding="utf-8")
            records, state_value, _, _ = self.run_main(
                block_list(*range(TIP, TIP - 10, -1)), FEE_ESTIMATES,
                "--state-file", str(state),
                state=state,
            )

        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["kind"], "fee_estimates")
        self.assertEqual(state_value, {"height": TIP})

    def test_new_blocks_are_emitted_ascending_after_the_watermark(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory) / "state.json"
            state.write_text(json.dumps({"height": TIP - 3}), encoding="utf-8")
            records, state_value, _, _ = self.run_main(
                block_list(*range(TIP, TIP - 10, -1)), FEE_ESTIMATES,
                "--state-file", str(state),
                state=state,
            )

        self.assertEqual(
            [record["height"] for record in records[:3]], [TIP - 2, TIP - 1, TIP]
        )
        self.assertEqual(len(records), 4)
        self.assertEqual(state_value, {"height": TIP})

    def test_gap_is_flagged_when_the_tip_advances_past_the_window(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory) / "state.json"
            state.write_text(json.dumps({"height": TIP - 15}), encoding="utf-8")
            records, _, stderr, _ = self.run_main(
                block_list(*range(TIP, TIP - 10, -1)), FEE_ESTIMATES,
                "--state-file", str(state),
                state=state,
            )

        summary = [
            line for line in stderr.splitlines()
            if line.startswith("VINTAGE_RUN_SUMMARY\t")
        ]
        self.assertEqual(len(summary), 1)
        payload = json.loads(summary[0].split("\t", 1)[1])
        self.assertTrue(payload["gap"])
        self.assertIn("WARNING", stderr)
        self.assertEqual(len(records), 11)  # the ten-block window is all that is reachable

    def test_fee_record_carries_sorted_targets_and_run_timestamp(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory) / "state.json"
            records, _, _, _ = self.run_main(
                block_list(*range(TIP, TIP - 10, -1)), FEE_ESTIMATES,
                "--state-file", str(state),
                state=state,
            )

        fee = records[-1]
        self.assertEqual(list(fee["estimates"].keys()), ["1", "2", "3", "144", "504", "1008"])
        self.assertEqual(fee["estimates"]["1008"], 0.1)
        fetched_ats = {record["fetched_at"] for record in records}
        self.assertEqual(len(fetched_ats), 1)
        self.assertRegex(fetched_ats.pop(), r"\+00:00$")
        self.assertTrue(all(record["source"] == "bitcoin_blocks" for record in records))

    def test_no_state_never_writes_a_watermark(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory) / "state.json"
            records, _, _, _ = self.run_main(
                block_list(*range(TIP, TIP - 10, -1)), FEE_ESTIMATES,
                "--no-state",
            )

        self.assertEqual(len(records), 11)
        self.assertFalse(state.exists())

    def test_lookback_bounds_the_first_run_baseline(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory) / "state.json"
            records, state_value, _, _ = self.run_main(
                block_list(*range(TIP, TIP - 10, -1)), FEE_ESTIMATES,
                "--lookback", "3", "--state-file", str(state),
                state=state,
            )

        self.assertEqual(
            [record["height"] for record in records[:3]], [TIP - 2, TIP - 1, TIP]
        )
        self.assertEqual(len(records), 4)
        self.assertEqual(state_value, {"height": TIP})

    def test_retries_transient_429_on_the_block_list(self):
        import urllib.error

        error = urllib.error.HTTPError(
            f"{MODULE.API_BASE}/blocks", 429, "rate limited", {}, None
        )
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory) / "state.json"
            stdout = io.StringIO()
            stderr = io.StringIO()
            with mock.patch.object(
                MODULE.time, "sleep"
            ) as sleep, mock.patch.object(
                MODULE.urllib.request,
                "urlopen",
                side_effect=[error, JsonResponse(block_list(*range(TIP, TIP - 10, -1))), JsonResponse(FEE_ESTIMATES)],
            ) as urlopen:
                with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                    MODULE.main(["--state-file", str(state), "--retry-delay", "0"])

        self.assertEqual(urlopen.call_count, 3)
        sleep.assert_called_once_with(0)
        self.assertIn("HTTP 429", stderr.getvalue())
        self.assertEqual(len(stdout.getvalue().splitlines()), 11)

    def test_non_retriable_http_error_fails_fast(self):
        import urllib.error

        error = urllib.error.HTTPError(
            f"{MODULE.API_BASE}/blocks", 404, "gone", {}, None
        )
        with mock.patch.object(
            MODULE.urllib.request, "urlopen", side_effect=error
        ) as urlopen:
            with self.assertRaisesRegex(RuntimeError, "404"):
                list(
                    MODULE.fetch_latest_blocks(
                        timeout=30, retries=2, retry_delay=0, fetched_at="t"
                    )
                )
        urlopen.assert_called_once()

    def test_rejects_malformed_block_entries(self):
        cases = [
            ("non-object entry", [None], "non-object entry"),
            ("missing id", [dict(make_block(TIP), id=None)], "64-hex-char block id"),
            ("short id", [make_block(TIP, "abc123")], "64-hex-char block id"),
            ("non-hex id", [make_block(TIP, "g" * 64)], "64-hex-char block id"),
            ("missing height", [dict(make_block(TIP), height=None)], "non-positive height"),
            ("boolean height", [dict(make_block(TIP), height=True)], "non-positive height"),
            ("non-positive size", [dict(make_block(TIP), size=0)], "non-positive 'size'"),
            ("negative tx_count", [dict(make_block(TIP), tx_count=-1)], "negative tx_count"),
            ("string difficulty", [dict(make_block(TIP), difficulty="huge")], "non-positive difficulty"),
            ("zero difficulty", [dict(make_block(TIP), difficulty=0)], "non-positive difficulty"),
            ("bad merkle_root", [dict(make_block(TIP), merkle_root="xyz")], "invalid 'merkle_root'"),
            ("bad previousblockhash", [dict(make_block(TIP), previousblockhash="")], "invalid 'previousblockhash'"),
        ]
        for label, document, expected in cases:
            with self.subTest(label=label):
                with mock.patch.object(
                    MODULE.urllib.request, "urlopen",
                    return_value=JsonResponse(document),
                ):
                    with self.assertRaisesRegex(ValueError, expected):
                        MODULE.fetch_latest_blocks(
                            timeout=30, retries=0, retry_delay=0, fetched_at="t"
                        )

    def test_rejects_unexpected_block_list_shapes(self):
        for document, message in (
            ([], "non-empty list"),
            ({"type": "FeatureCollection"}, "non-empty list"),
            (block_list(*range(TIP, TIP - 11, -1)), "at most"),
        ):
            with self.subTest(document=len(document) if isinstance(document, list) else "?"):
                with mock.patch.object(
                    MODULE.urllib.request, "urlopen",
                    return_value=JsonResponse(document),
                ):
                    with self.assertRaisesRegex(ValueError, message):
                        MODULE.fetch_latest_blocks(
                            timeout=30, retries=0, retry_delay=0, fetched_at="t"
                        )

    def test_rejects_invalid_fee_estimates(self):
        invalid = (
            ({}, "non-empty object"),
            (None, "non-empty object"),
            ({"1": -0.5, "2": 1.0}, "non-positive rate"),
            ({"1": True, "2": 1.0}, "non-positive rate"),
            ({"one": 1.0}, "non-numeric target"),
            ({"0": 1.0}, "non-numeric target"),
        )
        for document, message in invalid:
            with self.subTest(document=document):
                with self.assertRaisesRegex(ValueError, message):
                    MODULE.normalize_fee_estimates(document, TIP, "t")

    def test_main_rejects_invalid_cli_values(self):
        for args in (
            ["--timeout", "0"],
            ["--timeout", "121"],
            ["--retries", "-1"],
            ["--retries", "6"],
            ["--retry-delay", "-1"],
            ["--lookback", "0"],
            ["--lookback", "11"],
            ["--no-state", "--state-file", "/tmp/should-not-be-used.json"],
        ):
            with self.subTest(args=args):
                with self.assertRaisesRegex(ValueError, ".+"):
                    MODULE.main(args)

    def test_source_configuration(self):
        import yaml

        config = yaml.safe_load(SOURCE_CONFIG.read_text(encoding="utf-8"))
        self.assertEqual(config["name"], "bitcoin_blocks")
        self.assertEqual(config["script"], "fetch_bitcoin_blocks.py")
        self.assertEqual(config["args"], ["--timeout", "30"])
        self.assertEqual(config["schedule"], "2-52/10 * * * *")
        self.assertIs(config["enabled"], True)
        self.assertEqual(config["retries"], 2)
        self.assertEqual(config["timeout_minutes"], 5)
        self.assertIn("attribution_required: true", SOURCE_CONFIG.read_text(encoding="utf-8"))
        self.assertIn("licence:", SOURCE_CONFIG.read_text(encoding="utf-8"))

    def test_source_dag_discovery(self):
        """Import the actual repository factory with only Airflow infrastructure stubbed."""
        created_dags = []

        class FakeDAG:
            def __init__(self, **kwargs):
                self.__dict__.update(kwargs)
                self.dag_id = kwargs["dag_id"]
                self.tasks = []
                created_dags.append(self)

            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc_value, traceback):
                return False

        class FakePythonOperator:
            def __init__(self, **kwargs):
                self.__dict__.update(kwargs)
                created_dags[-1].tasks.append(self)

        airflow = ModuleType("airflow")
        airflow.DAG = FakeDAG
        airflow_providers = ModuleType("airflow.providers")
        airflow_standard = ModuleType("airflow.providers.standard")
        airflow_operators = ModuleType("airflow.providers.standard.operators")
        airflow_python = ModuleType("airflow.providers.standard.operators.python")
        airflow_python.PythonOperator = FakePythonOperator
        pendulum = ModuleType("pendulum")
        pendulum.datetime = lambda *args, **kwargs: (args, kwargs)

        stubs = {
            "airflow": airflow,
            "airflow.providers": airflow_providers,
            "airflow.providers.standard": airflow_standard,
            "airflow.providers.standard.operators": airflow_operators,
            "airflow.providers.standard.operators.python": airflow_python,
            "pendulum": pendulum,
        }
        sys.path.insert(0, str(INCLUDE_DIR))
        try:
            with mock.patch.dict(sys.modules, stubs):
                factory_spec = importlib.util.spec_from_file_location(
                    "bitcoin_test_extract_dags", DAG_FACTORY
                )
                factory = importlib.util.module_from_spec(factory_spec)
                assert factory_spec.loader is not None
                factory_spec.loader.exec_module(factory)
        finally:
            sys.path.remove(str(INCLUDE_DIR))

        import yaml

        config = yaml.safe_load(SOURCE_CONFIG.read_text(encoding="utf-8"))
        dag = next(dag for dag in created_dags if dag.dag_id == "extract__bitcoin_blocks")
        self.assertEqual(dag.schedule, config["schedule"])
        self.assertIs(dag.is_paused_upon_creation, False)
        self.assertEqual(len(dag.tasks), 1)
        task = dag.tasks[0]
        self.assertIs(task.python_callable, factory.extract_runner.run)
        self.assertEqual(task.op_kwargs["cfg"], config)


if __name__ == "__main__":
    unittest.main()
