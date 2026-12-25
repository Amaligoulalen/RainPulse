"""Run with the Phase 3 analysis interpreter from the project root."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import yaml

import dashboard
from monitor import fresh_progress, provision, render
from publish import snapshot, transaction


class PilotTests(unittest.TestCase):
    def test_progress_must_be_recent_and_from_this_container_run(self):
        started = "1970-01-01T00:01:00.100000000Z"
        current = {"timestamp": "1970-01-01T00:01:30.000Z"}
        self.assertIs(fresh_progress(current, started, 100), current)
        self.assertIsNone(fresh_progress(current, started, 181))
        self.assertIsNone(fresh_progress(current, started, 89))
        self.assertIsNone(fresh_progress({"timestamp": "1970-01-01T00:01:00Z"}, started, 100))
        self.assertIsNone(fresh_progress({}, started, 100))

    def test_archive(self):
        rows, scores, manifest = snapshot()
        self.assertEqual(len(rows), manifest["rows"])
        self.assertEqual(sum(r[8] == "Gold verified" for r in rows), 63)
        self.assertEqual(sum(r[5] == "heavy" for r in rows), 18)
        self.assertEqual(sum(r[10] == "test" for r in rows), 126)
        self.assertEqual(sum(r[10] == "test" and r[5] == "heavy" for r in rows), 9)
        self.assertEqual(len(scores), 10)
        self.assertEqual(transaction(rows, scores).count("COPY pulse."), 2)

    def test_metrics(self):
        args = (dict(bronze=10, silver=8, quarantine={"bad": 2}), dict(end="2024-04-09"),
                dict(pipeline_failed=0, quality_failed=1, durations={"bronze": 6}),
                [dict(Name="rainpulse-test", CPUPerc="2.2%", MemUsage="1GiB / 2GiB"), dict(Name="other")])
        result = render(*args)
        self.assertNotIn("consumer_lag", result)
        self.assertNotIn("other", result)
        self.assertIn("1024.0", result)
        stream = dict(inputRowsPerSecond=2, durationMs={"triggerExecution": 500},
                      sources=[{"metrics": {"maxOffsetsBehindLatest": "3"}}])
        self.assertIn("rainpulse_consumer_lag 3.0", render(*args, stream))

    def test_provisioning(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            provision(path)
            for file in list(path.glob("*.yml")) + list(Path("infrastructure/phase5").glob("*.yml")):
                self.assertTrue(yaml.safe_load(file.read_text()))
            self.assertEqual(len(json.loads((path/"dashboard.json").read_text())["panels"]), 13)

    def test_dashboard_payloads(self):
        payloads = []
        def fake(method, path, body=None):
            if method == "GET":
                return {"result": []}
            payloads.append(body)
            return {"access_token": "test", "id": len(payloads)}
        with patch.object(dashboard, "api", fake), patch.dict("os.environ", RP_ADMIN="test", RP_READER="test"):
            dashboard.setup()
        layout = json.loads(payloads[-1]["position_json"])
        self.assertEqual(sum(k.startswith("CHART-") for k in layout), 9)
        filters = json.loads(payloads[-1]["json_metadata"])["native_filter_configuration"]
        self.assertEqual(len(filters), 3)


if __name__ == "__main__":
    unittest.main()
