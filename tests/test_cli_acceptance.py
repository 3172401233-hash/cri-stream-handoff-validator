import json
import tempfile
import unittest
from pathlib import Path

from cri_stream_handoff_validator.cli import main


class CliAcceptanceTests(unittest.TestCase):
    def test_acceptance_cli_writes_passing_report(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            report_path = Path(temp_dir) / "report.json"
            exit_code = main([
                "acceptance", "--profile", "quick", "--no-benchmark",
                "--output", str(report_path),
            ])
            self.assertEqual(exit_code, 0)
            report = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertTrue(report["ok"], report["failed_checks"])
            self.assertGreaterEqual(report["check_count"], 13)
            self.assertIsNone(report["benchmark"])

    def test_benchmark_cli_writes_contract_report(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output = Path(temp_dir) / "bench.json"
            # Timing thresholds are validated by the strict acceptance run on a
            # quieter/dedicated host. This test only checks CLI serialization
            # and the stable report contract.
            main([
                "benchmark", "--profile", "quick", "--output", str(output),
            ])
            data = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual(data["profile"], "quick")
            self.assertIn("thresholds", data)
            self.assertIn("paired_ratios", data)
            self.assertIn("baseline", data)
            self.assertIn("recovered", data)


if __name__ == "__main__":
    unittest.main()
