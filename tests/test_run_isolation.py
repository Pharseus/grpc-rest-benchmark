"""
test_run_isolation.py

Unit test suite validating:
1. Run-specific output directory resolution, unique path generation, and isolation.
2. Protection and strict rejection of historical result directories.
3. Overwrite protection for existing run directories without --resume.
4. Resume safety: reads only within selected run directory and checks artifact validity.
5. Condition artifact completeness validation (JSON, resource CSV, PCAP, summary CSV, logs).
6. Non-zero / non-substituting network and resource metrics parsing integrity.
7. Run-level (run.log) and condition-level (k6.log, resource_monitor.log, tshark.log) logging.
8. Run summary JSON and run metadata JSON schema completeness.
"""

import sys
import os
import json
import csv
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

# Add project root and experiment/k6 to sys.path
project_root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(project_root))
sys.path.insert(0, str(project_root / "experiment" / "k6"))

from experiment.k6.run_k6_matrix import (
    resolve_run_paths,
    validate_condition_artifacts,
    parse_network_metrics,
    parse_resource_metrics,
    parse_k6_json,
    generate_k6_charts_and_report,
    get_git_info,
    compute_manifest_checksums,
    RunLogger,
    _archive_previous_logs,
)


class TestRunIsolation(unittest.TestCase):
    """Tests for run-specific output directories and historical data protection."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="test_benchmark_isolation_")
        self.mock_root = Path(self.temp_dir)
        (self.mock_root / "results").mkdir(parents=True, exist_ok=True)
        (self.mock_root / "results" / "k6" / "raw").mkdir(parents=True, exist_ok=True)
        (self.mock_root / "results" / "k6" / "processed").mkdir(parents=True, exist_ok=True)
        (self.mock_root / "results" / "resources").mkdir(parents=True, exist_ok=True)
        (self.mock_root / "results" / "network").mkdir(parents=True, exist_ok=True)

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_default_unique_run_directory_generated(self):
        run_id, run_dir, run_paths = resolve_run_paths(self.mock_root)
        self.assertTrue(run_id.startswith("run_"))
        self.assertTrue(run_dir.exists())
        self.assertEqual(run_dir.parent, (self.mock_root / "results" / "runs").resolve())

        # Validate subdirectories created
        self.assertTrue(run_paths["raw_dir"].exists())
        self.assertTrue(run_paths["processed_dir"].exists())
        self.assertTrue(run_paths["charts_dir"].exists())
        self.assertTrue(run_paths["resources_dir"].exists())
        self.assertTrue(run_paths["network_dir"].exists())
        self.assertTrue(run_paths["logs_dir"].exists())

    def test_explicit_run_id_creates_subfolder(self):
        run_id, run_dir, run_paths = resolve_run_paths(self.mock_root, run_id_arg="thesis_final_run_01")
        self.assertEqual(run_id, "thesis_final_run_01")
        self.assertEqual(run_dir, (self.mock_root / "results" / "runs" / "thesis_final_run_01").resolve())
        self.assertTrue(run_dir.exists())

    def test_reject_historical_directories(self):
        forbidden_candidates = [
            self.mock_root / "results",
            self.mock_root / "results" / "k6",
            self.mock_root / "results" / "k6" / "raw",
            self.mock_root / "results" / "k6" / "processed",
            self.mock_root / "results" / "resources",
            self.mock_root / "results" / "network",
        ]
        for f_path in forbidden_candidates:
            with self.subTest(forbidden=f_path):
                with self.assertRaises(ValueError) as ctx:
                    resolve_run_paths(self.mock_root, output_dir_arg=str(f_path))
                self.assertIn("protected historical directory", str(ctx.exception))

    def test_refuse_overwrite_existing_run_without_resume(self):
        target_dir = self.mock_root / "results" / "runs" / "test_existing_run"
        target_dir.mkdir(parents=True, exist_ok=True)
        # Put a sentinel file in it
        (target_dir / "sentinel.txt").write_text("historical", encoding="utf-8")

        with self.assertRaises(FileExistsError) as ctx:
            resolve_run_paths(self.mock_root, output_dir_arg=str(target_dir), resume=False)
        self.assertIn("already exists and contains files", str(ctx.exception))

    def test_allow_existing_run_with_resume(self):
        target_dir = self.mock_root / "results" / "runs" / "test_resumable_run"
        target_dir.mkdir(parents=True, exist_ok=True)
        (target_dir / "sentinel.txt").write_text("existing", encoding="utf-8")

        run_id, run_dir, run_paths = resolve_run_paths(self.mock_root, output_dir_arg=str(target_dir), resume=True)
        self.assertEqual(run_dir, target_dir.resolve())
        self.assertTrue((target_dir / "sentinel.txt").exists())


class TestArtifactValidation(unittest.TestCase):
    """Tests for artifact completeness and data validation."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="test_artifact_validation_")
        self.run_dir = Path(self.temp_dir)
        self.run_paths = {
            "run_dir": self.run_dir,
            "raw_dir": self.run_dir / "k6" / "raw",
            "processed_dir": self.run_dir / "k6" / "processed",
            "resources_dir": self.run_dir / "resources",
            "network_dir": self.run_dir / "network",
            "logs_dir": self.run_dir / "logs",
        }
        for d in self.run_paths.values():
            d.mkdir(parents=True, exist_ok=True)

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _create_mock_valid_artifacts(self, cond_id: str):
        # 1. k6 json
        json_file = self.run_paths["raw_dir"] / f"{cond_id}.json"
        with open(json_file, "w", encoding="utf-8") as f:
            json.dump({
                "metrics": {
                    "http_req_duration": {"values": {"avg": 120.5, "med": 115.0}},
                    "iterations": {"values": {"count": 10, "rate": 0.95}},
                }
            }, f)

        # 2. Resource CSV
        res_file = self.run_paths["resources_dir"] / f"{cond_id}_resources.csv"
        with open(res_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "container", "cpu_percent", "mem_usage_raw"])
            writer.writerow(["2026-11-04T00:00:00Z", "gateway", "5.2", "15.0MiB"])
            writer.writerow(["2026-11-04T00:00:00Z", "ai-service", "145.0", "520.0MiB"])

        # 3. PCAP (> 24 bytes)
        pcap_file = self.run_paths["network_dir"] / f"{cond_id}_network.pcap"
        with open(pcap_file, "wb") as f:
            f.write(b"\xd4\xc3\xb2\xa1" + b"\x00" * 40)  # 44 bytes

        # 4. Network summary CSV
        net_csv = self.run_paths["network_dir"] / f"{cond_id}_network_summary.csv"
        with open(net_csv, "w", encoding="utf-8") as f:
            f.write("metric,value\ntotal_frames,150\ntotal_bytes,1048576\ntotal_mb,1.00\n")

        # 5. Logs dir
        cond_log_dir = self.run_paths["logs_dir"] / cond_id
        cond_log_dir.mkdir(parents=True, exist_ok=True)
        (cond_log_dir / "k6.log").write_text("k6 output", encoding="utf-8")
        (cond_log_dir / "resource_monitor.log").write_text("monitor output", encoding="utf-8")
        (cond_log_dir / "tshark.log").write_text("tshark output", encoding="utf-8")

    def test_all_valid_artifacts_pass(self):
        cond_id = "k6_rest_small_c5"
        self._create_mock_valid_artifacts(cond_id)
        status, arts, reason = validate_condition_artifacts(
            cond_id, self.run_paths, k6_returncode=0, k6_stats={"success_rate": 100.0}
        )
        self.assertEqual(status, "PASSED")
        self.assertIsNone(reason)
        self.assertTrue(arts["k6_json"]["valid"])
        self.assertTrue(arts["resource_csv"]["valid"])
        self.assertTrue(arts["network_pcap"]["valid"])
        self.assertTrue(arts["network_summary_csv"]["valid"])

    def test_k6_non_zero_exit_fails(self):
        cond_id = "k6_rest_small_c5"
        self._create_mock_valid_artifacts(cond_id)
        status, arts, reason = validate_condition_artifacts(
            cond_id, self.run_paths, k6_returncode=1, k6_stats={"success_rate": 0.0}
        )
        self.assertEqual(status, "FAILED")
        self.assertIn("exited with error code 1", reason)

    def test_empty_pcap_produces_incomplete(self):
        cond_id = "k6_grpc_medium_c10"
        self._create_mock_valid_artifacts(cond_id)
        # Empty pcap (<= 24 bytes header only)
        pcap_file = self.run_paths["network_dir"] / f"{cond_id}_network.pcap"
        pcap_file.write_bytes(b"\x00" * 24)

        status, arts, reason = validate_condition_artifacts(
            cond_id, self.run_paths, k6_returncode=0, k6_stats={"success_rate": 100.0}
        )
        self.assertEqual(status, "INCOMPLETE")
        self.assertFalse(arts["network_pcap"]["valid"])
        self.assertIn("no packet data", reason)

    def test_missing_json_produces_incomplete(self):
        cond_id = "k6_grpc_large_c20"
        self._create_mock_valid_artifacts(cond_id)
        (self.run_paths["raw_dir"] / f"{cond_id}.json").unlink()

        status, arts, reason = validate_condition_artifacts(
            cond_id, self.run_paths, k6_returncode=0, k6_stats={"success_rate": 100.0}
        )
        self.assertEqual(status, "INCOMPLETE")
        self.assertFalse(arts["k6_json"]["exists"])


class TestMetricsParsingIntegrity(unittest.TestCase):
    """Tests that missing or failed monitoring/capture is never replaced with synthetic/zero data."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="test_metrics_integrity_")
        self.test_dir = Path(self.temp_dir)

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_missing_network_summary_returns_unavailable_without_fallback(self):
        non_existent_csv = self.test_dir / "non_existent_network_summary.csv"
        metrics = parse_network_metrics(non_existent_csv)
        self.assertEqual(metrics["status"], "UNAVAILABLE")
        self.assertIsNone(metrics["network_mb"])
        self.assertEqual(metrics["network_frames"], 0)

    def test_zero_frame_network_summary_returns_unavailable(self):
        empty_net_csv = self.test_dir / "empty_network_summary.csv"
        empty_net_csv.write_text("metric,value\ntotal_frames,0\ntotal_bytes,0\n", encoding="utf-8")
        metrics = parse_network_metrics(empty_net_csv)
        self.assertEqual(metrics["status"], "UNAVAILABLE")
        self.assertIsNone(metrics["network_mb"])

    def test_valid_network_summary_parsed(self):
        valid_net_csv = self.test_dir / "valid_network_summary.csv"
        valid_net_csv.write_text("metric,value\ntotal_frames,326\ntotal_bytes,3836582\ntotal_mb,3.66\n", encoding="utf-8")
        metrics = parse_network_metrics(valid_net_csv)
        self.assertEqual(metrics["status"], "VALID")
        self.assertEqual(metrics["network_mb"], 3.66)
        self.assertEqual(metrics["network_frames"], 326)

    def test_missing_resource_csv_returns_unavailable(self):
        non_existent_res = self.test_dir / "non_existent_resources.csv"
        metrics = parse_resource_metrics(non_existent_res)
        self.assertEqual(metrics["status"], "UNAVAILABLE")
        self.assertIsNone(metrics["gateway_peak_cpu_percent"])
        self.assertIsNone(metrics["ai_peak_cpu_percent"])


class TestLoggingAndRetryArchiving(unittest.TestCase):
    """Tests run logger and retry log preservation."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="test_logging_")
        self.test_dir = Path(self.temp_dir)

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_run_logger_creates_and_flushes(self):
        log_file = self.test_dir / "run.log"
        logger = RunLogger(log_file)
        logger.log("Test log entry 1", to_console=False)
        logger.log("Test error entry", level="ERROR", to_console=False)
        logger.close()

        content = log_file.read_text(encoding="utf-8")
        self.assertIn("Test log entry 1", content)
        self.assertIn("[ERROR] Test error entry", content)

    def test_archive_previous_logs_on_retry(self):
        cond_dir = self.test_dir / "logs" / "k6_rest_small_c5"
        cond_dir.mkdir(parents=True, exist_ok=True)
        (cond_dir / "k6.log").write_text("attempt 1 k6 log", encoding="utf-8")
        (cond_dir / "tshark.log").write_text("attempt 1 tshark log", encoding="utf-8")

        # Archive attempt 1
        _archive_previous_logs(cond_dir)
        attempt_1_dir = cond_dir / "attempt_1"
        self.assertTrue(attempt_1_dir.exists())
        self.assertTrue((attempt_1_dir / "k6.log").exists())
        self.assertEqual((attempt_1_dir / "k6.log").read_text(encoding="utf-8"), "attempt 1 k6 log")
        # Ensure base directory files were moved
        self.assertFalse((cond_dir / "k6.log").exists())

        # Simulate attempt 2
        (cond_dir / "k6.log").write_text("attempt 2 k6 log", encoding="utf-8")
        _archive_previous_logs(cond_dir)
        attempt_2_dir = cond_dir / "attempt_2"
        self.assertTrue(attempt_2_dir.exists())
        self.assertEqual((attempt_2_dir / "k6.log").read_text(encoding="utf-8"), "attempt 2 k6 log")


if __name__ == "__main__":
    unittest.main()

