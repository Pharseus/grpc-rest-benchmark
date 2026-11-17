"""
test_run_isolation.py

Unit test suite validating:
1. Run-specific output directory resolution, unique path generation, and isolation.
2. Protection and strict rejection of historical result directories.
3. Overwrite protection for existing run directories without --resume.
4. Resume safety: reads only within selected run directory and checks artifact validity.
5. Condition artifact completeness validation (JSON, resource CSV, PCAP, summary CSV, logs).
6. Non-zero / non-substituting network, resource, and timing metrics parsing integrity.
7. Three independent repetitions (54 executions), counterbalanced interleaved execution order,
   and single-condition debug scheduling.
8. Strict warm-up validation blocking measured execution on warm-up or health failure.
9. Repetition-level result aggregation (Mean, SD, Min, Median, Max) without treating failed runs as zero.
"""

import csv
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock, patch

# Add project root and experiment/k6 to sys.path
project_root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(project_root))
sys.path.insert(0, str(project_root / "experiment" / "k6"))

from experiment.k6.run_k6_matrix import (
    RunLogger,
    _archive_previous_logs,
    _wait_for_ready_flags,
    aggregate_condition_results,
    build_argument_parser as build_k6_argument_parser,
    build_execution_schedule,
    execute_and_validate_warmup,
    get_docker_host_resources,
    parse_k6_json,
    parse_network_metrics,
    parse_resource_metrics,
    resolve_run_paths,
    validate_condition_artifacts,
)
from experiment.scripts.capture_network import (
    analyze_pcap,
    find_docker_bridge,
    validate_interface_exists,
)
from experiment.scripts.monitor_resources import (
    _parse_docker_stats_output,
    main as monitor_main,
    parse_cpu_percent,
    parse_memory_to_mib,
)
from experiment.scripts.generate_charts import generate_visualizations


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
            self.mock_root / "results" / "runs" / "final_experiment_18cond",
        ]
        for f_path in forbidden_candidates:
            with self.subTest(forbidden=f_path):
                with self.assertRaises(ValueError) as ctx:
                    resolve_run_paths(self.mock_root, output_dir_arg=str(f_path))
                self.assertIn("protected historical directory", str(ctx.exception))

    def test_refuse_overwrite_existing_run_without_resume(self):
        target_dir = self.mock_root / "results" / "runs" / "test_existing_run"
        target_dir.mkdir(parents=True, exist_ok=True)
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


class TestScheduleAndRepetitions(unittest.TestCase):
    """Tests for 54-execution schedule, 3 independent repetitions, and interleaved ordering."""

    def test_54_independent_executions_and_unique_ids(self):
        schedule = build_execution_schedule()
        self.assertEqual(len(schedule), 54)
        exec_ids = [item["execution_id"] for item in schedule]
        self.assertEqual(len(exec_ids), len(set(exec_ids)), "Every execution must have a unique ID")
        self.assertIn("rest_small_vu5_rep1", exec_ids)
        self.assertIn("rest_small_vu5_rep2", exec_ids)
        self.assertIn("rest_small_vu5_rep3", exec_ids)
        self.assertIn("grpc_large_vu20_rep3", exec_ids)

    def test_interleaved_order_avoids_block_protocol_bias_and_is_reproducible(self):
        s1 = build_execution_schedule(order_strategy="interleaved", order_seed=42)
        s2 = build_execution_schedule(order_strategy="interleaved", order_seed=42)
        self.assertEqual([x["execution_id"] for x in s1], [x["execution_id"] for x in s2])

        # In interleaved mode, every consecutive pair (0,1), (2,3), ... tests one REST and one gRPC
        for i in range(0, len(s1), 2):
            pair_protos = {s1[i]["protocol"], s1[i + 1]["protocol"]}
            self.assertEqual(pair_protos, {"rest", "grpc"})
            self.assertEqual(s1[i]["payload"], s1[i + 1]["payload"])
            self.assertEqual(s1[i]["concurrency"], s1[i + 1]["concurrency"])
            self.assertEqual(s1[i]["repetition"], s1[i + 1]["repetition"])

    def test_single_condition_debug_execution(self):
        debug_sched = build_execution_schedule(
            protocols=["rest"], payloads=["small"], concurrencies=[5], repetitions=1
        )
        self.assertEqual(len(debug_sched), 1)
        self.assertEqual(debug_sched[0]["execution_id"], "rest_small_vu5_rep1")

    def test_max_executions_argument_parsing_in_matrix_runner(self):
        from run_experiment import build_argument_parser as build_orchestrator_parser

        # 1. run_k6_matrix with --max-executions
        parser_k6 = build_k6_argument_parser()
        args1 = parser_k6.parse_args(["--max-executions", "18"])
        self.assertEqual(args1.max_executions, 18)

        # 2. run_k6_matrix with alias --exit-when-iteration
        args2 = parser_k6.parse_args(["--exit-when-iteration", "18"])
        self.assertEqual(args2.max_executions, 18)

        # 3. Default is None
        args3 = parser_k6.parse_args([])
        self.assertIsNone(args3.max_executions)

        # 4. run_experiment with --max-executions
        parser_orch = build_orchestrator_parser()
        args4 = parser_orch.parse_args(["--max-executions", "18"])
        self.assertEqual(args4.max_executions, 18)

        # 5. run_experiment with alias --exit-when-iteration
        args5 = parser_orch.parse_args(["--exit-when-iteration", "18"])
        self.assertEqual(args5.max_executions, 18)

        # 6. Default is None
        args6 = parser_orch.parse_args([])
        self.assertIsNone(args6.max_executions)


class TestWarmupValidation(unittest.TestCase):
    """Tests that warm-up strictly validates health, exit code, and response success."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="test_warmup_")
        self.log_dir = Path(self.temp_dir)

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    @patch("experiment.k6.run_k6_matrix.check_services_health_detailed")
    def test_warmup_fails_when_service_unhealthy(self, mock_health):
        mock_health.return_value = {
            "healthy": False,
            "issues": ["Gateway gRPC port 50050 closed"],
        }
        ok, rec, reason = execute_and_validate_warmup(
            k6_bin="k6",
            proto="grpc",
            payload="small",
            script_file=Path("grpc_benchmark.js"),
            payload_file=Path("small_payload.json"),
            multipart_file=Path("small_multipart.bin"),
            cond_log_dir=self.log_dir,
        )
        self.assertFalse(ok)
        self.assertIn("Pre-warmup health check failed", reason)

    @patch("experiment.k6.run_k6_matrix.subprocess.run")
    @patch("experiment.k6.run_k6_matrix.check_services_health_detailed")
    def test_warmup_fails_when_k6_returns_zero_successful_requests(self, mock_health, mock_run):
        mock_health.return_value = {"healthy": True, "issues": []}

        def _fake_k6(cmd, **kwargs):
            # Write a summary JSON with 0 successful requests
            out_idx = cmd.index("--summary-export") + 1
            summary_path = Path(cmd[out_idx])
            summary_path.write_text(
                json.dumps({
                    "metrics": {
                        "iterations": {"values": {"count": 1}},
                        "successful_requests": {"values": {"count": 0}},
                    }
                }),
                encoding="utf-8",
            )
            m = MagicMock()
            m.returncode = 0
            return m

        mock_run.side_effect = _fake_k6
        ok, rec, reason = execute_and_validate_warmup(
            k6_bin="k6",
            proto="grpc",
            payload="small",
            script_file=Path("grpc_benchmark.js"),
            payload_file=Path("small_payload.json"),
            multipart_file=Path("small_multipart.bin"),
            cond_log_dir=self.log_dir,
        )
        self.assertFalse(ok)
        self.assertIn("Warm-up request validation failed", reason)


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
        json_file = self.run_paths["raw_dir"] / f"{cond_id}.json"
        with open(json_file, "w", encoding="utf-8") as f:
            json.dump(
                {
                    "metrics": {
                        "http_req_duration": {"values": {"avg": 120.5, "med": 115.0}},
                        "iterations": {"values": {"count": 10, "rate": 0.95}},
                    }
                },
                f,
            )

        res_file = self.run_paths["resources_dir"] / f"{cond_id}_resources.csv"
        with open(res_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "container", "cpu_percent", "mem_usage_raw"])
            writer.writerow(["2026-11-04T00:00:00Z", "gateway", "5.2", "15.0MiB"])
            writer.writerow(["2026-11-04T00:00:00Z", "ai-service", "145.0", "520.0MiB"])

        pcap_file = self.run_paths["network_dir"] / f"{cond_id}_network.pcap"
        with open(pcap_file, "wb") as f:
            f.write(b"\xd4\xc3\xb2\xa1" + b"\x00" * 40)

        net_csv = self.run_paths["network_dir"] / f"{cond_id}_network_summary.csv"
        with open(net_csv, "w", encoding="utf-8") as f:
            f.write("metric,value\ncapture_status,VALID\ntotal_frames,150\ntotal_bytes,1048576\ntotal_mb,1.00\n")

        cond_log_dir = self.run_paths["logs_dir"] / cond_id
        cond_log_dir.mkdir(parents=True, exist_ok=True)
        (cond_log_dir / "k6.log").write_text("k6 output", encoding="utf-8")
        (cond_log_dir / "resource_monitor.log").write_text("monitor output", encoding="utf-8")
        (cond_log_dir / "tshark.log").write_text("tshark output", encoding="utf-8")

    def test_all_valid_artifacts_pass(self):
        cond_id = "rest_small_vu5_rep1"
        self._create_mock_valid_artifacts(cond_id)
        status, arts, reason = validate_condition_artifacts(
            cond_id,
            self.run_paths,
            k6_returncode=0,
            k6_stats={"success_rate": 100.0, "total_requests": 10, "successful_requests": 10},
            expected_iterations=10,
            expected_requests=10,
        )
        self.assertEqual(status, "PASSED")
        self.assertIsNone(reason)
        self.assertTrue(arts["k6_json"]["valid"])
        self.assertTrue(arts["resource_csv"]["valid"])
        self.assertTrue(arts["network_pcap"]["valid"])
        self.assertTrue(arts["network_summary_csv"]["valid"])

    def test_validation_fails_when_fewer_requests_than_expected(self):
        cond_id = "rest_small_vu5_rep1"
        self._create_mock_valid_artifacts(cond_id)
        # 10 expected, but only 9 successful requests
        status, arts, reason = validate_condition_artifacts(
            cond_id,
            self.run_paths,
            k6_returncode=0,
            k6_stats={"success_rate": 100.0, "total_requests": 9, "successful_requests": 9},
            expected_iterations=10,
            expected_requests=10,
        )
        self.assertEqual(status, "FAILED")
        self.assertIn("Expected 10 iterations, got 9", reason)

    def test_zero_frame_network_summary_rejected_by_validator(self):
        cond_id = "rest_small_vu5_rep1"
        self._create_mock_valid_artifacts(cond_id)
        net_csv = self.run_paths["network_dir"] / f"{cond_id}_network_summary.csv"
        net_csv.write_text("metric,value\ntotal_frames,0\ntotal_bytes,0\ntotal_mb,0.00\n", encoding="utf-8")

        status, arts, reason = validate_condition_artifacts(
            cond_id, self.run_paths, k6_returncode=0, k6_stats={"success_rate": 100.0}
        )
        self.assertEqual(status, "INCOMPLETE")
        self.assertFalse(arts["network_summary_csv"]["valid"])

    def test_k6_non_zero_exit_fails(self):
        cond_id = "rest_small_vu5_rep1"
        self._create_mock_valid_artifacts(cond_id)
        status, arts, reason = validate_condition_artifacts(
            cond_id, self.run_paths, k6_returncode=1, k6_stats={"success_rate": 0.0}
        )
        self.assertEqual(status, "FAILED")
        self.assertIn("exited with error code 1", reason)

    def test_empty_pcap_produces_incomplete(self):
        cond_id = "grpc_medium_vu10_rep1"
        self._create_mock_valid_artifacts(cond_id)
        pcap_file = self.run_paths["network_dir"] / f"{cond_id}_network.pcap"
        pcap_file.write_bytes(b"\x00" * 24)

        status, arts, reason = validate_condition_artifacts(
            cond_id, self.run_paths, k6_returncode=0, k6_stats={"success_rate": 100.0}
        )
        self.assertEqual(status, "INCOMPLETE")
        self.assertFalse(arts["network_pcap"]["valid"])
        self.assertIn("no packet data", reason)

    def test_resource_validation_both_containers_valid(self):
        cond_id = "rest_small_vu5_rep1"
        self._create_mock_valid_artifacts(cond_id)
        status, arts, reason = validate_condition_artifacts(
            cond_id,
            self.run_paths,
            k6_returncode=0,
            k6_stats={"success_rate": 100.0, "total_requests": 10, "successful_requests": 10},
            expected_iterations=10,
            expected_requests=10,
        )
        self.assertEqual(status, "PASSED")
        self.assertIsNone(reason)
        self.assertTrue(arts["resource_csv"]["valid"])
        self.assertEqual(arts["resource_csv"]["status"], "VALID")

    def test_resource_validation_gateway_valid_ai_missing(self):
        cond_id = "rest_small_vu5_rep1"
        self._create_mock_valid_artifacts(cond_id)
        res_file = self.run_paths["resources_dir"] / f"{cond_id}_resources.csv"
        # Overwrite resource CSV with ONLY gateway
        with open(res_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "container", "cpu_percent", "mem_usage_raw"])
            writer.writerow(["2026-11-04T00:00:00Z", "gateway", "5.2", "15.0MiB"])

        status, arts, reason = validate_condition_artifacts(
            cond_id,
            self.run_paths,
            k6_returncode=0,
            k6_stats={"success_rate": 100.0, "total_requests": 10, "successful_requests": 10},
            expected_iterations=10,
            expected_requests=10,
        )
        self.assertEqual(status, "INCOMPLETE")
        self.assertFalse(arts["resource_csv"]["valid"])
        self.assertEqual(arts["resource_csv"]["status"], "INCOMPLETE")
        self.assertIn("AI Service container (both CPU and memory missing)", reason)
        # Gateway metrics preserved for diagnostics
        self.assertEqual(arts["resource_csv"]["metrics"]["gateway_peak_cpu_percent"], 5.2)
        self.assertIsNone(arts["resource_csv"]["metrics"]["ai_peak_cpu_percent"])

    def test_resource_validation_ai_valid_gateway_missing(self):
        cond_id = "rest_small_vu5_rep1"
        self._create_mock_valid_artifacts(cond_id)
        res_file = self.run_paths["resources_dir"] / f"{cond_id}_resources.csv"
        # Overwrite resource CSV with ONLY ai-service
        with open(res_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "container", "cpu_percent", "mem_usage_raw"])
            writer.writerow(["2026-11-04T00:00:00Z", "ai-service", "145.0", "520.0MiB"])

        status, arts, reason = validate_condition_artifacts(
            cond_id,
            self.run_paths,
            k6_returncode=0,
            k6_stats={"success_rate": 100.0, "total_requests": 10, "successful_requests": 10},
            expected_iterations=10,
            expected_requests=10,
        )
        self.assertEqual(status, "INCOMPLETE")
        self.assertFalse(arts["resource_csv"]["valid"])
        self.assertEqual(arts["resource_csv"]["status"], "INCOMPLETE")
        self.assertIn("Gateway container (both CPU and memory missing)", reason)
        self.assertEqual(arts["resource_csv"]["metrics"]["ai_peak_cpu_percent"], 145.0)
        self.assertIsNone(arts["resource_csv"]["metrics"]["gateway_peak_cpu_percent"])

    def test_resource_validation_cpu_available_memory_unavailable(self):
        cond_id = "rest_small_vu5_rep1"
        self._create_mock_valid_artifacts(cond_id)
        res_file = self.run_paths["resources_dir"] / f"{cond_id}_resources.csv"
        # Gateway has CPU but invalid memory
        with open(res_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "container", "cpu_percent", "mem_usage_raw"])
            writer.writerow(["2026-11-04T00:00:00Z", "gateway", "5.2", "--"])
            writer.writerow(["2026-11-04T00:00:00Z", "ai-service", "145.0", "520.0MiB"])

        status, arts, reason = validate_condition_artifacts(
            cond_id,
            self.run_paths,
            k6_returncode=0,
            k6_stats={"success_rate": 100.0, "total_requests": 10, "successful_requests": 10},
            expected_iterations=10,
            expected_requests=10,
        )
        self.assertEqual(status, "INCOMPLETE")
        self.assertFalse(arts["resource_csv"]["valid"])
        self.assertIn("Gateway memory metrics", reason)
        self.assertIsNone(arts["resource_csv"]["metrics"]["gateway_peak_mem_mib"])
        self.assertEqual(arts["resource_csv"]["metrics"]["gateway_peak_cpu_percent"], 5.2)

    def test_resource_validation_memory_available_cpu_unavailable(self):
        cond_id = "rest_small_vu5_rep1"
        self._create_mock_valid_artifacts(cond_id)
        res_file = self.run_paths["resources_dir"] / f"{cond_id}_resources.csv"
        # AI Service has memory but invalid CPU
        with open(res_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "container", "cpu_percent", "mem_usage_raw"])
            writer.writerow(["2026-11-04T00:00:00Z", "gateway", "5.2", "15.0MiB"])
            writer.writerow(["2026-11-04T00:00:00Z", "ai-service", "--", "520.0MiB"])

        status, arts, reason = validate_condition_artifacts(
            cond_id,
            self.run_paths,
            k6_returncode=0,
            k6_stats={"success_rate": 100.0, "total_requests": 10, "successful_requests": 10},
            expected_iterations=10,
            expected_requests=10,
        )
        self.assertEqual(status, "INCOMPLETE")
        self.assertFalse(arts["resource_csv"]["valid"])
        self.assertIn("AI Service CPU metrics", reason)
        self.assertIsNone(arts["resource_csv"]["metrics"]["ai_peak_cpu_percent"])
        self.assertEqual(arts["resource_csv"]["metrics"]["ai_peak_mem_mib"], 520.0)

    def test_resource_validation_both_containers_missing(self):
        cond_id = "rest_small_vu5_rep1"
        self._create_mock_valid_artifacts(cond_id)
        res_file = self.run_paths["resources_dir"] / f"{cond_id}_resources.csv"
        # Monitored container is neither gateway nor ai-service
        with open(res_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "container", "cpu_percent", "mem_usage_raw"])
            writer.writerow(["2026-11-04T00:00:00Z", "redis", "2.0", "50.0MiB"])

        status, arts, reason = validate_condition_artifacts(
            cond_id,
            self.run_paths,
            k6_returncode=0,
            k6_stats={"success_rate": 100.0, "total_requests": 10, "successful_requests": 10},
            expected_iterations=10,
            expected_requests=10,
        )
        self.assertEqual(status, "INCOMPLETE")
        self.assertFalse(arts["resource_csv"]["valid"])
        self.assertIn("Resource CSV has no valid container metrics", reason)

    def test_resource_validation_empty_or_malformed_csv(self):
        cond_id = "rest_small_vu5_rep1"
        self._create_mock_valid_artifacts(cond_id)
        res_file = self.run_paths["resources_dir"] / f"{cond_id}_resources.csv"
        # Corrupted / malformed content
        res_file.write_text("bad,data,without,proper,columns\n", encoding="utf-8")

        status, arts, reason = validate_condition_artifacts(
            cond_id,
            self.run_paths,
            k6_returncode=0,
            k6_stats={"success_rate": 100.0, "total_requests": 10, "successful_requests": 10},
            expected_iterations=10,
            expected_requests=10,
        )
        self.assertEqual(status, "INCOMPLETE")
        self.assertFalse(arts["resource_csv"]["valid"])
        self.assertIn("Resource CSV has no valid container metrics", reason)


class TestMetricsParsingAndAggregationIntegrity(unittest.TestCase):
    """Tests that missing or failed monitoring/capture/timings are never replaced with synthetic/zero data."""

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

    def test_analyze_pcap_marks_empty_or_missing_pcap_invalid(self):
        missing_pcap = self.test_dir / "missing.pcap"
        summary_csv = self.test_dir / "missing_summary.csv"
        res = analyze_pcap(missing_pcap, str(missing_pcap), summary_csv)
        self.assertEqual(res["capture_status"], "INVALID_EMPTY")
        parsed = parse_network_metrics(summary_csv)
        self.assertEqual(parsed["status"], "UNAVAILABLE")

    def test_resource_parser_rejects_host_process_fallback_and_computes_combined_mem(self):
        res_csv = self.test_dir / "resources.csv"
        with open(res_csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "measurement_source", "container", "cpu_percent", "mem_usage_raw"])
            writer.writerow(["2026-11-05T00:00:00Z", "host_process", "gateway", "12.0", "20.0MiB"])
        parsed_host = parse_resource_metrics(res_csv)
        self.assertEqual(parsed_host["status"], "UNAVAILABLE")

        with open(res_csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "measurement_source", "container", "cpu_percent", "mem_usage_raw"])
            writer.writerow(["2026-11-05T00:00:00Z", "docker_stats", "gateway", "10.0", "20.0MiB"])
            writer.writerow(["2026-11-05T00:00:00Z", "docker_stats", "ai-service", "150.0", "500.0MiB"])
        parsed_docker = parse_resource_metrics(res_csv)
        self.assertEqual(parsed_docker["status"], "VALID")
        self.assertEqual(parsed_docker["gateway_peak_mem_mib"], 20.0)
        self.assertEqual(parsed_docker["ai_peak_mem_mib"], 500.0)
        # Combined peak memory is the sum of both containers (520.0 MiB), not max(20, 500)
        self.assertEqual(parsed_docker["combined_peak_mem_mib"], 520.0)
        self.assertEqual(parsed_docker["combined_avg_cpu_percent"], 160.0)
        self.assertEqual(parsed_docker["metric_type"], "sampled_peak")
        self.assertEqual(parsed_docker["resource_sampling_interval_sec"], 1.0)

    def test_resource_parser_preserves_none_without_zero_substitution(self):
        res_csv = self.test_dir / "incomplete_resources.csv"
        with open(res_csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "measurement_source", "container", "cpu_percent", "mem_usage_raw"])
            writer.writerow(["2026-11-05T00:00:00Z", "docker_stats", "gateway", "12.5", "30.0MiB"])
            # AI service completely absent
        parsed = parse_resource_metrics(res_csv)
        self.assertEqual(parsed["status"], "INCOMPLETE")
        self.assertEqual(parsed["gateway_peak_cpu_percent"], 12.5)
        self.assertEqual(parsed["gateway_peak_mem_mib"], 30.0)
        # AI service metrics must be None, NEVER substituted with 0.0
        self.assertIsNone(parsed["ai_peak_cpu_percent"])
        self.assertIsNone(parsed["ai_peak_mem_mib"])
        self.assertIsNone(parsed["combined_peak_mem_mib"])
        self.assertEqual(parsed["metric_type"], "sampled_peak")

    def test_synchronized_combined_peak_memory_max_at_different_timestamps(self):
        res_csv = self.test_dir / "sync_mem_diff_ts.csv"
        with open(res_csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "measurement_source", "container", "cpu_percent", "mem_usage_raw"])
            # t1: Gateway=50 MiB, AI=100 MiB -> Sum = 150 MiB
            writer.writerow(["2026-11-05T00:00:01Z", "docker_stats", "gateway", "10.0", "50.0MiB"])
            writer.writerow(["2026-11-05T00:00:01Z", "docker_stats", "ai-service", "80.0", "100.0MiB"])
            # t2: Gateway=20 MiB, AI=200 MiB (AI max) -> Sum = 220 MiB (Synchronized Peak!)
            writer.writerow(["2026-11-05T00:00:02Z", "docker_stats", "gateway", "15.0", "20.0MiB"])
            writer.writerow(["2026-11-05T00:00:02Z", "docker_stats", "ai-service", "120.0", "200.0MiB"])
            # t3: Gateway=80 MiB (GW max), AI=120 MiB -> Sum = 200 MiB
            writer.writerow(["2026-11-05T00:00:03Z", "docker_stats", "gateway", "25.0", "80.0MiB"])
            writer.writerow(["2026-11-05T00:00:03Z", "docker_stats", "ai-service", "90.0", "120.0MiB"])

        parsed = parse_resource_metrics(res_csv)
        self.assertEqual(parsed["status"], "VALID")
        # Individual maxima must be preserved
        self.assertEqual(parsed["gateway_peak_mem_mib"], 80.0)
        self.assertEqual(parsed["ai_peak_mem_mib"], 200.0)
        # Combined peak must be the synchronized maximum (220.0 MiB at t2), NOT algebraic sum (80 + 200 = 280.0 MiB)
        self.assertEqual(parsed["combined_peak_mem_mib"], 220.0)
        self.assertEqual(parsed["combined_sampled_peak_mem_mib"], 220.0)

    def test_synchronized_combined_peak_memory_when_neither_container_at_individual_maximum(self):
        res_csv = self.test_dir / "sync_mem_neither_max.csv"
        with open(res_csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "measurement_source", "container", "cpu_percent", "mem_usage_raw"])
            # t1: GW=100 (GW max), AI=10 -> Sum = 110 MiB
            writer.writerow(["2026-11-05T00:00:01Z", "docker_stats", "gateway", "10.0", "100.0MiB"])
            writer.writerow(["2026-11-05T00:00:01Z", "docker_stats", "ai-service", "50.0", "10.0MiB"])
            # t2: GW=80, AI=80 -> Sum = 160 MiB (Combined peak occurs when neither is at its individual max!)
            writer.writerow(["2026-11-05T00:00:02Z", "docker_stats", "gateway", "15.0", "80.0MiB"])
            writer.writerow(["2026-11-05T00:00:02Z", "docker_stats", "ai-service", "60.0", "80.0MiB"])
            # t3: GW=10, AI=100 (AI max) -> Sum = 110 MiB
            writer.writerow(["2026-11-05T00:00:03Z", "docker_stats", "gateway", "5.0", "10.0MiB"])
            writer.writerow(["2026-11-05T00:00:03Z", "docker_stats", "ai-service", "90.0", "100.0MiB"])

        parsed = parse_resource_metrics(res_csv)
        self.assertEqual(parsed["gateway_peak_mem_mib"], 100.0)
        self.assertEqual(parsed["ai_peak_mem_mib"], 100.0)
        self.assertEqual(parsed["combined_peak_mem_mib"], 160.0)

    def test_synchronized_combined_peak_memory_unpaired_timestamp_ignored(self):
        res_csv = self.test_dir / "sync_mem_unpaired.csv"
        with open(res_csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "measurement_source", "container", "cpu_percent", "mem_usage_raw"])
            # t1: GW=30, AI=70 -> Sum = 100 MiB (only paired sample)
            writer.writerow(["2026-11-05T00:00:01Z", "docker_stats", "gateway", "10.0", "30.0MiB"])
            writer.writerow(["2026-11-05T00:00:01Z", "docker_stats", "ai-service", "60.0", "70.0MiB"])
            # t2: Gateway only (90 MiB)
            writer.writerow(["2026-11-05T00:00:02Z", "docker_stats", "gateway", "20.0", "90.0MiB"])
            # t3: AI service only (150 MiB)
            writer.writerow(["2026-11-05T00:00:03Z", "docker_stats", "ai-service", "80.0", "150.0MiB"])

        parsed = parse_resource_metrics(res_csv)
        # Individual peaks reflect single samples
        self.assertEqual(parsed["gateway_peak_mem_mib"], 90.0)
        self.assertEqual(parsed["ai_peak_mem_mib"], 150.0)
        # Combined peak must only consider paired timestamps (100.0 MiB at t1)
        self.assertEqual(parsed["combined_peak_mem_mib"], 100.0)

    def test_synchronized_combined_peak_memory_none_when_no_paired_timestamps(self):
        res_csv = self.test_dir / "sync_mem_no_pairs.csv"
        with open(res_csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["timestamp", "measurement_source", "container", "cpu_percent", "mem_usage_raw"])
            # t1: Gateway only
            writer.writerow(["2026-11-05T00:00:01Z", "docker_stats", "gateway", "10.0", "30.0MiB"])
            # t2: AI service only
            writer.writerow(["2026-11-05T00:00:02Z", "docker_stats", "ai-service", "60.0", "70.0MiB"])

        parsed = parse_resource_metrics(res_csv)
        self.assertEqual(parsed["gateway_peak_mem_mib"], 30.0)
        self.assertEqual(parsed["ai_peak_mem_mib"], 70.0)
        # No paired timestamps exist -> combined peak memory must be None
        self.assertIsNone(parsed["combined_peak_mem_mib"])

    def test_parse_k6_json_preserves_none_for_missing_server_timings(self):
        k6_json = self.test_dir / "partial_k6.json"
        k6_json.write_text(
            json.dumps({
                "metrics": {
                    "http_req_duration": {"values": {"avg": 250.0, "med": 240.0, "min": 200.0, "max": 300.0, "p(90)": 290.0, "p(95)": 295.0, "p(99)": 299.0}},
                    "iterations": {"values": {"count": 10, "rate": 2.5}},
                    "successful_requests": {"values": {"count": 10, "rate": 2.5}},
                }
            }),
            encoding="utf-8",
        )
        parsed = parse_k6_json(k6_json, "rest")
        self.assertEqual(parsed["mean_latency_ms"], 250.0)
        self.assertIsNone(parsed["mean_adapter_materialization_ms"])
        self.assertIsNone(parsed["mean_handler_processing_ms"])
        self.assertIsNone(parsed["mean_estimated_outside_handler_residual_ms"])
        self.assertIsNone(parsed["mean_outside_handler_residual_ms"])

    def test_p99_remains_none_when_missing_no_p95_fallback(self):
        k6_json = self.test_dir / "missing_p99.json"
        k6_json.write_text(
            json.dumps({
                "metrics": {
                    "http_req_duration": {
                        "values": {
                            "avg": 200.0,
                            "med": 190.0,
                            "min": 150.0,
                            "max": 250.0,
                            "p(90)": 230.0,
                            "p(95)": 245.0,
                            # p(99) is intentionally missing
                        }
                    },
                    "iterations": {"values": {"count": 10, "rate": 2.0}},
                    "successful_requests": {"values": {"count": 10, "rate": 2.0}},
                }
            }),
            encoding="utf-8",
        )
        parsed = parse_k6_json(k6_json, "rest")
        self.assertEqual(parsed["p95_latency_ms"], 245.0)
        # P99 must remain None and NEVER fall back to P95
        self.assertIsNone(parsed["p99_latency_ms"])

    def test_missing_latencies_and_throughput_preserve_none_not_zero(self):
        k6_json = self.test_dir / "empty_k6.json"
        k6_json.write_text(
            json.dumps({
                "metrics": {
                    "iterations": {"values": {"count": 0}},
                }
            }),
            encoding="utf-8",
        )
        parsed = parse_k6_json(k6_json, "rest")
        self.assertIsNone(parsed["mean_latency_ms"])
        self.assertIsNone(parsed["median_latency_ms"])
        self.assertIsNone(parsed["p99_latency_ms"])
        self.assertIsNone(parsed["throughput_req_sec"])
        self.assertEqual(parsed["total_requests"], 0)
        self.assertEqual(parsed["successful_requests"], 0)

    def test_negative_outside_handler_residual_is_preserved_not_clamped(self):
        k6_json = self.test_dir / "negative_residual.json"
        k6_json.write_text(
            json.dumps({
                "metrics": {
                    "http_req_duration": {"values": {"avg": 100.0}},
                    "server_handler_processing_ms": {"values": {"avg": 125.0}},
                    "iterations": {"values": {"count": 10, "rate": 1.0}},
                    "successful_requests": {"values": {"count": 10, "rate": 1.0}},
                }
            }),
            encoding="utf-8",
        )
        parsed = parse_k6_json(k6_json, "rest")
        self.assertEqual(parsed["mean_latency_ms"], 100.0)
        self.assertEqual(parsed["mean_handler_processing_ms"], 125.0)
        # Negative residual must be preserved (-25.0) and NOT clamped to 0.0
        self.assertEqual(parsed["mean_estimated_outside_handler_residual_ms"], -25.0)
        self.assertEqual(parsed["mean_outside_handler_residual_ms"], -25.0)

    def test_aggregation_computes_mean_sd_min_median_max_across_valid_repetitions(self):
        exec_rows = [
            {
                "execution_id": f"grpc_small_vu5_rep{r}",
                "condition_id": "grpc_small_vu5",
                "protocol": "grpc",
                "payload": "small",
                "concurrency": 5,
                "repetition": r,
                "status": "PASSED",
                "requests_target": 50,
                "successful_requests": 50,
                "success_rate": 100.0,
                "mean_latency_ms": lat,
                "throughput_req_sec": thru,
                "mean_handler_processing_ms": 70.0,
                "mean_estimated_outside_handler_residual_ms": lat - 70.0,
                "gateway_peak_cpu_percent": 10.0,
                "ai_peak_cpu_percent": 80.0,
            }
            for r, lat, thru in [(1, 90.0, 5.0), (2, 100.0, 4.8), (3, 110.0, 4.6)]
        ]
        agg = aggregate_condition_results(exec_rows, configured_repetitions=3)
        self.assertEqual(len(agg), 1)
        row = agg[0]
        self.assertEqual(row["condition_status"], "VALID")
        self.assertEqual(row["repetitions_completed"], 3)
        self.assertEqual(row["repetitions_failed"], 0)
        self.assertEqual(row["mean_latency_ms"], 100.0)
        self.assertEqual(row["sd_latency_ms"], 10.0)
        self.assertEqual(row["min_latency_ms"], 90.0)
        self.assertEqual(row["median_latency_ms"], 100.0)
        self.assertEqual(row["max_latency_ms"], 110.0)
        self.assertEqual(row["throughput_req_sec"], 4.8)
        self.assertEqual(row["sd_throughput_req_sec"], 0.2)
        self.assertEqual(row["mean_estimated_outside_handler_residual_ms"], 30.0)
        self.assertEqual(row["sd_estimated_outside_handler_residual_ms"], 10.0)

    def test_aggregate_condition_results_excludes_failed_runs_and_computes_sd(self):
        exec_rows = [
            {
                "execution_id": "rest_small_vu5_rep1",
                "condition_id": "rest_small_vu5",
                "protocol": "rest",
                "payload": "small",
                "concurrency": 5,
                "repetition": 1,
                "status": "PASSED",
                "requests_target": 10,
                "successful_requests": 10,
                "success_rate": 100.0,
                "mean_latency_ms": 100.0,
                "throughput_req_sec": 5.0,
                "mean_handler_processing_ms": 80.0,
                "mean_outside_handler_residual_ms": 20.0,
            },
            {
                "execution_id": "rest_small_vu5_rep2",
                "condition_id": "rest_small_vu5",
                "protocol": "rest",
                "payload": "small",
                "concurrency": 5,
                "repetition": 2,
                "status": "PASSED",
                "requests_target": 10,
                "successful_requests": 10,
                "success_rate": 100.0,
                "mean_latency_ms": 110.0,
                "throughput_req_sec": 4.5,
                "mean_handler_processing_ms": 85.0,
                "mean_outside_handler_residual_ms": 25.0,
            },
            {
                "execution_id": "rest_small_vu5_rep3",
                "condition_id": "rest_small_vu5",
                "protocol": "rest",
                "payload": "small",
                "concurrency": 5,
                "repetition": 3,
                "status": "FAILED",
                "requests_target": 10,
                "successful_requests": 0,
                "success_rate": 0.0,
                "mean_latency_ms": 0.0,
                "throughput_req_sec": 0.0,
            },
        ]
        agg = aggregate_condition_results(exec_rows, configured_repetitions=3)
        self.assertEqual(len(agg), 1)
        row = agg[0]
        self.assertEqual(row["condition_status"], "INCOMPLETE_REPETITIONS")
        self.assertEqual(row["repetitions_completed"], 2)
        self.assertEqual(row["repetitions_failed"], 1)
        # Failed repetition 3 (0.0) must NOT be averaged into mean_latency_ms!
        self.assertEqual(row["mean_latency_ms"], 105.0)
        self.assertEqual(row["sd_latency_ms"], 7.07)
        self.assertIsNone(row["rep3_mean_latency_ms"])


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
        cond_dir = self.test_dir / "logs" / "rest_small_vu5_rep1"
        cond_dir.mkdir(parents=True, exist_ok=True)
        (cond_dir / "k6.log").write_text("attempt 1 k6 log", encoding="utf-8")
        (cond_dir / "tshark.log").write_text("attempt 1 tshark log", encoding="utf-8")

        _archive_previous_logs(cond_dir)
        attempt_1_dir = cond_dir / "attempt_1"
        self.assertTrue(attempt_1_dir.exists())
        self.assertTrue((attempt_1_dir / "k6.log").exists())
        self.assertEqual((attempt_1_dir / "k6.log").read_text(encoding="utf-8"), "attempt 1 k6 log")
        self.assertFalse((cond_dir / "k6.log").exists())


class TestWorkloadDesignAndExpectations(unittest.TestCase):
    """Tests workload semantics: per-vu-iterations, constant work per user, and expected counts."""

    def test_expected_requests_and_iterations_scale_with_concurrency(self):
        iterations_per_vu = 10
        concurrency_levels = [5, 10, 20]
        expected_mapping = {
            5: 50,
            10: 100,
            20: 200,
        }
        for vu in concurrency_levels:
            expected_iters = vu * iterations_per_vu
            expected_reqs = expected_iters
            self.assertEqual(expected_iters, expected_mapping[vu], f"VU {vu} must yield {expected_mapping[vu]} iterations")
            self.assertEqual(expected_reqs, expected_mapping[vu], f"VU {vu} must yield {expected_mapping[vu]} requests")

    def test_validator_fails_if_actual_iterations_do_not_match_scaled_workload(self):
        temp_dir = tempfile.mkdtemp()
        try:
            run_dir = Path(temp_dir)
            run_paths = {
                "run_dir": run_dir,
                "raw_dir": run_dir / "k6" / "raw",
                "processed_dir": run_dir / "k6" / "processed",
                "resources_dir": run_dir / "resources",
                "network_dir": run_dir / "network",
                "logs_dir": run_dir / "logs",
            }
            for d in run_paths.values():
                d.mkdir(parents=True, exist_ok=True)

            cond_id = "rest_small_vu5_rep1"
            # Write valid mock artifacts
            (run_paths["raw_dir"] / f"{cond_id}.json").write_text(
                json.dumps({"metrics": {"iterations": {"values": {"count": 50}}}}), encoding="utf-8"
            )
            with open(run_paths["resources_dir"] / f"{cond_id}_resources.csv", "w", newline="", encoding="utf-8") as rf:
                writer = csv.writer(rf)
                writer.writerow(["timestamp", "measurement_source", "container", "cpu_percent", "mem_usage_raw"])
                writer.writerow(["2026-11-04T00:00:00Z", "docker_stats", "gateway", "5.2", "15.0MiB"])
                writer.writerow(["2026-11-04T00:00:00Z", "docker_stats", "ai-service", "145.0", "520.0MiB"])
            (run_paths["network_dir"] / f"{cond_id}_network.pcap").write_bytes(b"\xd4\xc3\xb2\xa1" + b"\x00" * 40)
            (run_paths["network_dir"] / f"{cond_id}_network_summary.csv").write_text(
                "metric,value\ncapture_status,VALID\ntotal_frames,10\ntotal_bytes,1000\ntotal_mb,0.01\n", encoding="utf-8"
            )
            c_log = run_paths["logs_dir"] / cond_id
            c_log.mkdir(parents=True, exist_ok=True)
            (c_log / "k6.log").write_text("ok", encoding="utf-8")
            (c_log / "resource_monitor.log").write_text("ok", encoding="utf-8")
            (c_log / "tshark.log").write_text("ok", encoding="utf-8")

            # Case: VU 5 expecting 50 iterations/requests, but got 10 (legacy shared-iterations behavior)
            status, arts, reason = validate_condition_artifacts(
                cond_id=cond_id,
                run_paths=run_paths,
                k6_returncode=0,
                k6_stats={"success_rate": 100.0, "total_requests": 10, "successful_requests": 10},
                expected_iterations=50,
                expected_requests=50,
            )
            self.assertEqual(status, "FAILED")
            self.assertIn("Expected 50 iterations, got 10", reason)

            # Case: VU 5 expecting 50 iterations/requests, received all 50
            status_ok, arts_ok, reason_ok = validate_condition_artifacts(
                cond_id=cond_id,
                run_paths=run_paths,
                k6_returncode=0,
                k6_stats={"success_rate": 100.0, "total_requests": 50, "successful_requests": 50},
                expected_iterations=50,
                expected_requests=50,
            )
            self.assertEqual(status_ok, "PASSED")
            self.assertIsNone(reason_ok)
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)


class TestMetricSpecificValidityFiltering(unittest.TestCase):
    """Tests that missing or invalid throughput does not discard valid CPU or memory metrics."""

    def test_independent_metric_filtering_preserves_valid_resources(self):
        import pandas as pd
        data = [
            {
                "condition_id": "rest_small_vu5",
                "protocol": "rest",
                "payload": "small",
                "concurrency": 5,
                "throughput_req_sec": None,  # Missing throughput
                "mean_latency_ms": None,
                "gateway_peak_cpu_percent": 15.5,
                "ai_peak_mem_mib": 450.0,
            },
            {
                "condition_id": "grpc_small_vu5",
                "protocol": "grpc",
                "payload": "small",
                "concurrency": 5,
                "throughput_req_sec": 8.5,
                "mean_latency_ms": 110.0,
                "gateway_peak_cpu_percent": 8.2,
                "ai_peak_mem_mib": 420.0,
            },
        ]
        df = pd.DataFrame(data)

        # Independent filtering for throughput: drops first row
        thru_valid = df[df["throughput_req_sec"].notna() & (df["throughput_req_sec"] > 0)]
        self.assertEqual(len(thru_valid), 1)
        self.assertEqual(thru_valid.iloc[0]["protocol"], "grpc")

        # Independent filtering for gateway CPU: keeps BOTH rows
        gw_cpu_valid = df[df["gateway_peak_cpu_percent"].notna() & (df["gateway_peak_cpu_percent"] > 0)]
        self.assertEqual(len(gw_cpu_valid), 2)

        # Independent filtering for AI peak memory: keeps BOTH rows
        ai_mem_valid = df[df["ai_peak_mem_mib"].notna() & (df["ai_peak_mem_mib"] > 0)]
        self.assertEqual(len(ai_mem_valid), 2)


class TestResourceMonitorReadiness(unittest.TestCase):
    """Tests for monitor_resources.py readiness flag conditions and _wait_for_ready_flags."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="test_res_readiness_")
        self.test_dir = Path(self.temp_dir)

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_parse_cpu_percent_strict_validation(self):
        # Strict rejection of inf, -inf, nan, negative, empty, malformed
        self.assertIsNone(parse_cpu_percent("inf"))
        self.assertIsNone(parse_cpu_percent("-inf"))
        self.assertIsNone(parse_cpu_percent("nan"))
        self.assertIsNone(parse_cpu_percent("NaN"))
        self.assertIsNone(parse_cpu_percent("-5.0"))
        self.assertIsNone(parse_cpu_percent("-0.01"))
        self.assertIsNone(parse_cpu_percent("malformed"))
        self.assertIsNone(parse_cpu_percent("   "))
        self.assertIsNone(parse_cpu_percent(""))
        self.assertIsNone(parse_cpu_percent(None))

        # Valid values
        self.assertEqual(parse_cpu_percent("12.5%"), 12.5)
        self.assertEqual(parse_cpu_percent("0.0%"), 0.0)
        self.assertEqual(parse_cpu_percent("145.2"), 145.2)
        self.assertEqual(parse_cpu_percent(85.5), 85.5)

    def test_parse_memory_to_mib_strict_validation(self):
        # Strict rejection of non-finite, negative, empty, and malformed inputs
        self.assertIsNone(parse_memory_to_mib("infMiB"))
        self.assertIsNone(parse_memory_to_mib("-infMiB"))
        self.assertIsNone(parse_memory_to_mib("NaNMiB"))
        self.assertIsNone(parse_memory_to_mib("-15.0MiB"))
        self.assertIsNone(parse_memory_to_mib("-0.01GiB"))
        self.assertIsNone(parse_memory_to_mib("N/A"))
        self.assertIsNone(parse_memory_to_mib("--"))
        self.assertIsNone(parse_memory_to_mib("invalid_mem"))
        self.assertIsNone(parse_memory_to_mib("   "))
        self.assertIsNone(parse_memory_to_mib(""))
        self.assertIsNone(parse_memory_to_mib(None))

        # Strict rejection of malformed suffixes, rates, and unknown units
        self.assertIsNone(parse_memory_to_mib("15.0MiBextra"))
        self.assertIsNone(parse_memory_to_mib("15.0gibberish"))
        self.assertIsNone(parse_memory_to_mib("15.0KBps"))
        self.assertIsNone(parse_memory_to_mib("15.0MB/s"))
        self.assertIsNone(parse_memory_to_mib("15.0MiB/"))
        self.assertIsNone(parse_memory_to_mib("/1GiB"))
        self.assertIsNone(parse_memory_to_mib("15.0MiB / / 1GiB"))
        self.assertIsNone(parse_memory_to_mib("15.0MiB / invalid_limit"))
        self.assertIsNone(parse_memory_to_mib("15.0TiB"))
        self.assertIsNone(parse_memory_to_mib("15.0PB"))
        self.assertIsNone(parse_memory_to_mib("15.0"))

        # Strict rejection of ambiguous or bit-based units (b, Mb, Gb, kb, Mib, etc.)
        self.assertIsNone(parse_memory_to_mib("1048576b"))
        self.assertIsNone(parse_memory_to_mib("0b"))
        self.assertIsNone(parse_memory_to_mib("100Mb"))
        self.assertIsNone(parse_memory_to_mib("100 Mb"))
        self.assertIsNone(parse_memory_to_mib("100mb"))
        self.assertIsNone(parse_memory_to_mib("100mB"))
        self.assertIsNone(parse_memory_to_mib("1Gb"))
        self.assertIsNone(parse_memory_to_mib("1 Gb"))
        self.assertIsNone(parse_memory_to_mib("1gb"))
        self.assertIsNone(parse_memory_to_mib("1gB"))
        self.assertIsNone(parse_memory_to_mib("1000kb"))
        self.assertIsNone(parse_memory_to_mib("1000Kb"))
        self.assertIsNone(parse_memory_to_mib("15.0Mib"))
        self.assertIsNone(parse_memory_to_mib("15.0Gib"))
        self.assertIsNone(parse_memory_to_mib("15.0Kib"))

        # Valid binary units (B, KiB, MiB, GiB)
        self.assertEqual(parse_memory_to_mib("1048576B"), 1.0)
        self.assertEqual(parse_memory_to_mib("0B"), 0.0)
        self.assertEqual(parse_memory_to_mib("1024KiB"), 1.0)
        self.assertEqual(parse_memory_to_mib("1024kib"), 1.0)
        self.assertEqual(parse_memory_to_mib("1024KIB"), 1.0)
        self.assertEqual(parse_memory_to_mib("2048 KiB"), 2.0)
        self.assertEqual(parse_memory_to_mib("500KiB"), 0.49)
        self.assertEqual(parse_memory_to_mib("15.0MiB"), 15.0)
        self.assertEqual(parse_memory_to_mib("15.0mib"), 15.0)
        self.assertEqual(parse_memory_to_mib("15.0MIB"), 15.0)
        self.assertEqual(parse_memory_to_mib("520.0MiB"), 520.0)
        self.assertEqual(parse_memory_to_mib("0.0MiB"), 0.0)
        self.assertEqual(parse_memory_to_mib("1GiB"), 1024.0)
        self.assertEqual(parse_memory_to_mib("1gib"), 1024.0)
        self.assertEqual(parse_memory_to_mib("1GIB"), 1024.0)
        self.assertEqual(parse_memory_to_mib("1.5GiB"), 1536.0)
        self.assertEqual(parse_memory_to_mib("2 GiB"), 2048.0)

        # Valid decimal units with strict capitalization (B = Byte: kB/KB, MB, GB)
        self.assertEqual(parse_memory_to_mib("1000kB"), 0.95)
        self.assertEqual(parse_memory_to_mib("1000KB"), 0.95)
        self.assertEqual(parse_memory_to_mib("1048.576kB"), 1.0)
        self.assertEqual(parse_memory_to_mib("2000 kB"), 1.91)
        self.assertEqual(parse_memory_to_mib("1MB"), 0.95)
        self.assertEqual(parse_memory_to_mib("100MB"), 95.37)
        self.assertEqual(parse_memory_to_mib("100 MB"), 95.37)
        self.assertEqual(parse_memory_to_mib("1GB"), 953.67)
        self.assertEqual(parse_memory_to_mib("2 GB"), 1907.35)

        # Docker USAGE / LIMIT format
        self.assertEqual(parse_memory_to_mib("15.0MiB / 1GiB"), 15.0)
        self.assertEqual(parse_memory_to_mib("500KiB / 512MiB"), 0.49)
        self.assertEqual(parse_memory_to_mib("100MB / 1GB"), 95.37)
        self.assertEqual(parse_memory_to_mib("1.5GiB / 4GiB"), 1536.0)
        self.assertIsNone(parse_memory_to_mib("100MB / 1Gb"))
        self.assertIsNone(parse_memory_to_mib("100Mb / 1GB"))

    def test_readiness_rejects_inf_cpu_and_malformed_memory(self):
        # Sample with inf CPU
        row_inf_cpu = {"container": "gateway", "cpu_percent": "inf", "mem_usage_raw": "15.0MiB / 1GiB"}
        self.assertIsNone(parse_cpu_percent(row_inf_cpu["cpu_percent"]))
        self.assertIsNotNone(parse_memory_to_mib(row_inf_cpu["mem_usage_raw"]))

        # Sample with malformed memory
        row_bad_mem = {"container": "ai-service", "cpu_percent": "120.0%", "mem_usage_raw": "corrupted_mem"}
        self.assertIsNotNone(parse_cpu_percent(row_bad_mem["cpu_percent"]))
        self.assertIsNone(parse_memory_to_mib(row_bad_mem["mem_usage_raw"]))

    def test_readiness_requires_both_containers_have_valid_samples(self):
        required = {"gateway", "ai-service"}

        # Case 1: Gateway valid, but AI Service has inf CPU -> AI service invalid
        gw_valid = {"container": "gateway", "cpu_percent": "10.0%", "mem_usage_raw": "20.0MiB"}
        ai_inf_cpu = {"container": "ai-service", "cpu_percent": "inf", "mem_usage_raw": "500.0MiB"}

        valid_observed = set()
        for r in [gw_valid, ai_inf_cpu]:
            c = r["container"].lower()
            if parse_cpu_percent(r["cpu_percent"]) is not None and parse_memory_to_mib(r["mem_usage_raw"]) is not None:
                valid_observed.add(c)

        self.assertIn("gateway", valid_observed)
        self.assertNotIn("ai-service", valid_observed)
        self.assertFalse(required.issubset(valid_observed))

        # Case 2: Gateway valid, AI Service has malformed memory -> AI service invalid
        ai_bad_mem = {"container": "ai-service", "cpu_percent": "100.0%", "mem_usage_raw": "invalid"}
        valid_observed_2 = set()
        for r in [gw_valid, ai_bad_mem]:
            c = r["container"].lower()
            if parse_cpu_percent(r["cpu_percent"]) is not None and parse_memory_to_mib(r["mem_usage_raw"]) is not None:
                valid_observed_2.add(c)

        self.assertFalse(required.issubset(valid_observed_2))

        # Case 3: Both containers have strictly valid samples -> readiness passes
        ai_valid = {"container": "ai-service", "cpu_percent": "120.0%", "mem_usage_raw": "500.0MiB"}
        valid_observed_3 = set()
        for r in [gw_valid, ai_valid]:
            c = r["container"].lower()
            if parse_cpu_percent(r["cpu_percent"]) is not None and parse_memory_to_mib(r["mem_usage_raw"]) is not None:
                valid_observed_3.add(c)

        self.assertTrue(required.issubset(valid_observed_3))

    def test_monitor_final_metadata_status_derived_from_valid_samples(self):
        containers_requested = ["gateway", "ai-service"]

        def compute_status(observed_valid: set) -> str:
            num = sum(1 for req_c in containers_requested if req_c.lower() in observed_valid)
            if len(containers_requested) > 0 and num == len(containers_requested):
                return "VALID"
            elif num > 0:
                return "INCOMPLETE"
            else:
                return "UNAVAILABLE"

        # Both valid -> VALID
        self.assertEqual(compute_status({"gateway", "ai-service"}), "VALID")

        # One valid, one invalid -> INCOMPLETE
        self.assertEqual(compute_status({"gateway"}), "INCOMPLETE")
        self.assertEqual(compute_status({"ai-service"}), "INCOMPLETE")

        # Neither valid (malformed-only or empty) -> UNAVAILABLE
        self.assertEqual(compute_status(set()), "UNAVAILABLE")

    def test_readiness_requires_both_containers_before_signaling(self):
        required = {"gateway", "ai-service"}

        # Case 1: Empty output -> neither container observed
        obs1 = {r["container"] for r in _parse_docker_stats_output("", "run_test")}
        self.assertFalse(required.issubset(obs1))

        # Case 2: Only gateway returned
        gw_only = "c1,gateway,5.0%,15MiB / 1GiB,1.5%,10kB / 5kB,0B / 0B\n"
        obs2 = {r["container"] for r in _parse_docker_stats_output(gw_only, "run_test")}
        self.assertFalse(required.issubset(obs2))

        # Case 3: Only ai-service returned
        ai_only = "c2,ai-service,120.0%,500MiB / 2GiB,25.0%,20kB / 10kB,0B / 0B\n"
        obs3 = {r["container"] for r in _parse_docker_stats_output(ai_only, "run_test")}
        self.assertFalse(required.issubset(obs3))

        # Case 4: Both containers returned -> subset check passes!
        both = gw_only + ai_only
        obs4 = {r["container"] for r in _parse_docker_stats_output(both, "run_test")}
        self.assertTrue(required.issubset(obs4))

    def test_wait_for_ready_flags_returns_true_when_flags_exist_and_nonempty(self):
        flag_mon = self.test_dir / "mon_ready.flag"
        flag_cap = self.test_dir / "cap_ready.flag"
        flag_mon.write_text("READY", encoding="utf-8")
        flag_cap.write_text("READY", encoding="utf-8")

        all_ready, status_map, missing = _wait_for_ready_flags([flag_mon, flag_cap], timeout_sec=1.0)
        self.assertTrue(all_ready)
        self.assertTrue(status_map[flag_mon.name])
        self.assertTrue(status_map[flag_cap.name])
        self.assertEqual(missing, [])

    def test_wait_for_ready_flags_reports_missing_on_timeout(self):
        flag_mon = self.test_dir / "mon_ready.flag"
        flag_cap = self.test_dir / "cap_ready.flag"
        flag_mon.write_text("READY", encoding="utf-8")
        # flag_cap intentionally not created

        all_ready, status_map, missing = _wait_for_ready_flags([flag_mon, flag_cap], timeout_sec=0.2)
        self.assertFalse(all_ready)
        self.assertTrue(status_map[flag_mon.name])
        self.assertFalse(status_map[flag_cap.name])
        self.assertEqual(missing, [flag_cap.name])

    def test_wait_for_ready_flags_rejects_empty_zero_byte_flag(self):
        flag_mon = self.test_dir / "mon_ready.flag"
        flag_cap = self.test_dir / "cap_ready.flag"
        flag_mon.write_text("READY", encoding="utf-8")
        flag_cap.touch()  # 0 bytes

        all_ready, status_map, missing = _wait_for_ready_flags([flag_mon, flag_cap], timeout_sec=0.2)
        self.assertFalse(all_ready)
        self.assertFalse(status_map[flag_cap.name])
        self.assertIn(flag_cap.name, missing)


class TestResourceMonitorBehaviorIntegration(unittest.TestCase):
    """
    Integration tests exercising actual monitor_resources.main() execution
    with mocked get_docker_container_stats() and temporary file I/O.
    Validates end-to-end monitor runtime: argument parsing, Docker output consumption,
    readiness flag emission, CSV writing, and final metadata generation.
    """

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="test_res_behavior_")
        self.test_dir = Path(self.temp_dir)
        self.output_csv = "monitor_test.csv"
        self.ready_file = self.test_dir / "ready.flag"
        self.stop_file = self.test_dir / "stop.flag"
        self.argv = [
            "--output-dir", str(self.test_dir),
            "--output", self.output_csv,
            "--ready-file", str(self.ready_file),
            "--stop-file", str(self.stop_file),
            "--interval", "0.01",
        ]

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _make_stat_row(self, container: str, cpu: str, mem: str, ts: str = "2026-11-10T00:00:00Z") -> Dict[str, str]:
        return {
            "timestamp": ts,
            "run_id": "test_run",
            "measurement_source": "docker_stats",
            "container_id": f"id_{container}",
            "container": container,
            "cpu_percent": cpu,
            "mem_usage_raw": mem,
            "mem_percent": "1.0%",
            "net_io": "10kB / 10kB",
            "block_io": "0B / 0B",
        }

    @patch("experiment.scripts.monitor_resources.get_docker_container_stats")
    def test_actual_monitor_gateway_valid_ai_invalid_does_not_create_ready_file(self, mock_stats):
        """Gateway valid + AI Service invalid does not create ready file and yields INCOMPLETE metadata."""
        def side_effect(*args, **kwargs):
            self.stop_file.touch()
            return [
                self._make_stat_row("gateway", "10.0%", "50.0MiB / 1GiB"),
                self._make_stat_row("ai-service", "inf", "corrupted_mem"),
            ]
        mock_stats.side_effect = side_effect
        monitor_main(self.argv)

        # Ready flag must NOT be created
        self.assertFalse(self.ready_file.exists())

        # Metadata must record INCOMPLETE with only gateway valid
        meta_file = self.test_dir / "monitor_test_meta.json"
        self.assertTrue(meta_file.exists())
        meta = json.loads(meta_file.read_text(encoding="utf-8"))
        self.assertEqual(meta["status"], "INCOMPLETE")
        self.assertFalse(meta["readiness_achieved"])
        self.assertEqual(meta["valid_containers"], ["gateway"])
        self.assertEqual(meta["valid_samples_per_container"], {"gateway": 1})

    @patch("experiment.scripts.monitor_resources.get_docker_container_stats")
    def test_actual_monitor_ai_valid_gateway_invalid_does_not_create_ready_file(self, mock_stats):
        """AI Service valid + Gateway invalid does not create ready file and yields INCOMPLETE metadata."""
        def side_effect(*args, **kwargs):
            self.stop_file.touch()
            return [
                self._make_stat_row("gateway", "-5.0%", "invalid_mem"),
                self._make_stat_row("ai-service", "75.0%", "250.0MiB / 2GiB"),
            ]
        mock_stats.side_effect = side_effect
        monitor_main(self.argv)

        # Ready flag must NOT be created
        self.assertFalse(self.ready_file.exists())

        # Metadata must record INCOMPLETE with only ai-service valid
        meta_file = self.test_dir / "monitor_test_meta.json"
        self.assertTrue(meta_file.exists())
        meta = json.loads(meta_file.read_text(encoding="utf-8"))
        self.assertEqual(meta["status"], "INCOMPLETE")
        self.assertFalse(meta["readiness_achieved"])
        self.assertEqual(meta["valid_containers"], ["ai-service"])
        self.assertEqual(meta["valid_samples_per_container"], {"ai-service": 1})

    @patch("experiment.scripts.monitor_resources.get_docker_container_stats")
    def test_actual_monitor_both_valid_creates_ready_file_with_valid_json(self, mock_stats):
        """Both valid containers create ready file with valid JSON content and record VALID metadata."""
        def side_effect(*args, **kwargs):
            self.stop_file.touch()
            return [
                self._make_stat_row("gateway", "12.5%", "45.0MiB / 1GiB"),
                self._make_stat_row("ai-service", "85.0%", "512.0MiB / 2GiB"),
            ]
        mock_stats.side_effect = side_effect
        monitor_main(self.argv)

        # Ready flag MUST be created with valid JSON content
        self.assertTrue(self.ready_file.exists())
        ready_data = json.loads(self.ready_file.read_text(encoding="utf-8"))
        self.assertTrue(ready_data["ready"])
        self.assertEqual(ready_data["containers_verified"], ["ai-service", "gateway"])
        self.assertEqual(ready_data["sampling_ticks_before_ready"], 1)
        self.assertIn("timestamp", ready_data)
        self.assertIsInstance(ready_data["pid"], int)

        # Metadata must record VALID status
        meta_file = self.test_dir / "monitor_test_meta.json"
        self.assertTrue(meta_file.exists())
        meta = json.loads(meta_file.read_text(encoding="utf-8"))
        self.assertEqual(meta["status"], "VALID")
        self.assertTrue(meta["readiness_achieved"])
        self.assertEqual(meta["valid_containers"], ["ai-service", "gateway"])
        self.assertEqual(meta["valid_samples_per_container"], {"ai-service": 1, "gateway": 1})

        # CSV file must contain the written rows
        csv_file = self.test_dir / self.output_csv
        self.assertTrue(csv_file.exists())
        with open(csv_file, mode="r", encoding="utf-8") as f:
            reader = list(csv.DictReader(f))
            self.assertEqual(len(reader), 2)
            self.assertEqual(reader[0]["container"], "gateway")
            self.assertEqual(reader[1]["container"], "ai-service")

    @patch("experiment.scripts.monitor_resources.get_docker_container_stats")
    def test_actual_monitor_malformed_only_results_in_unavailable_metadata(self, mock_stats):
        """Malformed-only samples result in UNAVAILABLE metadata and no ready file."""
        def side_effect(*args, **kwargs):
            self.stop_file.touch()
            return [
                self._make_stat_row("gateway", "NaN", "bad_mem"),
                self._make_stat_row("ai-service", "inf", "15.0MiBextra"),
            ]
        mock_stats.side_effect = side_effect
        monitor_main(self.argv)

        self.assertFalse(self.ready_file.exists())

        meta_file = self.test_dir / "monitor_test_meta.json"
        self.assertTrue(meta_file.exists())
        meta = json.loads(meta_file.read_text(encoding="utf-8"))
        self.assertEqual(meta["status"], "UNAVAILABLE")
        self.assertFalse(meta["readiness_achieved"])
        self.assertEqual(meta["valid_containers"], [])
        self.assertEqual(meta["valid_samples_per_container"], {})

    @patch("experiment.scripts.monitor_resources.get_docker_container_stats")
    def test_actual_monitor_invalid_samples_never_count_toward_valid_samples_per_container(self, mock_stats):
        """Invalid samples never increment valid_samples_per_container, preserving diagnostic data."""
        call_count = 0
        def side_effect(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                # Tick 1: Gateway valid, AI Service invalid
                return [
                    self._make_stat_row("gateway", "10.0%", "50.0MiB / 1GiB"),
                    self._make_stat_row("ai-service", "NaN", "bad_mem"),
                ]
            elif call_count == 2:
                # Tick 2: Gateway invalid, AI Service valid
                return [
                    self._make_stat_row("gateway", "inf", "50.0MiB"),
                    self._make_stat_row("ai-service", "60.0%", "200.0MiB / 2GiB"),
                ]
            else:
                # Tick 3: Both invalid, and touch stop_file
                self.stop_file.touch()
                return [
                    self._make_stat_row("gateway", "-5.0%", "50.0MiB"),
                    self._make_stat_row("ai-service", "60.0%", "100MiBextra"),
                ]

        mock_stats.side_effect = side_effect
        monitor_main(self.argv)

        meta_file = self.test_dir / "monitor_test_meta.json"
        self.assertTrue(meta_file.exists())
        meta = json.loads(meta_file.read_text(encoding="utf-8"))

        # Total rows attempted across ticks: 6
        self.assertEqual(meta["total_rows"], 6)
        self.assertEqual(meta["samples_per_container"], {"gateway": 3, "ai-service": 3})

        # Valid samples: invalid samples in Tick 1, 2, 3 must NEVER be counted
        self.assertEqual(meta["valid_samples_per_container"], {"gateway": 1, "ai-service": 1})

        # Both containers achieved at least one valid sample across the session -> VALID
        self.assertEqual(meta["status"], "VALID")
        self.assertTrue(meta["readiness_achieved"])


class TestNetworkInterfaceValidation(unittest.TestCase):
    """Tests for network interface verification and rejection of invalid fallbacks."""

    def test_validate_interface_rejects_loopback(self):
        for name in ("lo", "loopback", "LO", "Loopback"):
            ok, reason = validate_interface_exists(name)
            self.assertFalse(ok, f"Expected {name} to be rejected")
            self.assertIn("loopback", reason.lower())

    def test_validate_interface_rejects_wildcard_any(self):
        for name in ("any", "ANY"):
            ok, reason = validate_interface_exists(name)
            self.assertFalse(ok, f"Expected {name} to be rejected")
            self.assertIn("wildcard", reason.lower())

    def test_validate_interface_rejects_empty_or_whitespace(self):
        for name in ("", "   ", None):
            ok, reason = validate_interface_exists(name)
            self.assertFalse(ok)
            self.assertIn("empty", reason.lower())

    def test_validate_interface_rejects_nonexistent_interface(self):
        ok, reason = validate_interface_exists("nonexistent_br_interface_99999")
        self.assertFalse(ok)
        self.assertIn("does not exist", reason.lower())

    def test_find_docker_bridge_returns_none_when_inspection_fails(self):
        with patch("subprocess.run") as mock_run:
            mock_res = MagicMock()
            mock_res.returncode = 1
            mock_res.stdout = ""
            mock_res.stderr = "Error: No such network"
            mock_run.return_value = mock_res

            iface, err = find_docker_bridge("nonexistent_network")
            self.assertIsNone(iface)
            self.assertIn("silent fallback", err.lower())
            # Never fallback silently to lo or any
            self.assertNotIn(iface, ("lo", "any"))


class TestChartGenerationDecoupling(unittest.TestCase):
    """Tests that TShark network capture and k6 client data sent are plotted independently."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="test_chart_decoupling_")
        self.test_dir = Path(self.temp_dir)
        self.charts_dir = self.test_dir / "charts"
        self.processed_dir = self.test_dir / "processed"
        self.charts_dir.mkdir(parents=True, exist_ok=True)
        self.processed_dir.mkdir(parents=True, exist_ok=True)

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _write_mock_summary(self, rows):
        csv_path = self.processed_dir / "summary.csv"
        import pandas as pd
        df = pd.DataFrame(rows)
        df.to_csv(csv_path, index=False)
        return csv_path

    def test_charts_generate_both_when_both_metrics_available(self):
        rows = [
            {
                "condition_id": "rest_small_vu5",
                "protocol": "rest",
                "payload": "small",
                "concurrency": 5,
                "mean_latency_ms": 100.0,
                "throughput_req_sec": 5.0,
                "network_mb": 1.25,
                "sd_network_mb": 0.05,
                "data_sent_mb": 1.02,
                "sd_data_sent_mb": 0.02,
                "gateway_peak_cpu_percent": 10.0,
                "ai_peak_cpu_percent": 80.0,
                "gateway_peak_mem_mib": 25.0,
                "ai_peak_mem_mib": 500.0,
            },
            {
                "condition_id": "grpc_small_vu5",
                "protocol": "grpc",
                "payload": "small",
                "concurrency": 5,
                "mean_latency_ms": 80.0,
                "throughput_req_sec": 6.0,
                "network_mb": 1.05,
                "sd_network_mb": 0.04,
                "data_sent_mb": 1.00,
                "sd_data_sent_mb": 0.01,
                "gateway_peak_cpu_percent": 8.0,
                "ai_peak_cpu_percent": 75.0,
                "gateway_peak_mem_mib": 20.0,
                "ai_peak_mem_mib": 480.0,
            },
        ]
        csv_path = self._write_mock_summary(rows)
        generate_visualizations(csv_path, self.charts_dir, self.processed_dir)

        # Both charts should be generated
        self.assertTrue((self.charts_dir / "network_capture_traffic_comparison.png").exists())
        self.assertTrue((self.charts_dir / "k6_client_data_sent_comparison.png").exists())
        self.assertTrue((self.charts_dir / "separated_cpu_comparison.png").exists())
        self.assertTrue((self.charts_dir / "separated_memory_comparison.png").exists())

        # Check markdown report content
        report = (self.processed_dir / "final_benchmark_report.md").read_text(encoding="utf-8")
        self.assertIn("Sampled Peak CPU", report)
        self.assertIn("Sampled Peak Memory", report)
        self.assertIn("Network Packet Capture", report)
        self.assertIn("Client Data Sent", report)

    def test_charts_skip_network_capture_when_missing_without_fallback(self):
        rows = [
            {
                "condition_id": "rest_small_vu5",
                "protocol": "rest",
                "payload": "small",
                "concurrency": 5,
                "mean_latency_ms": 100.0,
                "throughput_req_sec": 5.0,
                # network_mb is missing
                "data_sent_mb": 1.02,
                "sd_data_sent_mb": 0.02,
                "gateway_peak_cpu_percent": 10.0,
                "ai_peak_cpu_percent": 80.0,
            },
            {
                "condition_id": "grpc_small_vu5",
                "protocol": "grpc",
                "payload": "small",
                "concurrency": 5,
                "mean_latency_ms": 80.0,
                "throughput_req_sec": 6.0,
                "data_sent_mb": 1.00,
                "sd_data_sent_mb": 0.01,
                "gateway_peak_cpu_percent": 8.0,
                "ai_peak_cpu_percent": 75.0,
            },
        ]
        csv_path = self._write_mock_summary(rows)
        generate_visualizations(csv_path, self.charts_dir, self.processed_dir)

        # k6 client data sent chart should be generated
        self.assertTrue((self.charts_dir / "k6_client_data_sent_comparison.png").exists())
        # TShark capture chart must NOT be generated and must NOT fall back to data_sent_mb!
        self.assertFalse((self.charts_dir / "network_capture_traffic_comparison.png").exists())

    def test_charts_skip_client_sent_when_missing_without_fallback(self):
        rows = [
            {
                "condition_id": "rest_small_vu5",
                "protocol": "rest",
                "payload": "small",
                "concurrency": 5,
                "mean_latency_ms": 100.0,
                "throughput_req_sec": 5.0,
                "network_mb": 1.25,
                "sd_network_mb": 0.05,
                # data_sent_mb is missing
                "gateway_peak_cpu_percent": 10.0,
                "ai_peak_cpu_percent": 80.0,
            },
            {
                "condition_id": "grpc_small_vu5",
                "protocol": "grpc",
                "payload": "small",
                "concurrency": 5,
                "mean_latency_ms": 80.0,
                "throughput_req_sec": 6.0,
                "network_mb": 1.05,
                "sd_network_mb": 0.04,
                "gateway_peak_cpu_percent": 8.0,
                "ai_peak_cpu_percent": 75.0,
            },
        ]
        csv_path = self._write_mock_summary(rows)
        generate_visualizations(csv_path, self.charts_dir, self.processed_dir)

        # TShark capture chart should be generated
        self.assertTrue((self.charts_dir / "network_capture_traffic_comparison.png").exists())
        # k6 client sent chart must NOT be generated
        self.assertFalse((self.charts_dir / "k6_client_data_sent_comparison.png").exists())

    def test_charts_gracefully_handle_both_network_metrics_missing(self):
        rows = [
            {
                "condition_id": "rest_small_vu5",
                "protocol": "rest",
                "payload": "small",
                "concurrency": 5,
                "mean_latency_ms": 100.0,
                "throughput_req_sec": 5.0,
            },
            {
                "condition_id": "grpc_small_vu5",
                "protocol": "grpc",
                "payload": "small",
                "concurrency": 5,
                "mean_latency_ms": 80.0,
                "throughput_req_sec": 6.0,
            },
        ]
        csv_path = self._write_mock_summary(rows)
        generate_visualizations(csv_path, self.charts_dir, self.processed_dir)

        self.assertFalse((self.charts_dir / "network_capture_traffic_comparison.png").exists())
        self.assertFalse((self.charts_dir / "k6_client_data_sent_comparison.png").exists())


class TestMeasurementIntegrityAndResourceMetadata(unittest.TestCase):
    """Validates improved timing diagnostic naming and WSL2/Docker resource metadata."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="test_measurement_integrity_")
        self.test_dir = Path(self.temp_dir)

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    @patch("experiment.k6.run_k6_matrix.subprocess.run")
    def test_docker_host_resources_captured_dynamically(self, mock_run):
        mock_run.return_value = MagicMock(returncode=0, stdout="4,4106862592\n", stderr="")
        res = get_docker_host_resources()
        self.assertEqual(res["docker_host_ncpu"], 4)
        self.assertEqual(res["docker_host_mem_bytes"], 4106862592)
        self.assertAlmostEqual(res["docker_host_mem_gib"], 3.825, places=3)
        self.assertEqual(res["resource_metadata_status"], "AVAILABLE")
        self.assertIsNone(res["resource_metadata_warning"])

    @patch("experiment.k6.run_k6_matrix.subprocess.run")
    def test_docker_host_resources_unavailable_never_zero(self, mock_run):
        mock_run.return_value = MagicMock(returncode=1, stdout="", stderr="daemon not running")
        res = get_docker_host_resources()
        self.assertIsNone(res["docker_host_ncpu"])
        self.assertIsNone(res["docker_host_mem_bytes"])
        self.assertIsNone(res["docker_host_mem_gib"])
        self.assertEqual(res["resource_metadata_status"], "UNAVAILABLE")
        self.assertIsNotNone(res["resource_metadata_warning"])

    @patch("experiment.scripts.monitor_resources.get_docker_container_stats")
    def test_monitor_records_configured_and_effective_sampling_interval(self, mock_stats):
        stop_file = self.test_dir / "stop.flag"
        ready_file = self.test_dir / "ready.flag"

        def side_effect(*args, **kwargs):
            stop_file.touch()
            return [
                {
                    "timestamp": "2026-11-17T00:00:00+00:00",
                    "run_id": "cadence_test",
                    "measurement_source": "docker_stats",
                    "container_id": "gw1",
                    "container": "gateway",
                    "cpu_percent": "2.50",
                    "mem_usage_raw": "20.0MiB / 3.825GiB",
                    "mem_percent": "0.51",
                    "net_io": "1MB / 1MB",
                    "block_io": "0B / 0B",
                },
                {
                    "timestamp": "2026-11-17T00:00:00+00:00",
                    "run_id": "cadence_test",
                    "measurement_source": "docker_stats",
                    "container_id": "ai1",
                    "container": "ai-service",
                    "cpu_percent": "185.00",
                    "mem_usage_raw": "900.0MiB / 3.825GiB",
                    "mem_percent": "22.98",
                    "net_io": "1MB / 1MB",
                    "block_io": "0B / 0B",
                },
            ]

        mock_stats.side_effect = side_effect
        monitor_main([
            "--output", "cadence_resources.csv",
            "--output-dir", str(self.test_dir),
            "--interval", "1.0",
            "--stop-file", str(stop_file),
            "--ready-file", str(ready_file),
            "--run-id", "cadence_test",
        ])

        meta = json.loads((self.test_dir / "cadence_resources_meta.json").read_text(encoding="utf-8"))
        self.assertEqual(meta["configured_sampling_interval_sec"], 1.0)
        self.assertEqual(meta["sampling_interval_sec"], 1.0)
        self.assertIsNotNone(meta["effective_sampling_interval_sec"])
        self.assertGreater(meta["effective_sampling_interval_sec"], 0.0)

        parsed = parse_resource_metrics(self.test_dir / "cadence_resources.csv")
        self.assertEqual(parsed["configured_sampling_interval_sec"], 1.0)
        self.assertEqual(parsed["effective_sampling_interval_sec"], meta["effective_sampling_interval_sec"])

    def test_parse_k6_json_omits_misleading_network_transit_alias(self):
        k6_json = self.test_dir / "sample_k6.json"
        k6_json.write_text(json.dumps({
            "metrics": {
                "http_req_duration": {"avg": 100.0, "med": 95.0, "min": 80.0, "max": 120.0, "p(90)": 110.0, "p(95)": 115.0, "p(99)": 119.0, "count": 10},
                "server_handler_processing_ms": {"avg": 85.0},
                "successful_requests": {"count": 10, "rate": 2.0},
                "iterations": {"count": 10, "rate": 2.0},
            }
        }), encoding="utf-8")

        parsed = parse_k6_json(k6_json, proto="rest")
        self.assertEqual(parsed["mean_estimated_outside_handler_residual_ms"], 15.0)
        self.assertNotIn("mean_network_transit_ms", parsed)


if __name__ == "__main__":
    unittest.main()
