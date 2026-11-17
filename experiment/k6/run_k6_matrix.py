"""
run_k6_matrix.py

Orchestrates full experimental benchmark matrix execution using Grafana k6:
  2 Protocols (REST, gRPC)
  x 3 Payloads (small: 1,000,000 B, medium: 2,000,000 B, large: 3,000,000 B)
  x 3 Concurrency levels (5, 10, 20 VUs)
  x 3 Independent Repetitions (default: 3)
  = 54 independent benchmark executions (18 experimental conditions x 3 repetitions).

Key Methodological & Engineering Guarantees:
- Three Independent Repetitions: Each repetition executes as a distinct run with its own
  unique execution_id (e.g., rest_small_vu5_rep1), raw k6 JSON, resource CSV, network PCAP, and logs.
- Counterbalanced Interleaved Execution Order: Avoids systematic time-drift bias by interleaving
  REST and gRPC conditions reproducibly using a recorded random seed (order_seed).
- Strict Warm-Up Validation: Executes 1 warm-up request before each execution, verifies return code,
  response payload, 100% check success, and service readiness; blocks measured execution if warm-up fails.
- Execution Isolation & Readiness Handshake: Verifies previous subprocess termination, waits for
  explicit monitor/capture readiness signals before starting k6, and enforces cooldown pauses.
- Pure Measurement Integrity: Never substitutes host process stats for Docker stats, never substitutes
  client data_sent for TShark captures, and never replaces missing server timings with 0.0.
- Two-Tier Aggregation: Preserves all 54 execution-level records AND aggregates across the 3 independent
  repetitions per condition (Mean, SD, Min, Median, Max) without conflating within-run request percentiles
  with between-run variation.
"""

import argparse
import csv
import hashlib
import json
import math
import os
import random
import re
import shutil
import socket
import statistics
import subprocess
import sys
import time
import urllib.request
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import matplotlib.pyplot as plt
import pandas as pd

project_root = Path(__file__).resolve().parent.parent.parent
k6_dir = project_root / "experiment" / "k6"
scripts_dir = project_root / "experiment" / "scripts"
default_results_dir = project_root / "results"

if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))
if str(scripts_dir) not in sys.path:
    sys.path.insert(0, str(scripts_dir))

try:
    from experiment.scripts.monitor_resources import parse_cpu_percent, parse_memory_to_mib
except ImportError:
    from monitor_resources import parse_cpu_percent, parse_memory_to_mib

PROTOCOLS = ["rest", "grpc"]
PAYLOADS = ["small", "medium", "large"]
CONCURRENCIES = [5, 10, 20]
DEFAULT_ITERATIONS_PER_VU = 10
WORKLOAD_EXECUTOR = "per-vu-iterations"
WORKLOAD_VERSION = "per-vu-iterations-v1"
DEFAULT_REPETITIONS = 3
DEFAULT_ORDER_SEED = 42
ORDER_STRATEGIES = ["interleaved", "randomized", "sequential"]

PAYLOAD_TARGET_BYTES = {
    "small": 1_000_000,
    "medium": 2_000_000,
    "large": 3_000_000,
}


class RunLogger:
    """Thread-safe and process-safe run logger writing simultaneously to console and run.log."""

    def __init__(self, log_file: Path):
        self.log_file = log_file
        self.log_file.parent.mkdir(parents=True, exist_ok=True)
        self._fh = open(self.log_file, "a", encoding="utf-8")

    def log(self, msg: str, level: str = "INFO", to_console: bool = True):
        now_ts = datetime.now(timezone.utc).astimezone().isoformat()
        line = f"{now_ts} [{level}] {msg}"
        self._fh.write(line + "\n")
        self._fh.flush()
        if to_console:
            print(msg)

    def close(self):
        if not self._fh.closed:
            self._fh.flush()
            self._fh.close()


def find_k6_bin(preferred: str = "k6") -> str:
    """Finds k6 binary from PATH, standard Windows install locations, or Linux paths."""
    if shutil.which(preferred):
        return preferred
    candidate_paths = [
        Path(preferred),
        Path(r"C:\Program Files\k6\k6.exe"),
        Path(r"C:\Program Files (x86)\k6\k6.exe"),
        Path(os.environ.get("LOCALAPPDATA", "")) / "Programs" / "k6" / "k6.exe",
        Path("/usr/local/bin/k6"),
        Path("/usr/bin/k6"),
    ]
    for p in candidate_paths:
        if p.exists() and p.is_file():
            return str(p)
    return preferred


def _check_http_ok(url: str, timeout_sec: float = 3.0) -> bool:
    try:
        req = urllib.request.Request(url)
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            return resp.status == 200
    except Exception:
        return False


def _check_tcp_port(host: str, port: int, timeout_sec: float = 3.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout_sec):
            return True
    except Exception:
        return False


def check_services_health_detailed(timeout_sec: int = 5) -> Dict[str, Any]:
    """
    Verifies that Gateway REST (/health and /ready -> AI Service readiness) and
    Gateway gRPC (:50050 TCP socket) are online and healthy.
    """
    ts = datetime.now(timezone.utc).astimezone().isoformat()
    gw_health = _check_http_ok("http://127.0.0.1:8000/health", timeout_sec) or _check_http_ok(
        "http://localhost:8000/health", timeout_sec
    )
    ai_ready = _check_http_ok("http://127.0.0.1:8000/ready", timeout_sec) or _check_http_ok(
        "http://localhost:8000/ready", timeout_sec
    )
    grpc_open = _check_tcp_port("127.0.0.1", 50050, timeout_sec) or _check_tcp_port(
        "localhost", 50050, timeout_sec
    )
    healthy = bool(gw_health and ai_ready and grpc_open)
    issues = []
    if not gw_health:
        issues.append("Gateway REST /health unreachable")
    if not ai_ready:
        issues.append("AI Service /ready not ready")
    if not grpc_open:
        issues.append("Gateway gRPC port 50050 closed")

    return {
        "timestamp": ts,
        "healthy": healthy,
        "gateway_rest_healthy": gw_health,
        "ai_service_ready": ai_ready,
        "gateway_grpc_listening": grpc_open,
        "issues": issues,
    }


def check_services_ready(timeout_sec: int = 5) -> bool:
    """Verifies that Gateway & AI Service are running and return HTTP 200 on /ready."""
    targets = ["http://127.0.0.1:8000/ready", "http://localhost:8000/ready"]
    for url in targets:
        if _check_http_ok(url, timeout_sec=timeout_sec):
            return True
    return False


def ensure_payloads_prepared():
    """
    Ensures pre-built k6 JSON and binary multipart payloads exist AND match current manifest SHA-256 hashes.
    Regenerates payloads automatically if missing or stale.
    """
    payloads_dir = k6_dir / "payloads"
    manifests_dir = project_root / "experiment" / "manifests"
    verification_path = payloads_dir / "payload_verification_report.json"

    needs_rebuild = False
    for m in PAYLOADS:
        if not (payloads_dir / f"{m}_payload.json").exists() or not (payloads_dir / f"{m}_multipart.bin").exists():
            needs_rebuild = True
            break

    if not needs_rebuild and verification_path.exists():
        try:
            with open(verification_path, "r", encoding="utf-8") as f:
                ver_data = json.load(f)
            for m in PAYLOADS:
                csv_p = manifests_dir / f"{m}.csv"
                if csv_p.exists():
                    curr_sha = hashlib.sha256(csv_p.read_bytes()).hexdigest()
                    recorded_sha = ver_data.get("payloads", {}).get(m, {}).get("manifest_sha256")
                    if curr_sha != recorded_sha:
                        needs_rebuild = True
                        break
        except Exception:
            needs_rebuild = True
    else:
        needs_rebuild = True

    if needs_rebuild:
        print("Preparing and verifying k6 payloads from current manifests...")
        subprocess.run([sys.executable, str(k6_dir / "prepare_payloads.py")], check=True)


def build_execution_schedule(
    protocols: List[str] = PROTOCOLS,
    payloads: List[str] = PAYLOADS,
    concurrencies: List[int] = CONCURRENCIES,
    repetitions: int = DEFAULT_REPETITIONS,
    order_strategy: str = "interleaved",
    order_seed: int = DEFAULT_ORDER_SEED,
) -> List[Dict[str, Any]]:
    """
    Builds the reproducible schedule of benchmark executions across all conditions and repetitions.
    - 'interleaved' (default): Within each repetition r (1..R), shuffles the (payload, concurrency)
      workload pairs using seed (order_seed + r) and alternates protocol execution order
      (REST->gRPC vs gRPC->REST) across pairs and repetitions to eliminate temporal and order bias.
    - 'randomized': Within each repetition r (1..R), shuffles all (protocol, payload, concurrency)
      tuples deterministically using seed (order_seed + r).
    - 'sequential': Executes in nested loop order (repetition -> protocol -> payload -> concurrency).
    """
    if repetitions < 1:
        raise ValueError(f"repetitions must be >= 1, got {repetitions}")
    if order_strategy not in ORDER_STRATEGIES:
        raise ValueError(f"Invalid order_strategy '{order_strategy}'. Choose from {ORDER_STRATEGIES}")

    schedule: List[Dict[str, Any]] = []
    seq_idx = 1

    for rep in range(1, repetitions + 1):
        rng = random.Random(order_seed + rep)

        if order_strategy == "interleaved":
            workload_pairs = [(p, c) for p in payloads for c in concurrencies]
            rng.shuffle(workload_pairs)
            for pair_idx, (payload, conc) in enumerate(workload_pairs):
                if (pair_idx + rep) % 2 == 1:
                    proto_order = list(protocols)
                else:
                    proto_order = list(reversed(protocols))
                for proto in proto_order:
                    cond_id = f"{proto}_{payload}_vu{conc}"
                    exec_id = f"{proto}_{payload}_vu{conc}_rep{rep}"
                    schedule.append({
                        "sequence_index": seq_idx,
                        "id": exec_id,
                        "execution_id": exec_id,
                        "condition_id": cond_id,
                        "protocol": proto,
                        "payload": payload,
                        "concurrency": int(conc),
                        "repetition": rep,
                        "order_strategy": order_strategy,
                        "order_seed": order_seed,
                    })
                    seq_idx += 1

        elif order_strategy == "randomized":
            rep_items = [
                (proto, payload, int(conc))
                for proto in protocols
                for payload in payloads
                for conc in concurrencies
            ]
            rng.shuffle(rep_items)
            for proto, payload, conc in rep_items:
                cond_id = f"{proto}_{payload}_vu{conc}"
                exec_id = f"{proto}_{payload}_vu{conc}_rep{rep}"
                schedule.append({
                    "sequence_index": seq_idx,
                    "id": exec_id,
                    "execution_id": exec_id,
                    "condition_id": cond_id,
                    "protocol": proto,
                    "payload": payload,
                    "concurrency": conc,
                    "repetition": rep,
                    "order_strategy": order_strategy,
                    "order_seed": order_seed,
                })
                seq_idx += 1

        else:  # sequential
            for proto in protocols:
                for payload in payloads:
                    for conc in concurrencies:
                        cond_id = f"{proto}_{payload}_vu{conc}"
                        exec_id = f"{proto}_{payload}_vu{conc}_rep{rep}"
                        schedule.append({
                            "sequence_index": seq_idx,
                            "id": exec_id,
                            "execution_id": exec_id,
                            "condition_id": cond_id,
                            "protocol": proto,
                            "payload": payload,
                            "concurrency": int(conc),
                            "repetition": rep,
                            "order_strategy": order_strategy,
                            "order_seed": order_seed,
                        })
                        seq_idx += 1

    return schedule


def _metric_dict(metrics: dict, key: str) -> dict:
    """Extracts metric values dict supporting both flat --summary-export and nested 'values'."""
    m = metrics.get(key, {})
    if isinstance(m, dict) and "values" in m and isinstance(m["values"], dict):
        return m["values"]
    return m if isinstance(m, dict) else {}


def _extract_stat(metrics: dict, keys: List[str], stat_name: str = "avg") -> Optional[float]:
    """
    Extracts a numeric statistic (e.g. 'avg', 'med', 'p(90)') from the first matching metric key.
    Returns None if the metric was not recorded or has no observations, never fabricating 0.0.
    """
    for k in keys:
        md = _metric_dict(metrics, k)
        if not md:
            continue
        if "count" in md and int(md.get("count", 0)) <= 0:
            continue
        if stat_name in md and md[stat_name] is not None:
            try:
                val = float(md[stat_name])
                if math.isfinite(val):
                    return round(val, 2)
            except (ValueError, TypeError):
                continue
    return None


def parse_k6_json(json_path: Path, proto: str) -> dict:
    """
    Parses a k6 --summary-export JSON file.
    Preserves missing server timing fields as None instead of fabricating fallback values.
    """
    if not json_path.exists():
        return {}

    try:
        with open(json_path, mode="r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return {}

    metrics = data.get("metrics", {})
    if not metrics:
        return {}

    dur_keys = ["grpc_req_duration", "http_req_duration"] if proto == "grpc" else ["http_req_duration"]
    dur = _metric_dict(metrics, dur_keys[0])
    if not dur and len(dur_keys) > 1:
        dur = _metric_dict(metrics, dur_keys[1])

    iters = _metric_dict(metrics, "iterations")
    vus = _metric_dict(metrics, "vus")
    sent = _metric_dict(metrics, "data_sent")
    received = _metric_dict(metrics, "data_received")
    checks = _metric_dict(metrics, "checks")
    succ_counter = _metric_dict(metrics, "successful_requests")

    total_reqs = int(iters.get("count", 0))
    if not total_reqs and "count" in dur:
        total_reqs = int(dur["count"])

    if "count" in succ_counter:
        success = int(succ_counter.get("count", 0))
    elif "passes" in checks and "fails" in checks:
        passes = int(checks.get("passes", 0))
        fails = int(checks.get("fails", 0))
        success = passes // 2 if (passes + fails) > 0 else 0
    elif proto == "rest" and "passes" in _metric_dict(metrics, "http_req_failed"):
        failed = int(_metric_dict(metrics, "http_req_failed").get("passes", 0))
        success = max(0, total_reqs - failed)
    else:
        success = 0

    success_rate = round((success / total_reqs * 100), 2) if total_reqs > 0 else 0.0
    if success > 0:
        raw_throughput = succ_counter.get("rate", iters.get("rate"))
        throughput = round(float(raw_throughput), 2) if raw_throughput is not None else None
    elif total_reqs > 0 and success == 0:
        throughput = 0.0
    else:
        throughput = None

    mean_lat = _extract_stat(metrics, dur_keys, "avg")
    med_lat = _extract_stat(metrics, dur_keys, "med")
    min_lat = _extract_stat(metrics, dur_keys, "min")
    max_lat = _extract_stat(metrics, dur_keys, "max")
    p90_lat = _extract_stat(metrics, dur_keys, "p(90)")
    p95_lat = _extract_stat(metrics, dur_keys, "p(95)")
    p99_lat = _extract_stat(metrics, dur_keys, "p(99)")

    mean_mat = _extract_stat(
        metrics,
        ["server_adapter_materialization_ms", "adapter_materialization_ms", "server_deserialization_ms", "deserialization_ms"],
        "avg",
    )
    mean_queue = _extract_stat(metrics, ["server_queue_wait_ms", "queue_wait_ms"], "avg")
    mean_prep = _extract_stat(metrics, ["server_preprocessing_ms", "preprocessing_ms"], "avg")
    mean_inf = _extract_stat(metrics, ["server_inference_ms", "inference_ms"], "avg")
    mean_sched_total = _extract_stat(metrics, ["server_total_ms", "total_ms"], "avg")
    mean_handler = _extract_stat(
        metrics, ["server_handler_processing_ms", "handler_processing_ms", "server_processing_ms"], "avg"
    )

    # Estimated outside-handler residual: only computed when both client duration and handler processing are present.
    # Preserves actual arithmetic difference (mean_lat - mean_handler) without clamping negative values to zero.
    if mean_lat is not None and mean_handler is not None:
        mean_residual = round(mean_lat - mean_handler, 2)
    else:
        mean_residual = None

    return {
        "total_requests": total_reqs,
        "successful_requests": success,
        "success_rate": success_rate,
        "throughput_req_sec": throughput,
        "mean_latency_ms": mean_lat,
        "median_latency_ms": med_lat,
        "min_latency_ms": min_lat,
        "max_latency_ms": max_lat,
        "p90_latency_ms": p90_lat,
        "p95_latency_ms": p95_lat,
        "p99_latency_ms": p99_lat,
        "mean_adapter_materialization_ms": mean_mat,
        "mean_deser_ms": mean_mat,
        "mean_queue_wait_ms": mean_queue,
        "mean_prep_ms": mean_prep,
        "mean_inf_ms": mean_inf,
        "mean_scheduler_total_ms": mean_sched_total,
        "mean_handler_processing_ms": mean_handler,
        "mean_processing_ms": mean_handler,
        "mean_estimated_outside_handler_residual_ms": mean_residual,
        "mean_outside_handler_residual_ms": mean_residual,
        "data_sent_mb": round(float(sent.get("count", 0)) / (1024 * 1024), 2) if "count" in sent else None,
        "data_received_mb": round(float(received.get("count", 0)) / (1024 * 1024), 2) if "count" in received else None,
        "data_sent_bytes": int(sent.get("count", 0)) if "count" in sent else None,
        "data_received_bytes": int(received.get("count", 0)) if "count" in received else None,
        "max_vus": int(vus.get("max", 0)) if "max" in vus else None,
    }


def parse_resource_metrics(res_csv_path: Path) -> dict:
    """
    Parses container CPU and memory metrics from monitor_resources.py CSV output.
    Strictly separates `gateway` and `ai-service` containers and rejects host process fallbacks.
    Parses CPU and memory independently; preserves unavailable metrics as None without zero-substitution.
    Explicitly distinguishes individual container sampled peaks from combined two-container metrics.
    """
    empty_result = {
        "gateway_peak_cpu_percent": None,
        "gateway_sampled_peak_cpu_percent": None,
        "gateway_avg_cpu_percent": None,
        "gateway_avg_mem_mib": None,
        "gateway_peak_mem_mib": None,
        "gateway_sampled_peak_mem_mib": None,
        "ai_peak_cpu_percent": None,
        "ai_sampled_peak_cpu_percent": None,
        "ai_avg_cpu_percent": None,
        "ai_avg_mem_mib": None,
        "ai_peak_mem_mib": None,
        "ai_sampled_peak_mem_mib": None,
        "combined_avg_cpu_percent": None,
        "combined_peak_mem_mib": None,
        "combined_sampled_peak_mem_mib": None,
        "peak_cpu_percent": None,
        "avg_cpu_percent": None,
        "peak_mem_mib": None,
        "resource_sample_count": 0,
        "resource_sampling_interval_sec": 1.0,
        "configured_sampling_interval_sec": 1.0,
        "effective_sampling_interval_sec": None,
        "metric_type": "sampled_peak",
        "status": "UNAVAILABLE",
    }
    if not res_csv_path.exists():
        return empty_result

    meta_path = res_csv_path.parent / f"{res_csv_path.stem}_meta.json"
    sampling_interval = 1.0
    effective_sampling_interval = None
    if meta_path.exists():
        try:
            with open(meta_path, "r", encoding="utf-8") as mf:
                mdata = json.load(mf)
            sampling_interval = float(mdata.get("configured_sampling_interval_sec", mdata.get("sampling_interval_sec", 1.0)))
            raw_eff = mdata.get("effective_sampling_interval_sec")
            if raw_eff is not None:
                eff_val = float(raw_eff)
                if math.isfinite(eff_val) and eff_val > 0.0:
                    effective_sampling_interval = round(eff_val, 3)
            if mdata.get("measurement_source") not in (None, "docker_stats"):
                return empty_result
        except Exception:
            pass

    gw_cpus, ai_cpus = [], []
    gw_mems, ai_mems = [], []
    mems_by_ts: Dict[str, Dict[str, float]] = defaultdict(dict)
    cpus_by_ts: Dict[str, Dict[str, float]] = defaultdict(dict)

    try:
        with open(res_csv_path, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                source = row.get("measurement_source", "docker_stats")
                if source != "docker_stats":
                    continue

                c_name = row.get("container", "").strip().lower()
                if not c_name:
                    continue

                ts = row.get("timestamp", "").strip()

                # Parse CPU independently using centralized validation
                cpu_val = parse_cpu_percent(row.get("cpu_percent"))

                # Parse Memory independently using centralized validation
                mem_val = parse_memory_to_mib(row.get("mem_usage_raw"))

                c_key = None
                if "gateway" in c_name:
                    c_key = "gateway"
                    if cpu_val is not None:
                        gw_cpus.append(cpu_val)
                    if mem_val is not None:
                        gw_mems.append(mem_val)
                elif "ai-service" in c_name or c_name == "ai" or "ai_service" in c_name:
                    c_key = "ai-service"
                    if cpu_val is not None:
                        ai_cpus.append(cpu_val)
                    if mem_val is not None:
                        ai_mems.append(mem_val)

                if ts and c_key:
                    if mem_val is not None:
                        mems_by_ts[ts][c_key] = mem_val
                    if cpu_val is not None:
                        cpus_by_ts[ts][c_key] = cpu_val

        has_any = bool(gw_cpus or ai_cpus or gw_mems or ai_mems)
        if not has_any:
            return empty_result

        gw_avg_cpu = round(statistics.mean(gw_cpus), 2) if gw_cpus else None
        gw_peak_cpu = round(max(gw_cpus), 2) if gw_cpus else None
        gw_avg_mem = round(statistics.mean(gw_mems), 2) if gw_mems else None
        gw_peak_mem = round(max(gw_mems), 2) if gw_mems else None

        ai_avg_cpu = round(statistics.mean(ai_cpus), 2) if ai_cpus else None
        ai_peak_cpu = round(max(ai_cpus), 2) if ai_cpus else None
        ai_avg_mem = round(statistics.mean(ai_mems), 2) if ai_mems else None
        ai_peak_mem = round(max(ai_mems), 2) if ai_mems else None

        # Synchronous paired peak memory: calculate sum at each timestamp where BOTH containers have valid samples
        paired_combined_mems = [
            round(container_mems["gateway"] + container_mems["ai-service"], 2)
            for ts, container_mems in mems_by_ts.items()
            if "gateway" in container_mems and "ai-service" in container_mems
        ]
        combined_peak_mem = max(paired_combined_mems) if paired_combined_mems else None

        # Combined average CPU across containers
        combined_avg_cpu = (
            round(gw_avg_cpu + ai_avg_cpu, 2)
            if (gw_avg_cpu is not None and ai_avg_cpu is not None)
            else None
        )

        all_cpus = gw_cpus + ai_cpus
        all_mems = gw_mems + ai_mems
        sample_ticks = max(len(gw_cpus), len(ai_cpus), len(gw_mems), len(ai_mems), len(mems_by_ts))

        # Status is VALID strictly when BOTH containers have BOTH valid CPU and Memory measurements
        is_fully_valid = bool(gw_cpus and gw_mems and ai_cpus and ai_mems)
        status = "VALID" if is_fully_valid else "INCOMPLETE"

        return {
            "gateway_peak_cpu_percent": gw_peak_cpu,
            "gateway_sampled_peak_cpu_percent": gw_peak_cpu,
            "gateway_avg_cpu_percent": gw_avg_cpu,
            "gateway_avg_mem_mib": gw_avg_mem,
            "gateway_peak_mem_mib": gw_peak_mem,
            "gateway_sampled_peak_mem_mib": gw_peak_mem,
            "ai_peak_cpu_percent": ai_peak_cpu,
            "ai_sampled_peak_cpu_percent": ai_peak_cpu,
            "ai_avg_cpu_percent": ai_avg_cpu,
            "ai_avg_mem_mib": ai_avg_mem,
            "ai_peak_mem_mib": ai_peak_mem,
            "ai_sampled_peak_mem_mib": ai_peak_mem,
            "combined_avg_cpu_percent": combined_avg_cpu,
            "combined_peak_mem_mib": combined_peak_mem,
            "combined_sampled_peak_mem_mib": combined_peak_mem,
            "combined_peak_mem_method": "synchronous_paired_timestamp_max",
            "peak_cpu_percent": round(max(all_cpus), 2) if all_cpus else None,
            "avg_cpu_percent": combined_avg_cpu if combined_avg_cpu is not None else (round(statistics.mean(all_cpus), 2) if all_cpus else None),
            "peak_mem_mib": combined_peak_mem if combined_peak_mem is not None else (round(max(all_mems), 2) if all_mems else None),
            "resource_sample_count": sample_ticks,
            "resource_sampling_interval_sec": sampling_interval,
            "configured_sampling_interval_sec": sampling_interval,
            "effective_sampling_interval_sec": effective_sampling_interval,
            "metric_type": "sampled_peak",
            "status": status,
        }
    except Exception:
        return empty_result


def parse_network_metrics(net_summary_path: Path) -> dict:
    """
    Parses network metrics summary generated by capture_network.py (TShark).
    Validates required fields, numeric ranges, and capture_status.
    Never silently substitutes k6 client data transfer for missing packet capture data.
    """
    empty_net = {
        "network_mb": None,
        "network_mb_decimal": None,
        "network_bytes": None,
        "network_frames": 0,
        "duration_seconds": None,
        "interface": None,
        "capture_filter": None,
        "status": "UNAVAILABLE",
    }
    if not net_summary_path.exists():
        return empty_net

    data = {}
    try:
        with open(net_summary_path, mode="r", encoding="utf-8") as f:
            for line in f:
                parts = line.strip().split(",", 1)
                if len(parts) == 2:
                    data[parts[0].strip()] = parts[1].strip()

        cap_status = data.get("capture_status", "VALID")
        if cap_status not in ("VALID", ""):
            return {
                **empty_net,
                "interface": data.get("interface"),
                "capture_filter": data.get("capture_filter"),
                "status": "UNAVAILABLE",
            }

        if "total_frames" not in data or "total_bytes" not in data:
            return empty_net

        frames = int(data["total_frames"])
        total_bytes = int(data["total_bytes"])
        mb = float(data.get("total_mb", total_bytes / (1024 * 1024)))
        mb_dec = float(data.get("total_mb_decimal", total_bytes / 1_000_000))
        dur = float(data.get("duration_seconds", 0.0))

        if frames <= 0 or total_bytes <= 0 or mb <= 0.0:
            return empty_net

        return {
            "network_mb": round(mb, 2),
            "network_mb_unit": "MiB",
            "network_mb_decimal": round(mb_dec, 2),
            "network_mb_decimal_unit": "MB",
            "network_bytes": total_bytes,
            "network_frames": frames,
            "duration_seconds": round(dur, 2),
            "interface": data.get("interface"),
            "capture_filter": data.get("capture_filter"),
            "status": "VALID",
        }
    except Exception:
        return empty_net


def execute_and_validate_warmup(
    k6_bin: str,
    proto: str,
    payload: str,
    script_file: Path,
    payload_file: Path,
    multipart_file: Path,
    cond_log_dir: Path,
    timeout_sec: int = 60,
) -> Tuple[bool, Dict[str, Any], Optional[str]]:
    """
    Executes a single warm-up request (VUS=1, ITERATIONS=1) and enforces strict validation:
    1. Pre-warmup service health check (/health, /ready, and gRPC TCP port 50050).
    2. Subprocess exit code must be 0.
    3. Warm-up summary JSON must exist and report total_requests == 1, successful_requests == 1, success_rate == 100.0%.
    4. Post-warmup service health check must pass.
    The warm-up summary is written exclusively to `cond_log_dir / warmup_summary.json` so it is
    never included in measured benchmark statistics.
    """
    warmup_json = cond_log_dir / "warmup_summary.json"
    warmup_log = cond_log_dir / "warmup.log"
    if warmup_json.exists():
        warmup_json.unlink()

    pre_health = check_services_health_detailed()
    if not pre_health["healthy"]:
        reason = f"Pre-warmup health check failed: {'; '.join(pre_health['issues'])}"
        return False, {"pre_health": pre_health, "status": "FAILED", "reason": reason}, reason

    warmup_cmd = [
        k6_bin,
        "run",
        "--quiet",
        "--summary-trend-stats=avg,min,med,max,p(90),p(95),p(99)",
        "--env",
        f"PAYLOAD_PATH={payload_file.as_posix()}",
        "--env",
        f"MULTIPART_BIN_PATH={multipart_file.as_posix()}",
        "--env",
        "VUS=1",
        "--env",
        "ITERATIONS_PER_VU=1",
        "--env",
        "ITERATIONS=1",
        "--summary-export",
        str(warmup_json),
        str(script_file),
    ]

    t_start = time.perf_counter()
    start_iso = datetime.now(timezone.utc).astimezone().isoformat()
    try:
        with open(warmup_log, "w", encoding="utf-8") as wf:
            wf.write(f"=== Warm-up Start: {start_iso} ===\n")
            wf.write(f"Command: {' '.join(warmup_cmd)}\n\n")
            wf.flush()
            res = subprocess.run(warmup_cmd, stdout=wf, stderr=subprocess.STDOUT, timeout=timeout_sec)
            returncode = res.returncode
    except Exception as e:
        reason = f"Warm-up subprocess execution failed: {e}"
        return (
            False,
            {"pre_health": pre_health, "status": "FAILED", "return_code": -1, "reason": reason},
            reason,
        )

    duration_sec = round(time.perf_counter() - t_start, 3)
    w_stats = parse_k6_json(warmup_json, proto)
    post_health = check_services_health_detailed()

    warmup_record = {
        "start_time": start_iso,
        "duration_sec": duration_sec,
        "return_code": returncode,
        "pre_health": pre_health,
        "post_health": post_health,
        "warmup_stats": w_stats,
        "status": "PASSED",
        "reason": None,
    }

    if returncode != 0:
        reason = f"Warm-up k6 exited with non-zero code {returncode}"
        warmup_record["status"] = "FAILED"
        warmup_record["reason"] = reason
        return False, warmup_record, reason

    if not w_stats or w_stats.get("successful_requests", 0) < 1 or w_stats.get("success_rate", 0.0) < 100.0:
        reason = (
            f"Warm-up request validation failed (total={w_stats.get('total_requests', 0)}, "
            f"successful={w_stats.get('successful_requests', 0)}, rate={w_stats.get('success_rate', 0.0)}%)"
        )
        warmup_record["status"] = "FAILED"
        warmup_record["reason"] = reason
        return False, warmup_record, reason

    if not post_health["healthy"]:
        reason = f"Post-warmup health check failed: {'; '.join(post_health['issues'])}"
        warmup_record["status"] = "FAILED"
        warmup_record["reason"] = reason
        return False, warmup_record, reason

    return True, warmup_record, None


def resolve_run_paths(
    root: Path,
    output_dir_arg: Optional[str] = None,
    run_id_arg: Optional[str] = None,
    resume: bool = False,
) -> Tuple[str, Path, Dict[str, Any]]:
    """
    Resolves, validates, and initializes run-specific directory structure.
    Protects historical result directories from being overwritten.
    """
    results_base = root / "results"

    if output_dir_arg:
        run_dir = Path(output_dir_arg).resolve()
        run_id = run_id_arg or run_dir.name
    else:
        now_str = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        run_id = run_id_arg or f"run_{now_str}"
        run_dir = (results_base / "runs" / run_id).resolve()

    forbidden_dirs = [
        results_base.resolve(),
        (results_base / "k6").resolve(),
        (results_base / "k6" / "raw").resolve(),
        (results_base / "k6" / "processed").resolve(),
        (results_base / "k6" / "charts").resolve(),
        (results_base / "resources").resolve(),
        (results_base / "network").resolve(),
        (results_base / "charts").resolve(),
        (results_base / "raw").resolve(),
        (results_base / "processed").resolve(),
        (results_base / "runs" / "final_experiment_18cond").resolve(),
        (root / "experiment").resolve(),
        (root / "experiment" / "manifests").resolve(),
    ]

    for f_dir in forbidden_dirs:
        if run_dir == f_dir:
            raise ValueError(
                f"Refusing to use protected historical directory '{run_dir}' as output destination. "
                "Specify an isolated directory, e.g. results/runs/<run_id>."
            )

    if run_dir.exists() and not resume:
        existing_items = list(run_dir.iterdir())
        if existing_items:
            raise FileExistsError(
                f"Output directory '{run_dir}' already exists and contains files. "
                "Specify --resume to continue this run, or provide a new --run-id/--output-dir."
            )

    run_paths = {
        "run_id": run_id,
        "run_dir": run_dir,
        "raw_dir": run_dir / "k6" / "raw",
        "processed_dir": run_dir / "k6" / "processed",
        "charts_dir": run_dir / "k6" / "charts",
        "resources_dir": run_dir / "resources",
        "network_dir": run_dir / "network",
        "logs_dir": run_dir / "logs",
        "run_log": run_dir / "run.log",
        "run_metadata": run_dir / "run_metadata.json",
        "run_summary": run_dir / "run_summary.json",
        "execution_order_json": run_dir / "execution_order.json",
        "summary_csv": run_dir / "k6" / "processed" / "k6_benchmark_matrix_summary.csv",
        "raw_executions_csv": run_dir / "k6" / "processed" / "k6_raw_executions_summary.csv",
        "aggregated_csv": run_dir / "k6" / "processed" / "k6_condition_aggregated_summary.csv",
        "report_md": run_dir / "k6" / "processed" / "k6_final_benchmark_report.md",
    }

    for d in [
        run_paths["raw_dir"],
        run_paths["processed_dir"],
        run_paths["charts_dir"],
        run_paths["resources_dir"],
        run_paths["network_dir"],
        run_paths["logs_dir"],
    ]:
        d.mkdir(parents=True, exist_ok=True)

    return run_id, run_dir, run_paths


def get_git_info(root: Path) -> dict:
    git_info = {
        "branch": "UNAVAILABLE",
        "commit": "UNAVAILABLE",
        "commit_date": "UNAVAILABLE",
        "is_dirty": False,
    }
    try:
        res = subprocess.run(["git", "branch", "--show-current"], cwd=root, capture_output=True, text=True, timeout=5)
        if res.returncode == 0 and res.stdout.strip():
            git_info["branch"] = res.stdout.strip()
        res = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, capture_output=True, text=True, timeout=5)
        if res.returncode == 0 and res.stdout.strip():
            git_info["commit"] = res.stdout.strip()
        res = subprocess.run(["git", "log", "-1", "--format=%cd", "--date=iso"], cwd=root, capture_output=True, text=True, timeout=5)
        if res.returncode == 0 and res.stdout.strip():
            git_info["commit_date"] = res.stdout.strip()
        res = subprocess.run(["git", "status", "--porcelain"], cwd=root, capture_output=True, text=True, timeout=5)
        if res.returncode == 0:
            git_info["is_dirty"] = bool(res.stdout.strip())
    except Exception:
        pass
    return git_info


def get_cmd_version(cmd: list, try_wsl_fallback: bool = False) -> str:
    candidates = [cmd]
    if try_wsl_fallback and sys.platform == "win32" and cmd and cmd[0] != "wsl":
        candidates.append(["wsl"] + cmd)
    for c in candidates:
        try:
            res = subprocess.run(c, capture_output=True, text=True, timeout=5)
            if res.returncode == 0 and res.stdout.strip():
                return res.stdout.strip().splitlines()[0]
        except Exception:
            continue
    return "UNAVAILABLE"


def get_docker_host_resources() -> dict:
    """
    Dynamically queries Docker Engine host CPU count (NCPU) and total memory (MemTotal).
    Never hardcodes values or substitutes 0 when Docker info is unavailable.
    """
    cmd = ["docker", "info", "--format", "{{.NCPU}},{{.MemTotal}}"]
    candidates = [cmd]
    if sys.platform == "win32":
        candidates.append(["wsl"] + cmd)
    for c in candidates:
        try:
            res = subprocess.run(c, capture_output=True, text=True, timeout=5)
            if res.returncode == 0 and res.stdout.strip():
                line = res.stdout.strip().splitlines()[0]
                parts = [p.strip() for p in line.split(",")]
                if len(parts) == 2:
                    ncpu = int(parts[0])
                    mem_bytes = int(parts[1])
                    if ncpu > 0 and mem_bytes > 0:
                        return {
                            "docker_host_ncpu": ncpu,
                            "docker_host_mem_bytes": mem_bytes,
                            "docker_host_mem_gib": round(mem_bytes / (1024 ** 3), 3),
                            "resource_metadata_status": "AVAILABLE",
                            "resource_metadata_warning": None,
                        }
        except Exception:
            continue
    return {
        "docker_host_ncpu": None,
        "docker_host_mem_bytes": None,
        "docker_host_mem_gib": None,
        "resource_metadata_status": "UNAVAILABLE",
        "resource_metadata_warning": "Unable to query Docker Engine NCPU/MemTotal dynamically.",
    }


def compute_manifest_checksums(root: Path) -> dict:
    manifests = {}
    for m in PAYLOADS:
        csv_path = root / "experiment" / "manifests" / f"{m}.csv"
        if csv_path.exists():
            h = hashlib.sha256()
            cnt = 0
            total_bytes = 0
            seed_val = None
            with open(csv_path, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    cnt += 1
                    if seed_val is None and "selection_seed" in row:
                        seed_val = row["selection_seed"]
                    img_p = root / row.get("path", "")
                    if img_p.exists():
                        total_bytes += img_p.stat().st_size
            with open(csv_path, "rb") as f:
                while chunk := f.read(65536):
                    h.update(chunk)
            target_b = PAYLOAD_TARGET_BYTES.get(m, 0)
            manifests[m] = {
                "path": str(csv_path.relative_to(root)),
                "sha256": h.hexdigest(),
                "images_count": cnt,
                "total_bytes": total_bytes,
                "target_bytes": target_b,
                "abs_diff_bytes": abs(total_bytes - target_b) if target_b else 0,
                "selection_seed": seed_val,
            }
        else:
            manifests[m] = {"status": "NOT_FOUND"}
    return manifests


def capture_docker_logs_on_failure(cond_log_dir: Path, since_iso: str, until_iso: str):
    """Captures docker logs from ai-service and gateway containers when a condition fails."""
    containers = ["ai-service", "gateway"]
    docker_base = ["wsl", "docker"] if sys.platform == "win32" else ["docker"]

    for container in containers:
        log_file = cond_log_dir / f"docker_{container.replace('-', '_')}.log"
        cmd = docker_base + ["logs", "--since", since_iso, "--until", until_iso, container]
        try:
            res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=15)
            if res.returncode == 0:
                with open(log_file, "w", encoding="utf-8") as f:
                    f.write(f"=== Docker logs for {container} ({since_iso} to {until_iso}) ===\n")
                    f.write(res.stdout)
                    if res.stderr:
                        f.write("\n=== STDERR ===\n")
                        f.write(res.stderr)
            else:
                cmd_fallback = docker_base + ["logs", "--tail", "200", container]
                res_fb = subprocess.run(cmd_fallback, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=15)
                with open(log_file, "w", encoding="utf-8") as f:
                    f.write(f"=== Docker logs (fallback --tail 200) for {container} ===\n")
                    f.write(res_fb.stdout)
                    if res_fb.stderr:
                        f.write("\n=== STDERR ===\n")
                        f.write(res_fb.stderr)
        except Exception as e:
            with open(log_file, "w", encoding="utf-8") as f:
                f.write(f"[DOCKER LOG RETRIEVAL FAILED] Failed to retrieve logs for {container}: {e}\n")


def validate_condition_artifacts(
    cond_id: str,
    run_paths: dict,
    k6_returncode: int,
    k6_stats: dict,
    expected_iterations: Optional[int] = None,
    expected_requests: Optional[int] = None,
) -> Tuple[str, dict, Optional[str]]:
    """
    Validates completeness and integrity of condition/execution artifacts.
    Strictly verifies that network capture and resource monitoring contain valid non-zero data.
    Returns: (status, artifacts_info, failure_reason)
    status is one of: 'PASSED', 'FAILED', 'INCOMPLETE'
    """
    json_file = run_paths["raw_dir"] / f"{cond_id}.json"
    res_file = run_paths["resources_dir"] / f"{cond_id}_resources.csv"
    pcap_file = run_paths["network_dir"] / f"{cond_id}_network.pcap"
    net_csv = run_paths["network_dir"] / f"{cond_id}_network_summary.csv"
    cond_log_dir = run_paths["logs_dir"] / cond_id

    artifacts = {
        "k6_json": {"path": str(json_file), "exists": False, "size_bytes": 0, "valid": False},
        "resource_csv": {"path": str(res_file), "exists": False, "size_bytes": 0, "valid": False},
        "network_pcap": {"path": str(pcap_file), "exists": False, "size_bytes": 0, "valid": False},
        "network_summary_csv": {"path": str(net_csv), "exists": False, "size_bytes": 0, "valid": False},
        "logs": {"dir": str(cond_log_dir), "exists": False, "files": [], "valid": False},
    }

    issues = []

    # 1. k6 JSON validation
    if json_file.exists():
        artifacts["k6_json"]["exists"] = True
        size = json_file.stat().st_size
        artifacts["k6_json"]["size_bytes"] = size
        if size > 0:
            try:
                with open(json_file, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, dict) and "metrics" in data and data["metrics"]:
                    artifacts["k6_json"]["valid"] = True
                else:
                    issues.append("k6 JSON missing metrics dictionary")
            except Exception as e:
                issues.append(f"k6 JSON parse error: {e}")
        else:
            issues.append("k6 JSON file is empty")
    else:
        issues.append("k6 JSON file missing")

    # 2. Resource CSV validation
    if res_file.exists():
        artifacts["resource_csv"]["exists"] = True
        size = res_file.stat().st_size
        artifacts["resource_csv"]["size_bytes"] = size
        if size > 0:
            res_parsed = parse_resource_metrics(res_file)
            artifacts["resource_csv"]["metrics"] = res_parsed
            artifacts["resource_csv"]["status"] = res_parsed.get("status", "UNAVAILABLE")

            # Independent validation of containers and metrics
            gw_cpu_ok = res_parsed.get("gateway_peak_cpu_percent") is not None
            gw_mem_ok = res_parsed.get("gateway_peak_mem_mib") is not None
            ai_cpu_ok = res_parsed.get("ai_peak_cpu_percent") is not None
            ai_mem_ok = res_parsed.get("ai_peak_mem_mib") is not None

            missing_parts = []
            if not gw_cpu_ok and not gw_mem_ok:
                missing_parts.append("Gateway container (both CPU and memory missing)")
            else:
                if not gw_cpu_ok:
                    missing_parts.append("Gateway CPU metrics")
                if not gw_mem_ok:
                    missing_parts.append("Gateway memory metrics")

            if not ai_cpu_ok and not ai_mem_ok:
                missing_parts.append("AI Service container (both CPU and memory missing)")
            else:
                if not ai_cpu_ok:
                    missing_parts.append("AI Service CPU metrics")
                if not ai_mem_ok:
                    missing_parts.append("AI Service memory metrics")

            if not missing_parts and res_parsed.get("status") == "VALID":
                artifacts["resource_csv"]["valid"] = True
            else:
                artifacts["resource_csv"]["valid"] = False
                if not (gw_cpu_ok or gw_mem_ok or ai_cpu_ok or ai_mem_ok):
                    issues.append("Resource CSV has no valid container metrics")
                else:
                    issues.append(f"Resource CSV has incomplete container metrics: missing {', '.join(missing_parts)}")
        else:
            issues.append("Resource CSV file is empty")
    else:
        issues.append("Resource CSV missing")

    # 3. PCAP validation
    if pcap_file.exists():
        artifacts["network_pcap"]["exists"] = True
        size = pcap_file.stat().st_size
        artifacts["network_pcap"]["size_bytes"] = size
        if size > 24:
            artifacts["network_pcap"]["valid"] = True
        else:
            issues.append(f"Network PCAP has no packet data ({size} bytes)")
    else:
        issues.append("Network PCAP file missing")

    # 4. Network summary CSV validation (must contain valid non-zero frames and bytes)
    if net_csv.exists():
        artifacts["network_summary_csv"]["exists"] = True
        size = net_csv.stat().st_size
        artifacts["network_summary_csv"]["size_bytes"] = size
        if size > 0:
            net_parsed = parse_network_metrics(net_csv)
            if (
                net_parsed["status"] == "VALID"
                and net_parsed.get("network_frames", 0) > 0
                and (net_parsed.get("network_bytes") or 0) > 0
            ):
                artifacts["network_summary_csv"]["valid"] = True
            else:
                issues.append("Network summary CSV reports invalid or zero packet/byte counts")
        else:
            issues.append("Network summary CSV file is empty")
    else:
        issues.append("Network summary CSV missing")

    # 5. Logs validation
    if cond_log_dir.exists():
        artifacts["logs"]["exists"] = True
        log_files = [f.name for f in cond_log_dir.iterdir() if f.is_file()]
        artifacts["logs"]["files"] = log_files
        if "k6.log" in log_files and "resource_monitor.log" in log_files and "tshark.log" in log_files:
            artifacts["logs"]["valid"] = True

    # Determine status
    if k6_returncode != 0:
        return "FAILED", artifacts, f"k6 process exited with error code {k6_returncode}"

    success_rate = k6_stats.get("success_rate", 0.0)
    if success_rate < 100.0:
        return "FAILED", artifacts, f"Request success rate {success_rate}% < 100%"

    actual_iters = k6_stats.get("total_requests", 0)
    actual_succ = k6_stats.get("successful_requests", 0)
    target_requests = expected_requests if expected_requests is not None else expected_iterations

    if expected_iterations is not None and actual_iters != expected_iterations:
        return (
            "FAILED",
            artifacts,
            f"Expected {expected_iterations} iterations, got {actual_iters}",
        )

    if target_requests is not None and actual_succ != target_requests:
        return (
            "FAILED",
            artifacts,
            f"Expected {target_requests} successful requests, got {actual_succ}",
        )

    if issues:
        return "INCOMPLETE", artifacts, f"Artifact completeness issues: {'; '.join(issues)}"

    return "PASSED", artifacts, None


def _safe_mean(vals: List[float]) -> Optional[float]:
    clean = [float(v) for v in vals if v is not None and str(v) != "" and math.isfinite(float(v))]
    return round(statistics.mean(clean), 2) if clean else None


def _safe_stdev(vals: List[float]) -> Optional[float]:
    clean = [float(v) for v in vals if v is not None and str(v) != "" and math.isfinite(float(v))]
    if len(clean) >= 2:
        return round(statistics.stdev(clean), 2)
    return 0.0 if len(clean) == 1 else None


def _safe_min(vals: List[float]) -> Optional[float]:
    clean = [float(v) for v in vals if v is not None and str(v) != "" and math.isfinite(float(v))]
    return round(min(clean), 2) if clean else None


def _safe_max(vals: List[float]) -> Optional[float]:
    clean = [float(v) for v in vals if v is not None and str(v) != "" and math.isfinite(float(v))]
    return round(max(clean), 2) if clean else None


def _safe_median(vals: List[float]) -> Optional[float]:
    clean = [float(v) for v in vals if v is not None and str(v) != "" and math.isfinite(float(v))]
    return round(statistics.median(clean), 2) if clean else None


def _extract_valid_floats(rows: List[Dict[str, Any]], key: str) -> List[float]:
    out = []
    for r in rows:
        v = r.get(key)
        if v is not None and str(v) != "":
            try:
                fv = float(v)
                if math.isfinite(fv):
                    out.append(fv)
            except (ValueError, TypeError):
                continue
    return out


def aggregate_condition_results(
    execution_rows: List[Dict[str, Any]],
    configured_repetitions: int = DEFAULT_REPETITIONS,
) -> List[Dict[str, Any]]:
    """
    Aggregates raw execution records across the independent repetitions for each
    (protocol, payload, concurrency) condition.
    Rules:
    1. Never merges raw request observations across runs; computes between-run statistics
       (Mean, SD, Min, Median, Max) from the independent repetition-level observations.
    2. Never treats failed or incomplete runs as 0.0; excludes non-PASSED runs from numeric
       aggregation and flags incomplete conditions explicitly.
    3. Does not calculate misleading percentiles from 3 repetition values; reports the mean/SD
       of within-run request-level P90/P95/P99 separately.
    """
    grouped: Dict[Tuple[str, str, int], List[Dict[str, Any]]] = defaultdict(list)
    for row in execution_rows:
        proto = str(row.get("protocol", "")).lower()
        payload = str(row.get("payload", "")).lower()
        try:
            conc = int(row.get("concurrency", 0))
        except (ValueError, TypeError):
            continue
        if proto and payload and conc > 0:
            grouped[(proto, payload, conc)].append(row)

    payload_rank = {"small": 0, "medium": 1, "large": 2}
    proto_rank = {"rest": 0, "grpc": 1}

    sorted_keys = sorted(
        grouped.keys(),
        key=lambda k: (payload_rank.get(k[1], 99), k[2], proto_rank.get(k[0], 99)),
    )

    aggregated_rows: List[Dict[str, Any]] = []

    for proto, payload, conc in sorted_keys:
        cond_rows = sorted(grouped[(proto, payload, conc)], key=lambda r: int(r.get("repetition", 1)))
        cond_id = f"{proto}_{payload}_vu{conc}"

        passed_rows = [
            r for r in cond_rows
            if r.get("status", "PASSED") == "PASSED" and float(r.get("success_rate") or 0.0) == 100.0
        ]
        failed_rows = [r for r in cond_rows if r not in passed_rows]

        n_completed = len(passed_rows)
        n_failed = len(failed_rows)
        if n_completed == configured_repetitions and n_failed == 0:
            cond_status = "VALID"
        elif n_completed > 0:
            cond_status = "INCOMPLETE_REPETITIONS"
        else:
            cond_status = "FAILED"

        by_rep = {int(r.get("repetition", i + 1)): r for i, r in enumerate(passed_rows)}

        lat_means = _extract_valid_floats(passed_rows, "mean_latency_ms")
        lat_medians = _extract_valid_floats(passed_rows, "median_latency_ms")
        lat_mins = _extract_valid_floats(passed_rows, "min_latency_ms")
        lat_maxs = _extract_valid_floats(passed_rows, "max_latency_ms")
        lat_p90s = _extract_valid_floats(passed_rows, "p90_latency_ms")
        lat_p95s = _extract_valid_floats(passed_rows, "p95_latency_ms")
        lat_p99s = _extract_valid_floats(passed_rows, "p99_latency_ms")

        thrus = _extract_valid_floats(passed_rows, "throughput_req_sec")
        succ_rates = _extract_valid_floats(passed_rows, "success_rate")
        req_targets = _extract_valid_floats(passed_rows, "requests_target")
        succ_reqs = _extract_valid_floats(passed_rows, "successful_requests")

        mat_vals = _extract_valid_floats(passed_rows, "mean_adapter_materialization_ms")
        if not mat_vals:
            mat_vals = _extract_valid_floats(passed_rows, "mean_deser_ms")
        queue_vals = _extract_valid_floats(passed_rows, "mean_queue_wait_ms")
        prep_vals = _extract_valid_floats(passed_rows, "mean_prep_ms")
        inf_vals = _extract_valid_floats(passed_rows, "mean_inf_ms")
        sched_tot_vals = _extract_valid_floats(passed_rows, "mean_scheduler_total_ms")
        handler_vals = _extract_valid_floats(passed_rows, "mean_handler_processing_ms")
        if not handler_vals:
            handler_vals = _extract_valid_floats(passed_rows, "mean_processing_ms")
        residual_vals = _extract_valid_floats(passed_rows, "mean_estimated_outside_handler_residual_ms")
        if not residual_vals:
            residual_vals = _extract_valid_floats(passed_rows, "mean_outside_handler_residual_ms")
        if not residual_vals:
            residual_vals = _extract_valid_floats(passed_rows, "mean_network_transit_ms")

        gw_avg_cpus = _extract_valid_floats(passed_rows, "gateway_avg_cpu_percent")
        gw_peak_cpus = _extract_valid_floats(passed_rows, "gateway_peak_cpu_percent")
        gw_avg_mems = _extract_valid_floats(passed_rows, "gateway_avg_mem_mib")
        gw_peak_mems = _extract_valid_floats(passed_rows, "gateway_peak_mem_mib")

        ai_avg_cpus = _extract_valid_floats(passed_rows, "ai_avg_cpu_percent")
        ai_peak_cpus = _extract_valid_floats(passed_rows, "ai_peak_cpu_percent")
        ai_avg_mems = _extract_valid_floats(passed_rows, "ai_avg_mem_mib")
        ai_peak_mems = _extract_valid_floats(passed_rows, "ai_peak_mem_mib")

        comb_avg_cpus = _extract_valid_floats(passed_rows, "combined_avg_cpu_percent")
        comb_peak_mems = _extract_valid_floats(passed_rows, "combined_peak_mem_mib")

        net_mbs = _extract_valid_floats(passed_rows, "network_mb")
        net_frames = _extract_valid_floats(passed_rows, "network_frames")
        sent_mbs = _extract_valid_floats(passed_rows, "data_sent_mb")
        recv_mbs = _extract_valid_floats(passed_rows, "data_received_mb")

        # Derive workload configuration
        iters_per_vu_vals = _extract_valid_floats(passed_rows, "iterations_per_vu")
        iters_per_vu = int(iters_per_vu_vals[0]) if iters_per_vu_vals else DEFAULT_ITERATIONS_PER_VU
        expected_per_rep = conc * iters_per_vu

        agg_row = {
            "condition_id": cond_id,
            "protocol": proto,
            "payload": payload,
            "payload_target_bytes": PAYLOAD_TARGET_BYTES.get(payload, 0),
            "concurrency": conc,
            "vus": conc,
            "iterations_per_vu": iters_per_vu,
            "workload_executor": WORKLOAD_EXECUTOR,
            "workload_version": WORKLOAD_VERSION,
            "repetitions_configured": configured_repetitions,
            "repetitions_completed": n_completed,
            "repetitions_failed": n_failed,
            "condition_status": cond_status,
            "expected_iterations_per_rep": expected_per_rep,
            "expected_requests_per_rep": expected_per_rep,
            "requests_per_rep_target": int(req_targets[0]) if req_targets else expected_per_rep,
            "total_expected_requests_across_reps": n_completed * expected_per_rep,
            "total_successful_requests_across_reps": int(sum(succ_reqs)) if succ_reqs else 0,
            "success_rate_mean_pct": _safe_mean(succ_rates),
            # Three independent repetition observations of run-level mean latency
            "rep1_mean_latency_ms": _safe_mean([by_rep[1]["mean_latency_ms"]]) if 1 in by_rep else None,
            "rep2_mean_latency_ms": _safe_mean([by_rep[2]["mean_latency_ms"]]) if 2 in by_rep else None,
            "rep3_mean_latency_ms": _safe_mean([by_rep[3]["mean_latency_ms"]]) if 3 in by_rep else None,
            # Between-run response time summary across independent repetitions
            "mean_latency_ms": _safe_mean(lat_means),
            "sd_latency_ms": _safe_stdev(lat_means),
            "min_run_mean_latency_ms": _safe_min(lat_means),
            "median_run_mean_latency_ms": _safe_median(lat_means),
            "max_run_mean_latency_ms": _safe_max(lat_means),
            "min_latency_ms": _safe_min(lat_means),
            "median_latency_ms": _safe_median(lat_means),
            "max_latency_ms": _safe_max(lat_means),
            # Within-run request-level latency distribution summaries across repetitions
            "within_run_median_latency_mean_ms": _safe_mean(lat_medians),
            "within_run_min_latency_min_ms": _safe_min(lat_mins),
            "within_run_max_latency_max_ms": _safe_max(lat_maxs),
            "within_run_p90_latency_mean_ms": _safe_mean(lat_p90s),
            "within_run_p90_latency_sd_ms": _safe_stdev(lat_p90s),
            "within_run_p95_latency_mean_ms": _safe_mean(lat_p95s),
            "within_run_p95_latency_sd_ms": _safe_stdev(lat_p95s),
            "within_run_p99_latency_mean_ms": _safe_mean(lat_p99s),
            "within_run_p99_latency_sd_ms": _safe_stdev(lat_p99s),
            # Three independent repetition observations of throughput
            "rep1_throughput_req_sec": _safe_mean([by_rep[1]["throughput_req_sec"]]) if 1 in by_rep else None,
            "rep2_throughput_req_sec": _safe_mean([by_rep[2]["throughput_req_sec"]]) if 2 in by_rep else None,
            "rep3_throughput_req_sec": _safe_mean([by_rep[3]["throughput_req_sec"]]) if 3 in by_rep else None,
            "throughput_req_sec": _safe_mean(thrus),
            "sd_throughput_req_sec": _safe_stdev(thrus),
            "min_throughput_req_sec": _safe_min(thrus),
            "median_throughput_req_sec": _safe_median(thrus),
            "max_throughput_req_sec": _safe_max(thrus),
            # Server timing breakdowns (mean, SD, min, median, max across repetitions)
            "mean_adapter_materialization_ms": _safe_mean(mat_vals),
            "sd_adapter_materialization_ms": _safe_stdev(mat_vals),
            "mean_deser_ms": _safe_mean(mat_vals),
            "mean_queue_wait_ms": _safe_mean(queue_vals),
            "sd_queue_wait_ms": _safe_stdev(queue_vals),
            "mean_prep_ms": _safe_mean(prep_vals),
            "sd_prep_ms": _safe_stdev(prep_vals),
            "mean_inf_ms": _safe_mean(inf_vals),
            "sd_inf_ms": _safe_stdev(inf_vals),
            "mean_scheduler_total_ms": _safe_mean(sched_tot_vals),
            "sd_scheduler_total_ms": _safe_stdev(sched_tot_vals),
            "mean_handler_processing_ms": _safe_mean(handler_vals),
            "sd_handler_processing_ms": _safe_stdev(handler_vals),
            "min_handler_processing_ms": _safe_min(handler_vals),
            "median_handler_processing_ms": _safe_median(handler_vals),
            "max_handler_processing_ms": _safe_max(handler_vals),
            "mean_processing_ms": _safe_mean(handler_vals),
            "mean_estimated_outside_handler_residual_ms": _safe_mean(residual_vals),
            "sd_estimated_outside_handler_residual_ms": _safe_stdev(residual_vals),
            "min_estimated_outside_handler_residual_ms": _safe_min(residual_vals),
            "median_estimated_outside_handler_residual_ms": _safe_median(residual_vals),
            "max_estimated_outside_handler_residual_ms": _safe_max(residual_vals),
            "mean_outside_handler_residual_ms": _safe_mean(residual_vals),
            "sd_outside_handler_residual_ms": _safe_stdev(residual_vals),
            # Container resource summaries (Gateway and AI Service separated)
            "gateway_avg_cpu_percent": _safe_mean(gw_avg_cpus),
            "gateway_avg_cpu_sd_percent": _safe_stdev(gw_avg_cpus),
            "gateway_peak_cpu_percent": _safe_mean(gw_peak_cpus),
            "gateway_peak_cpu_sd_percent": _safe_stdev(gw_peak_cpus),
            "gateway_peak_cpu_min_percent": _safe_min(gw_peak_cpus),
            "gateway_peak_cpu_median_percent": _safe_median(gw_peak_cpus),
            "gateway_peak_cpu_max_percent": _safe_max(gw_peak_cpus),
            "gateway_avg_mem_mib": _safe_mean(gw_avg_mems),
            "gateway_peak_mem_mib": _safe_mean(gw_peak_mems),
            "gateway_peak_mem_sd_mib": _safe_stdev(gw_peak_mems),
            "gateway_peak_mem_min_mib": _safe_min(gw_peak_mems),
            "gateway_peak_mem_median_mib": _safe_median(gw_peak_mems),
            "gateway_peak_mem_max_mib": _safe_max(gw_peak_mems),
            "ai_avg_cpu_percent": _safe_mean(ai_avg_cpus),
            "ai_avg_cpu_sd_percent": _safe_stdev(ai_avg_cpus),
            "ai_peak_cpu_percent": _safe_mean(ai_peak_cpus),
            "ai_peak_cpu_sd_percent": _safe_stdev(ai_peak_cpus),
            "ai_peak_cpu_min_percent": _safe_min(ai_peak_cpus),
            "ai_peak_cpu_median_percent": _safe_median(ai_peak_cpus),
            "ai_peak_cpu_max_percent": _safe_max(ai_peak_cpus),
            "ai_avg_mem_mib": _safe_mean(ai_avg_mems),
            "ai_peak_mem_mib": _safe_mean(ai_peak_mems),
            "ai_peak_mem_sd_mib": _safe_stdev(ai_peak_mems),
            "ai_peak_mem_min_mib": _safe_min(ai_peak_mems),
            "ai_peak_mem_median_mib": _safe_median(ai_peak_mems),
            "ai_peak_mem_max_mib": _safe_max(ai_peak_mems),
            "combined_avg_cpu_percent": _safe_mean(comb_avg_cpus),
            "combined_peak_mem_mib": _safe_mean(comb_peak_mems),
            # Network traffic summaries across repetitions
            "data_sent_mb": _safe_mean(sent_mbs),
            "data_received_mb": _safe_mean(recv_mbs),
            "network_mb": _safe_mean(net_mbs),
            "sd_network_mb": _safe_stdev(net_mbs),
            "min_network_mb": _safe_min(net_mbs),
            "median_network_mb": _safe_median(net_mbs),
            "max_network_mb": _safe_max(net_mbs),
            "network_frames": _safe_mean(net_frames),
        }
        aggregated_rows.append(agg_row)

    return aggregated_rows


def generate_k6_charts_and_report(
    summary_csv: Path,
    charts_dir: Path,
    processed_dir: Path,
    aggregated_csv: Optional[Path] = None,
):
    """Generates visual comparison charts and Chapter 4 markdown report isolated within the run directory."""
    target_csv = aggregated_csv if (aggregated_csv and aggregated_csv.exists()) else summary_csv
    if not target_csv.exists():
        return
    try:
        df = pd.read_csv(target_csv)
    except Exception:
        return
    if df.empty:
        return

    raw_df = None
    if summary_csv.exists() and summary_csv != target_csv:
        try:
            raw_df = pd.read_csv(summary_csv)
        except Exception:
            raw_df = None

    numeric_cols = [
        "concurrency",
        "vus",
        "iterations_per_vu",
        "repetitions_completed",
        "repetitions_configured",
        "mean_latency_ms",
        "sd_latency_ms",
        "throughput_req_sec",
        "sd_throughput_req_sec",
        "mean_processing_ms",
        "mean_handler_processing_ms",
        "sd_handler_processing_ms",
        "mean_estimated_outside_handler_residual_ms",
        "sd_estimated_outside_handler_residual_ms",
        "mean_network_transit_ms",
        "mean_outside_handler_residual_ms",
        "sd_outside_handler_residual_ms",
        "gateway_peak_cpu_percent",
        "gateway_peak_cpu_sd_percent",
        "ai_peak_cpu_percent",
        "ai_peak_cpu_sd_percent",
        "gateway_peak_mem_mib",
        "gateway_peak_mem_sd_mib",
        "ai_peak_mem_mib",
        "ai_peak_mem_sd_mib",
        "data_sent_mb",
        "network_mb",
        "sd_network_mb",
    ]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    # Order dataframe deterministically by payload then concurrency
    payload_order = [p for p in ["small", "medium", "large"] if p in df["payload"].unique()]
    df["payload"] = pd.Categorical(df["payload"], categories=payload_order, ordered=True)
    conc_order = sorted(df["concurrency"].dropna().unique())
    df["concurrency"] = pd.Categorical(df["concurrency"], categories=conc_order, ordered=True)
    df = df.sort_values(["payload", "concurrency"])

    charts_dir.mkdir(parents=True, exist_ok=True)
    processed_dir.mkdir(parents=True, exist_ok=True)

    plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")
    plt.rcParams["font.sans-serif"] = "DejaVu Sans"

    def _chart_title_suffix(sub_df: pd.DataFrame) -> str:
        if "repetitions_completed" in sub_df.columns:
            valid_reps = sub_df["repetitions_completed"].dropna()
            if not valid_reps.empty:
                min_r = int(valid_reps.min())
                max_r = int(valid_reps.max())
                if min_r < 3:
                    return f" (Incomplete Repetitions: N={min_r}-{max_r}, ±1 SD)"
                return f" (N={max_r} Repetitions, Error Bars: ±1 SD)"
        return " (Error Bars: ±1 SD)"

    # 1. Latency / Response Time Chart
    try:
        lat_df = df[df["mean_latency_ms"].notna() & (df["mean_latency_ms"] > 0)].copy()
        if not lat_df.empty:
            fig, ax = plt.subplots(figsize=(10, 6))
            pivot_lat = lat_df.pivot_table(
                index=["payload", "concurrency"], columns="protocol", values="mean_latency_ms", sort=False
            )
            pivot_sd = (
                lat_df.pivot_table(
                    index=["payload", "concurrency"], columns="protocol", values="sd_latency_ms", sort=False
                )
                if "sd_latency_ms" in lat_df.columns
                else None
            )
            pivot_lat.plot(
                kind="bar",
                yerr=pivot_sd,
                capsize=4,
                ax=ax,
                color=["#10B981", "#3B82F6"],
                edgecolor="black",
                width=0.7,
            )
            ax.set_title(
                f"k6 Mean Response Time Comparison: REST vs gRPC{_chart_title_suffix(lat_df)}",
                fontsize=13,
                pad=15,
                fontweight="bold",
            )
            ax.set_xlabel("(Payload, Concurrency)", fontsize=11, fontweight="bold")
            ax.set_ylabel("Mean Response Time (ms)", fontsize=11, fontweight="bold")
            plt.xticks(rotation=45, ha="right")
            plt.tight_layout()
            plt.savefig(charts_dir / "k6_response_time_comparison.png", dpi=300)
            plt.close()
    except Exception as e:
        print(f"Failed to generate k6 latency chart: {e}")

    # 2. Throughput Chart
    try:
        thru_df = df[df["throughput_req_sec"].notna() & (df["throughput_req_sec"] > 0)].copy()
        if not thru_df.empty:
            fig, ax = plt.subplots(figsize=(10, 6))
            pivot_thru = thru_df.pivot_table(
                index=["payload", "concurrency"], columns="protocol", values="throughput_req_sec", sort=False
            )
            pivot_thru_sd = (
                thru_df.pivot_table(
                    index=["payload", "concurrency"], columns="protocol", values="sd_throughput_req_sec", sort=False
                )
                if "sd_throughput_req_sec" in thru_df.columns
                else None
            )
            pivot_thru.plot(
                kind="bar",
                yerr=pivot_thru_sd,
                capsize=4,
                ax=ax,
                color=["#10B981", "#3B82F6"],
                edgecolor="black",
                width=0.7,
            )
            ax.set_title(
                f"k6 Throughput Comparison: REST vs gRPC{_chart_title_suffix(thru_df)}",
                fontsize=13,
                pad=15,
                fontweight="bold",
            )
            ax.set_xlabel("(Payload, Concurrency)", fontsize=11, fontweight="bold")
            ax.set_ylabel("Throughput (Requests/sec)", fontsize=11, fontweight="bold")
            plt.xticks(rotation=45, ha="right")
            plt.tight_layout()
            plt.savefig(charts_dir / "k6_throughput_comparison.png", dpi=300)
            plt.close()
    except Exception as e:
        print(f"Failed to generate k6 throughput chart: {e}")

    # 3A. TShark Network Capture Traffic Chart
    if "network_mb" in df.columns:
        net_df = df[df["network_mb"].notna() & (df["network_mb"] > 0)].copy()
        if not net_df.empty:
            try:
                fig, ax = plt.subplots(figsize=(10, 6))
                pivot_data = net_df.pivot_table(
                    index=["payload", "concurrency"], columns="protocol", values="network_mb", sort=False
                )
                pivot_net_sd = (
                    net_df.pivot_table(
                        index=["payload", "concurrency"], columns="protocol", values="sd_network_mb", sort=False
                    )
                    if ("sd_network_mb" in net_df.columns and net_df["sd_network_mb"].dropna().sum() > 0)
                    else None
                )
                pivot_data.plot(
                    kind="bar",
                    yerr=pivot_net_sd,
                    capsize=4,
                    ax=ax,
                    color=["#10B981", "#3B82F6"],
                    edgecolor="black",
                    width=0.7,
                )
                ax.set_title(
                    f"Network Packet Capture Volume (TShark): REST vs gRPC (MiB){_chart_title_suffix(net_df)}",
                    fontsize=13,
                    pad=15,
                    fontweight="bold",
                )
                ax.set_xlabel("(Payload, Concurrency)", fontsize=11, fontweight="bold")
                ax.set_ylabel("Captured Network Traffic (MiB)", fontsize=11, fontweight="bold")
                plt.xticks(rotation=45, ha="right")
                plt.tight_layout()
                plt.savefig(charts_dir / "k6_network_capture_traffic_comparison.png", dpi=300)
                plt.savefig(charts_dir / "network_capture_traffic_comparison.png", dpi=300)
                plt.close()
            except Exception as e:
                print(f"Failed to generate network capture chart: {e}")
        else:
            print("[Chart Info] Skipping network capture traffic chart: 'network_mb' has no valid non-zero values.")
    else:
        print("[Chart Info] Skipping network capture traffic chart: 'network_mb' column not found.")

    # 3B. k6 Client Data Sent Chart
    if "data_sent_mb" in df.columns:
        sent_df = df[df["data_sent_mb"].notna() & (df["data_sent_mb"] > 0)].copy()
        if not sent_df.empty:
            try:
                fig, ax = plt.subplots(figsize=(10, 6))
                pivot_sent = sent_df.pivot_table(
                    index=["payload", "concurrency"], columns="protocol", values="data_sent_mb", sort=False
                )
                pivot_sent_sd = (
                    sent_df.pivot_table(
                        index=["payload", "concurrency"], columns="protocol", values="sd_data_sent_mb", sort=False
                    )
                    if ("sd_data_sent_mb" in sent_df.columns and sent_df["sd_data_sent_mb"].dropna().sum() > 0)
                    else None
                )
                pivot_sent.plot(
                    kind="bar",
                    yerr=pivot_sent_sd,
                    capsize=4,
                    ax=ax,
                    color=["#10B981", "#3B82F6"],
                    edgecolor="black",
                    width=0.7,
                )
                ax.set_title(
                    f"Client Data Sent Volume (k6 HTTP/gRPC): REST vs gRPC (MiB){_chart_title_suffix(sent_df)}",
                    fontsize=13,
                    pad=15,
                    fontweight="bold",
                )
                ax.set_xlabel("(Payload, Concurrency)", fontsize=11, fontweight="bold")
                ax.set_ylabel("Client Data Sent (MiB)", fontsize=11, fontweight="bold")
                plt.xticks(rotation=45, ha="right")
                plt.tight_layout()
                plt.savefig(charts_dir / "k6_client_data_sent_comparison.png", dpi=300)
                plt.close()
            except Exception as e:
                print(f"Failed to generate k6 client data sent chart: {e}")
        else:
            print("[Chart Info] Skipping k6 client data sent chart: 'data_sent_mb' has no valid non-zero values.")
    else:
        print("[Chart Info] Skipping k6 client data sent chart: 'data_sent_mb' column not found.")

    # 4. Latency Decomposition / Time Breakdown
    proc_col = "mean_handler_processing_ms" if "mean_handler_processing_ms" in df.columns else "mean_processing_ms"
    proc_sd = "sd_handler_processing_ms" if "sd_handler_processing_ms" in df.columns else None
    res_col = (
        "mean_estimated_outside_handler_residual_ms"
        if "mean_estimated_outside_handler_residual_ms" in df.columns
        else (
            "mean_outside_handler_residual_ms"
            if "mean_outside_handler_residual_ms" in df.columns
            else "mean_network_transit_ms"
        )
    )
    res_sd = (
        "sd_estimated_outside_handler_residual_ms"
        if "sd_estimated_outside_handler_residual_ms" in df.columns
        else (
            "sd_outside_handler_residual_ms"
            if "sd_outside_handler_residual_ms" in df.columns
            else None
        )
    )
    if proc_col in df.columns and res_col in df.columns:
        try:
            tb_df = df[df[proc_col].notna() & df[res_col].notna()].copy()
            if not tb_df.empty:
                fig, (ax_proc, ax_net) = plt.subplots(1, 2, figsize=(14, 5))
                piv_proc = tb_df.pivot_table(
                    index=["payload", "concurrency"], columns="protocol", values=proc_col, sort=False
                )
                piv_proc_sd = (
                    tb_df.pivot_table(
                        index=["payload", "concurrency"], columns="protocol", values=proc_sd, sort=False
                    )
                    if (proc_sd and proc_sd in tb_df.columns)
                    else None
                )
                if not piv_proc.empty:
                    piv_proc.plot(
                        kind="bar",
                        yerr=piv_proc_sd,
                        capsize=4,
                        ax=ax_proc,
                        color=["#10B981", "#3B82F6"],
                        edgecolor="black",
                        width=0.7,
                    )
                    ax_proc.set_title("Handler Processing Time (ms): REST vs gRPC", fontsize=12, fontweight="bold")
                    ax_proc.set_xlabel("(Payload, Concurrency)", fontsize=10)
                    ax_proc.set_ylabel("Handler Processing Time (ms)", fontsize=10)
                    ax_proc.tick_params(axis="x", rotation=45)

                piv_net = tb_df.pivot_table(
                    index=["payload", "concurrency"], columns="protocol", values=res_col, sort=False
                )
                piv_net_sd = (
                    tb_df.pivot_table(
                        index=["payload", "concurrency"], columns="protocol", values=res_sd, sort=False
                    )
                    if (res_sd and res_sd in tb_df.columns)
                    else None
                )
                if not piv_net.empty:
                    piv_net.plot(
                        kind="bar",
                        yerr=piv_net_sd,
                        capsize=4,
                        ax=ax_net,
                        color=["#10B981", "#3B82F6"],
                        edgecolor="black",
                        width=0.7,
                    )
                    ax_net.set_title("Estimated Outside-Handler Residual (ms)", fontsize=12, fontweight="bold")
                    ax_net.set_xlabel("(Payload, Concurrency)", fontsize=10)
                    ax_net.set_ylabel("Outside-Handler Residual (ms)", fontsize=10)
                    ax_net.tick_params(axis="x", rotation=45)

                plt.tight_layout()
                plt.savefig(charts_dir / "k6_time_breakdown_comparison.png", dpi=300)
                plt.close()
        except Exception as e:
            print(f"Failed to generate time breakdown chart: {e}")

    # 5. Separated CPU Utilization (Sampled Peak)
    if "gateway_peak_cpu_percent" in df.columns or "ai_peak_cpu_percent" in df.columns:
        try:
            fig, (ax_gw, ax_ai) = plt.subplots(1, 2, figsize=(14, 5))
            if "gateway_peak_cpu_percent" in df.columns:
                gw_cpu_df = df[df["gateway_peak_cpu_percent"].notna()].copy()
                if not gw_cpu_df.empty:
                    pivot_gw_cpu = gw_cpu_df.pivot_table(
                        index=["payload", "concurrency"], columns="protocol", values="gateway_peak_cpu_percent", sort=False
                    )
                    pivot_gw_sd = (
                        gw_cpu_df.pivot_table(
                            index=["payload", "concurrency"],
                            columns="protocol",
                            values="gateway_peak_cpu_sd_percent",
                            sort=False,
                        )
                        if "gateway_peak_cpu_sd_percent" in gw_cpu_df.columns
                        else None
                    )
                    pivot_gw_cpu.plot(
                        kind="bar",
                        yerr=pivot_gw_sd,
                        capsize=4,
                        ax=ax_gw,
                        color=["#10B981", "#3B82F6"],
                        edgecolor="black",
                        width=0.7,
                    )
                    ax_gw.set_title("Gateway Sampled Peak CPU Utilization (%)", fontsize=12, fontweight="bold")
                    ax_gw.set_xlabel("(Payload, Concurrency)", fontsize=10)
                    ax_gw.set_ylabel("Gateway Sampled Peak CPU %", fontsize=10)
                    ax_gw.tick_params(axis="x", rotation=45)

            if "ai_peak_cpu_percent" in df.columns:
                ai_cpu_df = df[df["ai_peak_cpu_percent"].notna()].copy()
                if not ai_cpu_df.empty:
                    pivot_ai_cpu = ai_cpu_df.pivot_table(
                        index=["payload", "concurrency"], columns="protocol", values="ai_peak_cpu_percent", sort=False
                    )
                    pivot_ai_sd = (
                        ai_cpu_df.pivot_table(
                            index=["payload", "concurrency"],
                            columns="protocol",
                            values="ai_peak_cpu_sd_percent",
                            sort=False,
                        )
                        if "ai_peak_cpu_sd_percent" in ai_cpu_df.columns
                        else None
                    )
                    pivot_ai_cpu.plot(
                        kind="bar",
                        yerr=pivot_ai_sd,
                        capsize=4,
                        ax=ax_ai,
                        color=["#10B981", "#3B82F6"],
                        edgecolor="black",
                        width=0.7,
                    )
                    ax_ai.set_title("AI Service Sampled Peak CPU Utilization (%)", fontsize=12, fontweight="bold")
                    ax_ai.set_xlabel("(Payload, Concurrency)", fontsize=10)
                    ax_ai.set_ylabel("AI Service Sampled Peak CPU %", fontsize=10)
                    ax_ai.tick_params(axis="x", rotation=45)

            plt.tight_layout()
            plt.savefig(charts_dir / "k6_separated_cpu_comparison.png", dpi=300)
            plt.close()
        except Exception as e:
            print(f"Failed to generate separated CPU chart: {e}")

    # 6. Separated Memory Usage (Sampled Peak)
    if "gateway_peak_mem_mib" in df.columns or "ai_peak_mem_mib" in df.columns:
        try:
            fig, (ax_gw_m, ax_ai_m) = plt.subplots(1, 2, figsize=(14, 5))
            if "gateway_peak_mem_mib" in df.columns:
                gw_mem_df = df[df["gateway_peak_mem_mib"].notna()].copy()
                if not gw_mem_df.empty:
                    pivot_gw_mem = gw_mem_df.pivot_table(
                        index=["payload", "concurrency"], columns="protocol", values="gateway_peak_mem_mib", sort=False
                    )
                    pivot_gw_m_sd = (
                        gw_mem_df.pivot_table(
                            index=["payload", "concurrency"],
                            columns="protocol",
                            values="gateway_peak_mem_sd_mib",
                            sort=False,
                        )
                        if "gateway_peak_mem_sd_mib" in gw_mem_df.columns
                        else None
                    )
                    pivot_gw_mem.plot(
                        kind="bar",
                        yerr=pivot_gw_m_sd,
                        capsize=4,
                        ax=ax_gw_m,
                        color=["#10B981", "#3B82F6"],
                        edgecolor="black",
                        width=0.7,
                    )
                    ax_gw_m.set_title("Gateway Sampled Peak Memory Usage (MiB)", fontsize=12, fontweight="bold")
                    ax_gw_m.set_xlabel("(Payload, Concurrency)", fontsize=10)
                    ax_gw_m.set_ylabel("Gateway Sampled Peak Memory (MiB)", fontsize=10)
                    ax_gw_m.tick_params(axis="x", rotation=45)

            if "ai_peak_mem_mib" in df.columns:
                ai_mem_df = df[df["ai_peak_mem_mib"].notna()].copy()
                if not ai_mem_df.empty:
                    pivot_ai_mem = ai_mem_df.pivot_table(
                        index=["payload", "concurrency"], columns="protocol", values="ai_peak_mem_mib", sort=False
                    )
                    pivot_ai_m_sd = (
                        ai_mem_df.pivot_table(
                            index=["payload", "concurrency"],
                            columns="protocol",
                            values="ai_peak_mem_sd_mib",
                            sort=False,
                        )
                        if "ai_peak_mem_sd_mib" in ai_mem_df.columns
                        else None
                    )
                    pivot_ai_mem.plot(
                        kind="bar",
                        yerr=pivot_ai_m_sd,
                        capsize=4,
                        ax=ax_ai_m,
                        color=["#10B981", "#3B82F6"],
                        edgecolor="black",
                        width=0.7,
                    )
                    ax_ai_m.set_title("AI Service Sampled Peak Memory Usage (MiB)", fontsize=12, fontweight="bold")
                    ax_ai_m.set_xlabel("(Payload, Concurrency)", fontsize=10)
                    ax_ai_m.set_ylabel("AI Service Sampled Peak Memory (MiB)", fontsize=10)
                    ax_ai_m.tick_params(axis="x", rotation=45)

            plt.tight_layout()
            plt.savefig(charts_dir / "k6_separated_memory_comparison.png", dpi=300)
            plt.close()
        except Exception as e:
            print(f"Failed to generate separated memory chart: {e}")

    # 7. Markdown Report for Chapter 4
    report_file = processed_dir / "k6_final_benchmark_report.md"
    with open(report_file, mode="w", encoding="utf-8") as f:
        f.write("# Full Experimental Benchmark Report — Grafana k6\n\n")
        f.write("## 1. Methodological Overview\n")
        f.write(
            "This report presents empirical measurements comparing **REST (HTTP/1.1 multipart/form-data)** against "
            "**gRPC (HTTP/2 + Protocol Buffers)** in a Go Gateway and Python AI Service architecture.\n\n"
            "- **Workload Model**: Fixed-iteration `per-vu-iterations` benchmark per repetition "
            "(10 iterations per VU: VU 5 = 50, VU 10 = 100, VU 20 = 200 requests).\n"
            "- **Aggregation Principle**: Condition-level statistics (Mean, SD, Min, Median, Max) are aggregated across "
            "independent repetitions. Within-run request-level percentiles (`P90`, `P95`, `P99`) are reported separately "
            "from between-run repetition variation.\n"
            "- **Residual Definition**: `mean_estimated_outside_handler_residual_ms = mean_latency_ms - mean_handler_processing_ms` "
            "is an estimated outside-handler residual (encompassing framework wire serialization/deserialization, "
            "socket I/O, Gateway forwarding, and network transit), not pure network latency.\n"
            "- **Resource Sampling & Synchronized Memory Peak**: Container CPU and memory utilization are sampled periodically at 1.0s intervals via Docker stats. "
            "Reported peaks represent discrete Sampled Peaks across observations. Combined peak memory is calculated as the maximum of synchronous per-timestamp paired sums (gateway + ai-service) across observations, not the algebraic sum of independent peaks.\n"
            "- **Network Volume Units**: Network traffic metrics (`network_mb` from TShark wire capture and `data_sent_mb` from k6 client transmission) are calculated in binary Mebibytes (MiB, 1024^2 bytes).\n\n"
        )
        f.write("## 2. Condition-Level Aggregated Summary Table\n\n")
        headers = list(df.columns)
        f.write("| " + " | ".join(headers) + " |\n")
        f.write("| " + " | ".join(["---"] * len(headers)) + " |\n")
        for _, row in df.iterrows():
            f.write("| " + " | ".join("" if pd.isna(val) else str(val) for val in row.values) + " |\n")

        if raw_df is not None and not raw_df.empty:
            f.write("\n\n## 3. Individual Execution Records (All Repetitions)\n\n")
            r_headers = list(raw_df.columns)
            f.write("| " + " | ".join(r_headers) + " |\n")
            f.write("| " + " | ".join(["---"] * len(r_headers)) + " |\n")
            for _, row in raw_df.iterrows():
                f.write("| " + " | ".join("" if pd.isna(val) else str(val) for val in row.values) + " |\n")

        f.write("\n\n## 4. Visual Charts\n")
        f.write("- **Response Time**: `charts/k6_response_time_comparison.png`\n")
        f.write("- **Throughput**: `charts/k6_throughput_comparison.png`\n")
        f.write("- **Time Breakdown**: `charts/k6_time_breakdown_comparison.png`\n")
        f.write("- **Separated CPU (Sampled Peak)**: `charts/k6_separated_cpu_comparison.png`\n")
        f.write("- **Separated Memory (Sampled Peak)**: `charts/k6_separated_memory_comparison.png`\n")
        f.write("- **Network Packet Capture (TShark, MiB)**: `charts/k6_network_capture_traffic_comparison.png`\n")
        f.write("- **Client Data Sent (k6, MiB)**: `charts/k6_client_data_sent_comparison.png`\n")


def _archive_previous_logs(cond_log_dir: Path):
    """If condition log files exist from a prior attempt, move them to attempt_<N>/ subdirectory."""
    existing_files = [f for f in cond_log_dir.iterdir() if f.is_file()]
    if not existing_files:
        return

    existing_attempts = [
        d for d in cond_log_dir.iterdir() if d.is_dir() and d.name.startswith("attempt_")
    ]
    next_idx = len(existing_attempts) + 1
    archive_dir = cond_log_dir / f"attempt_{next_idx}"
    archive_dir.mkdir(parents=True, exist_ok=True)

    for f in existing_files:
        try:
            shutil.move(str(f), str(archive_dir / f.name))
        except Exception:
            pass


def _is_flag_ready(fl: Path) -> bool:
    try:
        return fl.is_file() and fl.stat().st_size > 0
    except OSError:
        return False


def _wait_for_ready_flags(flags: List[Path], timeout_sec: float = 10.0) -> Tuple[bool, Dict[str, bool], List[str]]:
    """
    Waits for all specified readiness flag files to exist and be non-empty within timeout_sec.
    Returns: (all_ready: bool, status_dict: Dict[str, bool], missing_flag_names: List[str])
    """
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if all(_is_flag_ready(fl) for fl in flags):
            return True, {fl.name: True for fl in flags}, []
        time.sleep(0.1)

    status_map = {}
    missing = []
    for fl in flags:
        ok = _is_flag_ready(fl)
        status_map[fl.name] = ok
        if not ok:
            missing.append(fl.name)
    return False, status_map, missing


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Execute Grafana k6 Full Benchmark Matrix (54 Independent Executions) with Run Isolation."
    )
    parser.add_argument(
        "--iterations-per-vu",
        type=int,
        default=DEFAULT_ITERATIONS_PER_VU,
        help=f"Target iterations per Virtual User (default: {DEFAULT_ITERATIONS_PER_VU})",
    )
    parser.add_argument(
        "--requests",
        type=int,
        default=None,
        help="Legacy alias for --iterations-per-vu (deprecated)",
    )
    parser.add_argument("--cooldown", type=int, default=30, help="Cooldown pause in seconds (default: 30)")
    parser.add_argument(
        "--repetitions",
        type=int,
        default=DEFAULT_REPETITIONS,
        help=f"Independent repetitions per condition (default: {DEFAULT_REPETITIONS})",
    )
    parser.add_argument(
        "--execution-order",
        choices=ORDER_STRATEGIES,
        default="interleaved",
        help="Condition execution ordering strategy (default: interleaved)",
    )
    parser.add_argument(
        "--order-seed",
        type=int,
        default=DEFAULT_ORDER_SEED,
        help=f"Random seed for reproducible execution order (default: {DEFAULT_ORDER_SEED})",
    )
    parser.add_argument("--protocols", nargs="+", default=PROTOCOLS, help="Protocols to test")
    parser.add_argument("--payloads", nargs="+", default=PAYLOADS, help="Payloads to test")
    parser.add_argument("--concurrencies", nargs="+", type=int, default=CONCURRENCIES, help="Concurrencies to test")
    parser.add_argument("--k6-bin", default="k6", help="Path to k6 binary (default: k6)")
    parser.add_argument("--resume", action="store_true", help="Skip executions already validated in selected run directory")
    parser.add_argument(
        "--max-executions",
        "--exit-when-iteration",
        dest="max_executions",
        type=int,
        default=None,
        help="Maximum number of executions to run in this session before exiting cleanly (e.g., 18)",
    )
    parser.add_argument("--output-dir", default="", help="Custom output directory (must not be a historical result directory)")
    parser.add_argument("--run-id", default="", help="Custom run identifier for results/runs/<run_id>")
    return parser


def main():
    parser = build_argument_parser()
    args = parser.parse_args()

    iterations_per_vu = args.iterations_per_vu
    if args.requests is not None:
        iterations_per_vu = args.requests

    # 1. Resolve and initialize isolated run directory
    run_id, run_dir, run_paths = resolve_run_paths(
        project_root,
        output_dir_arg=args.output_dir if args.output_dir else None,
        run_id_arg=args.run_id if args.run_id else None,
        resume=args.resume,
    )

    logger = RunLogger(run_paths["run_log"])
    start_time_iso = datetime.now(timezone.utc).astimezone().isoformat()

    logger.log("=" * 80)
    logger.log(f"BENCHMARK RUN INITIALIZED: {run_id}")
    logger.log(f"Output Directory: {run_dir}")
    logger.log("=" * 80)

    # 2. Resolve k6 binary path
    k6_executable = find_k6_bin(args.k6_bin)
    if not shutil.which(k6_executable) and not Path(k6_executable).exists():
        logger.log(
            f"ERROR: k6 binary '{args.k6_bin}' not found! Install Grafana k6 or specify via --k6-bin.",
            level="ERROR",
        )
        logger.close()
        sys.exit(1)
    args.k6_bin = k6_executable
    logger.log(f"Grafana k6 binary: {k6_executable}")

    # 3. Build deterministic execution schedule
    schedule = build_execution_schedule(
        protocols=args.protocols,
        payloads=args.payloads,
        concurrencies=args.concurrencies,
        repetitions=args.repetitions,
        order_strategy=args.execution_order,
        order_seed=args.order_seed,
    )

    with open(run_paths["execution_order_json"], "w", encoding="utf-8") as f:
        json.dump(
            {
                "run_id": run_id,
                "order_strategy": args.execution_order,
                "order_seed": args.order_seed,
                "repetitions": args.repetitions,
                "total_executions": len(schedule),
                "execution_order": schedule,
            },
            f,
            indent=2,
        )

    # 4. Environment & Metadata Collection
    git_info = get_git_info(project_root)
    manifest_info = compute_manifest_checksums(project_root)
    docker_ver = get_cmd_version(["docker", "--version"], try_wsl_fallback=True)
    compose_ver = get_cmd_version(["docker", "compose", "version"], try_wsl_fallback=True)

    metadata = {
        "run_id": run_id,
        "run_dir": str(run_dir),
        "start_time": start_time_iso,
        "end_time": None,
        "status": "IN_PROGRESS",
        "cli_args": vars(args),
        "git": git_info,
        "config": {
            "protocols": args.protocols,
            "payloads": args.payloads,
            "concurrencies": args.concurrencies,
            "repetitions": args.repetitions,
            "total_conditions": len(args.protocols) * len(args.payloads) * len(args.concurrencies),
            "total_executions": len(schedule),
            "execution_order_strategy": args.execution_order,
            "order_seed": args.order_seed,
            "workload_executor": WORKLOAD_EXECUTOR,
            "workload_version": WORKLOAD_VERSION,
            "iterations_per_vu": iterations_per_vu,
            "requests": iterations_per_vu,
            "cooldown": args.cooldown,
            "max_executions": args.max_executions,
            "warmup_iterations": 1,
            "resource_sampling_interval_sec": 1.0,
        },
        "environment": {
            "python_version": sys.version,
            "k6_version": get_cmd_version([k6_executable, "version"]),
            "docker_version": docker_ver,
            "docker_compose_version": compose_ver,
            "platform": sys.platform,
            "resource_pool_scope": "wsl2_shared_vm",
            "container_resource_limits_configured": False,
            **get_docker_host_resources(),
            "scheduler_workers": 1,
            "queue_capacity": 100,
            "grpc_max_workers": 50,
            "ai_model": "microsoft/resnet-50",
            "device": "cpu",
        },
        "manifests": manifest_info,
        "execution_order": [item["execution_id"] for item in schedule],
    }

    with open(run_paths["run_metadata"], "w", encoding="utf-8") as f:
        json.dump(metadata, f, indent=2)

    logger.log(
        f"Git Commit: {git_info.get('commit', 'UNAVAILABLE')} "
        f"(Branch: {git_info.get('branch', 'UNAVAILABLE')}, Dirty: {git_info.get('is_dirty')})"
    )

    # 5. Pre-flight healthcheck
    logger.log("Checking Gateway & AI Service readiness (REST :8000/ready & gRPC :50050)...")
    initial_health = check_services_health_detailed()
    if not initial_health["healthy"]:
        logger.log(
            f"ERROR: Microservices failed pre-flight health check: {'; '.join(initial_health['issues'])}",
            level="ERROR",
        )
        logger.close()
        sys.exit(1)
    logger.log("Microservices are ONLINE and READY.")

    # 6. Ensure pre-encoded payloads exist and match manifests
    ensure_payloads_prepared()

    summary_csv = run_paths["summary_csv"]
    raw_executions_csv = run_paths["raw_executions_csv"]
    aggregated_csv = run_paths["aggregated_csv"]

    execution_fieldnames = [
        "execution_id",
        "condition_id",
        "protocol",
        "payload",
        "concurrency",
        "vus",
        "iterations_per_vu",
        "workload_executor",
        "workload_version",
        "expected_iterations",
        "actual_iterations",
        "expected_requests",
        "actual_requests",
        "repetition",
        "sequence_index",
        "status",
        "warmup_status",
        "failure_reason",
        "requests_target",
        "total_requests",
        "successful_requests",
        "success_rate",
        "throughput_req_sec",
        "mean_latency_ms",
        "median_latency_ms",
        "min_latency_ms",
        "max_latency_ms",
        "p90_latency_ms",
        "p95_latency_ms",
        "p99_latency_ms",
        "mean_adapter_materialization_ms",
        "mean_deser_ms",
        "mean_queue_wait_ms",
        "mean_prep_ms",
        "mean_inf_ms",
        "mean_scheduler_total_ms",
        "mean_handler_processing_ms",
        "mean_processing_ms",
        "mean_estimated_outside_handler_residual_ms",
        "mean_outside_handler_residual_ms",
        "gateway_peak_cpu_percent",
        "gateway_avg_cpu_percent",
        "gateway_avg_mem_mib",
        "gateway_peak_mem_mib",
        "ai_peak_cpu_percent",
        "ai_avg_cpu_percent",
        "ai_avg_mem_mib",
        "ai_peak_mem_mib",
        "combined_avg_cpu_percent",
        "combined_peak_mem_mib",
        "peak_cpu_percent",
        "avg_cpu_percent",
        "peak_mem_mib",
        "resource_sample_count",
        "network_mb",
        "network_bytes",
        "network_frames",
        "data_sent_mb",
        "data_received_mb",
    ]

    summary_data: Dict[str, Dict[str, Any]] = {}
    completed_executions: Set[str] = set()

    if summary_csv.exists() and args.resume:
        with open(summary_csv, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                eid = row.get("execution_id") or row.get("condition_id")
                if eid:
                    summary_data[eid] = row
                    val_stat, _, _ = validate_condition_artifacts(
                        eid, run_paths, 0, {"success_rate": float(row.get("success_rate") or 0.0)}
                    )
                    if val_stat == "PASSED":
                        completed_executions.add(eid)
        logger.log(f"Resume requested: {len(completed_executions)} executions already validated as PASSED in this run.")
    else:
        for csv_p in (summary_csv, raw_executions_csv):
            with open(csv_p, mode="w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=execution_fieldnames)
                writer.writeheader()

    logger.log(
        f"Benchmark Schedule: {len(schedule)} Independent Executions "
        f"({len(args.protocols)} protocols x {len(args.payloads)} payloads x {len(args.concurrencies)} VUs x {args.repetitions} repetitions)"
    )
    logger.log(
        f"Execution Order: {args.execution_order} (seed={args.order_seed}) | "
        f"Workload: {WORKLOAD_EXECUTOR} ({iterations_per_vu} iters/VU: VU 5=50, VU 10=100, VU 20=200 reqs) | Cooldown: {args.cooldown}s"
    )
    if args.max_executions is not None:
        logger.log(
            f"Session Limit: Will stop after executing {args.max_executions} condition(s) in this session (--max-executions)"
        )

    py_exec = sys.executable
    executions_summary: List[Dict[str, Any]] = []
    prev_procs_terminated = True
    executed_in_this_session = 0

    for idx, item in enumerate(schedule, 1):
        exec_id = item["execution_id"]
        cond_id = item["condition_id"]
        proto = item["protocol"]
        payload = item["payload"]
        conc = item["concurrency"]
        rep = item["repetition"]

        expected_iterations = conc * iterations_per_vu
        expected_requests = expected_iterations
        target_iterations = expected_iterations

        if exec_id in completed_executions:
            logger.log(f"[{idx}/{len(schedule)}] Skipping already completed execution: {exec_id}")
            executions_summary.append({
                "execution_id": exec_id,
                "condition_id": cond_id,
                "protocol": proto,
                "payload": payload,
                "concurrency": conc,
                "vus": conc,
                "iterations_per_vu": iterations_per_vu,
                "workload_executor": WORKLOAD_EXECUTOR,
                "workload_version": WORKLOAD_VERSION,
                "expected_iterations": expected_iterations,
                "actual_iterations": expected_iterations,
                "expected_requests": expected_requests,
                "actual_requests": expected_requests,
                "repetition": rep,
                "sequence_index": idx,
                "target_iterations": target_iterations,
                "status": "SKIPPED",
                "return_code": 0,
                "start_time": None,
                "end_time": None,
                "duration_sec": 0.0,
                "failure_reason": "Skipped via --resume (already completed)",
                "artifacts": {},
            })
            continue

        logger.log(f"\n[{idx}/{len(schedule)}] Executing: {exec_id.upper()} (Condition={cond_id}, Repetition={rep}/{args.repetitions})")
        logger.log(f"  Protocol={proto}, Payload={payload}, VUs={conc}, Iterations/VU={iterations_per_vu}, ExpectedRequests={expected_requests}")

        # Cooldown & stabilization interval
        cooldown_start_t = time.perf_counter()
        if args.cooldown > 0:
            logger.log(f"  [Cooldown] Pausing {args.cooldown}s for stabilization interval...")
            remaining = args.cooldown
            while remaining > 0:
                step = min(5, remaining)
                time.sleep(step)
                remaining -= step
                if remaining > 0:
                    logger.log(f"    ... {remaining}s remaining", to_console=True)
        actual_cooldown_sec = round(time.perf_counter() - cooldown_start_t, 2)

        script_file = k6_dir / f"{proto}_benchmark.js"
        payload_file = k6_dir / "payloads" / f"{payload}_payload.json"
        multipart_file = k6_dir / "payloads" / f"{payload}_multipart.bin"
        json_out = run_paths["raw_dir"] / f"{exec_id}.json"

        # Execution log directory setup
        cond_log_dir = run_paths["logs_dir"] / exec_id
        cond_log_dir.mkdir(parents=True, exist_ok=True)
        _archive_previous_logs(cond_log_dir)

        # Strict Warm-up execution & validation
        logger.log("  [Warm-up] Executing and validating 1 warm-up request prior to measurement...")
        warmup_ok, warmup_record, warmup_fail_reason = execute_and_validate_warmup(
            k6_bin=args.k6_bin,
            proto=proto,
            payload=payload,
            script_file=script_file,
            payload_file=payload_file,
            multipart_file=multipart_file,
            cond_log_dir=cond_log_dir,
            timeout_sec=60,
        )

        isolation_record = {
            "execution_id": exec_id,
            "condition_id": cond_id,
            "repetition": rep,
            "sequence_index": idx,
            "previous_processes_terminated": prev_procs_terminated,
            "cooldown_configured_sec": args.cooldown,
            "cooldown_actual_sec": actual_cooldown_sec,
            "warmup": warmup_record,
        }

        if not warmup_ok:
            fail_ts = datetime.now(timezone.utc).astimezone().isoformat()
            logger.log(
                f"  [WARM-UP FAILED] Blocking measured execution for {exec_id}: {warmup_fail_reason}",
                level="ERROR",
            )
            capture_docker_logs_on_failure(cond_log_dir, warmup_record.get("start_time", fail_ts), fail_ts)
            with open(cond_log_dir / "isolation_checks.json", "w", encoding="utf-8") as icf:
                json.dump(isolation_record, icf, indent=2)

            executions_summary.append({
                "execution_id": exec_id,
                "condition_id": cond_id,
                "protocol": proto,
                "payload": payload,
                "concurrency": conc,
                "vus": conc,
                "iterations_per_vu": iterations_per_vu,
                "workload_executor": WORKLOAD_EXECUTOR,
                "workload_version": WORKLOAD_VERSION,
                "expected_iterations": expected_iterations,
                "actual_iterations": 0,
                "expected_requests": expected_requests,
                "actual_requests": 0,
                "repetition": rep,
                "sequence_index": idx,
                "target_iterations": target_iterations,
                "status": "FAILED",
                "warmup_status": "FAILED",
                "return_code": warmup_record.get("return_code", -1),
                "start_time": warmup_record.get("start_time", fail_ts),
                "end_time": fail_ts,
                "duration_sec": warmup_record.get("duration_sec", 0.0),
                "failure_reason": f"Warm-up failed: {warmup_fail_reason}",
                "isolation_checks": isolation_record,
                "artifacts": {},
            })

            failed_row = {k: None for k in execution_fieldnames}
            failed_row.update({
                "execution_id": exec_id,
                "condition_id": cond_id,
                "protocol": proto,
                "payload": payload,
                "concurrency": conc,
                "vus": conc,
                "iterations_per_vu": iterations_per_vu,
                "workload_executor": WORKLOAD_EXECUTOR,
                "workload_version": WORKLOAD_VERSION,
                "expected_iterations": expected_iterations,
                "actual_iterations": 0,
                "expected_requests": expected_requests,
                "actual_requests": 0,
                "repetition": rep,
                "sequence_index": idx,
                "status": "FAILED",
                "warmup_status": "FAILED",
                "failure_reason": f"Warm-up failed: {warmup_fail_reason}",
                "requests_target": expected_requests,
            })
            summary_data[exec_id] = failed_row
            for csv_p in (summary_csv, raw_executions_csv):
                with open(csv_p, mode="w", newline="", encoding="utf-8") as f:
                    writer = csv.DictWriter(f, fieldnames=execution_fieldnames)
                    writer.writeheader()
                    for r in summary_data.values():
                        writer.writerow({k: ("" if v is None else v) for k, v in r.items()})

            executed_in_this_session += 1
            if args.max_executions is not None and executed_in_this_session >= args.max_executions:
                logger.log(
                    f"\n[Session Limit Reached] Executed {executed_in_this_session} execution(s) in this session "
                    f"(reached limit: {args.max_executions}). Exiting cleanly.\n"
                    f"You can continue the remaining executions at any time by specifying --resume."
                )
                break
            continue

        logger.log(f"  [Warm-up PASSED] Service ready and verified ({warmup_record['duration_sec']}s).")

        stop_flag = run_paths["run_dir"] / f"{exec_id}_stop.flag"
        mon_ready_flag = run_paths["run_dir"] / f"{exec_id}_mon_ready.flag"
        cap_ready_flag = run_paths["run_dir"] / f"{exec_id}_cap_ready.flag"
        for fl in (stop_flag, mon_ready_flag, cap_ready_flag):
            if fl.exists():
                fl.unlink()

        t_cond_start = time.perf_counter()
        t_cond_start_iso = datetime.now(timezone.utc).astimezone().isoformat()

        # 1. Start dedicated resource monitoring
        res_output = f"{exec_id}_resources.csv"
        f_mon_log = open(cond_log_dir / "resource_monitor.log", "w", encoding="utf-8")
        f_mon_log.write(f"=== Resource Monitor Start: {t_cond_start_iso} ===\n")
        f_mon_log.write(f"Execution: {exec_id} | Output: {run_paths['resources_dir'] / res_output}\n\n")
        f_mon_log.flush()

        monitor_proc = subprocess.Popen(
            [
                py_exec,
                str(scripts_dir / "monitor_resources.py"),
                "--output",
                res_output,
                "--output-dir",
                str(run_paths["resources_dir"]),
                "--interval",
                "1.0",
                "--stop-file",
                str(stop_flag),
                "--ready-file",
                str(mon_ready_flag),
                "--run-id",
                exec_id,
            ],
            stdout=f_mon_log,
            stderr=subprocess.STDOUT,
        )

        # 2. Start dedicated network capture
        net_output = f"{exec_id}_network"
        f_tshark_log = open(cond_log_dir / "tshark.log", "w", encoding="utf-8")
        f_tshark_log.write(f"=== TShark Network Capture Start: {t_cond_start_iso} ===\n")
        f_tshark_log.write(f"Execution: {exec_id} | Output: {run_paths['network_dir'] / (net_output + '.pcap')}\n\n")
        f_tshark_log.flush()

        capture_proc = subprocess.Popen(
            [
                py_exec,
                str(scripts_dir / "capture_network.py"),
                "--output",
                net_output,
                "--output-dir",
                str(run_paths["network_dir"]),
                "--protocol",
                proto,
                "--stop-file",
                str(stop_flag),
                "--ready-file",
                str(cap_ready_flag),
                "--run-id",
                exec_id,
            ],
            stdout=f_tshark_log,
            stderr=subprocess.STDOUT,
        )

        # Wait until both monitor_resources and capture_network signal readiness before launching k6
        all_ready, ready_state, missing_flags = _wait_for_ready_flags([mon_ready_flag, cap_ready_flag], timeout_sec=10.0)
        isolation_record["monitors_ready_before_k6"] = ready_state

        if not all_ready:
            err_msg = f"Monitoring readiness timeout (10.0s): background monitors failed to signal readiness: {', '.join(missing_flags)}"
            logger.log(f"  [Readiness Failure: {exec_id}] {err_msg}", level="ERROR")

            # Terminate and cleanup background processes cleanly
            stop_flag.touch()
            for p, name, f_h, wait_sec in (
                (monitor_proc, "ResourceMonitor", f_mon_log, 5),
                (capture_proc, "TSharkCapture", f_tshark_log, 5),
            ):
                try:
                    p.wait(timeout=wait_sec)
                except subprocess.TimeoutExpired:
                    try:
                        p.kill()
                        p.wait(timeout=2)
                    except Exception:
                        pass
                finally:
                    f_h.flush()
                    f_h.close()

            for fl in (stop_flag, mon_ready_flag, cap_ready_flag):
                if fl.exists():
                    try:
                        fl.unlink()
                    except OSError:
                        pass

            t_cond_end_iso = datetime.now(timezone.utc).astimezone().isoformat()
            total_cond_dur = round(time.perf_counter() - t_cond_start, 2)
            capture_docker_logs_on_failure(cond_log_dir, t_cond_start_iso, t_cond_end_iso)

            res_stats = parse_resource_metrics(run_paths["resources_dir"] / res_output)
            net_stats = parse_network_metrics(run_paths["network_dir"] / f"{net_output}_summary.csv")

            fail_rec = {
                "execution_id": exec_id,
                "condition_id": cond_id,
                "protocol": proto,
                "payload": payload,
                "concurrency": conc,
                "vus": conc,
                "iterations_per_vu": iterations_per_vu,
                "workload_executor": WORKLOAD_EXECUTOR,
                "workload_version": WORKLOAD_VERSION,
                "expected_iterations": expected_iterations,
                "actual_iterations": 0,
                "expected_requests": expected_requests,
                "actual_requests": 0,
                "repetition": rep,
                "sequence_index": idx,
                "target_iterations": target_iterations,
                "status": "FAILED",
                "warmup_status": "PASSED",
                "return_code": -1,
                "start_time": t_cond_start_iso,
                "end_time": t_cond_end_iso,
                "duration_sec": total_cond_dur,
                "failure_reason": err_msg,
                "isolation_checks": isolation_record,
                "total_requests": 0,
                "successful_requests": 0,
                "success_rate": 0.0,
                "throughput_req_sec": None,
                "mean_latency_ms": None,
                "median_latency_ms": None,
                "min_latency_ms": None,
                "max_latency_ms": None,
                "p90_latency_ms": None,
                "p95_latency_ms": None,
                "p99_latency_ms": None,
                "mean_adapter_materialization_ms": None,
                "mean_deser_ms": None,
                "mean_queue_wait_ms": None,
                "mean_prep_ms": None,
                "mean_inf_ms": None,
                "mean_scheduler_total_ms": None,
                "mean_handler_processing_ms": None,
                "mean_processing_ms": None,
                "mean_estimated_outside_handler_residual_ms": None,
                "mean_outside_handler_residual_ms": None,
                "data_sent_mb": None,
                "data_received_mb": None,
                "data_sent_bytes": None,
                "data_received_bytes": None,
                "max_vus": conc,
                **res_stats,
                **net_stats,
            }
            executions_summary.append(fail_rec)
            for csv_p in (summary_csv, raw_executions_csv):
                with open(csv_p, mode="a", newline="", encoding="utf-8") as f:
                    writer = csv.DictWriter(f, fieldnames=execution_fieldnames)
                    writer.writerow({k: fail_rec.get(k, "") for k in execution_fieldnames})

            if idx < len(schedule):
                time.sleep(args.cooldown)
            continue

        # 3. Execute k6 load test with logging
        if json_out.exists():
            json_out.unlink()

        cmd = [
            args.k6_bin,
            "run",
            "--quiet",
            "--summary-trend-stats=avg,min,med,max,p(90),p(95),p(99)",
            "--env",
            f"PAYLOAD_PATH={payload_file.as_posix()}",
            "--env",
            f"MULTIPART_BIN_PATH={multipart_file.as_posix()}",
            "--env",
            f"VUS={conc}",
            "--env",
            f"ITERATIONS_PER_VU={iterations_per_vu}",
            "--env",
            f"ITERATIONS={iterations_per_vu}",
            "--summary-export",
            str(json_out),
            str(script_file),
        ]

        f_k6_log = open(cond_log_dir / "k6.log", "w", encoding="utf-8")
        f_k6_log.write(f"=== k6 Load Execution Start: {t_cond_start_iso} ===\n")
        f_k6_log.write(f"Execution: {exec_id} (Condition: {cond_id}, Repetition: {rep})\n")
        f_k6_log.write(f"Command: {' '.join(cmd)}\n\n")
        f_k6_log.flush()

        t_k6_start = time.perf_counter()
        proc = subprocess.run(cmd, stdout=f_k6_log, stderr=subprocess.STDOUT)
        t_k6_end_iso = datetime.now(timezone.utc).astimezone().isoformat()
        duration_k6 = time.perf_counter() - t_k6_start

        f_k6_log.write(
            f"\n=== k6 Load Execution End: {t_k6_end_iso} | Duration: {duration_k6:.2f}s | Exit Code: {proc.returncode} ===\n"
        )
        f_k6_log.flush()
        f_k6_log.close()

        # Brief grace pause so trailing packets/metrics from the last response are captured before stopping
        time.sleep(0.5)

        # 4. Stop Monitor and Capture cleanly
        stop_flag.touch()
        prev_procs_terminated = True
        for p, name, f_h, wait_sec in (
            (monitor_proc, "ResourceMonitor", f_mon_log, 10),
            (capture_proc, "TSharkCapture", f_tshark_log, 15),
        ):
            try:
                p_code = p.wait(timeout=wait_sec)
                f_h.write(f"\n=== {name} Exited Cleanly (Code: {p_code}) ===\n")
            except subprocess.TimeoutExpired:
                f_h.write(f"\n=== {name} Timed Out After {wait_sec}s. Terminating... ===\n")
                try:
                    p.kill()
                    p.wait(timeout=3)
                except Exception:
                    prev_procs_terminated = False
            finally:
                f_h.flush()
                f_h.close()

        for fl in (stop_flag, mon_ready_flag, cap_ready_flag):
            if fl.exists():
                try:
                    fl.unlink()
                except OSError:
                    pass

        t_cond_end_iso = datetime.now(timezone.utc).astimezone().isoformat()
        total_cond_dur = time.perf_counter() - t_cond_start

        isolation_record["post_execution_processes_terminated"] = (
            monitor_proc.poll() is not None and capture_proc.poll() is not None
        )
        with open(cond_log_dir / "isolation_checks.json", "w", encoding="utf-8") as icf:
            json.dump(isolation_record, icf, indent=2)

        # 5. Parse metrics
        stats = parse_k6_json(json_out, proto)
        res_stats = parse_resource_metrics(run_paths["resources_dir"] / res_output)
        net_stats = parse_network_metrics(run_paths["network_dir"] / f"{net_output}_summary.csv")

        # 6. Validate execution artifacts
        cond_status, artifacts_dict, failure_reason = validate_condition_artifacts(
            exec_id,
            run_paths,
            proc.returncode,
            stats,
            expected_iterations=expected_iterations,
            expected_requests=expected_requests,
        )

        if cond_status != "PASSED":
            logger.log(f"  [Execution Alert: {cond_status}] Reason: {failure_reason}", level="WARNING")
            capture_docker_logs_on_failure(cond_log_dir, t_cond_start_iso, t_cond_end_iso)

        executions_summary.append({
            "execution_id": exec_id,
            "condition_id": cond_id,
            "protocol": proto,
            "payload": payload,
            "concurrency": conc,
            "vus": conc,
            "iterations_per_vu": iterations_per_vu,
            "workload_executor": WORKLOAD_EXECUTOR,
            "workload_version": WORKLOAD_VERSION,
            "expected_iterations": expected_iterations,
            "actual_iterations": stats.get("total_requests", 0),
            "expected_requests": expected_requests,
            "actual_requests": stats.get("successful_requests", 0),
            "repetition": rep,
            "sequence_index": idx,
            "target_iterations": target_iterations,
            "status": cond_status,
            "warmup_status": "PASSED",
            "return_code": proc.returncode,
            "start_time": t_cond_start_iso,
            "end_time": t_cond_end_iso,
            "duration_sec": round(total_cond_dur, 2),
            "failure_reason": failure_reason,
            "isolation_checks": isolation_record,
            "artifacts": artifacts_dict,
        })

        row = {
            "execution_id": exec_id,
            "condition_id": cond_id,
            "protocol": proto,
            "payload": payload,
            "concurrency": conc,
            "vus": conc,
            "iterations_per_vu": iterations_per_vu,
            "workload_executor": WORKLOAD_EXECUTOR,
            "workload_version": WORKLOAD_VERSION,
            "expected_iterations": expected_iterations,
            "actual_iterations": stats.get("total_requests", 0),
            "expected_requests": expected_requests,
            "actual_requests": stats.get("successful_requests", 0),
            "repetition": rep,
            "sequence_index": idx,
            "status": cond_status,
            "warmup_status": "PASSED",
            "failure_reason": failure_reason,
            "requests_target": expected_requests,
            "total_requests": stats.get("total_requests", 0),
            "successful_requests": stats.get("successful_requests", 0),
            "success_rate": stats.get("success_rate", 0.0),
            "throughput_req_sec": stats.get("throughput_req_sec"),
            "mean_latency_ms": stats.get("mean_latency_ms"),
            "median_latency_ms": stats.get("median_latency_ms"),
            "min_latency_ms": stats.get("min_latency_ms"),
            "max_latency_ms": stats.get("max_latency_ms"),
            "p90_latency_ms": stats.get("p90_latency_ms"),
            "p95_latency_ms": stats.get("p95_latency_ms"),
            "p99_latency_ms": stats.get("p99_latency_ms"),
            "mean_adapter_materialization_ms": stats.get("mean_adapter_materialization_ms"),
            "mean_deser_ms": stats.get("mean_deser_ms"),
            "mean_queue_wait_ms": stats.get("mean_queue_wait_ms"),
            "mean_prep_ms": stats.get("mean_prep_ms"),
            "mean_inf_ms": stats.get("mean_inf_ms"),
            "mean_scheduler_total_ms": stats.get("mean_scheduler_total_ms"),
            "mean_handler_processing_ms": stats.get("mean_handler_processing_ms"),
            "mean_processing_ms": stats.get("mean_processing_ms"),
            "mean_estimated_outside_handler_residual_ms": stats.get("mean_estimated_outside_handler_residual_ms"),
            "mean_outside_handler_residual_ms": stats.get("mean_outside_handler_residual_ms"),
            "gateway_peak_cpu_percent": res_stats.get("gateway_peak_cpu_percent"),
            "gateway_avg_cpu_percent": res_stats.get("gateway_avg_cpu_percent"),
            "gateway_avg_mem_mib": res_stats.get("gateway_avg_mem_mib"),
            "gateway_peak_mem_mib": res_stats.get("gateway_peak_mem_mib"),
            "ai_peak_cpu_percent": res_stats.get("ai_peak_cpu_percent"),
            "ai_avg_cpu_percent": res_stats.get("ai_avg_cpu_percent"),
            "ai_avg_mem_mib": res_stats.get("ai_avg_mem_mib"),
            "ai_peak_mem_mib": res_stats.get("ai_peak_mem_mib"),
            "combined_avg_cpu_percent": res_stats.get("combined_avg_cpu_percent"),
            "combined_peak_mem_mib": res_stats.get("combined_peak_mem_mib"),
            "peak_cpu_percent": res_stats.get("peak_cpu_percent"),
            "avg_cpu_percent": res_stats.get("avg_cpu_percent"),
            "peak_mem_mib": res_stats.get("peak_mem_mib"),
            "resource_sample_count": res_stats.get("resource_sample_count", 0),
            "network_mb": net_stats.get("network_mb"),
            "network_bytes": net_stats.get("network_bytes"),
            "network_frames": net_stats.get("network_frames", 0),
            "data_sent_mb": stats.get("data_sent_mb"),
            "data_received_mb": stats.get("data_received_mb"),
        }

        summary_data[exec_id] = row
        for csv_p in (summary_csv, raw_executions_csv):
            with open(csv_p, mode="w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=execution_fieldnames)
                writer.writeheader()
                for r in summary_data.values():
                    writer.writerow({k: ("" if v is None else v) for k, v in r.items()})

        logger.log(
            f"  Result: Status={cond_status} | Latency={row['mean_latency_ms']}ms "
            f"(Residual={row['mean_outside_handler_residual_ms']}ms, Handler={row['mean_handler_processing_ms']}ms) | "
            f"Throughput={row['throughput_req_sec']} req/s | Success={row['success_rate']}%"
        )

        executed_in_this_session += 1
        if args.max_executions is not None and executed_in_this_session >= args.max_executions:
            logger.log(
                f"\n[Session Limit Reached] Executed {executed_in_this_session} execution(s) in this session "
                f"(reached limit: {args.max_executions}). Exiting cleanly.\n"
                f"You can continue the remaining executions at any time by specifying --resume."
            )
            break

    # 7. Aggregate across independent repetitions per condition
    all_exec_rows = list(summary_data.values())
    aggregated_rows = aggregate_condition_results(all_exec_rows, configured_repetitions=args.repetitions)
    if aggregated_rows:
        agg_fieldnames = list(aggregated_rows[0].keys())
        with open(aggregated_csv, mode="w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=agg_fieldnames)
            writer.writeheader()
            for r in aggregated_rows:
                writer.writerow({k: ("" if v is None else v) for k, v in r.items()})

    # 8. Finalize Run Artifacts
    end_time_iso = datetime.now(timezone.utc).astimezone().isoformat()
    passed_count = sum(1 for c in executions_summary if c["status"] == "PASSED")
    failed_count = sum(1 for c in executions_summary if c["status"] == "FAILED")
    incomplete_count = sum(1 for c in executions_summary if c["status"] == "INCOMPLETE")
    skipped_count = sum(1 for c in executions_summary if c["status"] == "SKIPPED")

    if len(summary_data) < len(schedule):
        overall_status = "IN_PROGRESS"
    else:
        overall_status = "PASSED" if failed_count == 0 and incomplete_count == 0 else "COMPLETED_WITH_ISSUES"

    run_summary_data = {
        "run_id": run_id,
        "run_dir": str(run_dir),
        "start_time": start_time_iso,
        "end_time": end_time_iso,
        "overall_status": overall_status,
        "repetitions": args.repetitions,
        "execution_order_strategy": args.execution_order,
        "order_seed": args.order_seed,
        "total_conditions": len(schedule),
        "total_executions": len(schedule),
        "passed_conditions": passed_count,
        "failed_conditions": failed_count,
        "incomplete_conditions": incomplete_count,
        "skipped_conditions": skipped_count,
        "conditions": executions_summary,
    }

    with open(run_paths["run_summary"], "w", encoding="utf-8") as f:
        json.dump(run_summary_data, f, indent=2)

    metadata["end_time"] = end_time_iso
    metadata["status"] = overall_status
    metadata["run_summary"] = {
        "overall_status": overall_status,
        "total_executions": len(schedule),
        "passed_conditions": passed_count,
        "failed_conditions": failed_count,
        "incomplete_conditions": incomplete_count,
        "skipped_conditions": skipped_count,
    }
    with open(run_paths["run_metadata"], "w", encoding="utf-8") as f:
        json.dump(metadata, f, indent=2)

    logger.log("\n" + "=" * 80)
    logger.log("Generating Isolated Benchmark Charts and Chapter 4 Markdown Report...")
    generate_k6_charts_and_report(
        summary_csv,
        run_paths["charts_dir"],
        run_paths["processed_dir"],
        aggregated_csv=aggregated_csv,
    )
    logger.log("=" * 80)
    logger.log(f"BENCHMARK RUN COMPLETED: {run_id} ({overall_status})")
    logger.log(
        f"Passed: {passed_count}/{len(schedule)} | Failed: {failed_count} | "
        f"Incomplete: {incomplete_count} | Skipped: {skipped_count}"
    )
    logger.log(f"Run Summary JSON       : {run_paths['run_summary']}")
    logger.log(f"Run Metadata JSON      : {run_paths['run_metadata']}")
    logger.log(f"Execution Order JSON   : {run_paths['execution_order_json']}")
    logger.log(f"Run Log File           : {run_paths['run_log']}")
    logger.log(f"Raw Executions CSV     : {raw_executions_csv}")
    logger.log(f"Condition Aggregated CSV: {aggregated_csv}")
    logger.log(f"Markdown Report        : {run_paths['report_md']}")
    logger.log(f"Visual Charts          : {run_paths['charts_dir']}")
    logger.log("=" * 80)
    logger.close()


if __name__ == "__main__":
    main()
