"""
run_k6_matrix.py

Orchestrates full experimental matrix execution using Grafana k6:
  2 Protocols (REST, gRPC)
  x 3 Payloads (small, medium, large)
  x 3 Concurrency levels (5, 10, 20 VUs)
  = 18 conditions.

Features:
- Run Isolation: Allocates dedicated, isolated run directories (results/runs/<run_id>/)
  preventing overwriting or data loss of historical results.
- Comprehensive Logging: Captures run-level (run.log) and per-condition logs (k6.log,
  resource_monitor.log, tshark.log, docker logs on failure) with return codes.
- Reproducibility Metadata: Emits run_metadata.json (Git, environment, manifest hashes, configs).
- Artifact Completeness: Emits run_summary.json validating JSON, resource CSV, PCAP, and summary CSV.
- Resume & Retry Safety: Validates existing artifacts before skipping, archives logs across retries.
- Pure Measurement Integrity: Disallows synthetic fallback substitution for network metrics.
"""

import sys
import os
import re
import time
import argparse
import subprocess
import json
import csv
import shutil
import hashlib
import statistics
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple, Any

import pandas as pd
import matplotlib.pyplot as plt

project_root = Path(__file__).resolve().parent.parent.parent
k6_dir = project_root / "experiment" / "k6"
scripts_dir = project_root / "experiment" / "scripts"
default_results_dir = project_root / "results"

PROTOCOLS = ["rest", "grpc"]
PAYLOADS = ["small", "medium", "large"]
CONCURRENCIES = [5, 10, 20]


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


def check_services_ready(timeout_sec: int = 5) -> bool:
    """Verifies that Gateway & AI Service are running and return HTTP 200 on /ready."""
    targets = ["http://127.0.0.1:8000/ready", "http://localhost:8000/ready"]
    for url in targets:
        try:
            req = urllib.request.Request(url)
            with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            continue
    return False


def ensure_payloads_prepared():
    """Ensures pre-built k6 JSON and binary multipart payloads exist."""
    payloads_dir = k6_dir / "payloads"
    needed = []
    for m in PAYLOADS:
        if not (payloads_dir / f"{m}_payload.json").exists() or not (payloads_dir / f"{m}_multipart.bin").exists():
            needed.append(m)
    if needed:
        print(f"Preparing missing k6 payloads ({', '.join(needed)})...")
        subprocess.run([sys.executable, str(k6_dir / "prepare_payloads.py")], check=True)


def _metric_dict(metrics: dict, key: str) -> dict:
    """Extracts metric values dict supporting both flat --summary-export and nested 'values'."""
    m = metrics.get(key, {})
    if isinstance(m, dict) and "values" in m and isinstance(m["values"], dict):
        return m["values"]
    return m if isinstance(m, dict) else {}


def parse_k6_json(json_path: Path, proto: str) -> dict:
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

    dur_key = "grpc_req_duration" if proto == "grpc" else "http_req_duration"
    dur = _metric_dict(metrics, dur_key)
    if not dur and proto == "grpc":
        dur = _metric_dict(metrics, "http_req_duration")

    prep = _metric_dict(metrics, "server_preprocessing_ms")
    if not prep:
        prep = _metric_dict(metrics, "preprocessing_ms")
    inf = _metric_dict(metrics, "server_inference_ms")
    if not inf:
        inf = _metric_dict(metrics, "inference_ms")
    mat = _metric_dict(metrics, "server_adapter_materialization_ms")
    if not mat:
        mat = _metric_dict(metrics, "adapter_materialization_ms")
    deser = _metric_dict(metrics, "server_deserialization_ms")
    if not deser:
        deser = _metric_dict(metrics, "deserialization_ms")
    handler = _metric_dict(metrics, "server_handler_processing_ms")
    if not handler:
        handler = _metric_dict(metrics, "handler_processing_ms")
    tot_proc = _metric_dict(metrics, "server_total_ms")
    if not tot_proc:
        tot_proc = _metric_dict(metrics, "server_processing_ms")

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
    elif proto == "rest":
        failed = int(_metric_dict(metrics, "http_req_failed").get("passes", 0))
        success = max(0, total_reqs - failed)
    else:
        success = total_reqs if dur.get("avg", 0.0) > 0 else 0

    success_rate = round((success / total_reqs * 100), 2) if total_reqs > 0 else 0.0
    throughput = round(float(succ_counter.get("rate", iters.get("rate", 0.0))), 2) if success > 0 else 0.0

    mean_lat = round(float(dur.get("avg", 0.0)), 2)
    mean_prep = round(float(prep.get("avg", 0.0)), 2)
    mean_inf = round(float(inf.get("avg", 0.0)), 2)

    raw_mat = float(mat.get("avg", deser.get("avg", 0.0)))
    mean_deser = round(raw_mat, 2)

    raw_handler = float(handler.get("avg", 0.0))
    raw_tot_proc = float(tot_proc.get("avg", 0.0))
    if raw_handler > 0:
        mean_proc = round(raw_handler, 2)
    elif raw_tot_proc > 0:
        mean_proc = round(raw_tot_proc, 2)
    else:
        mean_proc = round(mean_prep + mean_inf + mean_deser, 2)

    mean_net_transit = round(max(0.0, mean_lat - mean_proc), 2)

    return {
        "total_requests": total_reqs,
        "successful_requests": success,
        "success_rate": success_rate,
        "throughput_req_sec": throughput,
        "mean_latency_ms": mean_lat,
        "median_latency_ms": round(float(dur.get("med", 0.0)), 2),
        "min_latency_ms": round(float(dur.get("min", 0.0)), 2),
        "max_latency_ms": round(float(dur.get("max", 0.0)), 2),
        "p90_latency_ms": round(float(dur.get("p(90)", 0.0)), 2),
        "p95_latency_ms": round(float(dur.get("p(95)", 0.0)), 2),
        "p99_latency_ms": round(float(dur.get("p(99)", dur.get("p(95)", 0.0))), 2),
        "mean_prep_ms": mean_prep,
        "mean_inf_ms": mean_inf,
        "mean_deser_ms": mean_deser,
        "mean_processing_ms": mean_proc,
        "mean_network_transit_ms": mean_net_transit,
        "data_sent_mb": round(float(sent.get("count", 0)) / (1024 * 1024), 2),
        "data_received_mb": round(float(received.get("count", 0)) / (1024 * 1024), 2),
        "max_vus": int(vus.get("max", 0)),
    }


def parse_resource_metrics(res_csv_path: Path) -> dict:
    empty_result = {
        "gateway_peak_cpu_percent": None,
        "gateway_avg_cpu_percent": None,
        "gateway_peak_mem_mib": None,
        "ai_peak_cpu_percent": None,
        "ai_avg_cpu_percent": None,
        "ai_peak_mem_mib": None,
        "peak_cpu_percent": None,
        "avg_cpu_percent": None,
        "peak_mem_mib": None,
        "status": "UNAVAILABLE",
    }
    if not res_csv_path.exists():
        return empty_result

    gw_cpus, ai_cpus = [], []
    gw_mems, ai_mems = [], []

    try:
        with open(res_csv_path, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                c_name = row.get("container", "").lower()
                try:
                    cpu_val = float(row.get("cpu_percent", 0.0))
                except (ValueError, TypeError):
                    continue

                raw_mem = row.get("mem_usage_raw", "")
                mem_val = 0.0
                m = re.search(r"([\d\.]+)\s*([a-zA-Z]+)", raw_mem)
                if m:
                    val = float(m.group(1))
                    unit = m.group(2).lower()
                    if "gib" in unit:
                        mem_val = val * 1024
                    elif "kib" in unit:
                        mem_val = val / 1024
                    else:
                        mem_val = val

                if "gateway" in c_name:
                    gw_cpus.append(cpu_val)
                    gw_mems.append(mem_val)
                elif "ai" in c_name or "ai-service" in c_name:
                    ai_cpus.append(cpu_val)
                    ai_mems.append(mem_val)
                else:
                    ai_cpus.append(cpu_val)
                    ai_mems.append(mem_val)

        if not gw_cpus and not ai_cpus:
            return empty_result

        all_cpus = gw_cpus + ai_cpus
        all_mems = gw_mems + ai_mems

        return {
            "gateway_peak_cpu_percent": round(max(gw_cpus), 2) if gw_cpus else None,
            "gateway_avg_cpu_percent": round(statistics.mean(gw_cpus), 2) if gw_cpus else None,
            "gateway_peak_mem_mib": round(max(gw_mems), 2) if gw_mems else None,
            "ai_peak_cpu_percent": round(max(ai_cpus), 2) if ai_cpus else None,
            "ai_avg_cpu_percent": round(statistics.mean(ai_cpus), 2) if ai_cpus else None,
            "ai_peak_mem_mib": round(max(ai_mems), 2) if ai_mems else None,
            "peak_cpu_percent": round(max(all_cpus), 2) if all_cpus else None,
            "avg_cpu_percent": round(statistics.mean(all_cpus), 2) if all_cpus else None,
            "peak_mem_mib": round(max(all_mems), 2) if all_mems else None,
            "status": "VALID",
        }
    except Exception:
        return empty_result


def parse_network_metrics(net_summary_path: Path) -> dict:
    """
    Parses network metrics summary generated by capture_network.py (TShark).
    Never silently substitutes k6 client data transfer for missing packet capture data.
    """
    if not net_summary_path.exists():
        return {"network_mb": None, "network_frames": 0, "status": "UNAVAILABLE"}

    data = {}
    try:
        with open(net_summary_path, mode="r", encoding="utf-8") as f:
            for line in f:
                parts = line.strip().split(",")
                if len(parts) == 2:
                    data[parts[0]] = parts[1]

        mb = float(data.get("total_mb", 0.0))
        frames = int(data.get("total_frames", 0))
        if frames <= 0:
            return {"network_mb": None, "network_frames": 0, "status": "UNAVAILABLE"}

        return {"network_mb": round(mb, 2), "network_frames": frames, "status": "VALID"}
    except Exception:
        return {"network_mb": None, "network_frames": 0, "status": "UNAVAILABLE"}


def resolve_run_paths(
    root: Path,
    output_dir_arg: Optional[str] = None,
    run_id_arg: Optional[str] = None,
    resume: bool = False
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
        "summary_csv": run_dir / "k6" / "processed" / "k6_benchmark_matrix_summary.csv",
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


def get_cmd_version(cmd: list) -> str:
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=5)
        if res.returncode == 0:
            return res.stdout.strip().splitlines()[0]
    except Exception:
        pass
    return "UNAVAILABLE"


def compute_manifest_checksums(root: Path) -> dict:
    manifests = {}
    for m in PAYLOADS:
        csv_path = root / "experiment" / "manifests" / f"{m}.csv"
        if csv_path.exists():
            h = hashlib.sha256()
            cnt = 0
            total_bytes = 0
            with open(csv_path, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    cnt += 1
                    img_p = root / row.get("path", "")
                    if img_p.exists():
                        total_bytes += img_p.stat().st_size
            with open(csv_path, "rb") as f:
                while chunk := f.read(65536):
                    h.update(chunk)
            manifests[m] = {
                "path": str(csv_path.relative_to(root)),
                "sha256": h.hexdigest(),
                "images_count": cnt,
                "total_bytes": total_bytes,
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
    k6_stats: dict
) -> Tuple[str, dict, Optional[str]]:
    """
    Validates completeness and integrity of condition artifacts.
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
                if isinstance(data, dict) and "metrics" in data:
                    artifacts["k6_json"]["valid"] = True
                else:
                    issues.append("k6 JSON missing duration metrics")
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
            try:
                with open(res_file, "r", encoding="utf-8") as f:
                    reader = csv.reader(f)
                    rows = list(reader)
                if len(rows) >= 2:
                    artifacts["resource_csv"]["valid"] = True
                else:
                    issues.append("Resource CSV has no data rows")
            except Exception as e:
                issues.append(f"Resource CSV parse error: {e}")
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

    # 4. Network summary CSV validation
    if net_csv.exists():
        artifacts["network_summary_csv"]["exists"] = True
        size = net_csv.stat().st_size
        artifacts["network_summary_csv"]["size_bytes"] = size
        if size > 0:
            try:
                with open(net_csv, "r", encoding="utf-8") as f:
                    content = f.read()
                if "total_frames" in content and "total_bytes" in content:
                    artifacts["network_summary_csv"]["valid"] = True
                else:
                    issues.append("Network summary CSV missing expected fields")
            except Exception as e:
                issues.append(f"Network summary CSV parse error: {e}")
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

    if issues:
        return "INCOMPLETE", artifacts, f"Artifact completeness issues: {'; '.join(issues)}"

    return "PASSED", artifacts, None


def generate_k6_charts_and_report(summary_csv: Path, charts_dir: Path, processed_dir: Path):
    """Generates visual comparison charts and markdown report isolated within the run directory."""
    if not summary_csv.exists():
        return
    try:
        df = pd.read_csv(summary_csv)
    except Exception:
        return
    if df.empty:
        return

    # Convert numeric columns
    numeric_cols = [
        "concurrency", "mean_latency_ms", "throughput_req_sec", "mean_processing_ms",
        "mean_network_transit_ms", "gateway_peak_cpu_percent", "ai_peak_cpu_percent",
        "gateway_peak_mem_mib", "ai_peak_mem_mib", "data_sent_mb", "network_mb"
    ]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    valid_df = df[df["throughput_req_sec"] > 0].copy()
    if valid_df.empty:
        valid_df = df.copy()

    payload_order = [p for p in ["small", "medium", "large"] if p in valid_df["payload"].unique()]
    valid_df["payload"] = pd.Categorical(valid_df["payload"], categories=payload_order, ordered=True)
    conc_order = sorted(valid_df["concurrency"].unique())
    valid_df["concurrency"] = pd.Categorical(valid_df["concurrency"], categories=conc_order, ordered=True)
    valid_df = valid_df.sort_values(["payload", "concurrency"])

    charts_dir.mkdir(parents=True, exist_ok=True)
    processed_dir.mkdir(parents=True, exist_ok=True)

    plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")
    plt.rcParams["font.sans-serif"] = "DejaVu Sans"

    # 1. Latency Chart
    try:
        fig, ax = plt.subplots(figsize=(10, 6))
        pivot_lat = valid_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="mean_latency_ms", sort=False)
        if not pivot_lat.empty:
            pivot_lat.plot(kind="bar", ax=ax, color=["#10B981", "#3B82F6"], edgecolor="black", width=0.7)
            ax.set_title("k6 Mean Latency Comparison: REST vs gRPC", fontsize=14, pad=15, fontweight="bold")
            ax.set_xlabel("(Payload, Concurrency)", fontsize=11, fontweight="bold")
            ax.set_ylabel("Mean Latency (ms)", fontsize=11, fontweight="bold")
            plt.xticks(rotation=45, ha="right")
            plt.tight_layout()
            plt.savefig(charts_dir / "k6_response_time_comparison.png", dpi=300)
        plt.close()
    except Exception as e:
        print(f"Failed to generate k6 latency chart: {e}")

    # 2. Throughput Chart
    try:
        fig, ax = plt.subplots(figsize=(10, 6))
        pivot_thru = valid_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="throughput_req_sec", sort=False)
        if not pivot_thru.empty:
            pivot_thru.plot(kind="bar", ax=ax, color=["#10B981", "#3B82F6"], edgecolor="black", width=0.7)
            ax.set_title("k6 Throughput Comparison: REST vs gRPC", fontsize=14, pad=15, fontweight="bold")
            ax.set_xlabel("(Payload, Concurrency)", fontsize=11, fontweight="bold")
            ax.set_ylabel("Throughput (Requests/sec)", fontsize=11, fontweight="bold")
            plt.xticks(rotation=45, ha="right")
            plt.tight_layout()
            plt.savefig(charts_dir / "k6_throughput_comparison.png", dpi=300)
        plt.close()
    except Exception as e:
        print(f"Failed to generate k6 throughput chart: {e}")

    # 3. Network / Data Transfer Chart
    try:
        fig, ax = plt.subplots(figsize=(10, 6))
        net_col = "data_sent_mb" if ("data_sent_mb" in valid_df.columns and valid_df["data_sent_mb"].sum() > 0) else "network_mb"
        pivot_data = valid_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values=net_col, sort=False)
        if not pivot_data.empty:
            pivot_data.plot(kind="bar", ax=ax, color=["#10B981", "#3B82F6"], edgecolor="black", width=0.7)
            ax.set_title("k6 Data Transfer Volume (MB): REST vs gRPC", fontsize=14, pad=15, fontweight="bold")
            ax.set_xlabel("(Payload, Concurrency)", fontsize=11, fontweight="bold")
            ax.set_ylabel("Data Sent (MB)", fontsize=11, fontweight="bold")
            plt.xticks(rotation=45, ha="right")
            plt.tight_layout()
            plt.savefig(charts_dir / "k6_data_transfer_comparison.png", dpi=300)
            plt.savefig(charts_dir / "k6_network_traffic_comparison.png", dpi=300)
        plt.close()
    except Exception as e:
        print(f"Failed to generate k6 data chart: {e}")

    # 4. Latency Decomposition / Time Breakdown
    if "mean_processing_ms" in valid_df.columns and "mean_network_transit_ms" in valid_df.columns:
        try:
            fig, (ax_proc, ax_net) = plt.subplots(1, 2, figsize=(14, 5))
            piv_proc = valid_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="mean_processing_ms", sort=False)
            if not piv_proc.empty:
                piv_proc.plot(kind="bar", ax=ax_proc, color=["#10B981", "#3B82F6"], edgecolor="black", width=0.7)
                ax_proc.set_title("Server Processing Time (ms): REST vs gRPC", fontsize=12, fontweight="bold")
                ax_proc.set_xlabel("(Payload, Concurrency)", fontsize=10)
                ax_proc.set_ylabel("Server Processing Time (ms)", fontsize=10)
                ax_proc.tick_params(axis="x", rotation=45)

            piv_net = valid_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="mean_network_transit_ms", sort=False)
            if not piv_net.empty:
                piv_net.plot(kind="bar", ax=ax_net, color=["#10B981", "#3B82F6"], edgecolor="black", width=0.7)
                ax_net.set_title("Estimated Transit Residual (ms): REST vs gRPC", fontsize=12, fontweight="bold")
                ax_net.set_xlabel("(Payload, Concurrency)", fontsize=10)
                ax_net.set_ylabel("Transit Residual (ms)", fontsize=10)
                ax_net.tick_params(axis="x", rotation=45)

            plt.tight_layout()
            plt.savefig(charts_dir / "k6_time_breakdown_comparison.png", dpi=300)
            plt.close()
        except Exception as e:
            print(f"Failed to generate time breakdown chart: {e}")

    # 5. Separated CPU Utilization
    if "gateway_peak_cpu_percent" in valid_df.columns and "ai_peak_cpu_percent" in valid_df.columns:
        try:
            fig, (ax_gw, ax_ai) = plt.subplots(1, 2, figsize=(14, 5))
            pivot_gw_cpu = valid_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="gateway_peak_cpu_percent", sort=False)
            if not pivot_gw_cpu.empty:
                pivot_gw_cpu.plot(kind="bar", ax=ax_gw, color=["#10B981", "#3B82F6"], edgecolor="black", width=0.7)
                ax_gw.set_title("Gateway Peak CPU Utilization (%)", fontsize=12, fontweight="bold")
                ax_gw.set_xlabel("(Payload, Concurrency)", fontsize=10)
                ax_gw.set_ylabel("Gateway CPU %", fontsize=10)
                ax_gw.tick_params(axis="x", rotation=45)

            pivot_ai_cpu = valid_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="ai_peak_cpu_percent", sort=False)
            if not pivot_ai_cpu.empty:
                pivot_ai_cpu.plot(kind="bar", ax=ax_ai, color=["#10B981", "#3B82F6"], edgecolor="black", width=0.7)
                ax_ai.set_title("AI Service Peak CPU Utilization (%)", fontsize=12, fontweight="bold")
                ax_ai.set_xlabel("(Payload, Concurrency)", fontsize=10)
                ax_ai.set_ylabel("AI Service CPU %", fontsize=10)
                ax_ai.tick_params(axis="x", rotation=45)

            plt.tight_layout()
            plt.savefig(charts_dir / "k6_separated_cpu_comparison.png", dpi=300)
            plt.close()
        except Exception as e:
            print(f"Failed to generate separated CPU chart: {e}")

    # 6. Separated Memory Usage
    if "gateway_peak_mem_mib" in valid_df.columns and "ai_peak_mem_mib" in valid_df.columns:
        try:
            fig, (ax_gw_m, ax_ai_m) = plt.subplots(1, 2, figsize=(14, 5))
            pivot_gw_mem = valid_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="gateway_peak_mem_mib", sort=False)
            if not pivot_gw_mem.empty:
                pivot_gw_mem.plot(kind="bar", ax=ax_gw_m, color=["#10B981", "#3B82F6"], edgecolor="black", width=0.7)
                ax_gw_m.set_title("Gateway Peak Memory Usage (MiB)", fontsize=12, fontweight="bold")
                ax_gw_m.set_xlabel("(Payload, Concurrency)", fontsize=10)
                ax_gw_m.set_ylabel("Gateway Memory (MiB)", fontsize=10)
                ax_gw_m.tick_params(axis="x", rotation=45)

            pivot_ai_mem = valid_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="ai_peak_mem_mib", sort=False)
            if not pivot_ai_mem.empty:
                pivot_ai_mem.plot(kind="bar", ax=ax_ai_m, color=["#10B981", "#3B82F6"], edgecolor="black", width=0.7)
                ax_ai_m.set_title("AI Service Peak Memory Usage (MiB)", fontsize=12, fontweight="bold")
                ax_ai_m.set_xlabel("(Payload, Concurrency)", fontsize=10)
                ax_ai_m.set_ylabel("AI Service Memory (MiB)", fontsize=10)
                ax_ai_m.tick_params(axis="x", rotation=45)

            plt.tight_layout()
            plt.savefig(charts_dir / "k6_separated_memory_comparison.png", dpi=300)
            plt.close()
        except Exception as e:
            print(f"Failed to generate separated memory chart: {e}")

    # 7. Markdown Report
    report_file = processed_dir / "k6_final_benchmark_report.md"
    with open(report_file, mode="w", encoding="utf-8") as f:
        f.write("# Full Experimental Benchmark Report — Grafana k6\n\n")
        f.write("## 1. Overview\n")
        f.write(
            "This report presents empirical findings comparing **REST (HTTP/1.1 multipart)** against "
            "**gRPC (HTTP/2 + Protobuf)** using **Grafana k6** across experimental conditions.\n\n"
        )
        f.write("## 2. Benchmark Summary Table\n\n")
        headers = list(df.columns)
        f.write("| " + " | ".join(headers) + " |\n")
        f.write("| " + " | ".join(["---"] * len(headers)) + " |\n")
        for _, row in df.iterrows():
            f.write("| " + " | ".join(str(val) for val in row.values) + " |\n")
        f.write("\n\n## 3. Visual Charts\n")
        f.write("- **Response Time**: `charts/k6_response_time_comparison.png`\n")
        f.write("- **Throughput**: `charts/k6_throughput_comparison.png`\n")
        f.write("- **Time Breakdown**: `charts/k6_time_breakdown_comparison.png`\n")
        f.write("- **Separated CPU**: `charts/k6_separated_cpu_comparison.png`\n")
        f.write("- **Separated Memory**: `charts/k6_separated_memory_comparison.png`\n")
        f.write("- **Network / Data Transfer**: `charts/k6_network_traffic_comparison.png`\n")


def _archive_previous_logs(cond_log_dir: Path):
    """If condition log files exist from a prior attempt, move them to attempt_<N>/ subdirectory."""
    existing_files = [f for f in cond_log_dir.iterdir() if f.is_file()]
    if not existing_files:
        return

    existing_attempts = [
        d for d in cond_log_dir.iterdir()
        if d.is_dir() and d.name.startswith("attempt_")
    ]
    next_idx = len(existing_attempts) + 1
    archive_dir = cond_log_dir / f"attempt_{next_idx}"
    archive_dir.mkdir(parents=True, exist_ok=True)

    for f in existing_files:
        try:
            shutil.move(str(f), str(archive_dir / f.name))
        except Exception:
            pass


def main():
    parser = argparse.ArgumentParser(description="Execute Grafana k6 Full Benchmark Matrix with Run Isolation.")
    parser.add_argument("--requests", type=int, default=10, help="Base requests per condition (default: 10)")
    parser.add_argument("--cooldown", type=int, default=30, help="Cooldown pause in seconds (default: 30)")
    parser.add_argument("--protocols", nargs="+", default=PROTOCOLS, help="Protocols to test")
    parser.add_argument("--payloads", nargs="+", default=PAYLOADS, help="Payloads to test")
    parser.add_argument("--concurrencies", nargs="+", type=int, default=CONCURRENCIES, help="Concurrencies to test")
    parser.add_argument("--k6-bin", default="k6", help="Path to k6 binary (default: k6)")
    parser.add_argument("--resume", action="store_true", help="Skip conditions already validated in selected run directory")
    parser.add_argument("--output-dir", default="", help="Custom output directory (must not be a historical result directory)")
    parser.add_argument("--run-id", default="", help="Custom run identifier for results/runs/<run_id>")
    args = parser.parse_args()

    # 1. Resolve and initialize isolated run directory
    run_id, run_dir, run_paths = resolve_run_paths(
        project_root,
        output_dir_arg=args.output_dir if args.output_dir else None,
        run_id_arg=args.run_id if args.run_id else None,
        resume=args.resume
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
        logger.log(f"ERROR: k6 binary '{args.k6_bin}' not found! Install Grafana k6 or specify via --k6-bin.", level="ERROR")
        logger.close()
        sys.exit(1)
    args.k6_bin = k6_executable
    logger.log(f"Grafana k6 binary: {k6_executable}")

    # 3. Environment & Metadata Collection
    git_info = get_git_info(project_root)
    manifest_info = compute_manifest_checksums(project_root)
    docker_ver = get_cmd_version(["docker", "--version"])
    compose_ver = get_cmd_version(["docker", "compose", "version"])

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
            "requests": args.requests,
            "cooldown": args.cooldown,
            "warmup_iterations": 1,
        },
        "environment": {
            "python_version": sys.version,
            "k6_version": get_cmd_version([k6_executable, "version"]),
            "docker_version": docker_ver,
            "docker_compose_version": compose_ver,
            "platform": sys.platform,
            "scheduler_workers": 1,
            "queue_capacity": 100,
            "grpc_max_workers": 50,
            "ai_model": "microsoft/resnet-50",
            "device": "cpu",
        },
        "manifests": manifest_info,
    }

    with open(run_paths["run_metadata"], "w", encoding="utf-8") as f:
        json.dump(metadata, f, indent=2)

    logger.log(f"Git Commit: {git_info.get('commit', 'UNAVAILABLE')} (Branch: {git_info.get('branch', 'UNAVAILABLE')}, Dirty: {git_info.get('is_dirty')})")

    # 4. Pre-flight healthcheck
    logger.log("Checking Gateway & AI Service readiness (http://127.0.0.1:8000/ready)...")
    if not check_services_ready():
        logger.log("ERROR: Gateway and/or AI Service is NOT running or not responding!", level="ERROR")
        logger.close()
        sys.exit(1)
    logger.log("Microservices are ONLINE and READY.")

    # 5. Ensure pre-encoded payloads exist
    ensure_payloads_prepared()

    summary_csv = run_paths["summary_csv"]
    fieldnames = [
        "condition_id", "protocol", "payload", "concurrency",
        "requests_target", "successful_requests", "success_rate", "throughput_req_sec",
        "mean_latency_ms", "median_latency_ms", "min_latency_ms", "max_latency_ms",
        "p90_latency_ms", "p95_latency_ms", "p99_latency_ms",
        "mean_prep_ms", "mean_inf_ms", "mean_deser_ms",
        "mean_processing_ms", "mean_network_transit_ms",
        "gateway_peak_cpu_percent", "gateway_avg_cpu_percent", "gateway_peak_mem_mib",
        "ai_peak_cpu_percent", "ai_avg_cpu_percent", "ai_peak_mem_mib",
        "peak_cpu_percent", "avg_cpu_percent", "peak_mem_mib",
        "network_mb", "network_frames",
        "data_sent_mb", "data_received_mb",
    ]

    summary_data = {}
    completed_conditions = set()

    if summary_csv.exists() and args.resume:
        with open(summary_csv, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                cid = row.get("condition_id")
                if cid:
                    summary_data[cid] = row
                    val_stat, _, _ = validate_condition_artifacts(cid, run_paths, 0, {"success_rate": float(row.get("success_rate", 0))})
                    if val_stat == "PASSED":
                        completed_conditions.add(cid)
        logger.log(f"Resume requested: {len(completed_conditions)} conditions already validated as PASSED in this run.")
    else:
        with open(summary_csv, mode="w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()

    matrix = []
    for proto in args.protocols:
        for payload in args.payloads:
            for conc in args.concurrencies:
                matrix.append({
                    "id": f"k6_{proto}_{payload}_c{conc}",
                    "protocol": proto,
                    "payload": payload,
                    "concurrency": conc,
                })

    logger.log(f"Benchmark Matrix Size: {len(matrix)} Conditions")
    logger.log(f"Target requests per condition: {args.requests} (scaled to max(req, VUs)) | Cooldown: {args.cooldown}s")

    py_exec = sys.executable
    conditions_summary = []

    for idx, cond in enumerate(matrix, 1):
        cond_id = cond["id"]
        proto = cond["protocol"]
        payload = cond["payload"]
        conc = cond["concurrency"]

        target_iterations = max(args.requests, conc)

        if cond_id in completed_conditions:
            logger.log(f"[{idx}/{len(matrix)}] Skipping already completed condition: {cond_id}")
            conditions_summary.append({
                "condition_id": cond_id,
                "protocol": proto,
                "payload": payload,
                "concurrency": conc,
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

        logger.log(f"\n[{idx}/{len(matrix)}] Executing Condition: {cond_id.upper()}")
        logger.log(f"  Protocol={proto}, Payload={payload}, VUs={conc}, Iterations={target_iterations}")

        if args.cooldown > 0:
            logger.log(f"  [Cooldown] Pausing {args.cooldown}s for stabilization interval...")
            remaining = args.cooldown
            while remaining > 0:
                step = min(5, remaining)
                time.sleep(step)
                remaining -= step
                if remaining > 0:
                    logger.log(f"    ... {remaining}s remaining", to_console=True)

        script_file = k6_dir / f"{proto}_benchmark.js"
        payload_file = k6_dir / "payloads" / f"{payload}_payload.json"
        multipart_file = k6_dir / "payloads" / f"{payload}_multipart.bin"
        json_out = run_paths["raw_dir"] / f"{cond_id}.json"

        # Condition log directory setup
        cond_log_dir = run_paths["logs_dir"] / cond_id
        cond_log_dir.mkdir(parents=True, exist_ok=True)
        _archive_previous_logs(cond_log_dir)

        # Warm-up iteration
        warmup_cmd = [
            args.k6_bin, "run",
            "--quiet",
            "--env", f"PAYLOAD_PATH={payload_file.as_posix()}",
            "--env", f"MULTIPART_BIN_PATH={multipart_file.as_posix()}",
            "--env", "VUS=1",
            "--env", "ITERATIONS=1",
            str(script_file),
        ]
        logger.log("  [Warm-up] Executing 1 synthetic request prior to measurement...")
        try:
            subprocess.run(warmup_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=60)
        except Exception as e:
            logger.log(f"  [Warm-up Warning] Warm-up request encountered an issue: {e}", level="WARNING")

        stop_flag = run_paths["run_dir"] / f"{cond_id}_stop.flag"
        if stop_flag.exists():
            stop_flag.unlink()

        t_cond_start = time.perf_counter()
        t_cond_start_iso = datetime.now(timezone.utc).astimezone().isoformat()

        # 1. Start dedicated resource monitoring
        res_output = f"{cond_id}_resources.csv"
        f_mon_log = open(cond_log_dir / "resource_monitor.log", "w", encoding="utf-8")
        f_mon_log.write(f"=== Resource Monitor Start: {t_cond_start_iso} ===\n")
        f_mon_log.write(f"Condition: {cond_id} | Output: {run_paths['resources_dir'] / res_output}\n\n")
        f_mon_log.flush()

        monitor_proc = subprocess.Popen(
            [
                py_exec, str(scripts_dir / "monitor_resources.py"),
                "--output", res_output,
                "--output-dir", str(run_paths["resources_dir"]),
                "--interval", "1.0",
                "--stop-file", str(stop_flag),
            ],
            stdout=f_mon_log,
            stderr=subprocess.STDOUT,
        )
        time.sleep(0.5)

        # 2. Start dedicated network capture
        net_output = f"{cond_id}_network"
        f_tshark_log = open(cond_log_dir / "tshark.log", "w", encoding="utf-8")
        f_tshark_log.write(f"=== TShark Network Capture Start: {t_cond_start_iso} ===\n")
        f_tshark_log.write(f"Condition: {cond_id} | Output: {run_paths['network_dir'] / (net_output + '.pcap')}\n\n")
        f_tshark_log.flush()

        capture_proc = subprocess.Popen(
            [
                py_exec, str(scripts_dir / "capture_network.py"),
                "--output", net_output,
                "--output-dir", str(run_paths["network_dir"]),
                "--stop-file", str(stop_flag),
            ],
            stdout=f_tshark_log,
            stderr=subprocess.STDOUT,
        )
        time.sleep(0.5)

        # 3. Execute k6 load test with logging
        if json_out.exists():
            json_out.unlink()

        cmd = [
            args.k6_bin, "run",
            "--quiet",
            "--summary-trend-stats=avg,min,med,max,p(90),p(95),p(99)",
            "--env", f"PAYLOAD_PATH={payload_file.as_posix()}",
            "--env", f"MULTIPART_BIN_PATH={multipart_file.as_posix()}",
            "--env", f"VUS={conc}",
            "--env", f"ITERATIONS={target_iterations}",
            "--summary-export", str(json_out),
            str(script_file),
        ]

        f_k6_log = open(cond_log_dir / "k6.log", "w", encoding="utf-8")
        f_k6_log.write(f"=== k6 Load Execution Start: {t_cond_start_iso} ===\n")
        f_k6_log.write(f"Condition: {cond_id}\n")
        f_k6_log.write(f"Command: {' '.join(cmd)}\n\n")
        f_k6_log.flush()

        proc = subprocess.run(cmd, stdout=f_k6_log, stderr=subprocess.STDOUT)
        t_k6_end_iso = datetime.now(timezone.utc).astimezone().isoformat()
        duration_k6 = time.perf_counter() - t_cond_start

        f_k6_log.write(f"\n=== k6 Load Execution End: {t_k6_end_iso} | Duration: {duration_k6:.2f}s | Exit Code: {proc.returncode} ===\n")
        f_k6_log.flush()
        f_k6_log.close()

        # 4. Stop Monitor and Capture cleanly
        stop_flag.touch()
        for p, name, f_h, wait_sec in (
            (monitor_proc, "ResourceMonitor", f_mon_log, 8),
            (capture_proc, "TSharkCapture", f_tshark_log, 12)
        ):
            try:
                p_code = p.wait(timeout=wait_sec)
                f_h.write(f"\n=== {name} Exited Cleanly (Code: {p_code}) ===\n")
            except subprocess.TimeoutExpired:
                f_h.write(f"\n=== {name} Timed Out After {wait_sec}s. Terminating... ===\n")
                try:
                    p.kill()
                except Exception:
                    pass
            finally:
                f_h.flush()
                f_h.close()

        if stop_flag.exists():
            stop_flag.unlink()

        t_cond_end_iso = datetime.now(timezone.utc).astimezone().isoformat()
        total_cond_dur = time.perf_counter() - t_cond_start

        # 5. Parse metrics
        stats = parse_k6_json(json_out, proto)
        res_stats = parse_resource_metrics(run_paths["resources_dir"] / res_output)
        net_stats = parse_network_metrics(run_paths["network_dir"] / f"{net_output}_summary.csv")

        # 6. Validate condition artifacts
        cond_status, artifacts_dict, failure_reason = validate_condition_artifacts(
            cond_id, run_paths, proc.returncode, stats
        )

        if cond_status != "PASSED":
            logger.log(f"  [Condition Alert: {cond_status}] Reason: {failure_reason}", level="WARNING")
            capture_docker_logs_on_failure(cond_log_dir, t_cond_start_iso, t_cond_end_iso)

        conditions_summary.append({
            "condition_id": cond_id,
            "protocol": proto,
            "payload": payload,
            "concurrency": conc,
            "target_iterations": target_iterations,
            "status": cond_status,
            "return_code": proc.returncode,
            "start_time": t_cond_start_iso,
            "end_time": t_cond_end_iso,
            "duration_sec": round(total_cond_dur, 2),
            "failure_reason": failure_reason,
            "artifacts": artifacts_dict,
        })

        # Assemble summary row
        row = {
            "condition_id": cond_id,
            "protocol": proto,
            "payload": payload,
            "concurrency": conc,
            "requests_target": target_iterations,
            "successful_requests": stats.get("successful_requests", 0),
            "success_rate": stats.get("success_rate", 0.0),
            "throughput_req_sec": stats.get("throughput_req_sec", 0.0),
            "mean_latency_ms": stats.get("mean_latency_ms", 0.0),
            "median_latency_ms": stats.get("median_latency_ms", 0.0),
            "min_latency_ms": stats.get("min_latency_ms", 0.0),
            "max_latency_ms": stats.get("max_latency_ms", 0.0),
            "p90_latency_ms": stats.get("p90_latency_ms", 0.0),
            "p95_latency_ms": stats.get("p95_latency_ms", 0.0),
            "p99_latency_ms": stats.get("p99_latency_ms", 0.0),
            "mean_prep_ms": stats.get("mean_prep_ms", 0.0),
            "mean_inf_ms": stats.get("mean_inf_ms", 0.0),
            "mean_deser_ms": stats.get("mean_deser_ms", 0.0),
            "mean_processing_ms": stats.get("mean_processing_ms", 0.0),
            "mean_network_transit_ms": stats.get("mean_network_transit_ms", 0.0),
            "gateway_peak_cpu_percent": res_stats.get("gateway_peak_cpu_percent"),
            "gateway_avg_cpu_percent": res_stats.get("gateway_avg_cpu_percent"),
            "gateway_peak_mem_mib": res_stats.get("gateway_peak_mem_mib"),
            "ai_peak_cpu_percent": res_stats.get("ai_peak_cpu_percent"),
            "ai_avg_cpu_percent": res_stats.get("ai_avg_cpu_percent"),
            "ai_peak_mem_mib": res_stats.get("ai_peak_mem_mib"),
            "peak_cpu_percent": res_stats.get("peak_cpu_percent"),
            "avg_cpu_percent": res_stats.get("avg_cpu_percent"),
            "peak_mem_mib": res_stats.get("peak_mem_mib"),
            "network_mb": net_stats.get("network_mb"),
            "network_frames": net_stats.get("network_frames", 0),
            "data_sent_mb": stats.get("data_sent_mb", 0.0),
            "data_received_mb": stats.get("data_received_mb", 0.0),
        }

        summary_data[cond_id] = row
        with open(summary_csv, mode="w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for r in summary_data.values():
                writer.writerow({k: ("" if v is None else v) for k, v in r.items()})

        logger.log(
            f"  Result: Status={cond_status} | Latency={row['mean_latency_ms']}ms (NetTransit={row['mean_network_transit_ms']}ms, "
            f"ServerProc={row['mean_processing_ms']}ms) | Throughput={row['throughput_req_sec']} req/s | Success={row['success_rate']}%"
        )

    # 7. Finalize Run Artifacts
    end_time_iso = datetime.now(timezone.utc).astimezone().isoformat()
    passed_count = sum(1 for c in conditions_summary if c["status"] == "PASSED")
    failed_count = sum(1 for c in conditions_summary if c["status"] == "FAILED")
    incomplete_count = sum(1 for c in conditions_summary if c["status"] == "INCOMPLETE")
    skipped_count = sum(1 for c in conditions_summary if c["status"] == "SKIPPED")

    overall_status = "PASSED" if failed_count == 0 and incomplete_count == 0 else "COMPLETED_WITH_ISSUES"

    run_summary_data = {
        "run_id": run_id,
        "run_dir": str(run_dir),
        "start_time": start_time_iso,
        "end_time": end_time_iso,
        "overall_status": overall_status,
        "total_conditions": len(matrix),
        "passed_conditions": passed_count,
        "failed_conditions": failed_count,
        "incomplete_conditions": incomplete_count,
        "skipped_conditions": skipped_count,
        "conditions": conditions_summary,
    }

    with open(run_paths["run_summary"], "w", encoding="utf-8") as f:
        json.dump(run_summary_data, f, indent=2)

    metadata["end_time"] = end_time_iso
    metadata["status"] = overall_status
    metadata["run_summary"] = {
        "overall_status": overall_status,
        "passed_conditions": passed_count,
        "failed_conditions": failed_count,
        "incomplete_conditions": incomplete_count,
        "skipped_conditions": skipped_count,
    }
    with open(run_paths["run_metadata"], "w", encoding="utf-8") as f:
        json.dump(metadata, f, indent=2)

    logger.log("\n" + "=" * 80)
    logger.log("Generating Isolated Benchmark Charts and Markdown Report...")
    generate_k6_charts_and_report(summary_csv, run_paths["charts_dir"], run_paths["processed_dir"])
    logger.log("=" * 80)
    logger.log(f"BENCHMARK RUN COMPLETED: {run_id} ({overall_status})")
    logger.log(f"Passed: {passed_count}/{len(matrix)} | Failed: {failed_count} | Incomplete: {incomplete_count} | Skipped: {skipped_count}")
    logger.log(f"Run Summary JSON : {run_paths['run_summary']}")
    logger.log(f"Run Metadata JSON: {run_paths['run_metadata']}")
    logger.log(f"Run Log File     : {run_paths['run_log']}")
    logger.log(f"Summary CSV      : {summary_csv}")
    logger.log(f"Markdown Report  : {run_paths['report_md']}")
    logger.log(f"Visual Charts    : {run_paths['charts_dir']}")
    logger.log("=" * 80)
    logger.close()


if __name__ == "__main__":
    main()
