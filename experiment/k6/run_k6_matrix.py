"""
run_k6_matrix.py

Orchestrates full experimental matrix execution using Grafana k6:
  2 Protocols (REST, gRPC)
  x 3 Payloads (small, medium, large)
  x 3 Concurrency levels (10, 20, 30 VUs)
  = 18 conditions.

Features:
- Validates Gateway / AI Service health before benchmark execution.
- Employs --no-progress and captured output to prevent Colab terminal lag and browser freezing.
- Automatically scales iterations = max(requests, VUs) to satisfy k6 concurrency rules.
- Aggregates metrics from k6 summary JSON exports into CSV & visual charts.
"""

import sys
import os
import time
import argparse
import subprocess
import json
import csv
import urllib.request
from pathlib import Path
import pandas as pd
import matplotlib.pyplot as plt

project_root = Path(__file__).resolve().parent.parent.parent
k6_dir = project_root / "experiment" / "k6"
results_k6_dir = project_root / "results" / "k6"
raw_dir = results_k6_dir / "raw"
processed_dir = results_k6_dir / "processed"
charts_dir = results_k6_dir / "charts"

PROTOCOLS = ["rest", "grpc"]
PAYLOADS = ["small", "medium", "large"]
CONCURRENCIES = [10, 20, 30]

def check_services_ready(timeout_sec: int = 5) -> bool:
    """Verifies that Gateway & AI Service are running and return HTTP 200 on /ready."""
    try:
        req = urllib.request.Request("http://localhost:8000/ready")
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            return resp.status == 200
    except Exception:
        return False

def parse_k6_json(json_path: Path, proto: str):
    if not json_path.exists():
        return {}

    try:
        with open(json_path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return {}

    metrics = data.get("metrics", {})

    # Determine duration metric name based on protocol
    dur_metric_key = "http_req_duration" if proto == "rest" else "grpc_req_duration"
    dur = metrics.get(dur_metric_key, {}).get("values", {})

    # Diagnostic Server Metrics
    prep = metrics.get("server_preprocessing_ms", {}).get("values", {})
    inf = metrics.get("server_inference_ms", {}).get("values", {})

    # Iteration & Data metrics
    iters = metrics.get("iterations", {}).get("values", {})
    sent = metrics.get("data_sent", {}).get("values", {})
    received = metrics.get("data_received", {}).get("values", {})
    vus = metrics.get("vus", {}).get("values", {})

    total_reqs = iters.get("count", 0)
    failed = metrics.get("http_req_failed", {}).get("values", {}).get("passes", 0) if proto == "rest" else 0
    success = total_reqs - failed
    success_rate = round((success / total_reqs * 100), 2) if total_reqs > 0 else 0.0

    return {
        "total_requests": total_reqs,
        "successful_requests": success,
        "success_rate": success_rate,
        "throughput_req_sec": round(iters.get("rate", 0.0), 2),
        "mean_latency_ms": round(dur.get("avg", 0.0), 2),
        "median_latency_ms": round(dur.get("med", 0.0), 2),
        "min_latency_ms": round(dur.get("min", 0.0), 2),
        "max_latency_ms": round(dur.get("max", 0.0), 2),
        "p90_latency_ms": round(dur.get("p(90)", 0.0), 2),
        "p95_latency_ms": round(dur.get("p(95)", 0.0), 2),
        "p99_latency_ms": round(dur.get("p(99)", 0.0), 2),
        "mean_prep_ms": round(prep.get("avg", 0.0), 2),
        "mean_inf_ms": round(inf.get("avg", 0.0), 2),
        "data_sent_mb": round(sent.get("count", 0) / (1024 * 1024), 2),
        "data_received_mb": round(received.get("count", 0) / (1024 * 1024), 2),
        "max_vus": vus.get("max", 0)
    }

def generate_k6_charts(summary_csv: Path):
    if not summary_csv.exists():
        return
    try:
        df = pd.read_csv(summary_csv)
    except Exception:
        return
    if df.empty:
        return

    # Filter conditions that have positive throughput or latency
    valid_df = df[df["throughput_req_sec"] > 0]
    if valid_df.empty:
        valid_df = df

    charts_dir.mkdir(parents=True, exist_ok=True)
    plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")
    plt.rcParams["font.sans-serif"] = "DejaVu Sans"

    # 1. Latency Chart
    try:
        fig, ax = plt.subplots(figsize=(10, 6))
        pivot_lat = valid_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="mean_latency_ms")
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
        pivot_thru = valid_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="throughput_req_sec")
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

    # 3. Data Transfer Chart
    try:
        fig, ax = plt.subplots(figsize=(10, 6))
        pivot_data = valid_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="data_sent_mb")
        if not pivot_data.empty:
            pivot_data.plot(kind="bar", ax=ax, color=["#F59E0B", "#8B5CF6"], edgecolor="black", width=0.7)
            ax.set_title("k6 Data Sent (MB) Comparison: REST vs gRPC", fontsize=14, pad=15, fontweight="bold")
            ax.set_xlabel("(Payload, Concurrency)", fontsize=11, fontweight="bold")
            ax.set_ylabel("Data Sent (MB)", fontsize=11, fontweight="bold")
            plt.xticks(rotation=45, ha="right")
            plt.tight_layout()
            plt.savefig(charts_dir / "k6_data_transfer_comparison.png", dpi=300)
        plt.close()
    except Exception as e:
        print(f"Failed to generate k6 data chart: {e}")

    print("k6 visualization charts successfully updated in results/k6/charts/.")

def main():
    parser = argparse.ArgumentParser(description="Execute k6 Full Benchmark Matrix.")
    parser.add_argument("--requests", type=int, default=10, help="Base requests per condition (default: 10)")
    parser.add_argument("--cooldown", type=int, default=5, help="Cooldown pause in seconds (default: 5)")
    parser.add_argument("--protocols", nargs="+", default=PROTOCOLS, help="Protocols to test")
    parser.add_argument("--payloads", nargs="+", default=PAYLOADS, help="Payloads to test")
    parser.add_argument("--concurrencies", nargs="+", type=int, default=CONCURRENCIES, help="Concurrencies to test")
    args = parser.parse_args()

    # 1. Pre-flight healthcheck
    print("Checking Gateway & AI Service readiness (http://localhost:8000/ready)...")
    if not check_services_ready():
        print("\n" + "!" * 75)
        print("ERROR: Gateway and/or AI Service is NOT running or not responding!")
        print("Pastikan Anda telah menjalankan Cell 5 di Colab (Launch Services) sebelum menjalankan sel ini.")
        print("!" * 75 + "\n")
        sys.exit(1)
    print("Services are ONLINE and READY!\n")

    raw_dir.mkdir(parents=True, exist_ok=True)
    processed_dir.mkdir(parents=True, exist_ok=True)
    charts_dir.mkdir(parents=True, exist_ok=True)

    summary_csv = processed_dir / "k6_benchmark_matrix_summary.csv"
    fieldnames = [
        "condition_id", "protocol", "payload", "concurrency",
        "requests_target", "successful_requests", "success_rate", "throughput_req_sec",
        "mean_latency_ms", "median_latency_ms", "min_latency_ms", "max_latency_ms",
        "p90_latency_ms", "p95_latency_ms", "p99_latency_ms",
        "mean_prep_ms", "mean_inf_ms",
        "data_sent_mb", "data_received_mb"
    ]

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
                    "concurrency": conc
                })

    print("=" * 75)
    print(f"GRAFANA K6 BENCHMARK MATRIX ({len(matrix)} Conditions)")
    print(f"Target requests per condition: {args.requests} (scaled to max(req, VUs)) | Cooldown: {args.cooldown}s")
    print("=" * 75)

    for idx, cond in enumerate(matrix, 1):
        cond_id = cond["id"]
        proto = cond["protocol"]
        payload = cond["payload"]
        conc = cond["concurrency"]

        # k6 requires iterations >= VUs for shared-iterations executor
        target_iterations = max(args.requests, conc)

        print(f"\n[{idx}/{len(matrix)}] Executing k6 Condition: {cond_id.upper()}")
        print(f"  Protocol={proto}, Payload={payload}, VUs={conc}, Iterations={target_iterations}")

        if args.cooldown > 0:
            time.sleep(args.cooldown)

        script_file = k6_dir / f"{proto}_benchmark.js"
        payload_file = k6_dir / "payloads" / f"{payload}_payload.json"
        json_out = raw_dir / f"{cond_id}.json"

        # --no-progress disables the animated progress bar to prevent Colab terminal freeze
        cmd = [
            "k6", "run",
            "--no-progress",
            "--env", f"PAYLOAD_PATH={payload_file.as_posix()}",
            "--env", f"VUS={conc}",
            "--env", f"ITERATIONS={target_iterations}",
            "--summary-export", str(json_out),
            str(script_file)
        ]

        # Capture output cleanly in background so terminal doesn't flood Colab
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        if proc.returncode != 0:
            # Print brief error diagnosis if failed
            err_line = ""
            for line in proc.stderr.splitlines():
                if "ERRO" in line or "WARN" in line or "error" in line.lower():
                    err_line = line.strip()
                    break
            if not err_line and proc.stderr:
                err_line = proc.stderr.splitlines()[-1].strip()
            print(f"  [k6 status: code {proc.returncode}] {err_line}")

        stats = parse_k6_json(json_out, proto)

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
            "data_sent_mb": stats.get("data_sent_mb", 0.0),
            "data_received_mb": stats.get("data_received_mb", 0.0)
        }

        with open(summary_csv, mode="a", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writerow(row)

        print(f"  Result: Latency={row['mean_latency_ms']}ms | Throughput={row['throughput_req_sec']} req/s | Success={row['success_rate']}%")

    print("\nBenchmark matrix completed. Generating charts...")
    generate_k6_charts(summary_csv)

if __name__ == "__main__":
    main()
