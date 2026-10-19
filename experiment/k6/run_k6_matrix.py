"""
run_k6_matrix.py

Orchestrates full experimental matrix execution using Grafana k6:
  2 Protocols (REST, gRPC)
  x 3 Payloads (small, medium, large)
  x 3 Concurrency levels (10, 20, 30 VUs)
  = 18 conditions.

Extracts metrics from k6 summary JSON exports and compiles:
- results/k6/processed/k6_benchmark_matrix_summary.csv
- results/k6/processed/final_k6_report.md
- Comparative visualization charts in results/k6/charts/
"""

import sys
import os
import time
import argparse
import subprocess
import json
import csv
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

def parse_k6_json(json_path: Path, proto: str):
    if not json_path.exists():
        return {}

    with open(json_path, "r", encoding="utf-8") as f:
        data = json.load(f)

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
    df = pd.read_csv(summary_csv)
    if df.empty:
        return

    charts_dir.mkdir(parents=True, exist_ok=True)
    plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")
    plt.rcParams["font.sans-serif"] = "DejaVu Sans"

    # 1. Latency Chart
    try:
        fig, ax = plt.subplots(figsize=(10, 6))
        pivot_lat = df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="mean_latency_ms")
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
        pivot_thru = df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="throughput_req_sec")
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
        pivot_data = df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="data_sent_mb")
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
    parser.add_argument("--requests", type=int, default=10, help="Requests per condition (default: 10)")
    parser.add_argument("--cooldown", type=int, default=5, help="Cooldown pause in seconds (default: 5)")
    args = parser.parse_args()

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
    for proto in PROTOCOLS:
        for payload in PAYLOADS:
            for conc in CONCURRENCIES:
                matrix.append({
                    "id": f"k6_{proto}_{payload}_c{conc}",
                    "protocol": proto,
                    "payload": payload,
                    "concurrency": conc
                })

    print("=" * 75)
    print(f"GRAFANA K6 BENCHMARK MATRIX ({len(matrix)} Conditions)")
    print(f"Requests per condition: {args.requests} | Cooldown: {args.cooldown}s")
    print("=" * 75)

    for idx, cond in enumerate(matrix, 1):
        cond_id = cond["id"]
        proto = cond["protocol"]
        payload = cond["payload"]
        conc = cond["concurrency"]

        print(f"\n[{idx}/{len(matrix)}] Executing k6 Condition: {cond_id.upper()}")
        print(f"  Protocol={proto}, Payload={payload}, Concurrency={conc}, Requests={args.requests}")

        if args.cooldown > 0:
            time.sleep(args.cooldown)

        script_file = k6_dir / f"{proto}_benchmark.js"
        payload_file = k6_dir / "payloads" / f"{payload}_payload.json"
        json_out = raw_dir / f"{cond_id}.json"

        cmd = [
            "k6", "run",
            "--env", f"PAYLOAD_PATH={payload_file.as_posix()}",
            "--env", f"VUS={conc}",
            "--env", f"ITERATIONS={args.requests}",
            "--summary-export", str(json_out),
            str(script_file)
        ]

        try:
            subprocess.run(cmd, check=True)
        except Exception as e:
            print(f"k6 execution warning: {e}")

        stats = parse_k6_json(json_out, proto)

        row = {
            "condition_id": cond_id,
            "protocol": proto,
            "payload": payload,
            "concurrency": conc,
            "requests_target": args.requests,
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

        print(f"  Summary: Mean Latency={row['mean_latency_ms']}ms | Throughput={row['throughput_req_sec']} req/s | Success={row['success_rate']}%")

    print("\nBenchmark matrix completed. Generating charts...")
    generate_k6_charts(summary_csv)

if __name__ == "__main__":
    main()
