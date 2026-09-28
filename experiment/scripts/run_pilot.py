"""
run_pilot.py

Phase 3 Pilot Benchmark Orchestrator.
Coordinates:
1. Background Resource Monitoring (CPU, Memory via Docker stats)
2. Background Network Traffic Capture (Packets, Payload via TShark/Wireshark)
3. REST Benchmark execution
4. Cooldown pause
5. gRPC Benchmark execution
6. Metrics compilation into results/processed/pilot_summary.csv
"""

import sys
import time
import subprocess
import csv
import signal
from pathlib import Path
import statistics

project_root = Path(__file__).resolve().parent.parent.parent

def run_command_stream(cmd, prefix):
    print(f"\n[{prefix}] Running: {' '.join(str(c) for c in cmd)}")
    res = subprocess.run(cmd, text=True)
    if res.returncode != 0:
        print(f"[{prefix}] WARNING: Command exited with code {res.returncode}")
    return res.returncode

def parse_raw_results(csv_path):
    latencies = []
    prep_times = []
    inf_times = []
    success = 0
    total = 0
    
    with open(csv_path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            total += 1
            if row["status"] == "OK":
                success += 1
                latencies.append(float(row["roundtrip_ms"]))
                prep_times.append(float(row["prep_ms"]))
                inf_times.append(float(row["inf_ms"]))
                
    if not latencies:
        return {}

    latencies.sort()
    n = len(latencies)
    p95_idx = min(int(n * 0.95), n - 1)
    p99_idx = min(int(n * 0.99), n - 1)

    return {
        "total_requests": total,
        "successful_requests": success,
        "mean_latency_ms": statistics.mean(latencies),
        "median_latency_ms": statistics.median(latencies),
        "min_latency_ms": min(latencies),
        "max_latency_ms": max(latencies),
        "p95_latency_ms": latencies[p95_idx],
        "p99_latency_ms": latencies[p99_idx],
        "mean_prep_ms": statistics.mean(prep_times) if prep_times else 0.0,
        "mean_inf_ms": statistics.mean(inf_times) if inf_times else 0.0
    }

def main():
    print("=" * 70)
    print("PHASE 3 — PILOT BENCHMARK EXECUTION")
    print("Scenario: Small Payload (10 images), Concurrency: 10, Requests: 10 each")
    print("=" * 70)

    scripts_dir = project_root / "experiment" / "scripts"
    results_dir = project_root / "results"
    
    stop_flag = project_root / "results" / "pilot_stop.flag"
    if stop_flag.exists():
        stop_flag.unlink()

    # 1. Start Resource Monitor in background
    print("\n[STEP 1] Starting Resource Monitor in background...")
    monitor_csv_name = "pilot_resources.csv"
    monitor_proc = subprocess.Popen([
        sys.executable, str(scripts_dir / "monitor_resources.py"),
        "--output", monitor_csv_name,
        "--interval", "1.0",
        "--stop-file", str(stop_flag)
    ])
    time.sleep(2)

    # 2. Start Network Capture in background
    print("\n[STEP 2] Starting Network Capture (TShark) in background...")
    capture_proc = subprocess.Popen([
        sys.executable, str(scripts_dir / "capture_network.py"),
        "--output", "pilot_network",
        "--stop-file", str(stop_flag)
    ])
    time.sleep(2)

    rest_raw_csv = results_dir / "raw" / "rest" / "pilot_rest_raw.csv"
    grpc_raw_csv = results_dir / "raw" / "grpc" / "pilot_grpc_raw.csv"

    try:
        # 3. Execute REST Benchmark
        print("\n[STEP 3] Executing REST Benchmark...")
        run_command_stream([
            sys.executable, str(scripts_dir / "run_benchmark.py"),
            "--protocol", "rest",
            "--manifest", "small",
            "--concurrency", "10",
            "--requests", "10",
            "--warmup", "1",
            "--output", "pilot_rest_raw.csv"
        ], "PILOT-REST")

        # 4. Cooldown pause
        print("\n[STEP 4] Cooldown pause (5 seconds)...")
        time.sleep(5)

        # 5. Execute gRPC Benchmark
        print("\n[STEP 5] Executing gRPC Benchmark...")
        run_command_stream([
            sys.executable, str(scripts_dir / "run_benchmark.py"),
            "--protocol", "grpc",
            "--manifest", "small",
            "--concurrency", "10",
            "--requests", "10",
            "--warmup", "1",
            "--output", "pilot_grpc_raw.csv"
        ], "PILOT-GRPC")

        print("\n[STEP 6] Finalizing background monitoring...")
    finally:
        # Signal stop flag
        stop_flag.touch()
        monitor_proc.wait(timeout=10)
        capture_proc.wait(timeout=15)
        if stop_flag.exists():
            stop_flag.unlink()

    # 7. Aggregate Metrics into Summary Report
    print("\n[STEP 7] Generating Processed Pilot Summary...")
    rest_stats = parse_raw_results(rest_raw_csv)
    grpc_stats = parse_raw_results(grpc_raw_csv)

    processed_dir = results_dir / "processed"
    processed_dir.mkdir(parents=True, exist_ok=True)
    summary_file = processed_dir / "pilot_summary.csv"

    metrics = [
        "total_requests", "successful_requests",
        "mean_latency_ms", "median_latency_ms", "min_latency_ms", "max_latency_ms",
        "p95_latency_ms", "p99_latency_ms", "mean_prep_ms", "mean_inf_ms"
    ]

    with open(summary_file, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["metric", "REST", "gRPC", "difference_ms", "percentage_diff"])
        for m in metrics:
            r_val = rest_stats.get(m, 0.0)
            g_val = grpc_stats.get(m, 0.0)
            if "latency" in m or "ms" in m:
                diff = g_val - r_val
                pct = ((g_val - r_val) / r_val * 100) if r_val != 0 else 0
                writer.writerow([m, f"{r_val:.2f}", f"{g_val:.2f}", f"{diff:.2f}", f"{pct:+.2f}%"])
            else:
                writer.writerow([m, r_val, g_val, "-", "-"])

    print("\n" + "=" * 75)
    print("PILOT BENCHMARK SUMMARY (Small Payload, 10 Concurrency, 10 Requests)")
    print("=" * 75)
    print(f"{'Metric':<25} | {'REST':<15} | {'gRPC':<15} | {'Diff (gRPC-REST)':<15}")
    print("-" * 75)
    for m in metrics:
        r_val = rest_stats.get(m, 0.0)
        g_val = grpc_stats.get(m, 0.0)
        if "latency" in m or "ms" in m:
            diff = g_val - r_val
            pct = ((g_val - r_val) / r_val * 100) if r_val != 0 else 0
            print(f"{m:<25} | {r_val:>12.2f} ms | {g_val:>12.2f} ms | {diff:>+10.2f} ms ({pct:+.1f}%)")
        else:
            print(f"{m:<25} | {r_val:>15} | {g_val:>15} | {'-':>15}")
    print("=" * 75)
    print(f"Summary report written to: {summary_file}")
    print("Phase 3 Pilot Benchmark preparation and execution completed successfully!\n")

if __name__ == "__main__":
    main()
