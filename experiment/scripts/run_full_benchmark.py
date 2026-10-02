"""
run_full_benchmark.py

Phase 4 Full Experimental Matrix Orchestrator.
Systematically executes the 18 experimental conditions:
  2 Protocols (REST, gRPC)
  x 3 Payloads (Small 10 img, Medium 50 img, Large 100 img)
  x 3 Concurrency levels (10, 50, 100 virtual users)
  = 18 conditions.

For every condition:
- Records dedicated Docker container CPU and Memory metrics
- Records dedicated network traffic via Wireshark / TShark
- Executes load testing with high precision
- Parses and saves row to results/processed/benchmark_matrix_summary.csv
- Updates visual charts in results/charts/
"""

import sys
import os
import time
import argparse
import subprocess
import csv
import re
from pathlib import Path

project_root = Path(__file__).resolve().parent.parent.parent

PROTOCOLS = ["rest", "grpc"]
PAYLOADS = ["small", "medium", "large"]
CONCURRENCIES = [10, 20, 30]

def parse_benchmark_raw(raw_csv_path: Path):
    if not raw_csv_path.exists():
        return {}

    latencies = []
    prep_times = []
    inf_times = []
    success = 0
    total = 0

    with open(raw_csv_path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            total += 1
            if row["status"] == "OK":
                success += 1
                latencies.append(float(row["roundtrip_ms"]))
                prep_times.append(float(row["prep_ms"]))
                inf_times.append(float(row["inf_ms"]))

    if not latencies:
        return {"total_requests": total, "successful_requests": 0, "success_rate": 0.0}

    latencies.sort()
    n = len(latencies)
    p90_idx = min(int(n * 0.90), n - 1)
    p95_idx = min(int(n * 0.95), n - 1)
    p99_idx = min(int(n * 0.99), n - 1)

    import statistics
    return {
        "total_requests": total,
        "successful_requests": success,
        "success_rate": round(success / total * 100, 2),
        "mean_latency_ms": round(statistics.mean(latencies), 2),
        "median_latency_ms": round(statistics.median(latencies), 2),
        "min_latency_ms": round(min(latencies), 2),
        "max_latency_ms": round(max(latencies), 2),
        "p90_latency_ms": round(latencies[p90_idx], 2),
        "p95_latency_ms": round(latencies[p95_idx], 2),
        "p99_latency_ms": round(latencies[p99_idx], 2),
        "mean_prep_ms": round(statistics.mean(prep_times), 2) if prep_times else 0.0,
        "mean_inf_ms": round(statistics.mean(inf_times), 2) if inf_times else 0.0
    }

def parse_resource_metrics(res_csv_path: Path):
    if not res_csv_path.exists():
        return {"peak_cpu_percent": 0.0, "avg_cpu_percent": 0.0, "peak_mem_mib": 0.0}

    cpu_vals = []
    mem_vals = []

    with open(res_csv_path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            try:
                cpu = float(row.get("cpu_percent", 0))
                cpu_vals.append(cpu)
            except Exception:
                pass

            # Parse memory string e.g. "567.8MiB / 3.825GiB"
            raw_mem = row.get("mem_usage_raw", "")
            m = re.search(r"([\d\.]+)\s*([A-Za-z]+)", raw_mem)
            if m:
                val = float(m.group(1))
                unit = m.group(2).lower()
                if "gib" in unit:
                    val *= 1024
                elif "kib" in unit:
                    val /= 1024
                mem_vals.append(val)

    import statistics
    peak_cpu = max(cpu_vals) if cpu_vals else 0.0
    avg_cpu = statistics.mean(cpu_vals) if cpu_vals else 0.0
    peak_mem = max(mem_vals) if mem_vals else 0.0

    return {
        "peak_cpu_percent": round(peak_cpu, 2),
        "avg_cpu_percent": round(avg_cpu, 2),
        "peak_mem_mib": round(peak_mem, 2)
    }

def parse_network_metrics(net_summary_path: Path):
    if not net_summary_path.exists():
        return {"network_mb": 0.0, "network_frames": 0}

    data = {}
    with open(net_summary_path, mode="r", encoding="utf-8") as f:
        for line in f:
            parts = line.strip().split(",")
            if len(parts) == 2:
                data[parts[0]] = parts[1]

    try:
        mb = float(data.get("total_mb", 0.0))
        frames = int(data.get("total_frames", 0))
        return {"network_mb": round(mb, 2), "network_frames": frames}
    except Exception:
        return {"network_mb": 0.0, "network_frames": 0}

def main():
    parser = argparse.ArgumentParser(description="Execute Phase 4 Full Benchmark Matrix.")
    parser.add_argument("--requests", type=int, default=10, help="Requests per condition (default: 10)")
    parser.add_argument("--cooldown", type=int, default=8, help="Cooldown pause in seconds (default: 8)")
    parser.add_argument("--protocols", nargs="+", default=PROTOCOLS, help="Protocols to test")
    parser.add_argument("--payloads", nargs="+", default=PAYLOADS, help="Payloads to test")
    parser.add_argument("--concurrencies", nargs="+", type=int, default=CONCURRENCIES, help="Concurrencies to test")
    parser.add_argument("--resume", action="store_true", help="Skip conditions already present in summary")
    args = parser.parse_args()

    results_dir = project_root / "results"
    processed_dir = results_dir / "processed"
    processed_dir.mkdir(parents=True, exist_ok=True)
    summary_csv = processed_dir / "benchmark_matrix_summary.csv"

    # Fieldnames for summary
    fieldnames = [
        "condition_id", "protocol", "payload", "concurrency",
        "requests_target", "successful_requests", "success_rate", "throughput_req_sec",
        "mean_latency_ms", "median_latency_ms", "min_latency_ms", "max_latency_ms",
        "p90_latency_ms", "p95_latency_ms", "p99_latency_ms",
        "mean_prep_ms", "mean_inf_ms",
        "peak_cpu_percent", "avg_cpu_percent", "peak_mem_mib",
        "network_mb", "network_frames"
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
                    if float(row.get("success_rate", 0)) > 0:
                        completed_conditions.add(cid)
    else:
        # Fresh benchmark run - initialize clean summary file
        with open(summary_csv, mode="w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()

    scripts_dir = project_root / "experiment" / "scripts"
    py_exec = sys.executable

    # Build sequence of conditions
    matrix = []
    for proto in args.protocols:
        for payload in args.payloads:
            for conc in args.concurrencies:
                cond_id = f"{proto}_{payload}_c{conc}"
                matrix.append({
                    "id": cond_id,
                    "protocol": proto,
                    "payload": payload,
                    "concurrency": conc
                })

    print("=" * 75)
    print(f"PHASE 4 — FULL EXPERIMENTAL BENCHMARK ({len(matrix)} Conditions)")
    print(f"Requests per condition: {args.requests} | Cooldown: {args.cooldown}s")
    print("=" * 75)

    for idx, cond in enumerate(matrix, 1):
        cond_id = cond["id"]
        proto = cond["protocol"]
        payload = cond["payload"]
        conc = cond["concurrency"]

        if cond_id in completed_conditions:
            print(f"[{idx}/{len(matrix)}] Skipping already completed condition: {cond_id}")
            continue

        print(f"\n[{idx}/{len(matrix)}] Executing Condition: {cond_id.upper()}")
        print(f"  Protocol={proto}, Payload={payload}, Concurrency={conc}, Requests={args.requests}")

        # Cooldown to let system stabilize
        if args.cooldown > 0:
            print(f"  Cooling down for {args.cooldown}s...")
            time.sleep(args.cooldown)

        stop_flag = results_dir / f"{cond_id}_stop.flag"
        if stop_flag.exists():
            stop_flag.unlink()

        # 1. Start dedicated resource monitoring
        res_output = f"{cond_id}_resources.csv"
        monitor_proc = subprocess.Popen([
            py_exec, str(scripts_dir / "monitor_resources.py"),
            "--output", res_output,
            "--interval", "1.0",
            "--stop-file", str(stop_flag)
        ])
        time.sleep(1)

        # 2. Start dedicated network capture
        net_output = f"{cond_id}_network"
        capture_proc = subprocess.Popen([
            py_exec, str(scripts_dir / "capture_network.py"),
            "--output", net_output,
            "--stop-file", str(stop_flag)
        ])
        time.sleep(1)

        # 3. Run Benchmark
        raw_output_name = f"{cond_id}.csv"
        raw_csv_path = results_dir / "raw" / proto / raw_output_name
        
        bench_start = time.perf_counter()
        subprocess.run([
            py_exec, str(scripts_dir / "run_benchmark.py"),
            "--protocol", proto,
            "--manifest", payload,
            "--concurrency", str(conc),
            "--requests", str(args.requests),
            "--warmup", "1",
            "--output", raw_output_name
        ])
        bench_duration = time.perf_counter() - bench_start

        # 4. Stop Monitor and Capture cleanly
        stop_flag.touch()
        try:
            monitor_proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            try:
                monitor_proc.kill()
            except Exception:
                pass

        try:
            capture_proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            try:
                capture_proc.kill()
            except Exception:
                pass

        if stop_flag.exists():
            stop_flag.unlink()

        # 5. Extract and aggregate metrics
        bench_stats = parse_benchmark_raw(raw_csv_path)
        throughput = round(bench_stats.get("successful_requests", 0) / bench_duration, 2) if bench_duration > 0 else 0.0

        res_stats = parse_resource_metrics(results_dir / "resources" / res_output)
        net_stats = parse_network_metrics(results_dir / "network" / f"{net_output}_summary.csv")

        row = {
            "condition_id": cond_id,
            "protocol": proto,
            "payload": payload,
            "concurrency": conc,
            "requests_target": args.requests,
            "successful_requests": bench_stats.get("successful_requests", 0),
            "success_rate": bench_stats.get("success_rate", 0.0),
            "throughput_req_sec": throughput,
            "mean_latency_ms": bench_stats.get("mean_latency_ms", 0.0),
            "median_latency_ms": bench_stats.get("median_latency_ms", 0.0),
            "min_latency_ms": bench_stats.get("min_latency_ms", 0.0),
            "max_latency_ms": bench_stats.get("max_latency_ms", 0.0),
            "p90_latency_ms": bench_stats.get("p90_latency_ms", 0.0),
            "p95_latency_ms": bench_stats.get("p95_latency_ms", 0.0),
            "p99_latency_ms": bench_stats.get("p99_latency_ms", 0.0),
            "mean_prep_ms": bench_stats.get("mean_prep_ms", 0.0),
            "mean_inf_ms": bench_stats.get("mean_inf_ms", 0.0),
            "peak_cpu_percent": res_stats.get("peak_cpu_percent", 0.0),
            "avg_cpu_percent": res_stats.get("avg_cpu_percent", 0.0),
            "peak_mem_mib": res_stats.get("peak_mem_mib", 0.0),
            "network_mb": net_stats.get("network_mb", 0.0),
            "network_frames": net_stats.get("network_frames", 0)
        }

        # Update in-memory summary dictionary and write deduplicated CSV
        summary_data[cond_id] = row
        with open(summary_csv, mode="w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for r in summary_data.values():
                writer.writerow(r)

        print(f"  Condition {cond_id} Completed -> Latency Mean: {row['mean_latency_ms']} ms | Throughput: {throughput} req/s | CPU: {row['peak_cpu_percent']}%")

        # Dynamically regenerate charts and report
        try:
            subprocess.run([py_exec, str(scripts_dir / "generate_charts.py")])
        except Exception:
            pass

    print("\n" + "=" * 75)
    print("PHASE 4 BENCHMARK MATRIX RUN COMPLETED!")
    print(f"Aggregated summary table: {summary_csv}")
    print(f"Visual charts generated in: {results_dir / 'charts'}")
    print(f"Analytical report in: {processed_dir / 'final_benchmark_report.md'}")
    print("=" * 75)

if __name__ == "__main__":
    main()
