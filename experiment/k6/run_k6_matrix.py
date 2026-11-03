"""
run_k6_matrix.py

Orchestrates full experimental matrix execution using Grafana k6:
  2 Protocols (REST, gRPC)
  x 3 Payloads (small, medium, large)
  x 3 Concurrency levels (10, 20, 30 VUs)
  = 18 conditions.

Features:
- Validates Gateway / AI Service health before benchmark execution.
- Automatically prepares k6 JSON & binary multipart payloads if missing.
- Executes 1 warm-up iteration per condition before recording metrics.
- Records dedicated CPU & Memory utilization via monitor_resources.py.
- Records dedicated network traffic & frame count via capture_network.py (TShark).
- Properly parses k6 --summary-export flat JSON structure (including p(90), p(95), p(99)).
- Generates comparative charts and an analytical Markdown report in results/k6/.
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
import statistics
import urllib.request
from pathlib import Path
import pandas as pd
import matplotlib.pyplot as plt

project_root = Path(__file__).resolve().parent.parent.parent
k6_dir = project_root / "experiment" / "k6"
scripts_dir = project_root / "experiment" / "scripts"
results_dir = project_root / "results"
results_k6_dir = results_dir / "k6"
raw_dir = results_k6_dir / "raw"
processed_dir = results_k6_dir / "processed"
charts_dir = results_k6_dir / "charts"

PROTOCOLS = ["rest", "grpc"]
PAYLOADS = ["small", "medium", "large"]
CONCURRENCIES = [5, 10, 20]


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
    try:
        req = urllib.request.Request("http://localhost:8000/ready")
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            return resp.status == 200
    except Exception:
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
        with open(json_path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return {}

    metrics = data.get("metrics", {})

    dur_metric_key = "http_req_duration" if proto == "rest" else "grpc_req_duration"
    dur = _metric_dict(metrics, dur_metric_key)

    prep = _metric_dict(metrics, "server_preprocessing_ms")
    inf = _metric_dict(metrics, "server_inference_ms")
    deser = _metric_dict(metrics, "server_deserialization_ms")
    tot_proc = _metric_dict(metrics, "server_total_ms")

    iters = _metric_dict(metrics, "iterations")
    sent = _metric_dict(metrics, "data_sent")
    received = _metric_dict(metrics, "data_received")
    vus = _metric_dict(metrics, "vus")
    succ_counter = _metric_dict(metrics, "successful_requests")
    checks = _metric_dict(metrics, "checks")

    total_reqs = int(iters.get("count", 0))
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
    mean_deser = round(float(deser.get("avg", 0.0)), 2)

    raw_tot_proc = float(tot_proc.get("avg", 0.0))
    if raw_tot_proc > 0:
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
        "gateway_peak_cpu_percent": 0.0,
        "gateway_avg_cpu_percent": 0.0,
        "gateway_peak_mem_mib": 0.0,
        "ai_peak_cpu_percent": 0.0,
        "ai_avg_cpu_percent": 0.0,
        "ai_peak_mem_mib": 0.0,
        "peak_cpu_percent": 0.0,
        "avg_cpu_percent": 0.0,
        "peak_mem_mib": 0.0,
    }
    if not res_csv_path.exists():
        return empty_result

    gw_cpus, gw_mems = [], []
    ai_cpus, ai_mems = [], []

    with open(res_csv_path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            container = row.get("container", "").lower()
            try:
                cpu_val = float(row.get("cpu_percent", 0))
            except Exception:
                cpu_val = 0.0

            raw_mem = row.get("mem_usage_raw", "")
            mem_val = 0.0
            m = re.search(r"([\d\.]+)\s*([A-Za-z]+)", raw_mem)
            if m:
                val = float(m.group(1))
                unit = m.group(2).lower()
                if "gib" in unit:
                    val *= 1024
                elif "kib" in unit:
                    val /= 1024
                mem_val = val

            if "gateway" in container:
                gw_cpus.append(cpu_val)
                gw_mems.append(mem_val)
            elif "ai" in container:
                ai_cpus.append(cpu_val)
                ai_mems.append(mem_val)
            else:
                ai_cpus.append(cpu_val)
                ai_mems.append(mem_val)

    all_cpus = gw_cpus + ai_cpus
    all_mems = gw_mems + ai_mems

    return {
        "gateway_peak_cpu_percent": round(max(gw_cpus), 2) if gw_cpus else 0.0,
        "gateway_avg_cpu_percent": round(statistics.mean(gw_cpus), 2) if gw_cpus else 0.0,
        "gateway_peak_mem_mib": round(max(gw_mems), 2) if gw_mems else 0.0,
        "ai_peak_cpu_percent": round(max(ai_cpus), 2) if ai_cpus else 0.0,
        "ai_avg_cpu_percent": round(statistics.mean(ai_cpus), 2) if ai_cpus else 0.0,
        "ai_peak_mem_mib": round(max(ai_mems), 2) if ai_mems else 0.0,
        "peak_cpu_percent": round(max(all_cpus), 2) if all_cpus else 0.0,
        "avg_cpu_percent": round(statistics.mean(all_cpus), 2) if all_cpus else 0.0,
        "peak_mem_mib": round(max(all_mems), 2) if all_mems else 0.0,
    }



def parse_network_metrics(net_summary_path: Path, fallback_mb: float = 0.0) -> dict:
    if not net_summary_path.exists():
        return {"network_mb": round(fallback_mb, 2), "network_frames": 0}

    data = {}
    with open(net_summary_path, mode="r", encoding="utf-8") as f:
        for line in f:
            parts = line.strip().split(",")
            if len(parts) == 2:
                data[parts[0]] = parts[1]

    try:
        mb = float(data.get("total_mb", 0.0))
        frames = int(data.get("total_frames", 0))
        if mb <= 0 and fallback_mb > 0:
            mb = fallback_mb
        return {"network_mb": round(mb, 2), "network_frames": frames}
    except Exception:
        return {"network_mb": round(fallback_mb, 2), "network_frames": 0}


def generate_k6_charts_and_report(summary_csv: Path):
    if not summary_csv.exists():
        return
    try:
        df = pd.read_csv(summary_csv)
    except Exception:
        return
    if df.empty:
        return

    valid_df = df[df["throughput_req_sec"] > 0]
    if valid_df.empty:
        valid_df = df

    # Enforce logical ordering: small -> medium -> large, and numeric concurrency
    valid_df = valid_df.copy()
    payload_order = [p for p in ["small", "medium", "large"] if p in valid_df["payload"].unique()]
    valid_df["payload"] = pd.Categorical(valid_df["payload"], categories=payload_order, ordered=True)
    conc_order = sorted(valid_df["concurrency"].unique())
    valid_df["concurrency"] = pd.Categorical(valid_df["concurrency"], categories=conc_order, ordered=True)
    valid_df = valid_df.sort_values(["payload", "concurrency"])

    charts_dir.mkdir(parents=True, exist_ok=True)
    processed_dir.mkdir(parents=True, exist_ok=True)
    root_charts_dir = project_root / "results" / "charts"
    root_charts_dir.mkdir(parents=True, exist_ok=True)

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
            plt.savefig(root_charts_dir / "response_time_comparison.png", dpi=300)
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
            plt.savefig(root_charts_dir / "throughput_comparison.png", dpi=300)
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
            plt.savefig(root_charts_dir / "network_traffic_comparison.png", dpi=300)
        plt.close()
    except Exception as e:
        print(f"Failed to generate k6 data chart: {e}")

    # 4. Latency Decomposition / Time Breakdown Chart (Network Transit vs Server Processing)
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
                ax_net.set_title("Network Transit Time (ms): REST vs gRPC", fontsize=12, fontweight="bold")
                ax_net.set_xlabel("(Payload, Concurrency)", fontsize=10)
                ax_net.set_ylabel("Network Transit Time (ms)", fontsize=10)
                ax_net.tick_params(axis="x", rotation=45)

            plt.tight_layout()
            plt.savefig(charts_dir / "k6_time_breakdown_comparison.png", dpi=300)
            plt.savefig(root_charts_dir / "time_breakdown_comparison.png", dpi=300)
            plt.close()
        except Exception as e:
            print(f"Failed to generate time breakdown chart: {e}")

    # 5. Separated CPU Utilization (Gateway vs AI Service)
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
            plt.savefig(root_charts_dir / "separated_cpu_comparison.png", dpi=300)
            plt.close()
        except Exception as e:
            print(f"Failed to generate separated CPU chart: {e}")

    # 6. Separated Memory Usage (Gateway vs AI Service)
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
            plt.savefig(root_charts_dir / "separated_memory_comparison.png", dpi=300)
            plt.close()
        except Exception as e:
            print(f"Failed to generate separated memory chart: {e}")

    # 7. Markdown Report
    report_file = processed_dir / "k6_final_benchmark_report.md"
    root_report_file = project_root / "results" / "processed" / "final_benchmark_report.md"
    with open(report_file, mode="w", encoding="utf-8") as f:
        f.write("# Full Experimental Benchmark Report — Grafana k6 (Phase 4)\n\n")
        f.write("## 1. Overview\n")
        f.write(
            "This report presents empirical findings comparing **REST (HTTP/1.1)** against "
            "**gRPC (HTTP/2 + Protobuf)** using **Grafana k6** across 18 experimental conditions.\n\n"
        )
        f.write("## 2. Benchmark Summary Table\n\n")
        headers = list(df.columns)
        f.write("| " + " | ".join(headers) + " |\n")
        f.write("| " + " | ".join(["---"] * len(headers)) + " |\n")
        for _, row in df.iterrows():
            f.write("| " + " | ".join(str(val) for val in row.values) + " |\n")
        f.write("\n\n## 3. Visual Charts\n")
        f.write("- **Response Time**: `results/k6/charts/k6_response_time_comparison.png`\n")
        f.write("- **Throughput**: `results/k6/charts/k6_throughput_comparison.png`\n")
        f.write("- **Time Breakdown**: `results/k6/charts/k6_time_breakdown_comparison.png`\n")
        f.write("- **Separated CPU**: `results/k6/charts/k6_separated_cpu_comparison.png`\n")
        f.write("- **Separated Memory**: `results/k6/charts/k6_separated_memory_comparison.png`\n")
        f.write("- **Network / Data Transfer**: `results/k6/charts/k6_network_traffic_comparison.png`\n")


    try:
        shutil.copyfile(report_file, root_report_file)
        shutil.copyfile(summary_csv, project_root / "results" / "processed" / "benchmark_matrix_summary.csv")
    except Exception:
        pass


def main():
    parser = argparse.ArgumentParser(description="Execute Grafana k6 Full Benchmark Matrix.")
    parser.add_argument("--requests", type=int, default=10, help="Base requests per condition (default: 10)")
    parser.add_argument("--cooldown", type=int, default=30, help="Cooldown pause in seconds (default: 30)")
    parser.add_argument("--protocols", nargs="+", default=PROTOCOLS, help="Protocols to test")
    parser.add_argument("--payloads", nargs="+", default=PAYLOADS, help="Payloads to test")
    parser.add_argument("--concurrencies", nargs="+", type=int, default=CONCURRENCIES, help="Concurrencies to test")
    parser.add_argument("--k6-bin", default="k6", help="Path to k6 binary (default: k6)")
    parser.add_argument("--resume", action="store_true", help="Skip conditions already completed in summary")
    args = parser.parse_args()

    # 1. Resolve k6 binary path
    k6_executable = find_k6_bin(args.k6_bin)
    if not shutil.which(k6_executable) and not Path(k6_executable).exists():
        print(f"ERROR: k6 binary '{args.k6_bin}' not found! Install Grafana k6 or specify via --k6-bin.")
        sys.exit(1)
    args.k6_bin = k6_executable

    # 2. Pre-flight healthcheck
    print("Checking Gateway & AI Service readiness (http://localhost:8000/ready)...")
    if not check_services_ready():
        print("\n" + "!" * 75)
        print("ERROR: Gateway and/or AI Service is NOT running or not responding!")
        print("Pastikan Anda telah menjalankan Cell 5 di Colab (Launch Services) sebelum menjalankan sel ini.")
        print("!" * 75 + "\n")
        sys.exit(1)
    print("Services are ONLINE and READY!\n")

    # 3. Ensure pre-encoded payloads exist
    ensure_payloads_prepared()

    raw_dir.mkdir(parents=True, exist_ok=True)
    processed_dir.mkdir(parents=True, exist_ok=True)
    charts_dir.mkdir(parents=True, exist_ok=True)

    summary_csv = processed_dir / "k6_benchmark_matrix_summary.csv"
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
                    if float(row.get("success_rate", 0)) > 0:
                        completed_conditions.add(cid)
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

    print("=" * 75)
    print(f"GRAFANA K6 BENCHMARK MATRIX ({len(matrix)} Conditions)")
    print(f"Target requests per condition: {args.requests} (scaled to max(req, VUs)) | Cooldown: {args.cooldown}s")
    print("=" * 75)

    py_exec = sys.executable

    for idx, cond in enumerate(matrix, 1):
        cond_id = cond["id"]
        proto = cond["protocol"]
        payload = cond["payload"]
        conc = cond["concurrency"]

        if cond_id in completed_conditions:
            print(f"[{idx}/{len(matrix)}] Skipping already completed condition: {cond_id}")
            continue

        # k6 requires iterations >= VUs for shared-iterations executor
        target_iterations = max(args.requests, conc)

        print(f"\n[{idx}/{len(matrix)}] Executing k6 Condition: {cond_id.upper()}")
        print(f"  Protocol={proto}, Payload={payload}, VUs={conc}, Iterations={target_iterations}")

        if args.cooldown > 0:
            print(f"  [Cooldown] Pausing {args.cooldown}s for GC memory reclamation & connection reset...")
            remaining = args.cooldown
            while remaining > 0:
                step = min(5, remaining)
                time.sleep(step)
                remaining -= step
                if remaining > 0:
                    print(f"    ... {remaining}s remaining", flush=True)

        script_file = k6_dir / f"{proto}_benchmark.js"
        payload_file = k6_dir / "payloads" / f"{payload}_payload.json"
        multipart_file = k6_dir / "payloads" / f"{payload}_multipart.bin"
        json_out = raw_dir / f"{cond_id}.json"

        # Warm-up 1 iteration before starting resource & network monitors
        warmup_cmd = [
            args.k6_bin, "run",
            "--quiet",
            "--env", f"PAYLOAD_PATH={payload_file.as_posix()}",
            "--env", f"MULTIPART_BIN_PATH={multipart_file.as_posix()}",
            "--env", "VUS=1",
            "--env", "ITERATIONS=1",
            str(script_file),
        ]
        subprocess.run(warmup_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        stop_flag = results_dir / f"{cond_id}_stop.flag"
        if stop_flag.exists():
            stop_flag.unlink()

        # 1. Start dedicated resource monitoring
        res_output = f"{cond_id}_resources.csv"
        monitor_proc = subprocess.Popen(
            [
                py_exec, str(scripts_dir / "monitor_resources.py"),
                "--output", res_output,
                "--interval", "1.0",
                "--stop-file", str(stop_flag),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(0.5)

        # 2. Start dedicated network capture
        net_output = f"{cond_id}_network"
        capture_proc = subprocess.Popen(
            [
                py_exec, str(scripts_dir / "capture_network.py"),
                "--output", net_output,
                "--stop-file", str(stop_flag),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(0.5)

        # 3. Execute k6 load test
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

        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        if proc.returncode != 0:
            err_line = ""
            for line in proc.stderr.splitlines():
                if "ERRO" in line or "WARN" in line or "error" in line.lower():
                    err_line = line.strip()
                    break
            if not err_line and proc.stderr:
                err_line = proc.stderr.splitlines()[-1].strip()
            print(f"  [k6 status: code {proc.returncode}] {err_line}")

        # 4. Stop Monitor and Capture cleanly
        stop_flag.touch()
        for p, wait_sec in ((monitor_proc, 8), (capture_proc, 12)):
            try:
                p.wait(timeout=wait_sec)
            except subprocess.TimeoutExpired:
                try:
                    p.kill()
                except Exception:
                    pass

        if stop_flag.exists():
            stop_flag.unlink()

        # 5. Parse and aggregate metrics
        stats = parse_k6_json(json_out, proto)
        res_stats = parse_resource_metrics(results_dir / "resources" / res_output)
        fallback_net_mb = stats.get("data_sent_mb", 0.0) + stats.get("data_received_mb", 0.0)
        net_stats = parse_network_metrics(
            results_dir / "network" / f"{net_output}_summary.csv",
            fallback_mb=fallback_net_mb,
        )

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
            "gateway_peak_cpu_percent": res_stats.get("gateway_peak_cpu_percent", 0.0),
            "gateway_avg_cpu_percent": res_stats.get("gateway_avg_cpu_percent", 0.0),
            "gateway_peak_mem_mib": res_stats.get("gateway_peak_mem_mib", 0.0),
            "ai_peak_cpu_percent": res_stats.get("ai_peak_cpu_percent", 0.0),
            "ai_avg_cpu_percent": res_stats.get("ai_avg_cpu_percent", 0.0),
            "ai_peak_mem_mib": res_stats.get("ai_peak_mem_mib", 0.0),
            "peak_cpu_percent": res_stats.get("peak_cpu_percent", 0.0),
            "avg_cpu_percent": res_stats.get("avg_cpu_percent", 0.0),
            "peak_mem_mib": res_stats.get("peak_mem_mib", 0.0),
            "network_mb": net_stats.get("network_mb", 0.0),
            "network_frames": net_stats.get("network_frames", 0),
            "data_sent_mb": stats.get("data_sent_mb", 0.0),
            "data_received_mb": stats.get("data_received_mb", 0.0),
        }

        summary_data[cond_id] = row
        with open(summary_csv, mode="w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for r in summary_data.values():
                writer.writerow(r)

        print(
            f"  Result: Latency={row['mean_latency_ms']}ms (NetTransit={row['mean_network_transit_ms']}ms, ServerProc={row['mean_processing_ms']}ms) | "
            f"Throughput={row['throughput_req_sec']} req/s | Success={row['success_rate']}% | "
            f"GW_CPU={row['gateway_peak_cpu_percent']}% | AI_CPU={row['ai_peak_cpu_percent']}%"
        )


    print("\n" + "=" * 75)
    print("Generating Final Benchmark Charts and Report (post-experiment)...")
    generate_k6_charts_and_report(summary_csv)
    print("GRAFANA K6 BENCHMARK MATRIX COMPLETED!")
    print(f"Summary CSV      : {summary_csv}")
    print(f"Markdown Report  : {processed_dir / 'k6_final_benchmark_report.md'}")
    print(f"Visual Charts    : {charts_dir}")
    print("=" * 75)


if __name__ == "__main__":
    main()
