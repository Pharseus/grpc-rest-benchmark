"""
generate_charts.py

Reads results/processed/benchmark_matrix_summary.csv and generates
comparative visualization charts and an analytical Markdown report
in results/charts/ and results/processed/.
"""

import sys
from pathlib import Path
import pandas as pd
import matplotlib.pyplot as plt

project_root = Path(__file__).resolve().parent.parent.parent

def generate_visualizations(summary_csv: Path, charts_dir: Path, processed_dir: Path):
    if not summary_csv.exists():
        print(f"Error: {summary_csv} not found.")
        return

    df = pd.read_csv(summary_csv)
    df = df[df["throughput_req_sec"] > 0].copy()
    if df.empty:
        print("Summary CSV has no valid rows.")
        return

    payload_order = [p for p in ["small", "medium", "large"] if p in df["payload"].unique()]
    df["payload"] = pd.Categorical(df["payload"], categories=payload_order, ordered=True)
    conc_order = sorted(df["concurrency"].unique())
    df["concurrency"] = pd.Categorical(df["concurrency"], categories=conc_order, ordered=True)
    df = df.sort_values(["payload", "concurrency"])

    charts_dir.mkdir(parents=True, exist_ok=True)
    processed_dir.mkdir(parents=True, exist_ok=True)

    # Set aesthetic style
    plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")
    plt.rcParams["font.sans-serif"] = "DejaVu Sans"
    plt.rcParams["axes.edgecolor"] = "#cccccc"
    plt.rcParams["axes.linewidth"] = 0.8

    # 1. Response Time / Mean Latency Chart
    try:
        fig, ax = plt.subplots(figsize=(10, 6))
        pivot_lat = df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="mean_latency_ms", sort=False)
        pivot_lat.plot(kind="bar", ax=ax, color=["#10B981", "#3B82F6"], edgecolor="black", width=0.7)
        ax.set_title("Mean Latency (Response Time) Comparison: REST vs gRPC", fontsize=14, pad=15, fontweight="bold")
        ax.set_xlabel("(Payload, Concurrency)", fontsize=11, fontweight="bold")
        ax.set_ylabel("Mean Latency (ms)", fontsize=11, fontweight="bold")
        plt.xticks(rotation=45, ha="right")
        plt.tight_layout()
        lat_chart = charts_dir / "response_time_comparison.png"
        plt.savefig(lat_chart, dpi=300)
        plt.close()
        print(f"Generated: {lat_chart}")
    except Exception as e:
        print(f"Failed to generate latency chart: {e}")

    # 2. Throughput Comparison Chart
    try:
        fig, ax = plt.subplots(figsize=(10, 6))
        pivot_thru = df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="throughput_req_sec", sort=False)
        pivot_thru.plot(kind="bar", ax=ax, color=["#10B981", "#3B82F6"], edgecolor="black", width=0.7)
        ax.set_title("Throughput Comparison: REST vs gRPC", fontsize=14, pad=15, fontweight="bold")
        ax.set_xlabel("(Payload, Concurrency)", fontsize=11, fontweight="bold")
        ax.set_ylabel("Throughput (Requests/sec)", fontsize=11, fontweight="bold")
        plt.xticks(rotation=45, ha="right")
        plt.tight_layout()
        thru_chart = charts_dir / "throughput_comparison.png"
        plt.savefig(thru_chart, dpi=300)
        plt.close()
        print(f"Generated: {thru_chart}")
    except Exception as e:
        print(f"Failed to generate throughput chart: {e}")

    # 3. Network Traffic Comparison Chart
    net_col = "data_sent_mb" if ("data_sent_mb" in df.columns and df["data_sent_mb"].sum() > 0) else "network_mb"
    if net_col in df.columns and df[net_col].sum() > 0:
        try:
            fig, ax = plt.subplots(figsize=(10, 6))
            pivot_net = df.pivot_table(index=["payload", "concurrency"], columns="protocol", values=net_col, sort=False)
            pivot_net.plot(kind="bar", ax=ax, color=["#10B981", "#3B82F6"], edgecolor="black", width=0.7)
            ax.set_title("Data Transfer Volume Comparison: REST vs gRPC", fontsize=14, pad=15, fontweight="bold")
            ax.set_xlabel("(Payload, Concurrency)", fontsize=11, fontweight="bold")
            ax.set_ylabel("Data Transfer (MB)", fontsize=11, fontweight="bold")
            plt.xticks(rotation=45, ha="right")
            plt.tight_layout()
            net_chart = charts_dir / "network_traffic_comparison.png"
            plt.savefig(net_chart, dpi=300)
            plt.close()
            print(f"Generated: {net_chart}")
        except Exception as e:
            print(f"Failed to generate network chart: {e}")

    # 4. CPU & Memory Utilization
    if "peak_cpu_percent" in df.columns:
        try:
            fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5))
            pivot_cpu = df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="peak_cpu_percent", sort=False)
            pivot_cpu.plot(kind="bar", ax=ax1, color=["#10B981", "#3B82F6"], edgecolor="black", width=0.7)
            ax1.set_title("Peak CPU Utilization (%)", fontsize=12, fontweight="bold")
            ax1.set_xlabel("(Payload, Concurrency)", fontsize=10)
            ax1.set_ylabel("CPU %", fontsize=10)
            ax1.tick_params(axis='x', rotation=45)

            if "peak_mem_mib" in df.columns:
                pivot_mem = df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="peak_mem_mib", sort=False)
                pivot_mem.plot(kind="bar", ax=ax2, color=["#10B981", "#3B82F6"], edgecolor="black", width=0.7)
                ax2.set_title("Peak Memory Usage (MiB)", fontsize=12, fontweight="bold")
                ax2.set_xlabel("(Payload, Concurrency)", fontsize=10)
                ax2.set_ylabel("Memory (MiB)", fontsize=10)
                ax2.tick_params(axis='x', rotation=45)

            plt.tight_layout()
            res_chart = charts_dir / "resource_utilization_comparison.png"
            plt.savefig(res_chart, dpi=300)
            plt.close()
            print(f"Generated: {res_chart}")
        except Exception as e:
            print(f"Failed to generate resource chart: {e}")

    # 5. Generate Markdown Report
    report_file = processed_dir / "final_benchmark_report.md"
    with open(report_file, mode="w", encoding="utf-8") as f:
        f.write("# Full Experimental Benchmark Report (Phase 4)\n\n")
        f.write("## 1. Overview\n")
        f.write(f"This report presents empirical findings comparing **REST (HTTP/1.1)** against **gRPC (HTTP/2 + Protobuf)** across 18 conditions.\n\n")
        f.write("## 2. Benchmark Summary Table\n\n")
        
        # Self-contained markdown table format without tabulate dependency
        headers = list(df.columns)
        f.write("| " + " | ".join(headers) + " |\n")
        f.write("| " + " | ".join(["---"] * len(headers)) + " |\n")
        for _, row in df.iterrows():
            f.write("| " + " | ".join(str(val) for val in row.values) + " |\n")
            
        f.write("\n\n## 3. Visual Charts\n")
        f.write("- **Response Time**: `results/charts/response_time_comparison.png`\n")
        f.write("- **Throughput**: `results/charts/throughput_comparison.png`\n")
        f.write("- **Network Traffic**: `results/charts/network_traffic_comparison.png`\n")
        f.write("- **Resource Utilization**: `results/charts/resource_utilization_comparison.png`\n")

    print(f"Generated report: {report_file}")

def main():
    summary_path = project_root / "results" / "processed" / "benchmark_matrix_summary.csv"
    charts_path = project_root / "results" / "charts"
    processed_path = project_root / "results" / "processed"
    generate_visualizations(summary_path, charts_path, processed_path)

if __name__ == "__main__":
    main()
