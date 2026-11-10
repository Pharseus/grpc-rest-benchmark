"""
generate_charts.py

Reads benchmark summary CSV (e.g. results/processed/benchmark_matrix_summary.csv or run-specific CSV)
and generates comparative visualization charts and an analytical Markdown report in results/charts/
and results/processed/.

Applies independent per-metric validity filtering (never drops valid CPU/memory data due to missing throughput),
supports ±1 SD error bars across repetitions when standard deviation columns are present,
and preserves explicit missing values without fabricating zeros.
"""

import sys
import argparse
from pathlib import Path
from typing import Optional
import pandas as pd
import matplotlib.pyplot as plt

project_root = Path(__file__).resolve().parent.parent.parent

def generate_visualizations(
    summary_csv: Path,
    charts_dir: Path,
    processed_dir: Path,
    report_filename: str = "final_benchmark_report.md",
):
    if not summary_csv.exists():
        print(f"Error: {summary_csv} not found.")
        return

    try:
        df = pd.read_csv(summary_csv)
    except Exception as e:
        print(f"Error reading {summary_csv}: {e}")
        return

    if df.empty:
        print(f"Summary CSV {summary_csv} is empty.")
        return

    # Convert numeric columns safely, preserving NaN (never coerce NaN to 0.0)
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
        "mean_outside_handler_residual_ms",
        "sd_outside_handler_residual_ms",
        "mean_network_transit_ms",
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

    # Standardize column naming if needed
    if "mean_estimated_outside_handler_residual_ms" not in df.columns:
        if "mean_outside_handler_residual_ms" in df.columns:
            df["mean_estimated_outside_handler_residual_ms"] = df["mean_outside_handler_residual_ms"]
        elif "mean_network_transit_ms" in df.columns:
            df["mean_estimated_outside_handler_residual_ms"] = df["mean_network_transit_ms"]

    if "sd_estimated_outside_handler_residual_ms" not in df.columns:
        if "sd_outside_handler_residual_ms" in df.columns:
            df["sd_estimated_outside_handler_residual_ms"] = df["sd_outside_handler_residual_ms"]

    if "concurrency" not in df.columns and "vus" in df.columns:
        df["concurrency"] = df["vus"]

    # Order dataframe deterministically by payload then concurrency
    payload_order = [p for p in ["small", "medium", "large"] if p in df["payload"].unique()]
    df["payload"] = pd.Categorical(df["payload"], categories=payload_order, ordered=True)
    conc_order = sorted(df["concurrency"].dropna().unique())
    df["concurrency"] = pd.Categorical(df["concurrency"], categories=conc_order, ordered=True)
    df = df.sort_values(["payload", "concurrency"])

    charts_dir.mkdir(parents=True, exist_ok=True)
    processed_dir.mkdir(parents=True, exist_ok=True)

    # Set aesthetic style
    plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")
    plt.rcParams["font.sans-serif"] = "DejaVu Sans"
    plt.rcParams["axes.edgecolor"] = "#cccccc"
    plt.rcParams["axes.linewidth"] = 0.8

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

    # 1. Response Time / Mean Latency Chart (Filtered independently for latency validity)
    try:
        lat_df = df[df["mean_latency_ms"].notna() & (df["mean_latency_ms"] > 0)].copy()
        if not lat_df.empty:
            fig, ax = plt.subplots(figsize=(10, 6))
            pivot_lat = lat_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="mean_latency_ms", sort=False)
            pivot_lat_sd = (
                lat_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="sd_latency_ms", sort=False)
                if "sd_latency_ms" in lat_df.columns and lat_df["sd_latency_ms"].dropna().sum() > 0
                else None
            )
            pivot_lat.plot(
                kind="bar",
                yerr=pivot_lat_sd,
                capsize=4,
                ax=ax,
                color=["#10B981", "#3B82F6"],
                edgecolor="black",
                width=0.7,
            )
            suffix = _chart_title_suffix(lat_df) if pivot_lat_sd is not None else ""
            ax.set_title(f"Mean Latency (Response Time) Comparison: REST vs gRPC{suffix}", fontsize=14, pad=15, fontweight="bold")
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

    # 2. Throughput Comparison Chart (Filtered independently for throughput validity)
    try:
        thru_df = df[df["throughput_req_sec"].notna() & (df["throughput_req_sec"] > 0)].copy()
        if not thru_df.empty:
            fig, ax = plt.subplots(figsize=(10, 6))
            pivot_thru = thru_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="throughput_req_sec", sort=False)
            pivot_thru_sd = (
                thru_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="sd_throughput_req_sec", sort=False)
                if "sd_throughput_req_sec" in thru_df.columns and thru_df["sd_throughput_req_sec"].dropna().sum() > 0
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
            suffix = _chart_title_suffix(thru_df) if pivot_thru_sd is not None else ""
            ax.set_title(f"Throughput Comparison: REST vs gRPC{suffix}", fontsize=14, pad=15, fontweight="bold")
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

    # 3A. TShark Network Capture Traffic Comparison Chart
    if "network_mb" in df.columns:
        net_df = df[df["network_mb"].notna() & (df["network_mb"] > 0)].copy()
        if not net_df.empty:
            try:
                fig, ax = plt.subplots(figsize=(10, 6))
                pivot_net = net_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="network_mb", sort=False)
                pivot_net_sd = (
                    net_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="sd_network_mb", sort=False)
                    if "sd_network_mb" in net_df.columns and net_df["sd_network_mb"].dropna().sum() > 0
                    else None
                )
                pivot_net.plot(
                    kind="bar",
                    yerr=pivot_net_sd,
                    capsize=4,
                    ax=ax,
                    color=["#10B981", "#3B82F6"],
                    edgecolor="black",
                    width=0.7,
                )
                suffix = _chart_title_suffix(net_df) if pivot_net_sd is not None else ""
                ax.set_title(f"Network Packet Capture Volume (TShark): REST vs gRPC (MiB){suffix}", fontsize=14, pad=15, fontweight="bold")
                ax.set_xlabel("(Payload, Concurrency)", fontsize=11, fontweight="bold")
                ax.set_ylabel("Captured Network Traffic (MiB)", fontsize=11, fontweight="bold")
                plt.xticks(rotation=45, ha="right")
                plt.tight_layout()
                net_capture_chart = charts_dir / "network_capture_traffic_comparison.png"
                plt.savefig(net_capture_chart, dpi=300)
                # Keep legacy name for backward compatibility
                plt.savefig(charts_dir / "network_traffic_comparison.png", dpi=300)
                plt.close()
                print(f"Generated: {net_capture_chart}")
            except Exception as e:
                print(f"Failed to generate network capture chart: {e}")
        else:
            print("[Chart Info] Skipping network capture traffic chart: 'network_mb' has no valid non-zero values.")
    else:
        print("[Chart Info] Skipping network capture traffic chart: 'network_mb' column not found.")

    # 3B. k6 Client Data Sent Comparison Chart (Application-layer payload sent by k6)
    if "data_sent_mb" in df.columns:
        sent_df = df[df["data_sent_mb"].notna() & (df["data_sent_mb"] > 0)].copy()
        if not sent_df.empty:
            try:
                fig, ax = plt.subplots(figsize=(10, 6))
                pivot_sent = sent_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="data_sent_mb", sort=False)
                pivot_sent_sd = (
                    sent_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="sd_data_sent_mb", sort=False)
                    if "sd_data_sent_mb" in sent_df.columns and sent_df["sd_data_sent_mb"].dropna().sum() > 0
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
                suffix = _chart_title_suffix(sent_df) if pivot_sent_sd is not None else ""
                ax.set_title(f"Client Data Sent Volume (k6 HTTP/gRPC): REST vs gRPC (MiB){suffix}", fontsize=14, pad=15, fontweight="bold")
                ax.set_xlabel("(Payload, Concurrency)", fontsize=11, fontweight="bold")
                ax.set_ylabel("Client Data Sent (MiB)", fontsize=11, fontweight="bold")
                plt.xticks(rotation=45, ha="right")
                plt.tight_layout()
                sent_chart = charts_dir / "k6_client_data_sent_comparison.png"
                plt.savefig(sent_chart, dpi=300)
                plt.close()
                print(f"Generated: {sent_chart}")
            except Exception as e:
                print(f"Failed to generate client data sent chart: {e}")
        else:
            print("[Chart Info] Skipping k6 client data sent chart: 'data_sent_mb' has no valid non-zero values.")
    else:
        print("[Chart Info] Skipping k6 client data sent chart: 'data_sent_mb' column not found.")

    # 4. Latency Decomposition / Time Breakdown Chart (Server Processing vs Estimated Outside-Handler Residual)
    proc_col = "mean_handler_processing_ms" if "mean_handler_processing_ms" in df.columns else "mean_processing_ms"
    res_col = "mean_estimated_outside_handler_residual_ms"
    if proc_col in df.columns or res_col in df.columns:
        try:
            fig, (ax_proc, ax_net) = plt.subplots(1, 2, figsize=(14, 5))
            if proc_col in df.columns:
                proc_df = df[df[proc_col].notna()].copy()
                if not proc_df.empty:
                    piv_proc = proc_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values=proc_col, sort=False)
                    piv_proc_sd = (
                        proc_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="sd_handler_processing_ms", sort=False)
                        if "sd_handler_processing_ms" in proc_df.columns and proc_df["sd_handler_processing_ms"].dropna().sum() > 0
                        else None
                    )
                    piv_proc.plot(
                        kind="bar",
                        yerr=piv_proc_sd,
                        capsize=4,
                        ax=ax_proc,
                        color=["#10B981", "#3B82F6"],
                        edgecolor="black",
                        width=0.7,
                    )
                    ax_proc.set_title("AI Service Handler Processing Time (ms)", fontsize=12, fontweight="bold")
                    ax_proc.set_xlabel("(Payload, Concurrency)", fontsize=10)
                    ax_proc.set_ylabel("Handler Time (ms)", fontsize=10)
                    ax_proc.tick_params(axis='x', rotation=45)

            if res_col in df.columns:
                res_df = df[df[res_col].notna()].copy()
                if not res_df.empty:
                    piv_res = res_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values=res_col, sort=False)
                    piv_res_sd = (
                        res_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="sd_estimated_outside_handler_residual_ms", sort=False)
                        if "sd_estimated_outside_handler_residual_ms" in res_df.columns and res_df["sd_estimated_outside_handler_residual_ms"].dropna().sum() > 0
                        else None
                    )
                    piv_res.plot(
                        kind="bar",
                        yerr=piv_res_sd,
                        capsize=4,
                        ax=ax_net,
                        color=["#10B981", "#3B82F6"],
                        edgecolor="black",
                        width=0.7,
                    )
                    ax_net.set_title("Estimated Outside-Handler Residual Time (ms)", fontsize=12, fontweight="bold")
                    ax_net.set_xlabel("(Payload, Concurrency)", fontsize=10)
                    ax_net.set_ylabel("Outside-Handler Residual (ms)", fontsize=10)
                    ax_net.tick_params(axis='x', rotation=45)

            plt.tight_layout()
            breakdown_chart = charts_dir / "time_breakdown_comparison.png"
            plt.savefig(breakdown_chart, dpi=300)
            plt.close()
            print(f"Generated: {breakdown_chart}")
        except Exception as e:
            print(f"Failed to generate time breakdown chart: {e}")

    # 5. Separated CPU Utilization (Gateway vs AI Service) - Filtered independently
    if "gateway_peak_cpu_percent" in df.columns or "ai_peak_cpu_percent" in df.columns:
        try:
            fig, (ax_gw, ax_ai) = plt.subplots(1, 2, figsize=(14, 5))
            if "gateway_peak_cpu_percent" in df.columns:
                gw_cpu_df = df[df["gateway_peak_cpu_percent"].notna()].copy()
                if not gw_cpu_df.empty:
                    pivot_gw_cpu = gw_cpu_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="gateway_peak_cpu_percent", sort=False)
                    pivot_gw_cpu_sd = (
                        gw_cpu_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="gateway_peak_cpu_sd_percent", sort=False)
                        if "gateway_peak_cpu_sd_percent" in gw_cpu_df.columns and gw_cpu_df["gateway_peak_cpu_sd_percent"].dropna().sum() > 0
                        else None
                    )
                    pivot_gw_cpu.plot(
                        kind="bar",
                        yerr=pivot_gw_cpu_sd,
                        capsize=4,
                        ax=ax_gw,
                        color=["#10B981", "#3B82F6"],
                        edgecolor="black",
                        width=0.7,
                    )
                    ax_gw.set_title("Gateway Sampled Peak CPU Utilization (%)", fontsize=12, fontweight="bold")
                    ax_gw.set_xlabel("(Payload, Concurrency)", fontsize=10)
                    ax_gw.set_ylabel("Gateway Sampled Peak CPU %", fontsize=10)
                    ax_gw.tick_params(axis='x', rotation=45)

            if "ai_peak_cpu_percent" in df.columns:
                ai_cpu_df = df[df["ai_peak_cpu_percent"].notna()].copy()
                if not ai_cpu_df.empty:
                    pivot_ai_cpu = ai_cpu_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="ai_peak_cpu_percent", sort=False)
                    pivot_ai_cpu_sd = (
                        ai_cpu_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="ai_peak_cpu_sd_percent", sort=False)
                        if "ai_peak_cpu_sd_percent" in ai_cpu_df.columns and ai_cpu_df["ai_peak_cpu_sd_percent"].dropna().sum() > 0
                        else None
                    )
                    pivot_ai_cpu.plot(
                        kind="bar",
                        yerr=pivot_ai_cpu_sd,
                        capsize=4,
                        ax=ax_ai,
                        color=["#10B981", "#3B82F6"],
                        edgecolor="black",
                        width=0.7,
                    )
                    ax_ai.set_title("AI Service Sampled Peak CPU Utilization (%)", fontsize=12, fontweight="bold")
                    ax_ai.set_xlabel("(Payload, Concurrency)", fontsize=10)
                    ax_ai.set_ylabel("AI Service Sampled Peak CPU %", fontsize=10)
                    ax_ai.tick_params(axis='x', rotation=45)

            plt.tight_layout()
            sep_cpu_chart = charts_dir / "separated_cpu_comparison.png"
            plt.savefig(sep_cpu_chart, dpi=300)
            plt.close()
            print(f"Generated: {sep_cpu_chart}")
        except Exception as e:
            print(f"Failed to generate separated CPU chart: {e}")

    # 6. Separated Memory Usage (Gateway vs AI Service) - Filtered independently
    if "gateway_peak_mem_mib" in df.columns or "ai_peak_mem_mib" in df.columns:
        try:
            fig, (ax_gw_m, ax_ai_m) = plt.subplots(1, 2, figsize=(14, 5))
            if "gateway_peak_mem_mib" in df.columns:
                gw_mem_df = df[df["gateway_peak_mem_mib"].notna()].copy()
                if not gw_mem_df.empty:
                    pivot_gw_mem = gw_mem_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="gateway_peak_mem_mib", sort=False)
                    pivot_gw_mem_sd = (
                        gw_mem_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="gateway_peak_mem_sd_mib", sort=False)
                        if "gateway_peak_mem_sd_mib" in gw_mem_df.columns and gw_mem_df["gateway_peak_mem_sd_mib"].dropna().sum() > 0
                        else None
                    )
                    pivot_gw_mem.plot(
                        kind="bar",
                        yerr=pivot_gw_mem_sd,
                        capsize=4,
                        ax=ax_gw_m,
                        color=["#10B981", "#3B82F6"],
                        edgecolor="black",
                        width=0.7,
                    )
                    ax_gw_m.set_title("Gateway Sampled Peak Memory Usage (MiB)", fontsize=12, fontweight="bold")
                    ax_gw_m.set_xlabel("(Payload, Concurrency)", fontsize=10)
                    ax_gw_m.set_ylabel("Gateway Sampled Peak Memory (MiB)", fontsize=10)
                    ax_gw_m.tick_params(axis='x', rotation=45)

            if "ai_peak_mem_mib" in df.columns:
                ai_mem_df = df[df["ai_peak_mem_mib"].notna()].copy()
                if not ai_mem_df.empty:
                    pivot_ai_mem = ai_mem_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="ai_peak_mem_mib", sort=False)
                    pivot_ai_mem_sd = (
                        ai_mem_df.pivot_table(index=["payload", "concurrency"], columns="protocol", values="ai_peak_mem_sd_mib", sort=False)
                        if "ai_peak_mem_sd_mib" in ai_mem_df.columns and ai_mem_df["ai_peak_mem_sd_mib"].dropna().sum() > 0
                        else None
                    )
                    pivot_ai_mem.plot(
                        kind="bar",
                        yerr=pivot_ai_mem_sd,
                        capsize=4,
                        ax=ax_ai_m,
                        color=["#10B981", "#3B82F6"],
                        edgecolor="black",
                        width=0.7,
                    )
                    ax_ai_m.set_title("AI Service Sampled Peak Memory Usage (MiB)", fontsize=12, fontweight="bold")
                    ax_ai_m.set_xlabel("(Payload, Concurrency)", fontsize=10)
                    ax_ai_m.set_ylabel("AI Service Sampled Peak Memory (MiB)", fontsize=10)
                    ax_ai_m.tick_params(axis='x', rotation=45)

            plt.tight_layout()
            sep_mem_chart = charts_dir / "separated_memory_comparison.png"
            plt.savefig(sep_mem_chart, dpi=300)
            plt.close()
            print(f"Generated: {sep_mem_chart}")
        except Exception as e:
            print(f"Failed to generate separated memory chart: {e}")

    # 7. Generate Markdown Report
    report_file = processed_dir / report_filename
    with open(report_file, mode="w", encoding="utf-8") as f:
        f.write("# Experimental Benchmark Report\n\n")
        f.write("## 1. Overview\n")
        f.write("This report presents empirical findings comparing **REST (HTTP/1.1)** against **gRPC (HTTP/2 + Protobuf)** across benchmark conditions.\n\n")
        f.write("## 2. Benchmark Summary Table\n\n")

        headers = list(df.columns)
        f.write("| " + " | ".join(headers) + " |\n")
        f.write("| " + " | ".join(["---"] * len(headers)) + " |\n")
        for _, row in df.iterrows():
            formatted_vals = []
            for v in row.values:
                if pd.isna(v):
                    formatted_vals.append("N/A")
                elif isinstance(v, float):
                    formatted_vals.append(f"{v:.2f}")
                else:
                    formatted_vals.append(str(v))
            f.write("| " + " | ".join(formatted_vals) + " |\n")

        f.write("\n\n## 3. Visual Charts\n")
        f.write("- **Response Time**: `response_time_comparison.png`\n")
        f.write("- **Throughput**: `throughput_comparison.png`\n")
        f.write("- **Time Breakdown**: `time_breakdown_comparison.png`\n")
        f.write("- **Sampled Peak CPU**: `separated_cpu_comparison.png`\n")
        f.write("- **Sampled Peak Memory**: `separated_memory_comparison.png`\n")
        f.write("- **Network Packet Capture (TShark, MiB)**: `network_capture_traffic_comparison.png`\n")
        f.write("- **Client Data Sent (k6, MiB)**: `k6_client_data_sent_comparison.png`\n")

    print(f"Generated report: {report_file}")

def main():
    parser = argparse.ArgumentParser(description="Generate benchmark visualization charts and report.")
    parser.add_argument("--summary-csv", type=str, default=None, help="Path to input summary CSV.")
    parser.add_argument("--charts-dir", type=str, default=None, help="Path to output charts directory.")
    parser.add_argument("--processed-dir", type=str, default=None, help="Path to output processed directory.")
    args = parser.parse_args()

    summary_path = Path(args.summary_csv).resolve() if args.summary_csv else project_root / "results" / "processed" / "benchmark_matrix_summary.csv"
    charts_path = Path(args.charts_dir).resolve() if args.charts_dir else project_root / "results" / "charts"
    processed_path = Path(args.processed_dir).resolve() if args.processed_dir else project_root / "results" / "processed"

    generate_visualizations(summary_path, charts_path, processed_path)

if __name__ == "__main__":
    main()
