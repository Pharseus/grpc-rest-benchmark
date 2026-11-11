#!/usr/bin/env python3
"""
run_experiment.py

Single-Terminal All-In-One Local Experiment Runner.
Undergraduate Thesis:
"Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice"

Experimental Matrix:
- Protocols: REST (HTTP/1.1 multipart) vs gRPC (HTTP/2 protobuf)
- Payload Sizes: Small (1,000,000 B), Medium (2,000,000 B), Large (3,000,000 B)
- Concurrency: 5, 10, 20 Virtual Users (VUs)
- Repetitions: 3 Independent Repetitions per Condition (default: 3)
= 18 Conditions x 3 Repetitions = 54 Independent Executions
"""

import argparse
import csv
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

PROJECT_ROOT = Path(__file__).resolve().parent
EXPERIMENT_DIR = PROJECT_ROOT / "experiment"
K6_DIR = EXPERIMENT_DIR / "k6"
SCRIPTS_DIR = EXPERIMENT_DIR / "scripts"
RESULTS_DIR = PROJECT_ROOT / "results"


def print_banner(
    run_id: str,
    run_dir: Path,
    repetitions: int,
    execution_order: str,
    order_seed: int,
    iterations_per_vu: int = 10,
    max_executions: Optional[int] = None,
):
    limit_line = f"\n  - Session Limit   : Stop after {max_executions} execution(s) (--max-executions)" if max_executions else ""
    banner = f"""
================================================================================
LOCAL BENCHMARK ORCHESTRATOR -- REST vs gRPC (Grafana k6)
Undergraduate Thesis: High-Speed AI Communication in Microservices
================================================================================
Run ID            : {run_id}
Output Directory  : {run_dir}
Tuning Parameters:
  - Protocols       : REST (HTTP/1.1) vs gRPC (HTTP/2)
  - Concurrency     : 5, 10, 20 Virtual Users (VUs)
  - Workload Model  : per-vu-iterations ({iterations_per_vu} iters/VU: VU 5=50, VU 10=100, VU 20=200 reqs)
  - Payload Sizes   : Small (1.00 MB), Medium (2.00 MB), Large (3.00 MB)
  - Conditions      : 18 Conditions x {repetitions} Repetitions = {18 * repetitions} Executions
  - Execution Order : {execution_order} (seed={order_seed}){limit_line}
  - Cooldown Pause  : 30 Seconds (Stabilization Interval)
  - Logging         : Run-level (run.log) & Execution-level (logs/<exec_id>/)
  - Run Isolation   : Enabled (Historical results protected)
================================================================================
"""
    print(banner)


def find_k6_binary() -> str:
    """Locate k6 executable from PATH or standard Windows/Linux locations."""
    if shutil.which("k6"):
        return "k6"

    candidates = [
        Path(r"C:\Program Files\k6\k6.exe"),
        Path(r"C:\Program Files (x86)\k6\k6.exe"),
        Path(os.environ.get("LOCALAPPDATA", "")) / "Programs" / "k6" / "k6.exe",
        Path("/usr/local/bin/k6"),
        Path("/usr/bin/k6"),
    ]
    for p in candidates:
        if p.exists() and p.is_file():
            return str(p)

    return ""


def check_service_ready(url: str = "http://127.0.0.1:8000/ready", timeout_sec: int = 3) -> bool:
    targets = [url, "http://localhost:8000/ready"]
    for target in targets:
        try:
            req = urllib.request.Request(target)
            with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            continue
    return False


def ensure_manifests_and_payloads():
    """Validates that 1MB, 2MB, 3MB manifests and k6 payloads exist and are up-to-date."""
    print("Step 1/4: Checking Manifests and k6 Payloads...")
    manifests = ["small", "medium", "large"]
    manifests_dir = EXPERIMENT_DIR / "manifests"
    payloads_dir = K6_DIR / "payloads"
    verification_file = payloads_dir / "payload_verification_report.json"

    needs_manifests = any(not (manifests_dir / f"{m}.csv").exists() for m in manifests)
    if needs_manifests:
        print("  -> Generating deterministic subset-sum manifests (1MB, 2MB, 3MB)...")
        subprocess.run([sys.executable, str(SCRIPTS_DIR / "generate_manifests.py")], check=True)

    needs_payloads = any(
        not (payloads_dir / f"{m}_payload.json").exists() or not (payloads_dir / f"{m}_multipart.bin").exists()
        for m in manifests
    )
    if not needs_payloads and verification_file.exists():
        try:
            with open(verification_file, "r", encoding="utf-8") as f:
                ver_data = json.load(f)
            for m in manifests:
                curr_sha = hashlib.sha256((manifests_dir / f"{m}.csv").read_bytes()).hexdigest()
                if curr_sha != ver_data.get("payloads", {}).get(m, {}).get("manifest_sha256"):
                    needs_payloads = True
                    break
        except Exception:
            needs_payloads = True
    else:
        needs_payloads = True

    if needs_payloads or needs_manifests:
        print("  -> Pre-building and verifying k6 binary multipart and JSON payloads...")
        subprocess.run([sys.executable, str(K6_DIR / "prepare_payloads.py")], check=True)

    print("  [OK] Manifests and k6 payloads are ready.\n")


def ensure_services_running(auto_start: bool = True) -> bool:
    """Checks if Gateway & AI Service are online. Starts them via Docker Compose if offline."""
    print("Step 2/4: Verifying Microservice Status (http://127.0.0.1:8000/ready)...")
    if check_service_ready():
        print("  [OK] Gateway and AI Service are online and READY.\n")
        return False

    if not auto_start:
        print("  [ERROR] Services are offline and auto-start is disabled.")
        return False

    print("  Services are not running. Attempting auto-start via Docker Compose...")

    started = False
    if sys.platform == "win32":
        try:
            print("  -> Launching via WSL Docker Compose...")
            wsl_path = re.sub(r"^([a-zA-Z]):", lambda m: f"/mnt/{m.group(1).lower()}", PROJECT_ROOT.as_posix())
            wsl_cmd = f"cd '{wsl_path}' && docker compose up -d --build"
            res = subprocess.run(["wsl", "bash", "-c", wsl_cmd], capture_output=True, text=True)
            if res.returncode == 0:
                started = True
        except Exception as e:
            print(f"  -> WSL launch failed: {e}")

    if not started and shutil.which("docker"):
        try:
            print("  -> Launching via native Docker Compose...")
            res = subprocess.run(["docker", "compose", "up", "-d", "--build"], cwd=PROJECT_ROOT, capture_output=True, text=True)
            if res.returncode == 0:
                started = True
        except Exception as e:
            print(f"  -> Native docker launch failed: {e}")

    if not started:
        print("  [ERROR] Could not start Docker containers automatically.")
        print("  Please run 'docker compose up -d' manually in another terminal or WSL.")
        return False

    print("  -> Waiting for services to initialize ResNet-50 and declare /ready (up to 90s)...")
    for i in range(45):
        if check_service_ready():
            print(f"\n  [OK] Services became READY in {i * 2}s!\n")
            return True
        print(".", end="", flush=True)
        time.sleep(2)

    print("\n  [ERROR] Services timed out before becoming ready. Check logs via 'docker compose logs'.")
    return False


def run_benchmarks(
    k6_bin: str,
    iterations_per_vu: int,
    cooldown: int,
    repetitions: int,
    execution_order: str,
    order_seed: int,
    protocols: List[str],
    payloads: List[str],
    concurrencies: List[int],
    resume: bool,
    run_dir: Path,
    run_id: str,
    max_executions: Optional[int] = None,
):
    """Executes the benchmark matrix via run_k6_matrix.py with run isolation."""
    total_execs = len(protocols) * len(payloads) * len(concurrencies) * repetitions
    exec_target_str = f"{max_executions} of {total_execs}" if max_executions else str(total_execs)
    print(f"Step 3/4: Executing Benchmark Matrix ({exec_target_str} Independent Executions)...")
    cmd = [
        sys.executable,
        str(K6_DIR / "run_k6_matrix.py"),
        "--iterations-per-vu",
        str(iterations_per_vu),
        "--cooldown",
        str(cooldown),
        "--repetitions",
        str(repetitions),
        "--execution-order",
        execution_order,
        "--order-seed",
        str(order_seed),
        "--k6-bin",
        k6_bin,
        "--output-dir",
        str(run_dir),
        "--run-id",
        run_id,
        "--protocols",
        *protocols,
        "--payloads",
        *payloads,
        "--concurrencies",
        *[str(c) for c in concurrencies],
    ]
    if resume:
        cmd.append("--resume")
    if max_executions is not None:
        cmd.extend(["--max-executions", str(max_executions)])

    try:
        proc = subprocess.run(cmd)
        if proc.returncode != 0:
            print(f"\n[WARNING] Benchmark runner exited with code {proc.returncode}")
    except KeyboardInterrupt:
        print("\n[INTERRUPTED] Benchmark orchestrator stopped by user (Ctrl+C).")
        sys.exit(130)


def print_summary_table(
    aggregated_csv: Path,
    raw_csv: Path,
    report_md: Path,
    charts_dir: Path,
    run_summary_json: Path,
):
    """Prints a neat ASCII summary table of the aggregated condition results from the isolated run directory."""
    print("\nStep 4/4: Presenting Results...")
    target_csv = aggregated_csv if aggregated_csv.exists() else raw_csv
    if not target_csv.exists():
        print(f"  [!] Summary CSV not found at {target_csv}. Benchmark may have been interrupted.")
        return

    try:
        with open(target_csv, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            rows = list(reader)

        if not rows:
            print("  [!] Summary CSV is empty.")
            return

        print("\n" + "=" * 125)
        print(
            f"{'Condition ID':<18} | {'Proto':<5} | {'Payload':<7} | {'VU':<3} | {'Reps':<4} | "
            f"{'MeanLat(ms)':<11} | {'SD(ms)':<8} | {'Residual':<9} | {'Handler':<9} | {'Req/s':<7} | {'GW CPU%':<7} | {'AI CPU%':<7}"
        )
        print("-" * 125)
        for r in rows:
            cid = r.get("condition_id", r.get("execution_id", "-"))
            proto = r.get("protocol", "-").upper()
            payload = r.get("payload", "-")
            vu = r.get("concurrency", "-")
            reps = f"{r.get('repetitions_completed', '1')}/{r.get('repetitions_configured', '1')}"
            lat = r.get("mean_latency_ms", "-") or "-"
            sd_lat = r.get("sd_latency_ms", "-") or "-"
            res_t = (
                r.get("mean_estimated_outside_handler_residual_ms")
                or r.get("mean_outside_handler_residual_ms")
                or r.get("mean_network_transit_ms")
                or "-"
            )
            proc_t = r.get("mean_handler_processing_ms", r.get("mean_processing_ms", "-")) or "-"
            thru = r.get("throughput_req_sec", "-") or "-"
            gw_cpu = r.get("gateway_peak_cpu_percent", "-") or "-"
            ai_cpu = r.get("ai_peak_cpu_percent", "-") or "-"
            print(
                f"{cid:<18} | {proto:<5} | {payload:<7} | {vu:<3} | {reps:<4} | "
                f"{lat:<11} | {sd_lat:<8} | {res_t:<9} | {proc_t:<9} | {thru:<7} | {gw_cpu:<7} | {ai_cpu:<7}"
            )
        print("=" * 125)

        print(f"[SUMMARY]    Run Summary JSON        : {run_summary_json}")
        print(f"[AGGREGATED] Condition Aggregated CSV: {aggregated_csv}")
        print(f"[RAW EXECS]  Raw Executions CSV      : {raw_csv}")
        print(f"[REPORT]     Detailed Markdown Report: {report_md}")
        print(f"[CHARTS]     Visual Comparison Charts: {charts_dir}")
        print("=" * 95 + "\n")
    except Exception as e:
        print(f"Failed to display summary table: {e}")


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Single-terminal local benchmark orchestrator for REST vs gRPC microservices (54 Executions)."
    )
    parser.add_argument("--iterations-per-vu", type=int, default=10, help="Target iterations per Virtual User (default: 10)")
    parser.add_argument("--requests", type=int, default=None, help="Legacy alias for --iterations-per-vu")
    parser.add_argument("--cooldown", type=int, default=30, help="Cooldown pause in seconds (default: 30)")
    parser.add_argument("--repetitions", type=int, default=3, help="Independent repetitions per condition (default: 3)")
    parser.add_argument(
        "--execution-order",
        choices=["interleaved", "randomized", "sequential"],
        default="interleaved",
        help="Execution ordering strategy across conditions (default: interleaved)",
    )
    parser.add_argument("--order-seed", type=int, default=42, help="Seed for reproducible execution order (default: 42)")
    parser.add_argument("--protocols", nargs="+", default=["rest", "grpc"], help="Protocols to test")
    parser.add_argument("--payloads", nargs="+", default=["small", "medium", "large"], help="Payloads to test")
    parser.add_argument("--concurrencies", nargs="+", type=int, default=[5, 10, 20], help="Concurrencies to test")
    parser.add_argument("--resume", action="store_true", help="Resume and skip previously completed executions in selected run")
    parser.add_argument(
        "--max-executions",
        "--exit-when-iteration",
        dest="max_executions",
        type=int,
        default=None,
        help="Maximum number of executions to run in this session before exiting cleanly (e.g., 18)",
    )
    parser.add_argument("--no-auto-start", action="store_true", help="Do not attempt to auto-start Docker services")
    parser.add_argument("--k6-bin", default="", help="Custom path to k6 binary")
    parser.add_argument("--output-dir", default="", help="Custom run output directory (default: results/runs/<run_id>)")
    parser.add_argument("--run-id", default="", help="Custom identifier for benchmark run")
    return parser


def main():
    parser = build_argument_parser()
    args = parser.parse_args()

    iterations_per_vu = args.iterations_per_vu
    if args.requests is not None:
        iterations_per_vu = args.requests

    if args.output_dir:
        run_dir = Path(args.output_dir).resolve()
        run_id = args.run_id or run_dir.name
    else:
        now_str = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        run_id = args.run_id or f"run_{now_str}"
        run_dir = (RESULTS_DIR / "runs" / run_id).resolve()

    print_banner(
        run_id,
        run_dir,
        args.repetitions,
        args.execution_order,
        args.order_seed,
        iterations_per_vu=iterations_per_vu,
        max_executions=args.max_executions,
    )

    # 1. Locate k6
    k6_bin = args.k6_bin or find_k6_binary()
    if not k6_bin:
        print("[ERROR] Grafana k6 binary not found!")
        print("Please install k6 or specify its path using --k6-bin.")
        sys.exit(1)
    print(f"Found Grafana k6: {k6_bin}\n")

    # 2. Check manifests & payloads
    ensure_manifests_and_payloads()

    # 3. Check / Start services
    services_ready = ensure_services_running(auto_start=not args.no_auto_start)
    if not services_ready and not check_service_ready():
        print("[ABORT] Cannot proceed without active Gateway and AI Service.")
        sys.exit(1)

    # 4. Run benchmarks
    run_benchmarks(
        k6_bin=k6_bin,
        iterations_per_vu=iterations_per_vu,
        cooldown=args.cooldown,
        repetitions=args.repetitions,
        execution_order=args.execution_order,
        order_seed=args.order_seed,
        protocols=args.protocols,
        payloads=args.payloads,
        concurrencies=args.concurrencies,
        resume=args.resume,
        run_dir=run_dir,
        run_id=run_id,
        max_executions=args.max_executions,
    )

    # 5. Display summary from isolated run directory
    aggregated_csv = run_dir / "k6" / "processed" / "k6_condition_aggregated_summary.csv"
    raw_csv = run_dir / "k6" / "processed" / "k6_raw_executions_summary.csv"
    report_md = run_dir / "k6" / "processed" / "k6_final_benchmark_report.md"
    charts_dir = run_dir / "k6" / "charts"
    run_summary_json = run_dir / "run_summary.json"
    print_summary_table(aggregated_csv, raw_csv, report_md, charts_dir, run_summary_json)


if __name__ == "__main__":
    main()
