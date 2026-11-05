#!/usr/bin/env python3
"""
run_experiment.py

Single-Terminal All-In-One Local Experiment Runner.
Undergraduate Thesis:
"Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice"

Experimental Matrix:
- Protocols: REST (HTTP/1.1 multipart) vs gRPC (HTTP/2 protobuf)
- Payload Sizes: Small (~1 MB), Medium (~2 MB), Large (~3 MB)
- Concurrency: 5, 10, 20 Virtual Users (VUs)
= 18 total conditions

Key Features & Enhancements:
1. Run Isolation: Automatically executes into a unique run directory (results/runs/<run_id>/),
   protecting historical benchmark results from being overwritten.
2. Comprehensive Logging: Captures run-level (run.log) and condition-level logs (k6.log,
   resource_monitor.log, tshark.log, docker logs on failure) with return codes.
3. Reproducibility Metadata: Generates run_metadata.json with Git commit, env, and checksums.
4. Artifact Validation: Emits run_summary.json verifying completeness of all 18 conditions.
5. Resume Safety: Supports --resume strictly within the designated run directory.
"""

import sys
import os
import re
import time
import argparse
import subprocess
import shutil
import urllib.request
import csv
import json
from datetime import datetime, timezone
from pathlib import Path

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


def print_banner(run_id: str, run_dir: Path):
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
  - Payload Sizes   : Small (~1 MB), Medium (~2 MB), Large (~3 MB)
  - Matrix Size     : 18 Total Conditions
  - Cooldown Pause  : 30 Seconds (Stabilization Interval)
  - Logging         : Run-level (run.log) & Condition-level (logs/<cond_id>/)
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
    """Validates that 1MB, 2MB, 3MB manifests and k6 payloads exist; generates if missing."""
    print("Step 1/4: Checking Manifests and k6 Payloads...")
    manifests = ["small", "medium", "large"]
    manifests_dir = EXPERIMENT_DIR / "manifests"
    payloads_dir = K6_DIR / "payloads"

    needs_manifests = any(not (manifests_dir / f"{m}.csv").exists() for m in manifests)
    needs_payloads = any(
        not (payloads_dir / f"{m}_payload.json").exists() or not (payloads_dir / f"{m}_multipart.bin").exists()
        for m in manifests
    )

    if needs_manifests:
        print("  -> Generating deterministic manifests (1MB, 2MB, 3MB)...")
        subprocess.run([sys.executable, str(SCRIPTS_DIR / "generate_manifests.py")], check=True)

    if needs_payloads or needs_manifests:
        print("  -> Pre-building k6 binary multipart and JSON payloads...")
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
    # Check if WSL docker is available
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

    # Fallback to native docker compose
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
    requests: int,
    cooldown: int,
    resume: bool,
    run_dir: Path,
    run_id: str
):
    """Executes the full 18-condition benchmark matrix via run_k6_matrix.py with run isolation."""
    print("Step 3/4: Executing Benchmark Matrix (18 Conditions)...")
    cmd = [
        sys.executable,
        str(K6_DIR / "run_k6_matrix.py"),
        "--requests", str(requests),
        "--cooldown", str(cooldown),
        "--k6-bin", k6_bin,
        "--output-dir", str(run_dir),
        "--run-id", run_id,
    ]
    if resume:
        cmd.append("--resume")

    proc = subprocess.run(cmd)
    if proc.returncode != 0:
        print(f"\n[WARNING] Benchmark runner exited with code {proc.returncode}")


def print_summary_table(summary_csv: Path, report_md: Path, charts_dir: Path, run_summary_json: Path):
    """Prints a neat ASCII summary table of the benchmark results from the isolated run directory."""
    print("\nStep 4/4: Presenting Results...")
    if not summary_csv.exists():
        print(f"  [!] Summary CSV not found at {summary_csv}. Benchmark may have been interrupted.")
        return

    try:
        with open(summary_csv, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            rows = list(reader)

        if not rows:
            print("  [!] Summary CSV is empty.")
            return

        print("\n" + "=" * 115)
        print(f"{'Condition ID':<22} | {'Proto':<5} | {'Payload':<7} | {'VU':<3} | {'Latency':<8} | {'NetTransit':<10} | {'ServerProc':<10} | {'Req/s':<7} | {'GW CPU%':<7} | {'AI CPU%':<7}")
        print("-" * 115)
        for r in rows:
            cid = r.get("condition_id", "-")
            proto = r.get("protocol", "-").upper()
            payload = r.get("payload", "-")
            vu = r.get("concurrency", "-")
            lat = r.get("mean_latency_ms", "0")
            net_t = r.get("mean_network_transit_ms", "-")
            proc_t = r.get("mean_processing_ms", "-")
            thru = r.get("throughput_req_sec", "0")
            gw_cpu = r.get("gateway_peak_cpu_percent", r.get("peak_cpu_percent", "-")) or "-"
            ai_cpu = r.get("ai_peak_cpu_percent", r.get("peak_cpu_percent", "-")) or "-"
            print(f"{cid:<22} | {proto:<5} | {payload:<7} | {vu:<3} | {lat:<8} | {net_t:<10} | {proc_t:<10} | {thru:<7} | {gw_cpu:<7} | {ai_cpu:<7}")
        print("=" * 115)

        print(f"[SUMMARY] Run Summary JSON        : {run_summary_json}")
        print(f"[REPORT]  Detailed Markdown Report: {report_md}")
        print(f"[CHARTS]  Visual Comparison Charts: {charts_dir}")
        print(f"[DATA]    Summary CSV             : {summary_csv}")
        print("=" * 90 + "\n")
    except Exception as e:
        print(f"Failed to display summary table: {e}")


def main():
    parser = argparse.ArgumentParser(
        description="Single-terminal local benchmark orchestrator for REST vs gRPC microservices with Run Isolation."
    )
    parser.add_argument("--requests", type=int, default=10, help="Base target requests per condition (default: 10)")
    parser.add_argument("--cooldown", type=int, default=30, help="Cooldown pause in seconds (default: 30)")
    parser.add_argument("--resume", action="store_true", help="Resume and skip previously completed conditions in selected run")
    parser.add_argument("--no-auto-start", action="store_true", help="Do not attempt to auto-start Docker services")
    parser.add_argument("--k6-bin", default="", help="Custom path to k6 binary")
    parser.add_argument("--output-dir", default="", help="Custom run output directory (default: results/runs/<run_id>)")
    parser.add_argument("--run-id", default="", help="Custom identifier for benchmark run")
    args = parser.parse_args()

    # Determine unique run ID and output directory
    if args.output_dir:
        run_dir = Path(args.output_dir).resolve()
        run_id = args.run_id or run_dir.name
    else:
        now_str = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        run_id = args.run_id or f"run_{now_str}"
        run_dir = (RESULTS_DIR / "runs" / run_id).resolve()

    print_banner(run_id, run_dir)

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
        requests=args.requests,
        cooldown=args.cooldown,
        resume=args.resume,
        run_dir=run_dir,
        run_id=run_id,
    )

    # 5. Display summary from isolated run directory
    summary_csv = run_dir / "k6" / "processed" / "k6_benchmark_matrix_summary.csv"
    report_md = run_dir / "k6" / "processed" / "k6_final_benchmark_report.md"
    charts_dir = run_dir / "k6" / "charts"
    run_summary_json = run_dir / "run_summary.json"
    print_summary_table(summary_csv, report_md, charts_dir, run_summary_json)


if __name__ == "__main__":
    main()
