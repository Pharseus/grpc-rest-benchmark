"""
monitor_resources.py

Collects CPU and Memory utilization of the Gateway and AI Service Docker containers
via `docker stats --no-stream` during benchmark executions.
Outputs timestamped container metrics into a CSV file and metadata JSON in the run's resources directory.

Reliability & Measurement Integrity Guarantees:
1. Explicitly identifies the monitored Docker container name and container ID per sample.
2. Never substitutes host process (`psutil`) measurements for Docker container stats.
3. Marks status as UNAVAILABLE if Docker stats cannot be retrieved for the target containers.
4. Signals readiness via `--ready-file` before the measured benchmark begins.
5. Flushes every sample batch to disk and writes a companion `_meta.json` recording
   run_id, sampling_interval_sec, sample_count, start_time, end_time, and status.
"""

import argparse
import csv
import json
import math
import os
import re
import signal
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

stop_requested = False


def handle_sig(sig, frame):
    global stop_requested
    stop_requested = True


signal.signal(signal.SIGINT, handle_sig)
signal.signal(signal.SIGTERM, handle_sig)


def parse_cpu_percent(raw_cpu: Any) -> Optional[float]:
    """
    Parses CPU percentage string or number.
    Returns a finite, non-negative float rounded to 2 decimal places, or None if invalid.
    Strictly rejects inf, -inf, NaN, negative numbers, empty strings, and malformed inputs.
    """
    if raw_cpu is None:
        return None
    raw_str = str(raw_cpu).replace("%", "").strip()
    if not raw_str:
        return None
    try:
        val = float(raw_str)
        if math.isfinite(val) and val >= 0.0:
            return round(val, 2)
        return None
    except (ValueError, TypeError):
        return None


SUPPORTED_MEMORY_UNITS = {
    # Binary units (1 MiB = 1,048,576 bytes; B = Byte)
    "B": lambda v: v / 1_048_576.0,
    "KiB": lambda v: v / 1024.0,
    "kib": lambda v: v / 1024.0,
    "KIB": lambda v: v / 1024.0,
    "MiB": lambda v: v,
    "mib": lambda v: v,
    "MIB": lambda v: v,
    "GiB": lambda v: v * 1024.0,
    "gib": lambda v: v * 1024.0,
    "GIB": lambda v: v * 1024.0,
    # Decimal units with strict capitalization (B = Byte: kB/KB=10^3, MB=10^6, GB=10^9 bytes)
    # Ambiguous or bit-based units (b, Mb, Gb, kb, mb, gb, etc.) are strictly rejected.
    "kB": lambda v: v * 1_000.0 / 1_048_576.0,
    "KB": lambda v: v * 1_000.0 / 1_048_576.0,
    "MB": lambda v: v * 1_000_000.0 / 1_048_576.0,
    "GB": lambda v: v * 1_000_000_000.0 / 1_048_576.0,
}


def parse_memory_to_mib(raw_mem: Any) -> Optional[float]:
    """
    Parses raw memory string (e.g. '15.0MiB / 1GiB', '520MiB', '1.5GiB', '500KiB', '1048576B', '100MB', '1GB', '500kB').
    Returns a finite, non-negative float in MiB rounded to 2 decimal places, or None if invalid.
    Strictly rejects inf, -inf, NaN, negative numbers, empty strings, unknown units, and malformed suffixes.

    Conversions to MiB (1 MiB = 1,048,576 bytes):
      - B          = bytes / 1,048,576
      - KiB        = value / 1,024
      - MiB        = value
      - GiB        = value * 1,024
      - kB, KB     = value * 1,000 / 1,048,576
      - MB         = value * 1,000,000 / 1,048,576
      - GB         = value * 1,000,000,000 / 1,048,576

    Ambiguous or bit-based units (e.g. b, Mb, Gb, mb, gb, kb, Mib, Gib, Kib) are strictly rejected
    to prevent treating bits as bytes or conflating decimal prefixes.
    """
    if raw_mem is None:
        return None
    raw_str = str(raw_mem).strip()
    if not raw_str:
        return None

    # Handle Docker stats format: "USAGE / LIMIT"
    if "/" in raw_str:
        parts = [p.strip() for p in raw_str.split("/")]
        if len(parts) != 2 or not parts[0] or not parts[1]:
            return None
        # Verify limit part is a valid memory quantity with a recognized unit
        m_limit = re.match(r"^([+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?)\s*([a-zA-Z]+)$", parts[1])
        if not m_limit:
            return None
        try:
            lim_val = float(m_limit.group(1))
            if not (math.isfinite(lim_val) and lim_val >= 0.0):
                return None
            if m_limit.group(2) not in SUPPORTED_MEMORY_UNITS:
                return None
        except (ValueError, TypeError):
            return None
        usage_part = parts[0]
    else:
        usage_part = raw_str

    m = re.match(r"^([+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?)\s*([a-zA-Z]+)$", usage_part)
    if not m:
        return None

    try:
        val = float(m.group(1))
        if not (math.isfinite(val) and val >= 0.0):
            return None

        unit = m.group(2)
        if unit not in SUPPORTED_MEMORY_UNITS:
            return None

        res = SUPPORTED_MEMORY_UNITS[unit](val)
        if math.isfinite(res) and res >= 0.0:
            return round(res, 2)
        return None
    except (ValueError, TypeError):
        return None


def _parse_docker_stats_output(stdout_text: str, run_id: str) -> List[Dict[str, str]]:
    lines = stdout_text.strip().splitlines()
    rows: List[Dict[str, str]] = []
    now_ts = datetime.now(timezone.utc).isoformat()
    for line in lines:
        parts = [p.strip() for p in line.split(",")]
        if len(parts) >= 7:
            container_id, container_name, cpu_p, mem_usage, mem_p, net_io, block_io = parts[:7]
            if not container_name or container_name == "--":
                continue
            rows.append({
                "timestamp": now_ts,
                "run_id": run_id,
                "measurement_source": "docker_stats",
                "container_id": container_id,
                "container": container_name.lstrip("/"),
                "cpu_percent": cpu_p.replace("%", "").strip(),
                "mem_usage_raw": mem_usage.strip(),
                "mem_percent": mem_p.replace("%", "").strip(),
                "net_io": net_io.strip(),
                "block_io": block_io.strip(),
            })
    return rows


def get_docker_container_stats(containers: List[str], run_id: str = "") -> List[Dict[str, str]]:
    """
    Queries Docker container statistics strictly via `docker stats --no-stream`.
    Does NOT fall back to host process monitoring (`psutil`), preserving container measurement validity.
    """
    format_str = "{{.ID}},{{.Name}},{{.CPUPerc}},{{.MemUsage}},{{.MemPerc}},{{.NetIO}},{{.BlockIO}}"
    cmd_candidates = []
    if sys.platform == "win32":
        cmd_candidates.append(["wsl", "docker", "stats", "--no-stream", f"--format={format_str}"] + containers)
        cmd_candidates.append(["docker", "stats", "--no-stream", f"--format={format_str}"] + containers)
    else:
        cmd_candidates.append(["docker", "stats", "--no-stream", f"--format={format_str}"] + containers)

    for cmd in cmd_candidates:
        try:
            res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, check=True, timeout=8)
            rows = _parse_docker_stats_output(res.stdout, run_id=run_id)
            if rows:
                return rows
        except Exception:
            continue
    return []


def main(argv: Optional[List[str]] = None):
    global stop_requested
    stop_requested = False

    parser = argparse.ArgumentParser(description="Monitor Docker container resource utilization.")
    parser.add_argument("--output", default="pilot_resources.csv", help="Output filename inside results/resources/")
    parser.add_argument("--output-dir", default="", help="Custom output directory for resource CSV")
    parser.add_argument("--interval", type=float, default=1.0, help="Sampling interval in seconds (default: 1.0)")
    parser.add_argument("--duration", type=int, default=0, help="Max duration in seconds (0 = run until stopped)")
    parser.add_argument("--stop-file", default="", help="Path to a stop flag file")
    parser.add_argument("--ready-file", default="", help="Path to a ready flag file touched after initial sample")
    parser.add_argument("--run-id", default="", help="Unique benchmark execution/run identifier")
    parser.add_argument("--containers", nargs="+", default=["gateway", "ai-service"], help="Docker containers to monitor")
    args = parser.parse_args(argv)

    project_root = Path(__file__).resolve().parent.parent.parent
    output_dir = Path(args.output_dir) if args.output_dir else (project_root / "results" / "resources")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / args.output
    meta_file = output_dir / f"{Path(args.output).stem}_meta.json"

    stop_file_path = Path(args.stop_file) if args.stop_file else None
    ready_file_path = Path(args.ready_file) if args.ready_file else None
    run_id = args.run_id or Path(args.output).stem

    start_time_iso = datetime.now(timezone.utc).astimezone().isoformat()
    print(f"[Resource Monitor] Run ID: {run_id}")
    print(f"[Resource Monitor] Monitoring Docker containers: {args.containers}")
    print(f"[Resource Monitor] Interval: {args.interval}s, Output: {output_file}")

    fieldnames = [
        "timestamp",
        "run_id",
        "measurement_source",
        "container_id",
        "container",
        "cpu_percent",
        "mem_usage_raw",
        "mem_percent",
        "net_io",
        "block_io",
    ]

    f = open(output_file, mode="w", newline="", encoding="utf-8")
    writer = csv.DictWriter(f, fieldnames=fieldnames)
    writer.writeheader()
    f.flush()

    start_monotonic = time.monotonic()
    total_rows = 0
    sampling_ticks = 0
    container_counts: Counter = Counter()
    valid_samples_per_container: Counter = Counter()
    observed_valid_containers: set = set()
    ready_signaled = False

    print(f"[Resource Monitor] Started monitoring process (PID {os.getpid()}). Waiting for valid initial samples...")

    try:
        while not stop_requested:
            tick_start = time.monotonic()
            stats = get_docker_container_stats(args.containers, run_id=run_id)
            if stats:
                sampling_ticks += 1
                for row in stats:
                    writer.writerow(row)
                    c_name = row.get("container", "").lower()
                    container_counts[row["container"]] += 1

                    # Independent strict validation: CPU must be finite & non-negative; Memory must parse to finite MiB
                    cpu_val = parse_cpu_percent(row.get("cpu_percent"))
                    mem_val = parse_memory_to_mib(row.get("mem_usage_raw"))

                    if cpu_val is not None and mem_val is not None:
                        for req_c in args.containers:
                            if req_c.lower() in c_name:
                                observed_valid_containers.add(req_c.lower())
                                valid_samples_per_container[req_c.lower()] += 1

                f.flush()
                total_rows += len(stats)

            # Enforce strict readiness: ALL required containers must have produced at least one valid sample (both CPU and memory valid)
            if not ready_signaled:
                all_required_observed = all(req_c.lower() in observed_valid_containers for req_c in args.containers)
                if all_required_observed:
                    ready_signaled = True
                    if ready_file_path:
                        ready_file_path.parent.mkdir(parents=True, exist_ok=True)
                        ready_info = {
                            "ready": True,
                            "pid": os.getpid(),
                            "timestamp": datetime.now(timezone.utc).astimezone().isoformat(),
                            "containers_verified": sorted(list(observed_valid_containers)),
                            "sampling_ticks_before_ready": sampling_ticks,
                        }
                        ready_file_path.write_text(json.dumps(ready_info, indent=2), encoding="utf-8")
                    print(f"[Resource Monitor] Full readiness verified: valid CPU & memory samples collected for all required containers: {sorted(list(observed_valid_containers))}")
                else:
                    missing = [req_c for req_c in args.containers if req_c.lower() not in observed_valid_containers]
                    print(f"[Resource Monitor] Waiting for valid samples for required containers: missing {missing} (ticks={sampling_ticks})")

            if stop_file_path and stop_file_path.exists():
                break

            if args.duration > 0 and (time.monotonic() - start_monotonic) >= args.duration:
                break

            elapsed_tick = time.monotonic() - tick_start
            sleep_for = max(0.05, args.interval - elapsed_tick)
            if stop_file_path:
                # Poll stop_file in small increments so stopping is responsive
                slept = 0.0
                while slept < sleep_for and not stop_requested:
                    if stop_file_path.exists():
                        break
                    step = min(0.1, sleep_for - slept)
                    time.sleep(step)
                    slept += step
            else:
                time.sleep(sleep_for)
    finally:
        f.flush()
        try:
            os.fsync(f.fileno())
        except OSError:
            pass
        f.close()

        end_time_iso = datetime.now(timezone.utc).astimezone().isoformat()
        duration_sec = round(time.monotonic() - start_monotonic, 3)

        # Final status derives strictly from presence of valid CPU and memory samples across required containers
        num_valid_containers = sum(1 for req_c in args.containers if req_c.lower() in observed_valid_containers)
        if len(args.containers) > 0 and num_valid_containers == len(args.containers):
            status = "VALID"
        elif num_valid_containers > 0:
            status = "INCOMPLETE"
        else:
            status = "UNAVAILABLE"

        effective_sampling_interval = (
            round(duration_sec / sampling_ticks, 3)
            if sampling_ticks > 0 and duration_sec > 0
            else None
        )

        meta_payload: Dict[str, Any] = {
            "run_id": run_id,
            "output_csv": str(output_file),
            "measurement_source": "docker_stats" if total_rows > 0 else "UNAVAILABLE",
            "metric_type": "sampled_peak",
            "sampling_semantics": (
                "Sampled Peak utilization across discrete polling intervals, not continuous absolute peak. "
                "Effective cadence may exceed configured interval due to docker stats delta and WSL invocation overhead."
            ),
            "status": status,
            "readiness_achieved": ready_signaled,
            "containers_requested": args.containers,
            "valid_containers": sorted(list(observed_valid_containers)),
            "samples_per_container": dict(container_counts),
            "valid_samples_per_container": dict(valid_samples_per_container),
            "sampling_ticks": sampling_ticks,
            "total_rows": total_rows,
            "sampling_interval_sec": args.interval,
            "configured_sampling_interval_sec": args.interval,
            "effective_sampling_interval_sec": effective_sampling_interval,
            "start_time": start_time_iso,
            "end_time": end_time_iso,
            "duration_sec": duration_sec,
            "granularity_warning": (
                "Short benchmark duration (< 3s) with periodic docker stats polling yields sparse samples."
                if sampling_ticks < 3
                else None
            ),
        }
        with open(meta_file, mode="w", encoding="utf-8") as mf:
            json.dump(meta_payload, mf, indent=2)

        print(
            f"[Resource Monitor] Stopped ({status}). Total rows: {total_rows} across {sampling_ticks} ticks "
            f"(valid: {dict(valid_samples_per_container)}, total: {dict(container_counts)})"
        )


if __name__ == "__main__":
    main()
