"""
monitor_resources.py

Collects CPU and Memory utilization of the Gateway and AI Service containers
via Docker stats during benchmark executions.
Outputs timestamped metrics into a CSV file in results/resources/.
"""

import sys
import time
import argparse
import subprocess
import csv
import signal
from pathlib import Path
from datetime import datetime, timezone

stop_requested = False

def handle_sig(sig, frame):
    global stop_requested
    stop_requested = True

signal.signal(signal.SIGINT, handle_sig)
signal.signal(signal.SIGTERM, handle_sig)

def get_docker_stats(containers):
    """
    Queries docker stats for specified containers using docker in WSL.
    Returns list of dicts with metrics.
    """
    format_str = "{{.Name}},{{.CPUPerc}},{{.MemUsage}},{{.MemPerc}},{{.NetIO}},{{.BlockIO}}"
    cmd = ["wsl", "docker", "stats", "--no-stream", f"--format={format_str}"] + containers
    
    try:
        res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, check=True)
        lines = res.stdout.strip().splitlines()
        rows = []
        now_ts = datetime.now(timezone.utc).isoformat()
        
        for line in lines:
            parts = [p.strip() for p in line.split(",")]
            if len(parts) >= 6:
                rows.append({
                    "timestamp": now_ts,
                    "container": parts[0],
                    "cpu_percent": parts[1].replace("%", "").strip(),
                    "mem_usage_raw": parts[2].strip(),
                    "mem_percent": parts[3].replace("%", "").strip(),
                    "net_io": parts[4].strip(),
                    "block_io": parts[5].strip()
                })
        return rows
    except Exception as e:
        return []

def main():
    parser = argparse.ArgumentParser(description="Monitor Docker container resource utilization.")
    parser.add_argument("--output", default="pilot_resources.csv", help="Output filename inside results/resources/")
    parser.add_argument("--interval", type=float, default=1.0, help="Sampling interval in seconds (default: 1.0)")
    parser.add_argument("--duration", type=int, default=0, help="Max duration in seconds (0 = run until stopped)")
    parser.add_argument("--stop-file", default="", help="Path to a stop flag file")
    parser.add_argument("--containers", nargs="+", default=["gateway", "ai-service"], help="Containers to monitor")
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parent.parent.parent
    output_dir = project_root / "results" / "resources"
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / args.output
    stop_file_path = Path(args.stop_file) if args.stop_file else None

    print(f"[Resource Monitor] Monitoring containers: {args.containers}")
    print(f"[Resource Monitor] Interval: {args.interval}s, Output: {output_file}")

    file_exists = output_file.exists()
    f = open(output_file, mode="a", newline="", encoding="utf-8")
    fieldnames = ["timestamp", "container", "cpu_percent", "mem_usage_raw", "mem_percent", "net_io", "block_io"]
    writer = csv.DictWriter(f, fieldnames=fieldnames)
    if not file_exists:
        writer.writeheader()

    start_time = time.time()
    count = 0

    try:
        while not stop_requested:
            if stop_file_path and stop_file_path.exists():
                break

            stats = get_docker_stats(args.containers)
            for row in stats:
                writer.writerow(row)
            f.flush()
            count += len(stats)

            if args.duration > 0 and (time.time() - start_time) >= args.duration:
                break

            time.sleep(args.interval)
    finally:
        f.close()
        print(f"[Resource Monitor] Stopped. Total samples collected: {count}")

if __name__ == "__main__":
    main()
