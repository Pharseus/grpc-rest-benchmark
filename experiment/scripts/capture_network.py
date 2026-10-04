"""
capture_network.py

Captures packet traffic on the Docker network bridge interface (or loopback in Colab)
using TShark (Wireshark CLI).
Outputs .pcap files and traffic summary statistics into results/network/.
"""

import sys
import time
import argparse
import subprocess
import signal
import re
from pathlib import Path

IS_WINDOWS = sys.platform == "win32"

def find_docker_bridge(network_name: str = "project_ai-network") -> str:
    """
    Finds the Linux bridge network interface corresponding to the Docker network name,
    or falls back to loopback interface if running natively (e.g. Google Colab).
    """
    if IS_WINDOWS:
        cmd = ["wsl", "docker", "network", "inspect", network_name, "--format", "{{.Id}}"]
    else:
        cmd = ["docker", "network", "inspect", network_name, "--format", "{{.Id}}"]
        
    try:
        res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, check=True)
        net_id = res.stdout.strip()
        if net_id:
            return f"br-{net_id[:12]}"
    except Exception:
        pass
    return "any" if IS_WINDOWS else "lo"

def analyze_pcap(pcap_path: str, summary_csv_path: Path):
    """
    Analyzes captured pcap file using tshark summary commands.
    """
    if IS_WINDOWS:
        cmd = ["wsl", "tshark", "-r", pcap_path, "-q", "-z", "io,stat,0"]
    else:
        cmd = ["tshark", "-r", pcap_path, "-q", "-z", "io,stat,0"]

    try:
        res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        lines = res.stdout.strip().splitlines()
        
        total_frames = 0
        total_bytes = 0
        duration_sec = 0.0
        
        for line in lines:
            m = re.search(r"(\d+\.\d+)\s*<>\s*(\d+\.\d+)\s*\|\s*(\d+)\s*\|\s*(\d+)", line)
            if m:
                duration_sec = float(m.group(2))
                total_frames = int(m.group(3))
                total_bytes = int(m.group(4))

        summary_csv_path.parent.mkdir(parents=True, exist_ok=True)
        with open(summary_csv_path, mode="w", newline="", encoding="utf-8") as f:
            f.write("metric,value\n")
            f.write(f"duration_seconds,{duration_sec:.2f}\n")
            f.write(f"total_frames,{total_frames}\n")
            f.write(f"total_bytes,{total_bytes}\n")
            mb = total_bytes / (1024 * 1024)
            f.write(f"total_mb,{mb:.2f}\n")
            if duration_sec > 0:
                f.write(f"throughput_bytes_per_sec,{total_bytes / duration_sec:.2f}\n")
                f.write(f"frames_per_sec,{total_frames / duration_sec:.2f}\n")

        print(f"[Network Capture] Analysis complete: {summary_csv_path}")
        print(f"  Frames: {total_frames:,}, Bytes: {total_bytes:,} ({mb:.2f} MB), Duration: {duration_sec:.2f}s")
    except Exception as e:
        print(f"[Network Capture] Warning: Could not analyze pcap: {e}")

def main():
    parser = argparse.ArgumentParser(description="Capture network traffic with TShark.")
    parser.add_argument("--output", default="pilot_traffic", help="Base filename without extension")
    parser.add_argument("--interface", default="", help="Network interface (default: autodetect bridge)")
    parser.add_argument("--duration", type=int, default=0, help="Duration in seconds (0 = run until stopped)")
    parser.add_argument("--stop-file", default="", help="Path to a stop flag file")
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parent.parent.parent
    network_dir = project_root / "results" / "network"
    network_dir.mkdir(parents=True, exist_ok=True)
    stop_file_path = Path(args.stop_file) if args.stop_file else None

    if not args.interface:
        bridge_iface = find_docker_bridge("project_ai-network")
    else:
        bridge_iface = args.interface

    pcap_filename = f"{args.output}.pcap"
    pcap_path_win = network_dir / pcap_filename
    
    if IS_WINDOWS:
        wsl_root = "/mnt/d/a_kuliah/SEMESTER 7/project"
        pcap_target = f"{wsl_root}/results/network/{pcap_filename}"
        cmd = ["wsl", "tshark", "-i", bridge_iface, "-w", pcap_target]
    else:
        pcap_target = str(network_dir / pcap_filename)
        cmd = ["tshark", "-i", bridge_iface, "-w", pcap_target]
        if bridge_iface == "lo":
            cmd += ["-f", "tcp port 8001 or tcp port 50051"]

    print(f"[Network Capture] Interface: {bridge_iface}")
    print(f"[Network Capture] Output: {pcap_target}")

    if args.duration > 0:
        cmd += ["-a", f"duration:{args.duration}"]

    proc = subprocess.Popen(cmd)

    try:
        if args.duration > 0:
            proc.wait()
        else:
            print("[Network Capture] Capturing... Press Ctrl+C or touch stop-file to stop.")
            while proc.poll() is None:
                if stop_file_path and stop_file_path.exists():
                    break
                time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        print("\n[Network Capture] Stopping capture cleanly...")
        try:
            if IS_WINDOWS:
                subprocess.run(["wsl", "pkill", "-INT", "tshark"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
            else:
                subprocess.run(["pkill", "-INT", "tshark"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
        except Exception:
            pass
        try:
            proc.wait(timeout=5)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass
        time.sleep(1)
        summary_csv = network_dir / f"{args.output}_summary.csv"
        analyze_pcap(pcap_target, summary_csv)

if __name__ == "__main__":
    main()
