"""
capture_network.py

Captures packet traffic on the Docker network bridge interface using TShark (Wireshark CLI).
Outputs .pcap files, traffic summary CSV, and capture metadata JSON into the run's network directory.

Reliability & Isolation Guarantees:
1. Filters traffic to benchmark service ports (8000, 8001, 50050, 50051) to exclude unrelated bridge noise.
2. Uses process-specific termination (never global `pkill tshark`) to avoid killing unrelated TShark instances.
3. Signals readiness via `--ready-file` only after TShark has launched and initialized capture.
4. Waits for TShark process exit and PCAP file stabilization before running post-capture analysis.
5. Explicitly distinguishes VALID captures from PARSE_ERROR or INVALID_EMPTY captures; never masks failures as valid zero results.
6. Records capture interface, BPF filter, start/end timestamps, exit code, and run association metadata.
"""

import argparse
import json
import re
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

IS_WINDOWS = sys.platform == "win32"

DEFAULT_BENCHMARK_BPF_FILTER = "tcp port 8000 or tcp port 8001 or tcp port 50050 or tcp port 50051"
PROTOCOL_BPF_FILTERS = {
    "rest": "tcp port 8000 or tcp port 8001",
    "grpc": "tcp port 50050 or tcp port 50051",
}


def to_wsl_path(path: Path) -> str:
    """Converts a Windows Path to a WSL path via wslpath or deterministic /mnt/<drive> mapping."""
    p_posix = path.resolve().as_posix()
    return re.sub(r"^([a-zA-Z]):", lambda m: f"/mnt/{m.group(1).lower()}", p_posix)


def validate_interface_exists(iface: str) -> Tuple[bool, Optional[str]]:
    """
    Validates whether the specified network interface exists and is usable.
    Explicitly rejects loopback ('lo', 'loopback') and catch-all ('any')
    when validating Docker bridge capture.
    """
    if not iface or not iface.strip():
        return False, "Interface name is empty."

    norm = iface.strip().lower()
    if norm in ("lo", "loopback"):
        return False, f"Interface '{iface}' is loopback; Docker bridge network traffic cannot be captured on loopback."
    if norm == "any":
        return False, "Interface 'any' is an unvalidated wildcard; a specific Docker bridge interface is required."

    docker_base = ["wsl"] if IS_WINDOWS else []
    # 1. Check via ip link show <iface>
    try:
        cmd = docker_base + ["ip", "link", "show", iface.strip()]
        res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=5)
        if res.returncode == 0:
            return True, None
    except Exception:
        pass

    # 2. Check via tshark -D
    try:
        cmd_t = docker_base + ["tshark", "-D"]
        res_t = subprocess.run(cmd_t, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=5)
        if res_t.returncode == 0:
            for line in res_t.stdout.splitlines():
                if re.search(r"\b" + re.escape(iface.strip()) + r"\b", line):
                    return True, None
    except Exception:
        pass

    return False, f"Network interface '{iface}' does not exist or is not recognized by OS / TShark."


def find_docker_bridge(network_name: str = "project_ai-network") -> Tuple[Optional[str], Optional[str]]:
    """
    Finds and validates the Linux bridge network interface corresponding to the Docker network name
    (e.g. br-<12-char-id>).
    Never silently falls back to 'lo' or 'any'.
    Returns (interface_name, log_reason). If not found or invalid, returns (None, error_reason).
    """
    docker_cmd = ["wsl", "docker"] if IS_WINDOWS else ["docker"]
    candidates = [network_name, "ai-network"]
    try:
        ls_cmd = docker_cmd + ["network", "ls", "--filter", "name=ai-network", "--format", "{{.Name}}"]
        ls_res = subprocess.run(ls_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=5)
        found_nets = [n.strip() for n in ls_res.stdout.splitlines() if n.strip()]
        if found_nets:
            candidates = found_nets + [c for c in candidates if c not in found_nets]
    except Exception:
        pass

    inspected_issues = []
    for net_candidate in candidates:
        try:
            inspect_cmd = docker_cmd + ["network", "inspect", net_candidate, "--format", "{{.Id}}"]
            res = subprocess.run(
                inspect_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, check=True, timeout=5
            )
            net_id = res.stdout.strip()
            if net_id:
                candidate_iface = f"br-{net_id[:12]}"
                valid, reason = validate_interface_exists(candidate_iface)
                if valid:
                    return candidate_iface, f"Identified Docker bridge '{candidate_iface}' from network '{net_candidate}'."
                else:
                    inspected_issues.append(f"Network '{net_candidate}' mapped to '{candidate_iface}', but {reason}")
        except Exception as e:
            inspected_issues.append(f"Network '{net_candidate}' inspection failed: {e}")

    err_msg = (
        "Could not identify a valid Docker network bridge interface for Docker network. "
        f"Candidates checked: {candidates}. Details: {'; '.join(inspected_issues) if inspected_issues else 'No matching networks found'}. "
        "Silent fallback to loopback ('lo') or 'any' is prohibited."
    )
    return None, err_msg


def _write_failure_artifacts(
    network_dir: Path, output_base: str, iface: str, failure_reason: str, run_id: str
):
    summary_csv_path = network_dir / f"{output_base}_summary.csv"
    meta_json_path = network_dir / f"{output_base}_meta.json"
    pcap_path = network_dir / f"{output_base}.pcap"

    with open(summary_csv_path, mode="w", encoding="utf-8") as f:
        f.write("metric,value\n")
        f.write("capture_status,INVALID_INTERFACE\n")
        f.write(f"run_id,{run_id}\n")
        f.write(f"interface,{iface}\n")
        f.write(f"failure_reason,{failure_reason.replace(',', ';')}\n")
        f.write("total_frames,0\n")
        f.write("total_bytes,0\n")
        f.write("total_mb,0.00\n")
        f.write("total_mb_decimal,0.00\n")
        f.write("duration_seconds,0.00\n")

    meta_payload = {
        "run_id": run_id,
        "capture_status": "INVALID_INTERFACE",
        "failure_reason": failure_reason,
        "interface": iface,
        "pcap_file": str(pcap_path),
        "total_frames": 0,
        "total_bytes": 0,
        "total_mb": 0.0,
        "total_mb_unit": "MiB (1024^2 bytes)",
        "total_mb_decimal": 0.0,
        "total_mb_decimal_unit": "MB (10^6 bytes)",
        "duration_seconds": 0.0,
    }
    with open(meta_json_path, mode="w", encoding="utf-8") as jf:
        json.dump(meta_payload, jf, indent=2)


def resolve_capture_filter(protocol: str = "", custom_filter: str = "") -> str:
    if custom_filter:
        return custom_filter.strip()
    proto_lower = (protocol or "").strip().lower()
    if proto_lower in PROTOCOL_BPF_FILTERS:
        return PROTOCOL_BPF_FILTERS[proto_lower]
    return DEFAULT_BENCHMARK_BPF_FILTER


def wait_for_pcap_stabilization(pcap_path: Path, timeout_sec: float = 5.0) -> int:
    """Waits until the PCAP file exists on disk and its byte size stabilizes across two checks."""
    deadline = time.monotonic() + timeout_sec
    last_size = -1
    stable_count = 0
    while time.monotonic() < deadline:
        if pcap_path.exists():
            try:
                curr_size = pcap_path.stat().st_size
                if curr_size > 24 and curr_size == last_size:
                    stable_count += 1
                    if stable_count >= 2:
                        return curr_size
                else:
                    stable_count = 0
                last_size = curr_size
            except OSError:
                pass
        time.sleep(0.15)
    return pcap_path.stat().st_size if pcap_path.exists() else 0


def stop_tshark_process(proc: subprocess.Popen, pcap_target: str):
    """
    Stops only the specific TShark process started by this script without affecting
    any unrelated TShark instances on the host/WSL.
    """
    if proc.poll() is not None:
        return

    try:
        if IS_WINDOWS:
            # Match specifically by the unique output file path (-w <pcap_target>)
            escaped_target = re.escape(pcap_target)
            subprocess.run(
                ["wsl", "pkill", "-INT", "-f", f"tshark.*{escaped_target}"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=5,
            )
        else:
            proc.send_signal(signal.SIGINT)
    except Exception:
        pass

    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        try:
            proc.terminate()
            proc.wait(timeout=2)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass


def analyze_pcap(
    pcap_path_win: Path,
    pcap_target: str,
    summary_csv_path: Path,
    meta_json_path: Optional[Path] = None,
    capture_meta: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    Analyzes a finalized PCAP file using `tshark -r <pcap> -q -z io,stat,0`.
    Validates exit code, regex match, packet count, and captured byte volume.
    Never produces apparently valid zero-valued results on parse/capture failure.
    """
    base_meta = dict(capture_meta or {})
    pcap_exists = pcap_path_win.exists()
    pcap_size = pcap_path_win.stat().st_size if pcap_exists else 0

    result: Dict[str, Any] = {
        **base_meta,
        "pcap_path": str(pcap_path_win),
        "pcap_exists": pcap_exists,
        "pcap_size_bytes": pcap_size,
        "duration_seconds": 0.0,
        "total_frames": 0,
        "total_bytes": 0,
        "total_mb": 0.0,
        "total_mb_unit": "MiB (1024^2 bytes)",
        "total_mb_decimal": 0.0,
        "total_mb_decimal_unit": "MB (10^6 bytes)",
        "throughput_bytes_per_sec": 0.0,
        "frames_per_sec": 0.0,
        "tshark_parse_returncode": None,
        "capture_status": "UNAVAILABLE",
        "failure_reason": None,
    }

    if not pcap_exists or pcap_size <= 24:
        result["capture_status"] = "INVALID_EMPTY"
        result["failure_reason"] = (
            f"PCAP file missing or contains no packet records (size={pcap_size} bytes)"
        )
    else:
        cmd = (
            ["wsl", "tshark", "-r", pcap_target, "-q", "-z", "io,stat,0"]
            if IS_WINDOWS
            else ["tshark", "-r", pcap_target, "-q", "-z", "io,stat,0"]
        )
        try:
            res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=30)
            result["tshark_parse_returncode"] = res.returncode
            if res.returncode != 0:
                result["capture_status"] = "PARSE_ERROR"
                result["failure_reason"] = f"tshark io,stat exited with code {res.returncode}: {res.stderr.strip()}"
            else:
                lines = res.stdout.strip().splitlines()
                matched = False
                duration_sec = 0.0
                total_frames = 0
                total_bytes = 0
                for line in lines:
                    m = re.search(r"(\d+(?:\.\d+)?)\s*<>\s*(\d+(?:\.\d+)?)\s*\|\s*(\d+)\s*\|\s*(\d+)", line)
                    if m:
                        duration_sec = float(m.group(2))
                        total_frames = int(m.group(3))
                        total_bytes = int(m.group(4))
                        matched = True

                if not matched:
                    result["capture_status"] = "PARSE_ERROR"
                    result["failure_reason"] = "tshark io,stat output did not contain a valid frame/byte summary table"
                elif total_frames <= 0 or total_bytes <= 0:
                    result["capture_status"] = "INVALID_EMPTY"
                    result["failure_reason"] = f"Captured zero traffic (frames={total_frames}, bytes={total_bytes})"
                else:
                    mib = total_bytes / (1024 * 1024)
                    mb_dec = total_bytes / 1_000_000
                    result["duration_seconds"] = round(duration_sec, 4)
                    result["total_frames"] = total_frames
                    result["total_bytes"] = total_bytes
                    result["total_mb"] = round(mib, 4)
                    result["total_mb_decimal"] = round(mb_dec, 4)
                    if duration_sec > 0:
                        result["throughput_bytes_per_sec"] = round(total_bytes / duration_sec, 2)
                        result["frames_per_sec"] = round(total_frames / duration_sec, 2)
                    result["capture_status"] = "VALID"
        except Exception as e:
            result["capture_status"] = "PARSE_ERROR"
            result["failure_reason"] = f"Exception while parsing PCAP: {e}"

    summary_csv_path.parent.mkdir(parents=True, exist_ok=True)
    with open(summary_csv_path, mode="w", newline="", encoding="utf-8") as f:
        f.write("metric,value\n")
        f.write(f"capture_status,{result['capture_status']}\n")
        f.write(f"run_id,{result.get('run_id', '')}\n")
        f.write(f"interface,{result.get('interface', '')}\n")
        f.write(f"capture_filter,{result.get('capture_filter', '')}\n")
        f.write(f"start_time,{result.get('start_time', '')}\n")
        f.write(f"end_time,{result.get('end_time', '')}\n")
        f.write(f"capture_exit_code,{result.get('capture_exit_code', '')}\n")
        f.write(f"pcap_size_bytes,{result['pcap_size_bytes']}\n")
        f.write(f"duration_seconds,{result['duration_seconds']:.2f}\n")
        f.write(f"total_frames,{result['total_frames']}\n")
        f.write(f"total_bytes,{result['total_bytes']}\n")
        f.write(f"total_mb,{result['total_mb']:.2f}\n")
        f.write(f"total_mb_decimal,{result['total_mb_decimal']:.2f}\n")
        if result["duration_seconds"] > 0 and result["capture_status"] == "VALID":
            f.write(f"throughput_bytes_per_sec,{result['throughput_bytes_per_sec']:.2f}\n")
            f.write(f"frames_per_sec,{result['frames_per_sec']:.2f}\n")
        if result.get("failure_reason"):
            f.write(f"failure_reason,{str(result['failure_reason']).replace(',', ';')}\n")

    if meta_json_path is not None:
        with open(meta_json_path, mode="w", encoding="utf-8") as jf:
            json.dump(result, jf, indent=2)

    print(f"[Network Capture] Analysis complete ({result['capture_status']}): {summary_csv_path}")
    print(
        f"  Frames: {result['total_frames']:,}, Bytes: {result['total_bytes']:,} "
        f"({result['total_mb']:.2f} MiB / {result['total_mb_decimal']:.2f} MB), Duration: {result['duration_seconds']:.2f}s"
    )
    if result.get("failure_reason"):
        print(f"  Failure Reason: {result['failure_reason']}")

    return result


def main():
    parser = argparse.ArgumentParser(description="Capture network traffic with TShark.")
    parser.add_argument("--output", default="pilot_traffic", help="Base filename without extension")
    parser.add_argument("--output-dir", default="", help="Custom output directory for .pcap and summary CSV")
    parser.add_argument("--interface", default="", help="Network interface (default: autodetect Docker bridge)")
    parser.add_argument("--protocol", default="", help="Protocol filter hint ('rest' or 'grpc')")
    parser.add_argument("--filter", default="", help="Custom BPF capture filter")
    parser.add_argument("--duration", type=int, default=0, help="Duration in seconds (0 = run until stopped)")
    parser.add_argument("--stop-file", default="", help="Path to a stop flag file")
    parser.add_argument("--ready-file", default="", help="Path to a ready flag file touched once capture is live")
    parser.add_argument("--run-id", default="", help="Unique benchmark execution/run identifier")
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parent.parent.parent
    network_dir = Path(args.output_dir) if args.output_dir else (project_root / "results" / "network")
    network_dir.mkdir(parents=True, exist_ok=True)

    stop_file_path = Path(args.stop_file) if args.stop_file else None
    ready_file_path = Path(args.ready_file) if args.ready_file else None

    if args.interface:
        bridge_iface = args.interface.strip()
        is_valid, err_reason = validate_interface_exists(bridge_iface)
        if not is_valid:
            err_msg = f"Explicitly configured interface '{bridge_iface}' failed validation: {err_reason}"
            print(f"[Network Capture ERROR] {err_msg}")
            _write_failure_artifacts(network_dir, args.output, bridge_iface, err_msg, args.run_id or args.output)
            sys.exit(1)
        print(f"[Network Capture] Using explicitly configured interface: {bridge_iface}")
    else:
        bridge_iface, reason = find_docker_bridge("project_ai-network")
        if not bridge_iface:
            print(f"[Network Capture ERROR] {reason}")
            _write_failure_artifacts(network_dir, args.output, "UNAVAILABLE", reason, args.run_id or args.output)
            sys.exit(1)
        print(f"[Network Capture] {reason}")

    bpf_filter = resolve_capture_filter(protocol=args.protocol, custom_filter=args.filter)

    pcap_filename = f"{args.output}.pcap"
    pcap_path_win = network_dir / pcap_filename
    if pcap_path_win.exists():
        try:
            pcap_path_win.unlink()
        except OSError:
            pass

    if IS_WINDOWS:
        pcap_target = to_wsl_path(pcap_path_win)
        cmd = ["wsl", "tshark", "-i", bridge_iface, "-f", bpf_filter, "-w", pcap_target]
    else:
        pcap_target = str(pcap_path_win)
        cmd = ["tshark", "-i", bridge_iface, "-f", bpf_filter, "-w", pcap_target]

    if args.duration > 0:
        cmd += ["-a", f"duration:{args.duration}"]

    start_time_iso = datetime.now(timezone.utc).astimezone().isoformat()
    print(f"[Network Capture] Run ID: {args.run_id or args.output}")
    print(f"[Network Capture] Interface: {bridge_iface}")
    print(f"[Network Capture] BPF Filter: {bpf_filter}")
    print(f"[Network Capture] Output: {pcap_target}")

    proc = subprocess.Popen(cmd, stderr=subprocess.PIPE, text=True)

    # Monitor TShark stderr in a background thread to detect "Capturing on" readiness
    ready_event = threading.Event()

    def _stderr_reader():
        if not proc.stderr:
            return
        for line in proc.stderr:
            sys.stderr.write(line)
            sys.stderr.flush()
            if "Capturing on" in line or "File:" in line:
                ready_event.set()

    stderr_thread = threading.Thread(target=_stderr_reader, daemon=True)
    stderr_thread.start()

    # Wait up to 8s for TShark to report "Capturing on" or create the pcap header on disk
    wait_start = time.monotonic()
    while time.monotonic() - wait_start < 8.0:
        if ready_event.is_set() or (pcap_path_win.exists() and pcap_path_win.stat().st_size >= 24):
            break
        if proc.poll() is not None:
            break
        time.sleep(0.1)

    if ready_file_path and proc.poll() is None:
        ready_file_path.parent.mkdir(parents=True, exist_ok=True)
        ready_info = {
            "ready": True,
            "pid": proc.pid,
            "timestamp": datetime.now(timezone.utc).astimezone().isoformat(),
            "interface": bridge_iface,
            "filter": bpf_filter,
            "pcap_file": str(pcap_path_win),
        }
        ready_file_path.write_text(json.dumps(ready_info, indent=2), encoding="utf-8")

    try:
        if args.duration > 0:
            proc.wait()
        else:
            print("[Network Capture] Capturing... Press Ctrl+C or touch stop-file to stop.")
            while proc.poll() is None:
                if stop_file_path and stop_file_path.exists():
                    break
                time.sleep(0.2)
    except KeyboardInterrupt:
        pass
    finally:
        print("\n[Network Capture] Stopping capture cleanly...")
        stop_tshark_process(proc, pcap_target)
        stderr_thread.join(timeout=2.0)
        end_time_iso = datetime.now(timezone.utc).astimezone().isoformat()
        exit_code = proc.returncode

        wait_for_pcap_stabilization(pcap_path_win, timeout_sec=5.0)

        summary_csv = network_dir / f"{args.output}_summary.csv"
        meta_json = network_dir / f"{args.output}_meta.json"
        capture_meta = {
            "run_id": args.run_id or args.output,
            "interface": bridge_iface,
            "capture_filter": bpf_filter,
            "start_time": start_time_iso,
            "end_time": end_time_iso,
            "capture_exit_code": exit_code,
        }
        analyze_pcap(
            pcap_path_win=pcap_path_win,
            pcap_target=pcap_target,
            summary_csv_path=summary_csv,
            meta_json_path=meta_json,
            capture_meta=capture_meta,
        )


if __name__ == "__main__":
    main()
