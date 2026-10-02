"""
run_benchmark.py

High-precision load generation harness for benchmarking REST (HTTP/1.1) and gRPC (HTTP/2).
Supports controlled concurrency, payload selection, detailed per-request latency logging,
and aggregated statistical summaries (Mean, Median, P95, P99, Throughput).
"""

import sys
import os
import time
import argparse
import csv
import concurrent.futures
from pathlib import Path
from datetime import datetime, timezone

# Setup proto imports
project_root = Path(__file__).resolve().parent.parent.parent
proto_path = project_root / "ai-service" / "proto"
if str(proto_path) not in sys.path:
    sys.path.insert(0, str(proto_path))

import requests
import grpc
import prediction_pb2
import prediction_pb2_grpc

MAX_GRPC_LEN = 100 * 1024 * 1024

def load_payload(manifest_path: Path):
    """
    Loads all images in manifest into memory once to avoid disk I/O bottlenecks during benchmarking.
    """
    records = []
    total_bytes = 0
    with open(manifest_path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            p = project_root / row["path"]
            with open(p, "rb") as fh:
                data = fh.read()
            records.append((p.name, data))
            total_bytes += len(data)
    return records, total_bytes

def execute_rest_request(target_url: str, cached_items: list, total_bytes: int):
    # Prepare multipart files tuple
    files = [("images", (fname, data, "image/jpeg")) for fname, data in cached_items]
    start_time = time.perf_counter()
    try:
        resp = requests.post(target_url, files=files, timeout=180)
        roundtrip_ms = (time.perf_counter() - start_time) * 1000
        
        status = "OK" if resp.status_code == 200 else f"HTTP_{resp.status_code}"
        if resp.status_code == 200:
            data = resp.json()
            timing = data.get("timing", {})
            return {
                "status": status,
                "roundtrip_ms": roundtrip_ms,
                "images_received": data.get("images_received", 0),
                "bytes_received": data.get("bytes_received", 0),
                "prep_ms": timing.get("preprocessing_ms", 0.0),
                "inf_ms": timing.get("inference_ms", 0.0),
                "ai_total_ms": timing.get("total_ms", 0.0)
            }
        else:
            return {
                "status": status,
                "roundtrip_ms": roundtrip_ms,
                "images_received": 0,
                "bytes_received": 0,
                "prep_ms": 0.0,
                "inf_ms": 0.0,
                "ai_total_ms": 0.0
            }
    except Exception as e:
        roundtrip_ms = (time.perf_counter() - start_time) * 1000
        return {
            "status": f"ERROR_{type(e).__name__}",
            "roundtrip_ms": roundtrip_ms,
            "images_received": 0,
            "bytes_received": 0,
            "prep_ms": 0.0,
            "inf_ms": 0.0,
            "ai_total_ms": 0.0
        }

def execute_grpc_request(stub: prediction_pb2_grpc.PredictionServiceStub, cached_items: list, total_bytes: int):
    images = [prediction_pb2.ImagePayload(filename=fname, content=data) for fname, data in cached_items]
    req = prediction_pb2.PredictionRequest(images=images)
    
    start_time = time.perf_counter()
    try:
        resp = stub.Predict(req, timeout=180)
        roundtrip_ms = (time.perf_counter() - start_time) * 1000
        timing = resp.timing if resp.HasField("timing") else None
        
        return {
            "status": "OK",
            "roundtrip_ms": roundtrip_ms,
            "images_received": resp.images_received,
            "bytes_received": resp.bytes_received,
            "prep_ms": timing.preprocessing_ms if timing else 0.0,
            "inf_ms": timing.inference_ms if timing else 0.0,
            "ai_total_ms": timing.total_ms if timing else 0.0
        }
    except grpc.RpcError as e:
        roundtrip_ms = (time.perf_counter() - start_time) * 1000
        return {
            "status": f"GRPC_{e.code().name}",
            "roundtrip_ms": roundtrip_ms,
            "images_received": 0,
            "bytes_received": 0,
            "prep_ms": 0.0,
            "inf_ms": 0.0,
            "ai_total_ms": 0.0
        }
    except Exception as e:
        roundtrip_ms = (time.perf_counter() - start_time) * 1000
        return {
            "status": f"ERROR_{type(e).__name__}",
            "roundtrip_ms": roundtrip_ms,
            "images_received": 0,
            "bytes_received": 0,
            "prep_ms": 0.0,
            "inf_ms": 0.0,
            "ai_total_ms": 0.0
        }

def main():
    parser = argparse.ArgumentParser(description="Run protocol benchmark.")
    parser.add_argument("--protocol", required=True, choices=["rest", "grpc"], help="Target protocol (rest or grpc)")
    parser.add_argument("--manifest", default="small", help="Payload manifest name (small, medium, large) or path")
    parser.add_argument("--concurrency", type=int, default=10, help="Number of concurrent workers (default: 10)")
    parser.add_argument("--requests", type=int, default=10, help="Total number of requests (default: 10)")
    parser.add_argument("--warmup", type=int, default=2, help="Warmup requests before recording (default: 2)")
    parser.add_argument("--url", default="http://localhost:8000/predict", help="REST Gateway URL")
    parser.add_argument("--addr", default="localhost:50050", help="gRPC Gateway Address")
    parser.add_argument("--output", default="", help="Output CSV filename")
    args = parser.parse_args()

    # Resolve manifest
    if args.manifest in ["small", "medium", "large"]:
        manifest_path = project_root / "experiment" / "manifests" / f"{args.manifest}.csv"
    else:
        manifest_path = Path(args.manifest)

    payload_name = manifest_path.stem
    print(f"\n[{args.protocol.upper()} BENCHMARK] Initializing...")
    print(f"  Payload: {payload_name} ({manifest_path})")
    print(f"  Concurrency: {args.concurrency}, Total Requests: {args.requests}, Warmup: {args.warmup}")

    cached_items, total_bytes = load_payload(manifest_path)
    print(f"  Loaded {len(cached_items)} images ({total_bytes:,} bytes) into memory buffer.")

    # Determine output file
    if not args.output:
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        args.output = f"{args.protocol}_{payload_name}_c{args.concurrency}_n{args.requests}_{ts}.csv"

    output_dir = project_root / "results" / "raw" / args.protocol
    output_dir.mkdir(parents=True, exist_ok=True)
    output_csv = output_dir / args.output

    # Warm-up phase
    if args.warmup > 0:
        print(f"  Running {args.warmup} warm-up request(s)...")
        if args.protocol == "rest":
            for _ in range(args.warmup):
                execute_rest_request(args.url, cached_items, total_bytes)
        else:
            opts = [('grpc.max_send_message_length', MAX_GRPC_LEN), ('grpc.max_receive_message_length', MAX_GRPC_LEN)]
            with grpc.insecure_channel(args.addr, options=opts) as ch:
                st = prediction_pb2_grpc.PredictionServiceStub(ch)
                for _ in range(args.warmup):
                    execute_grpc_request(st, cached_items, total_bytes)
        print("  Warm-up complete.")

    # Shared gRPC channel if gRPC
    grpc_channel = None
    grpc_stub = None
    if args.protocol == "grpc":
        opts = [('grpc.max_send_message_length', MAX_GRPC_LEN), ('grpc.max_receive_message_length', MAX_GRPC_LEN)]
        grpc_channel = grpc.insecure_channel(args.addr, options=opts)
        grpc_stub = prediction_pb2_grpc.PredictionServiceStub(grpc_channel)

    def worker_task(req_id):
        worker_ts = datetime.now(timezone.utc).isoformat()
        if args.protocol == "rest":
            res = execute_rest_request(args.url, cached_items, total_bytes)
        else:
            res = execute_grpc_request(grpc_stub, cached_items, total_bytes)

        res["request_id"] = req_id
        res["timestamp"] = worker_ts
        res["protocol"] = args.protocol
        res["payload"] = payload_name
        res["concurrency"] = args.concurrency
        res["images_sent"] = len(cached_items)
        res["bytes_sent"] = total_bytes
        return res

    results = []
    bench_start = time.perf_counter()

    print(f"  Executing {args.requests} requests with {args.concurrency} concurrent workers...")
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as executor:
        futures = [executor.submit(worker_task, i) for i in range(args.requests)]
        for f in concurrent.futures.as_completed(futures):
            res = f.result()
            results.append(res)
            print(f"    Request #{res['request_id']:02d}: Status={res['status']} | Roundtrip={res['roundtrip_ms']:.2f} ms")

    total_bench_duration = time.perf_counter() - bench_start

    if grpc_channel:
        grpc_channel.close()

    # Write raw results
    fieldnames = [
        "request_id", "timestamp", "protocol", "payload", "concurrency",
        "status", "roundtrip_ms", "images_sent", "bytes_sent",
        "images_received", "bytes_received", "prep_ms", "inf_ms", "ai_total_ms"
    ]
    with open(output_csv, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(sorted(results, key=lambda r: r["request_id"]))

    # Summary Statistics
    latencies = [r["roundtrip_ms"] for r in results if r["status"] == "OK"]
    successful = len(latencies)
    failed = len(results) - successful
    throughput = successful / total_bench_duration if total_bench_duration > 0 else 0

    print("\n" + "=" * 60)
    print(f"BENCHMARK RESULTS: [{args.protocol.upper()}] - {payload_name.upper()} - C={args.concurrency}")
    print("=" * 60)
    print(f"Total Requests     : {len(results)}")
    print(f"Successful Requests: {successful} ({successful/len(results)*100:.1f}%)")
    print(f"Failed Requests    : {failed}")
    print(f"Total Duration     : {total_bench_duration:.2f} seconds")
    print(f"Throughput         : {throughput:.2f} req/sec")

    if latencies:
        import statistics
        latencies.sort()
        n = len(latencies)
        p95_idx = min(int(n * 0.95), n - 1)
        p99_idx = min(int(n * 0.99), n - 1)

        mean_lat = statistics.mean(latencies)
        median_lat = statistics.median(latencies)
        p95_lat = latencies[p95_idx]
        p99_lat = latencies[p99_idx]
        min_lat = min(latencies)
        max_lat = max(latencies)

        print(f"Latency Min        : {min_lat:.2f} ms")
        print(f"Latency Mean       : {mean_lat:.2f} ms")
        print(f"Latency Median     : {median_lat:.2f} ms")
        print(f"Latency P95        : {p95_lat:.2f} ms")
        print(f"Latency P99        : {p99_lat:.2f} ms")
        print(f"Latency Max        : {max_lat:.2f} ms")

    print(f"\nRaw data saved to: {output_csv}")
    print("=" * 60)

if __name__ == "__main__":
    main()
