"""
test_grpc.py

Sends a batch of images specified in a manifest CSV to the gRPC Gateway (or AI Service)
using HTTP/2 + Protocol Buffers.
"""

import sys
import time
import argparse
import csv
from pathlib import Path

# Add ai-service/proto to sys.path
project_root = Path(__file__).resolve().parent.parent.parent
proto_path = project_root / "ai-service" / "proto"
if str(proto_path) not in sys.path:
    sys.path.insert(0, str(proto_path))

import grpc
import prediction_pb2
import prediction_pb2_grpc

MAX_MESSAGE_LENGTH = 100 * 1024 * 1024

def load_manifest(manifest_path: Path, root_dir: Path):
    items = []
    with open(manifest_path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            img_path = root_dir / row["path"]
            if not img_path.exists():
                raise FileNotFoundError(f"Image not found: {img_path}")
            items.append((img_path.name, img_path))
    return items

def send_grpc_request(addr: str, items: list):
    images_payload = []
    total_file_bytes = 0

    for filename, path in items:
        with open(path, "rb") as f:
            content = f.read()
        total_file_bytes += len(content)
        images_payload.append(prediction_pb2.ImagePayload(
            filename=filename,
            content=content
        ))

    req = prediction_pb2.PredictionRequest(images=images_payload)

    options = [
        ('grpc.max_send_message_length', MAX_MESSAGE_LENGTH),
        ('grpc.max_receive_message_length', MAX_MESSAGE_LENGTH),
    ]

    print(f"[gRPC Client] Connecting to {addr}...")
    with grpc.insecure_channel(addr, options=options) as channel:
        stub = prediction_pb2_grpc.PredictionServiceStub(channel)
        
        print(f"[gRPC Client] Sending {len(items)} images ({total_file_bytes:,} bytes) via HTTP/2 Protobuf...")
        start_time = time.perf_counter()
        resp = stub.Predict(req, timeout=120)
        roundtrip_ms = (time.perf_counter() - start_time) * 1000

        print(f"[gRPC Client] Call succeeded!")
        print(f"[gRPC Client] Roundtrip time: {roundtrip_ms:.2f} ms")
        print(f"[gRPC Client] Images received by AI: {resp.images_received}")
        print(f"[gRPC Client] Bytes received by AI: {resp.bytes_received:,} bytes")
        if resp.HasField("timing"):
            t = resp.timing
            print(
                f"[gRPC Client] Materialization: {t.adapter_input_materialization_ms} ms, "
                f"Queue wait: {t.queue_wait_ms} ms, "
                f"Preprocessing: {t.preprocessing_ms} ms, "
                f"Inference: {t.inference_ms} ms, "
                f"Scheduler total: {t.total_ms} ms, "
                f"Handler total: {t.handler_processing_ms} ms"
            )
        print(f"[gRPC Client] Predictions returned: {len(resp.predictions)}")
        for p in resp.predictions[:3]:
            print(f"   [{p.index}] Class {p.class_id}: {p.label}")
        if len(resp.predictions) > 3:
            print(f"   ... and {len(resp.predictions) - 3} more")

        return resp

def main():
    parser = argparse.ArgumentParser(description="Test gRPC Gateway / AI Service")
    parser.add_argument("--addr", default="localhost:50050", help="Target gRPC host:port")
    parser.add_argument("--manifest", default="experiment/manifests/small.csv", help="Path to manifest CSV")
    args = parser.parse_args()

    manifest_path = project_root / args.manifest
    items = load_manifest(manifest_path, project_root)
    send_grpc_request(args.addr, items)

if __name__ == "__main__":
    main()
