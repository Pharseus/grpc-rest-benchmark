"""
verify_equivalence.py

Executes Phase 2 Functional Validation as specified in BLUEPRINT.md Section 28:
1. Sends an identical set of images to REST Gateway (HTTP/1.1)
2. Sends the exact same images to gRPC Gateway (HTTP/2 + Protobuf)
3. Compares and verifies:
   - Same image count received
   - Same original bytes received
   - Logically equivalent prediction labels and class_ids for every single image
   - Verifies dataset integrity (no modification to source dataset)
"""

import sys
import os
import csv
import hashlib
from pathlib import Path

# Add ai-service/proto to sys.path
project_root = Path(__file__).resolve().parent.parent.parent
proto_path = project_root / "ai-service" / "proto"
if str(proto_path) not in sys.path:
    sys.path.insert(0, str(proto_path))

import requests
import grpc
import prediction_pb2
import prediction_pb2_grpc

def compute_checksum(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(65536):
            h.update(chunk)
    return h.hexdigest()

def main():
    manifest_rel = "experiment/manifests/small.csv"
    manifest_path = project_root / manifest_rel
    rest_url = "http://localhost:8000/predict"
    grpc_addr = "localhost:50050"

    print("=" * 70)
    print("PHASE 2 — FUNCTIONAL EQUIVALENCE & INTEGRITY VALIDATION")
    print("=" * 70)
    print(f"Manifest: {manifest_rel}")

    # 1. Read manifest and compute initial checksums
    records = []
    initial_checksums = {}
    total_bytes = 0
    with open(manifest_path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            img_path = project_root / row["path"]
            if not img_path.exists():
                print(f"[ERROR] Image not found: {img_path}")
                sys.exit(1)
            records.append((img_path.name, img_path))
            initial_checksums[img_path] = compute_checksum(img_path)
            total_bytes += img_path.stat().st_size

    print(f"Loaded {len(records)} test images ({total_bytes:,} bytes).")

    # 2. Check Gateway Readiness
    print("\n[STEP 1] Checking Gateway / Health Endpoints...")
    try:
        health_resp = requests.get("http://localhost:8000/ready", timeout=5)
        if health_resp.status_code == 200:
            print("   -> REST Gateway reports READY.")
        else:
            print(f"   -> REST Gateway not ready (status {health_resp.status_code}): {health_resp.text}")
            sys.exit(1)
    except Exception as e:
        print(f"   -> Failed to connect to REST Gateway: {e}")
        sys.exit(1)

    # 3. Send REST Request
    print("\n[STEP 2] Executing REST Flow (HTTP/1.1 multipart/form-data)...")
    files = []
    open_handles = []
    try:
        for fname, p in records:
            fh = open(p, "rb")
            open_handles.append(fh)
            files.append(("images", (fname, fh, "image/jpeg")))

        rest_res = requests.post(rest_url, files=files, timeout=60)
        if rest_res.status_code != 200:
            print(f"   [FAIL] REST request failed with status {rest_res.status_code}: {rest_res.text}")
            sys.exit(1)
        rest_data = rest_res.json()
        print("   -> REST Flow Succeeded!")
    finally:
        for fh in open_handles:
            fh.close()

    # 4. Send gRPC Request
    print("\n[STEP 3] Executing gRPC Flow (HTTP/2 + Protocol Buffers)...")
    grpc_images = []
    for fname, p in records:
        with open(p, "rb") as fh:
            content = fh.read()
        grpc_images.append(prediction_pb2.ImagePayload(
            filename=fname,
            content=content
        ))

    grpc_req = prediction_pb2.PredictionRequest(images=grpc_images)
    max_len = 100 * 1024 * 1024
    options = [
        ('grpc.max_send_message_length', max_len),
        ('grpc.max_receive_message_length', max_len),
    ]

    with grpc.insecure_channel(grpc_addr, options=options) as channel:
        stub = prediction_pb2_grpc.PredictionServiceStub(channel)
        grpc_resp = stub.Predict(grpc_req, timeout=60)
        print("   -> gRPC Flow Succeeded!")

    # 5. Compare Equivalence
    print("\n[STEP 4] Comparing Logical Equivalence...")
    mismatches = []

    # Check images_received
    rest_img_cnt = rest_data["images_received"]
    grpc_img_cnt = grpc_resp.images_received
    print(f"   - Images Received : REST = {rest_img_cnt}, gRPC = {grpc_img_cnt}")
    if rest_img_cnt != grpc_img_cnt or rest_img_cnt != len(records):
        mismatches.append(f"Image count mismatch: REST={rest_img_cnt}, gRPC={grpc_img_cnt}, expected={len(records)}")

    # Check bytes_received
    rest_bytes = rest_data["bytes_received"]
    grpc_bytes = grpc_resp.bytes_received
    print(f"   - Bytes Received  : REST = {rest_bytes:,}, gRPC = {grpc_bytes:,}")
    if rest_bytes != grpc_bytes or rest_bytes != total_bytes:
        mismatches.append(f"Bytes count mismatch: REST={rest_bytes}, gRPC={grpc_bytes}, expected={total_bytes}")

    # Check predictions
    rest_preds = rest_data["predictions"]
    grpc_preds = grpc_resp.predictions
    print(f"   - Predictions Count: REST = {len(rest_preds)}, gRPC = {len(grpc_preds)}")
    if len(rest_preds) != len(grpc_preds):
        mismatches.append(f"Predictions length mismatch: REST={len(rest_preds)}, gRPC={len(grpc_preds)}")
    else:
        for i in range(len(rest_preds)):
            rp = rest_preds[i]
            gp = grpc_preds[i]
            print(f"     Image #{i}:")
            print(f"       REST -> Class {rp['class_id']}: '{rp['label']}'")
            print(f"       gRPC -> Class {gp.class_id}: '{gp.label}'")
            if rp["class_id"] != gp.class_id or rp["label"] != gp.label:
                mismatches.append(f"Prediction mismatch at index {i}: REST={rp} vs gRPC={{class_id: {gp.class_id}, label: {gp.label}}}")

    # 6. Check Dataset Integrity
    print("\n[STEP 5] Checking Dataset Integrity (No modification to source files)...")
    integrity_failed = False
    for p, original_hash in initial_checksums.items():
        current_hash = compute_checksum(p)
        if current_hash != original_hash:
            print(f"   [FAIL] File altered: {p}")
            integrity_failed = True
    if not integrity_failed:
        print("   -> All source dataset files remain 100% UNMODIFIED and INTACT.")
    else:
        mismatches.append("Dataset integrity check failed - files were modified!")

    print("\n" + "=" * 70)
    if mismatches:
        print("[VALIDATION FAILED] The following mismatches were detected:")
        for m in mismatches:
            print(f"  - {m}")
        sys.exit(1)
    else:
        print("[VALIDATION PASSED] STRICT FUNCTIONAL EQUIVALENCE CONFIRMED!")
        print("Both REST and gRPC routes processed identical images with identical outputs.")
        print("=" * 70)

if __name__ == "__main__":
    main()
