"""
prepare_payloads.py

Reads manifest CSV files from experiment/manifests/ and generates pre-encoded
JSON payloads for k6 load testing in experiment/k6/payloads/.
Pre-encoding images into base64 JSON guarantees that k6 does not incur disk I/O
during load testing and eliminates differences in client file loading.
"""

import sys
import os
import csv
import json
import base64
from pathlib import Path

project_root = Path(__file__).resolve().parent.parent.parent
manifests_dir = project_root / "experiment" / "manifests"
k6_payloads_dir = project_root / "experiment" / "k6" / "payloads"

def generate_payload_json(manifest_name: str):
    csv_file = manifests_dir / f"{manifest_name}.csv"
    if not csv_file.exists():
        print(f"Error: Manifest {csv_file} does not exist.")
        return

    items = []
    total_bytes = 0

    with open(csv_file, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            img_path = project_root / row["path"]
            if not img_path.exists():
                print(f"Warning: Image file not found: {img_path}")
                continue

            with open(img_path, "rb") as img_f:
                raw_bytes = img_f.read()

            b64_str = base64.b64encode(raw_bytes).decode("ascii")
            items.append({
                "filename": img_path.name,
                "size_bytes": len(raw_bytes),
                "content_b64": b64_str
            })
            total_bytes += len(raw_bytes)

    k6_payloads_dir.mkdir(parents=True, exist_ok=True)
    out_json = k6_payloads_dir / f"{manifest_name}_payload.json"
    with open(out_json, "w", encoding="utf-8") as out_f:
        json.dump(items, out_f)

    mb = total_bytes / (1024 * 1024)
    print(f"Generated {out_json.name}: {len(items)} images, {total_bytes:,} bytes ({mb:.2f} MB)")

def main():
    print("Preparing preloaded JSON payloads for k6...")
    for m in ["small", "medium", "large"]:
        generate_payload_json(m)
    print("All k6 payloads generated successfully in experiment/k6/payloads/.")

if __name__ == "__main__":
    main()
