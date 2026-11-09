"""
test_rest.py

Sends a batch of images specified in a manifest CSV to the REST Gateway (or AI Service)
using HTTP/1.1 multipart/form-data.
"""

import sys
import time
import argparse
import csv
from pathlib import Path
import requests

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

def send_rest_request(url: str, items: list):
    files = []
    opened_files = []
    total_file_bytes = 0
    
    try:
        for filename, path in items:
            f = open(path, "rb")
            opened_files.append(f)
            content = f.read()
            total_file_bytes += len(content)
            # Reset pointer
            f.seek(0)
            files.append(("images", (filename, f, "image/jpeg")))

        print(f"[REST Client] Sending {len(items)} images ({total_file_bytes:,} bytes) to {url}...")
        start_time = time.perf_counter()
        response = requests.post(url, files=files, timeout=120)
        roundtrip_ms = (time.perf_counter() - start_time) * 1000

        print(f"[REST Client] Response status: {response.status_code}")
        print(f"[REST Client] Roundtrip time: {roundtrip_ms:.2f} ms")

        if response.status_code == 200:
            data = response.json()
            print(f"[REST Client] Images received by AI: {data.get('images_received')}")
            print(f"[REST Client] Bytes received by AI: {data.get('bytes_received'):,} bytes")
            if "timing" in data:
                t = data["timing"]
                print(
                    f"[REST Client] Materialization: {t.get('adapter_input_materialization_ms')} ms, "
                    f"Queue wait: {t.get('queue_wait_ms')} ms, "
                    f"Preprocessing: {t.get('preprocessing_ms')} ms, "
                    f"Inference: {t.get('inference_ms')} ms, "
                    f"Scheduler total: {t.get('total_ms')} ms, "
                    f"Handler total: {t.get('handler_processing_ms')} ms"
                )
            print(f"[REST Client] Predictions returned: {len(data.get('predictions', []))}")
            for p in data.get("predictions", [])[:3]:
                print(f"   [{p['index']}] Class {p['class_id']}: {p['label']}")
            if len(data.get("predictions", [])) > 3:
                print(f"   ... and {len(data.get('predictions', [])) - 3} more")
            return data
        else:
            print(f"[REST Client] Error response: {response.text}")
            return None
    finally:
        for f in opened_files:
            f.close()

def main():
    parser = argparse.ArgumentParser(description="Test REST Gateway / AI Service")
    parser.add_argument("--url", default="http://localhost:8000/predict", help="Target REST URL")
    parser.add_argument("--manifest", default="experiment/manifests/small.csv", help="Path to manifest CSV")
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parent.parent.parent
    manifest_path = project_root / args.manifest

    items = load_manifest(manifest_path, project_root)
    send_rest_request(args.url, items)

if __name__ == "__main__":
    main()
