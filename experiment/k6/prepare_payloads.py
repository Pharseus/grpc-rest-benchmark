"""
prepare_payloads.py

Reads manifest CSV files from experiment/manifests/ and generates preloaded
payloads for Grafana k6 load testing in experiment/k6/payloads/:
1. {manifest}_payload.json  — Base64-encoded JSON for k6 gRPC (protojson bytes)
2. {manifest}_multipart.bin — Binary multipart/form-data body for k6 REST

Pre-building payloads before benchmark execution ensures zero disk I/O and zero
JavaScript encoding overhead during load testing across both protocols.
"""

import csv
import json
import base64
from pathlib import Path

project_root = Path(__file__).resolve().parent.parent.parent
manifests_dir = project_root / "experiment" / "manifests"
k6_payloads_dir = project_root / "experiment" / "k6" / "payloads"

MULTIPART_BOUNDARY = "------k6BenchmarkMultipartBoundary"


def build_multipart_bytes(raw_items: list[tuple[str, bytes]], boundary: str = MULTIPART_BOUNDARY) -> bytes:
    chunks = []
    b_prefix = f"--{boundary}\r\n".encode("ascii")
    crlf = b"\r\n"
    for filename, raw_bytes in raw_items:
        safe_name = filename.replace('"', "%22")
        header = (
            f'Content-Disposition: form-data; name="images"; filename="{safe_name}"\r\n'
            f"Content-Type: image/jpeg\r\n\r\n"
        ).encode("utf-8")
        chunks.extend([b_prefix, header, raw_bytes, crlf])
    chunks.append(f"--{boundary}--\r\n".encode("ascii"))
    return b"".join(chunks)


def generate_payload(manifest_name: str):
    csv_file = manifests_dir / f"{manifest_name}.csv"
    if not csv_file.exists():
        print(f"Error: Manifest {csv_file} does not exist.")
        return

    json_items = []
    raw_items = []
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
            json_items.append({
                "filename": img_path.name,
                "size_bytes": len(raw_bytes),
                "content_b64": b64_str,
            })
            raw_items.append((img_path.name, raw_bytes))
            total_bytes += len(raw_bytes)

    k6_payloads_dir.mkdir(parents=True, exist_ok=True)

    out_json = k6_payloads_dir / f"{manifest_name}_payload.json"
    with open(out_json, "w", encoding="utf-8") as out_f:
        json.dump(json_items, out_f)

    out_bin = k6_payloads_dir / f"{manifest_name}_multipart.bin"
    multipart_bytes = build_multipart_bytes(raw_items, MULTIPART_BOUNDARY)
    with open(out_bin, "wb") as bin_f:
        bin_f.write(multipart_bytes)

    mb = total_bytes / (1024 * 1024)
    print(
        f"Generated {manifest_name}: {len(json_items)} images, {total_bytes:,} raw bytes ({mb:.2f} MB) "
        f"-> {out_json.name} & {out_bin.name}"
    )


def main():
    print("Preparing preloaded JSON & binary multipart payloads for Grafana k6...")
    for m in ["small", "medium", "large"]:
        generate_payload(m)
    print("All k6 payloads generated successfully in experiment/k6/payloads/.")


if __name__ == "__main__":
    main()
