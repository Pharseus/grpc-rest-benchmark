"""
generate_inventory.py

Recursively scans the Vehicles directory for supported image formats (.jpg, .jpeg, .png),
and outputs experiment/manifests/inventory.csv with:
path,category,size_bytes
"""

import os
import csv
from pathlib import Path

SUPPORTED_EXTENSIONS = {".jpg", ".jpeg", ".png"}

def generate_inventory(root_dir: Path, vehicles_dir_name: str = "Vehicles", output_csv: Path = None):
    vehicles_path = root_dir / vehicles_dir_name
    if not vehicles_path.exists():
        raise FileNotFoundError(f"Vehicles directory not found at: {vehicles_path}")

    records = []
    
    # Sort category directories for deterministic order
    categories = sorted([d for d in vehicles_path.iterdir() if d.is_dir()], key=lambda d: d.name)

    for category_dir in categories:
        category = category_dir.name
        # Sort files inside category for deterministic traversal
        files = sorted([f for f in category_dir.iterdir() if f.is_file() and f.suffix.lower() in SUPPORTED_EXTENSIONS], key=lambda f: f.name)
        for f in files:
            size_bytes = f.stat().st_size
            rel_path = f.relative_to(root_dir).as_posix()
            records.append({
                "path": rel_path,
                "category": category,
                "size_bytes": size_bytes
            })

    output_csv.parent.mkdir(parents=True, exist_ok=True)
    with open(output_csv, mode="w", newline="", encoding="utf-8") as csvfile:
        fieldnames = ["path", "category", "size_bytes"]
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)

    print(f"Inventory generated successfully: {output_csv}")
    print(f"Total images inventoried: {len(records)}")
    total_size = sum(r["size_bytes"] for r in records)
    print(f"Total size: {total_size:,} bytes ({total_size / (1024 * 1024):.2f} MB)")

if __name__ == "__main__":
    project_root = Path(__file__).resolve().parent.parent.parent
    inventory_file = project_root / "experiment" / "manifests" / "inventory.csv"
    generate_inventory(project_root, output_csv=inventory_file)
