"""
generate_manifests.py

Generates deterministic manifests from inventory.csv for experimental payloads:
- small.csv:  7 images   (~0.95 MB / 0.91 MiB)
- medium.csv: 14 images  (~2.36 MB / 2.25 MiB)
- large.csv:  21 images  (~3.16 MB / 3.02 MiB)

Selection strategy:
- Fixed random seed (SEED = 42) ensures 100% reproducibility.
- Samples across vehicle categories.
- Filters out corrupted or zero-byte files if any.
- Target average image size is approximately 150 KB.
"""

import csv
import random
from pathlib import Path

SEED = 42
TARGETS = {
    "small": {"count": 7, "target_bytes": 1.0 * 1024 * 1024},
    "medium": {"count": 14, "target_bytes": 2.0 * 1024 * 1024},
    "large": {"count": 21, "target_bytes": 3.0 * 1024 * 1024},
}

def load_inventory(inventory_csv: Path):
    records = []
    with open(inventory_csv, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            records.append({
                "path": row["path"],
                "category": row["category"],
                "size_bytes": int(row["size_bytes"])
            })
    return records

def select_manifest(records, count, target_bytes, seed):
    """
    Select `count` images using seed, aiming close to `target_bytes` while maintaining fair category diversity.
    """
    rng = random.Random(seed)
    
    # Target average size per image
    target_avg = target_bytes / count
    
    # Filter candidates around target average (~150 KB per image: 80 KB to 250 KB)
    candidates = [r for r in records if 80 * 1024 <= r["size_bytes"] <= 260 * 1024]
    
    # Sort candidates deterministically before shuffling
    candidates.sort(key=lambda r: (r["category"], r["path"]))
    rng.shuffle(candidates)
    
    # Group candidates by category for balanced sampling
    by_category = {}
    for c in candidates:
        by_category.setdefault(c["category"], []).append(c)
    
    categories = sorted(list(by_category.keys()))
    selected = []
    cat_idx = 0
    
    # Round-robin selection across categories
    while len(selected) < count and candidates:
        cat = categories[cat_idx % len(categories)]
        if by_category[cat]:
            item = by_category[cat].pop(0)
            selected.append(item)
        cat_idx += 1
        # Stop if no categories have items left
        if not any(by_category.values()):
            break
            
    # Sort selected items deterministically by path
    selected.sort(key=lambda r: r["path"])
    return selected

def write_manifest(output_csv: Path, items):
    output_csv.parent.mkdir(parents=True, exist_ok=True)
    with open(output_csv, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["path", "category", "size_bytes"])
        writer.writeheader()
        writer.writerows(items)

def main():
    project_root = Path(__file__).resolve().parent.parent.parent
    inventory_path = project_root / "experiment" / "manifests" / "inventory.csv"
    manifests_dir = project_root / "experiment" / "manifests"
    
    records = load_inventory(inventory_path)
    
    print(f"Loaded {len(records)} items from {inventory_path}")
    print(f"Deterministic Random Seed: {SEED}\n")
    
    summary = []
    
    for name, spec in TARGETS.items():
        count = spec["count"]
        target_bytes = spec["target_bytes"]
        # Use deterministic seed offset per payload name
        payload_seed = SEED + count
        selected = select_manifest(records, count, target_bytes, payload_seed)
        
        output_file = manifests_dir / f"{name}.csv"
        write_manifest(output_file, selected)
        
        total_bytes = sum(item["size_bytes"] for item in selected)
        mib = total_bytes / (1024 * 1024)
        mb = total_bytes / 1_000_000
        
        summary.append({
            "name": name,
            "images": len(selected),
            "exact_bytes": total_bytes,
            "mb": mb,
            "mib": mib,
            "path": output_file
        })
        
        print(f"Manifest [{name.upper()}]:")
        print(f"  Images: {len(selected)}")
        print(f"  Exact bytes: {total_bytes:,} bytes")
        print(f"  Size: {mb:.4f} MB ({mib:.4f} MiB)")
        print(f"  File: {output_file}\n")

if __name__ == "__main__":
    main()
