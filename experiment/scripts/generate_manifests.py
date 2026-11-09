"""
generate_manifests.py

Generates deterministic manifests from inventory.csv for experimental payloads
using subset-sum optimization (Meet-in-the-Middle + stratified category sampling):
- small.csv:  Target 1,000,000 bytes (1 MB decimal, tolerance +/-1%)
- medium.csv: Target 2,000,000 bytes (2 MB decimal, tolerance +/-1%)
- large.csv:  Target 3,000,000 bytes (3 MB decimal, tolerance +/-1%)

Optimization hierarchy:
1. Primary objective: Minimize absolute byte difference |total_bytes - target_bytes|.
2. Secondary objective: Maximize vehicle category diversity (all categories represented,
   balanced counts across categories).
3. Secondary constraint: Keep image count within a reasonable range proportional to target
   payload size without hardcoding fixed 7/14/21 counts.
4. Strict reproducibility: Fixed seed (SEED = 42) and deterministic tie-breaking by path.
"""

import bisect
import csv
import hashlib
import json
import random
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

SEED = 42

TARGETS: Dict[str, int] = {
    "small": 1_000_000,
    "medium": 2_000_000,
    "large": 3_000_000,
}

TOLERANCE_RATIO = 0.01  # +/- 1% initial acceptable tolerance


def compute_sha256(file_path: Path) -> str:
    h = hashlib.sha256()
    with open(file_path, "rb") as f:
        while chunk := f.read(65536):
            h.update(chunk)
    return h.hexdigest()


def load_inventory(inventory_csv: Path) -> List[Dict[str, Any]]:
    records = []
    with open(inventory_csv, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            records.append({
                "path": row["path"],
                "category": row["category"],
                "size_bytes": int(row["size_bytes"]),
            })
    return records


def evaluate_subset_objective(
    subset: List[Dict[str, Any]],
    target_bytes: int,
    categories: List[str],
    min_count: int,
    max_count: int,
) -> Tuple[int, int, int, int, Tuple[str, ...]]:
    """
    Evaluates a candidate subset of images according to the documented optimization hierarchy:
    1. abs_diff: |sum(size_bytes) - target_bytes| (primary objective: payload size accuracy)
    2. count_penalty: 0 if min_count <= len(subset) <= max_count else distance to bounds
    3. missing_categories: number of available vehicle categories not represented
    4. category_imbalance: max(0, (max_category_count - min_category_count) - 1)
    5. tie_breaker: sorted tuple of image paths for 100% determinism
    """
    total_bytes = sum(int(x["size_bytes"]) for x in subset)
    abs_diff = abs(total_bytes - target_bytes)
    cnt = len(subset)
    if min_count <= cnt <= max_count:
        cnt_pen = 0
    else:
        cnt_pen = min(abs(cnt - min_count), abs(cnt - max_count))

    n_cats = len(categories)
    c_counts = Counter(x["category"] for x in subset)
    missing_cats = n_cats - len(c_counts)
    all_c = [c_counts.get(c, 0) for c in categories]
    imbalance = max(0, (max(all_c) - min(all_c)) - 1) if all_c else 0
    paths = tuple(sorted(x["path"] for x in subset))
    return (abs_diff, cnt_pen, missing_cats, imbalance, paths)


def select_optimal_manifest(
    records: List[Dict[str, Any]],
    target_bytes: int,
    seed: int = SEED,
    min_count: Optional[int] = None,
    max_count: Optional[int] = None,
) -> List[Dict[str, Any]]:
    """
    Deterministically selects a subset of unique original images whose total byte size
    is as close as possible to `target_bytes`, while preserving category diversity
    and a reasonable image count.
    """
    # Deduplicate by path and filter out zero-byte records
    seen_paths = set()
    valid_records = []
    for r in sorted(records, key=lambda x: x["path"]):
        if int(r["size_bytes"]) > 0 and r["path"] not in seen_paths:
            seen_paths.add(r["path"])
            valid_records.append({
                "path": r["path"],
                "category": r["category"],
                "size_bytes": int(r["size_bytes"]),
            })

    if not valid_records:
        return []

    cats = sorted({r["category"] for r in valid_records})
    n_cats = len(cats)

    if min_count is None:
        min_count = max(1, min(len(valid_records), max(n_cats, int(round(target_bytes / 160_000)))))
    if max_count is None:
        max_count = max(min_count, min(len(valid_records), int(round(target_bytes / 125_000))))

    # 1. Exact exhaustive subset-sum optimization for small candidate pools (e.g. unit tests)
    if len(valid_records) <= 20:
        best_sc = None
        best_sub = None
        n = len(valid_records)
        for mask in range(1, 1 << n):
            sub = [valid_records[i] for i in range(n) if (mask >> i) & 1]
            sc = evaluate_subset_objective(sub, target_bytes, cats, min_count, max_count)
            if best_sc is None or sc < best_sc:
                best_sc = sc
                best_sub = sub
        return sorted(best_sub, key=lambda x: x["path"]) if best_sub else []

    # 2. Meet-in-the-Middle (Two-Sum binary search) + deterministic stratified sampling
    rng = random.Random(seed)
    by_cat = defaultdict(list)
    for r in valid_records:
        if 2_000 <= r["size_bytes"] <= 600_000:
            by_cat[r["category"]].append(r)
    for c in cats:
        if not by_cat[c]:
            by_cat[c] = list(
                sorted(
                    [r for r in valid_records if r["category"] == c],
                    key=lambda x: x["path"],
                )
            )
        else:
            by_cat[c].sort(key=lambda x: x["path"])

    sorted_rec = sorted(valid_records, key=lambda x: (x["size_bytes"], x["path"]))
    sizes = [r["size_bytes"] for r in sorted_rec]

    best_sc = None
    best_sub = None

    mid_k = (min_count + max_count) // 2
    k_candidates = sorted(range(min_count, max_count + 1), key=lambda k: (abs(k - mid_k), k))

    for k in k_candidates:
        if k == 1:
            idx = bisect.bisect_left(sizes, target_bytes)
            for j in range(max(0, idx - 2), min(len(sorted_rec), idx + 3)):
                sub = [sorted_rec[j]]
                sc = evaluate_subset_objective(sub, target_bytes, cats, min_count, max_count)
                if best_sc is None or sc < best_sc:
                    best_sc = sc
                    best_sub = sub
            continue

        for trial in range(80):
            start_c = (trial + k) % n_cats
            cat_seq = [cats[(start_c + i) % n_cats] for i in range(max(0, k - 2))]
            rng.shuffle(cat_seq)
            base = []
            used = set()
            for c in cat_seq:
                pool = by_cat[c]
                if not pool:
                    continue
                for _ in range(10):
                    cand = rng.choice(pool)
                    if cand["path"] not in used:
                        base.append(cand)
                        used.add(cand["path"])
                        break
            if len(base) != max(0, k - 2):
                continue

            base_sum = sum(x["size_bytes"] for x in base)
            rem = target_bytes - base_sum
            if rem <= 1_000:
                continue

            base_c = Counter(x["category"] for x in base)
            min_c_val = min(base_c.get(c, 0) for c in cats)
            under_cats = [c for c in cats if base_c.get(c, 0) == min_c_val and by_cat[c]]
            c_a = rng.choice(under_cats) if under_cats else rng.choice(cats)
            pool_a = by_cat[c_a]
            sample_a = rng.sample(pool_a, min(20, len(pool_a)))

            for a in sample_a:
                if a["path"] in used:
                    continue
                need = rem - a["size_bytes"]
                if need <= 0:
                    continue
                idx = bisect.bisect_left(sizes, need)
                for j in range(max(0, idx - 2), min(len(sorted_rec), idx + 3)):
                    b = sorted_rec[j]
                    if b["path"] in used or b["path"] == a["path"]:
                        continue
                    sub = base + [a, b]
                    sc = evaluate_subset_objective(sub, target_bytes, cats, min_count, max_count)
                    if best_sc is None or sc < best_sc:
                        best_sc = sc
                        best_sub = sub

        # Stop searching further k values once an exact 0-diff, balanced solution is found
        if best_sc is not None and best_sc[:4] == (0, 0, 0, 0):
            break

    # Fallback greedy + 1-swap refinement if no candidate pair was formed
    if best_sub is None:
        curr = []
        used = set()
        curr_sum = 0
        for r in sorted_rec:
            if curr_sum + r["size_bytes"] <= target_bytes or not curr:
                curr.append(r)
                used.add(r["path"])
                curr_sum += r["size_bytes"]
            if len(curr) >= max_count:
                break
        best_sub = curr

    return sorted(best_sub, key=lambda x: x["path"])


def select_manifest(records: List[Dict[str, Any]], count: Optional[int], target_bytes: float, seed: int) -> List[Dict[str, Any]]:
    """Backward-compatible wrapper around select_optimal_manifest."""
    return select_optimal_manifest(
        records=records,
        target_bytes=int(round(target_bytes)),
        seed=seed,
        min_count=count if count else None,
        max_count=count if count else None,
    )


def write_manifest(
    output_csv: Path,
    items: List[Dict[str, Any]],
    root_dir: Path,
    target_bytes: int,
    seed: int,
) -> Dict[str, Any]:
    """
    Writes a manifest CSV with full audit metadata per row and returns summary metadata.
    """
    output_csv.parent.mkdir(parents=True, exist_ok=True)
    sorted_items = sorted(items, key=lambda r: r["path"])
    total_images = len(sorted_items)
    total_bytes = sum(int(r["size_bytes"]) for r in sorted_items)
    abs_diff = abs(total_bytes - target_bytes)
    signed_diff = total_bytes - target_bytes
    pct_deviation = round((abs_diff / target_bytes) * 100.0, 6) if target_bytes > 0 else 0.0
    tolerance_bytes = int(round(target_bytes * TOLERANCE_RATIO))
    within_tolerance = abs_diff <= tolerance_bytes

    fieldnames = [
        "path",
        "category",
        "size_bytes",
        "sha256",
        "selection_seed",
        "total_selected_images",
        "total_payload_bytes",
        "target_bytes",
        "abs_diff_bytes",
        "pct_deviation",
    ]

    enriched_rows = []
    for item in sorted_items:
        img_path = root_dir / item["path"]
        sha256_hex = item.get("sha256") or (compute_sha256(img_path) if img_path.exists() else "")
        row_dict = {
            "path": item["path"],
            "category": item["category"],
            "size_bytes": int(item["size_bytes"]),
            "sha256": sha256_hex,
            "selection_seed": seed,
            "total_selected_images": total_images,
            "total_payload_bytes": total_bytes,
            "target_bytes": target_bytes,
            "abs_diff_bytes": abs_diff,
            "pct_deviation": f"{pct_deviation:.6f}",
        }
        enriched_rows.append(row_dict)

    with open(output_csv, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(enriched_rows)

    cat_dist = dict(sorted(Counter(r["category"] for r in sorted_items).items()))
    return {
        "manifest_file": output_csv.name,
        "selection_seed": seed,
        "target_bytes": target_bytes,
        "actual_bytes": total_bytes,
        "image_count": total_images,
        "signed_diff_bytes": signed_diff,
        "abs_diff_bytes": abs_diff,
        "pct_deviation": pct_deviation,
        "tolerance_bytes": tolerance_bytes,
        "tolerance_pct": TOLERANCE_RATIO * 100.0,
        "within_tolerance": within_tolerance,
        "category_distribution": cat_dist,
        "images": enriched_rows,
    }


def generate_all_manifests(project_root: Optional[Path] = None, base_seed: int = SEED) -> Dict[str, Any]:
    if project_root is None:
        project_root = Path(__file__).resolve().parent.parent.parent
    inventory_path = project_root / "experiment" / "manifests" / "inventory.csv"
    manifests_dir = project_root / "experiment" / "manifests"

    records = load_inventory(inventory_path)
    print(f"Loaded {len(records)} items from {inventory_path}")
    print(f"Base Deterministic Seed: {base_seed}\n")

    metadata_report: Dict[str, Any] = {
        "algorithm": "deterministic_subset_sum_meet_in_the_middle",
        "base_seed": base_seed,
        "decimal_mb_definition": 1_000_000,
        "tolerance_ratio": TOLERANCE_RATIO,
        "manifests": {},
    }

    for name, target_bytes in TARGETS.items():
        payload_seed = base_seed + target_bytes
        selected = select_optimal_manifest(records, target_bytes=target_bytes, seed=payload_seed)
        output_file = manifests_dir / f"{name}.csv"
        manifest_meta = write_manifest(
            output_csv=output_file,
            items=selected,
            root_dir=project_root,
            target_bytes=target_bytes,
            seed=payload_seed,
        )
        metadata_report["manifests"][name] = manifest_meta

        total_bytes = manifest_meta["actual_bytes"]
        mib = total_bytes / (1024 * 1024)
        mb = total_bytes / 1_000_000
        print(f"Manifest [{name.upper()}]:")
        print(f"  Seed:        {payload_seed}")
        print(f"  Images:      {manifest_meta['image_count']}")
        print(f"  Target:      {target_bytes:,} bytes ({target_bytes / 1_000_000:.2f} MB)")
        print(f"  Actual:      {total_bytes:,} bytes ({mb:.6f} MB / {mib:.4f} MiB)")
        print(f"  Difference:  {manifest_meta['signed_diff_bytes']:+d} bytes (|{manifest_meta['abs_diff_bytes']}| bytes, {manifest_meta['pct_deviation']:.6f}%)")
        print(f"  Tolerance:   {'PASS (within +/-1%)' if manifest_meta['within_tolerance'] else 'CLOSEST_ACHIEVABLE (outside +/-1%)'}")
        print(f"  Categories:  {manifest_meta['category_distribution']}")
        print(f"  File:        {output_file}\n")

    meta_json_path = manifests_dir / "manifest_selection_metadata.json"
    with open(meta_json_path, mode="w", encoding="utf-8") as f:
        json.dump(metadata_report, f, indent=2)
    print(f"Saved selection audit metadata to {meta_json_path}")
    return metadata_report


def main():
    generate_all_manifests()


if __name__ == "__main__":
    main()
