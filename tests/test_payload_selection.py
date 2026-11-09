"""
test_payload_selection.py

Automated verification suite for Section 4 (Payload Selection Optimization):
1. Every manifest image exists on disk.
2. No duplicate paths exist within any manifest.
3. Actual file size on disk matches recorded size_bytes in manifest.
4. Total payload bytes equal the exact sum of the selected original files.
5. Selected image SHA-256 hashes match the original files and remain unchanged.
6. Re-running selection with the same seed produces identical manifests.
7. The selection algorithm chooses the closest achievable result according to its
   documented objective (including distinguishing closest-achievable vs within-tolerance).
8. REST multipart and gRPC payload artifacts contain the exact same original image paths,
   order, individual file sizes, SHA-256 hashes, and total original image bytes.
"""

import base64
import csv
import json
import sys
import unittest
from pathlib import Path

project_root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(project_root))

from experiment.scripts.generate_manifests import (
    SEED,
    TARGETS,
    TOLERANCE_RATIO,
    compute_sha256,
    load_inventory,
    select_optimal_manifest,
)
from experiment.k6.prepare_payloads import (
    MULTIPART_BOUNDARY,
    compute_bytes_sha256,
    parse_multipart_bytes,
)


class TestPayloadSelectionAndManifests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.manifests_dir = project_root / "experiment" / "manifests"
        cls.payloads_dir = project_root / "experiment" / "k6" / "payloads"
        cls.inventory_records = load_inventory(cls.manifests_dir / "inventory.csv")
        with open(cls.manifests_dir / "manifest_selection_metadata.json", "r", encoding="utf-8") as f:
            cls.selection_meta = json.load(f)

    def _read_manifest_rows(self, name: str):
        csv_path = self.manifests_dir / f"{name}.csv"
        self.assertTrue(csv_path.exists(), f"Manifest {csv_path} must exist")
        with open(csv_path, mode="r", encoding="utf-8") as f:
            return list(csv.DictReader(f))

    def test_1_every_manifest_image_exists(self):
        for name in TARGETS:
            rows = self._read_manifest_rows(name)
            self.assertGreater(len(rows), 0, f"{name}.csv must not be empty")
            for row in rows:
                img_path = project_root / row["path"]
                self.assertTrue(img_path.exists() and img_path.is_file(), f"Missing image: {img_path}")

    def test_2_no_duplicate_paths_exist(self):
        for name in TARGETS:
            rows = self._read_manifest_rows(name)
            paths = [r["path"] for r in rows]
            self.assertEqual(len(paths), len(set(paths)), f"Duplicate paths found in {name}.csv")
            self.assertEqual(paths, sorted(paths), f"Paths in {name}.csv must be deterministically ordered")

    def test_3_actual_file_size_matches_recorded_size(self):
        for name in TARGETS:
            rows = self._read_manifest_rows(name)
            for row in rows:
                img_path = project_root / row["path"]
                actual_size = img_path.stat().st_size
                recorded_size = int(row["size_bytes"])
                self.assertEqual(actual_size, recorded_size, f"Size mismatch for {row['path']}")

    def test_4_total_bytes_equal_sum_and_meet_target_tolerance(self):
        for name, target_bytes in TARGETS.items():
            rows = self._read_manifest_rows(name)
            sum_bytes = sum(int(r["size_bytes"]) for r in rows)
            for row in rows:
                self.assertEqual(int(row["total_payload_bytes"]), sum_bytes)
                self.assertEqual(int(row["target_bytes"]), target_bytes)
                self.assertEqual(int(row["total_selected_images"]), len(rows))
                self.assertEqual(int(row["abs_diff_bytes"]), abs(sum_bytes - target_bytes))

            abs_diff = abs(sum_bytes - target_bytes)
            tolerance_bytes = int(round(target_bytes * TOLERANCE_RATIO))
            self.assertLessEqual(
                abs_diff,
                tolerance_bytes,
                f"{name} payload ({sum_bytes} B) exceeds +/-1% tolerance ({tolerance_bytes} B) from target {target_bytes} B",
            )
            # With our subset-sum optimization on Vehicles/, exact 0-byte difference is achieved
            self.assertEqual(sum_bytes, target_bytes, f"{name} payload should match exact target {target_bytes} B")

    def test_5_selected_image_hashes_remain_unchanged(self):
        for name in TARGETS:
            rows = self._read_manifest_rows(name)
            meta_images = self.selection_meta["manifests"][name]["images"]
            self.assertEqual(len(rows), len(meta_images))
            for row, meta_row in zip(rows, meta_images):
                img_path = project_root / row["path"]
                disk_sha = compute_sha256(img_path)
                self.assertEqual(row["sha256"], disk_sha, f"SHA-256 mismatch in {name}.csv for {row['path']}")
                self.assertEqual(meta_row["sha256"], disk_sha, f"SHA-256 mismatch in metadata for {row['path']}")

    def test_6_rerunning_selection_with_same_seed_produces_identical_manifests(self):
        for name, target_bytes in TARGETS.items():
            rows = self._read_manifest_rows(name)
            payload_seed = SEED + target_bytes
            rerun_selected = select_optimal_manifest(
                self.inventory_records, target_bytes=target_bytes, seed=payload_seed
            )
            self.assertEqual(
                [r["path"] for r in rerun_selected],
                [r["path"] for r in rows],
                f"Re-running selection for {name} with seed {payload_seed} did not produce identical paths",
            )
            self.assertEqual(
                [int(r["size_bytes"]) for r in rerun_selected],
                [int(r["size_bytes"]) for r in rows],
            )

    def test_7_selection_algorithm_chooses_closest_achievable_and_reports_deviation(self):
        # Case A: Synthetic inventory where exact target is achievable and ties broken by diversity
        synthetic = [
            {"path": "Vehicles/CatA/1.jpg", "category": "CatA", "size_bytes": 400_000},
            {"path": "Vehicles/CatA/2.jpg", "category": "CatA", "size_bytes": 600_000},
            {"path": "Vehicles/CatB/1.jpg", "category": "CatB", "size_bytes": 600_000},
            {"path": "Vehicles/CatC/1.jpg", "category": "CatC", "size_bytes": 250_000},
        ]
        # Target = 1,000,000 with count in [2, 2]:
        # {CatA/1.jpg (400k), CatA/2.jpg (600k)} = 1,000,000 (1 category)
        # {CatA/1.jpg (400k), CatB/1.jpg (600k)} = 1,000,000 (2 categories -> better diversity!)
        chosen = select_optimal_manifest(synthetic, target_bytes=1_000_000, seed=42, min_count=2, max_count=2)
        self.assertEqual(sum(x["size_bytes"] for x in chosen), 1_000_000)
        self.assertEqual([x["path"] for x in chosen], ["Vehicles/CatA/1.jpg", "Vehicles/CatB/1.jpg"])

        # Case B: Constrained inventory where +/-1% tolerance CANNOT be met;
        # algorithm must still return the closest achievable subset and allow caller to distinguish
        constrained = [
            {"path": "Vehicles/CatA/a.jpg", "category": "CatA", "size_bytes": 300_000},
            {"path": "Vehicles/CatB/b.jpg", "category": "CatB", "size_bytes": 310_000},
            {"path": "Vehicles/CatC/c.jpg", "category": "CatC", "size_bytes": 100_000},
        ]
        # Target = 1,000,000; max possible sum is 710,000 (deviation 29.0% > 1.0%)
        closest = select_optimal_manifest(constrained, target_bytes=1_000_000, seed=42, min_count=1, max_count=3)
        closest_sum = sum(x["size_bytes"] for x in closest)
        self.assertEqual(closest_sum, 710_000, "Must pick all 3 items as closest achievable (710,000 B)")
        abs_diff = abs(closest_sum - 1_000_000)
        within_tol = abs_diff <= int(1_000_000 * TOLERANCE_RATIO)
        self.assertFalse(within_tol, "Must distinguish closest-achievable result outside +/-1% tolerance")

    def test_8_rest_and_grpc_receive_identical_original_image_content(self):
        for name, target_bytes in TARGETS.items():
            manifest_rows = self._read_manifest_rows(name)
            json_path = self.payloads_dir / f"{name}_payload.json"
            bin_path = self.payloads_dir / f"{name}_multipart.bin"
            self.assertTrue(json_path.exists(), f"Missing gRPC payload JSON: {json_path}")
            self.assertTrue(bin_path.exists(), f"Missing REST multipart bin: {bin_path}")

            with open(json_path, "r", encoding="utf-8") as f:
                grpc_items = json.load(f)
            with open(bin_path, "rb") as f:
                mp_body = f.read()

            rest_parts = parse_multipart_bytes(mp_body, MULTIPART_BOUNDARY)

            # Compare counts
            self.assertEqual(len(manifest_rows), len(grpc_items))
            self.assertEqual(len(manifest_rows), len(rest_parts))

            total_rest_raw = 0
            total_grpc_raw = 0

            for idx, m_row in enumerate(manifest_rows):
                g_item = grpc_items[idx]
                r_fname, r_bytes = rest_parts[idx]
                g_bytes = base64.b64decode(g_item["content_b64"])

                disk_path = project_root / m_row["path"]
                disk_bytes = disk_path.read_bytes()
                disk_sha = compute_bytes_sha256(disk_bytes)

                # Compare image paths & order
                self.assertEqual(g_item["path"], m_row["path"])
                self.assertEqual(g_item["filename"], disk_path.name)
                self.assertEqual(r_fname, disk_path.name)

                # Compare individual file sizes
                self.assertEqual(len(r_bytes), int(m_row["size_bytes"]))
                self.assertEqual(len(g_bytes), int(m_row["size_bytes"]))
                self.assertEqual(g_item["size_bytes"], int(m_row["size_bytes"]))

                # Compare SHA-256 hashes & exact byte content
                self.assertEqual(compute_bytes_sha256(r_bytes), disk_sha)
                self.assertEqual(compute_bytes_sha256(g_bytes), disk_sha)
                self.assertEqual(r_bytes, g_bytes)

                total_rest_raw += len(r_bytes)
                total_grpc_raw += len(g_bytes)

            self.assertEqual(total_rest_raw, target_bytes)
            self.assertEqual(total_grpc_raw, target_bytes)
            self.assertGreater(len(mp_body), total_rest_raw, "REST multipart body includes boundary/header framing")


if __name__ == "__main__":
    unittest.main()

