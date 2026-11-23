# Experiment Artifacts and Manifests

This directory contains deterministic manifests, dataset management utilities, and load testing scripts for benchmarking REST and gRPC protocols.

## 1. Directory Structure

```text
experiment/
├── manifests/
│   ├── inventory.csv                     # Complete dataset inventory of Vehicles/ (5,587 valid images across 7 categories)
│   ├── small.csv                         # 8 images (1,000,000 bytes / exact 1.0000 MB, 0 B diff)
│   ├── medium.csv                        # 14 images (2,000,000 bytes / exact 2.0000 MB, 0 B diff)
│   ├── large.csv                         # 20 images (3,000,000 bytes / exact 3.0000 MB, 0 B diff)
│   └── manifest_selection_metadata.json  # Audit trail of subset-sum optimization & SHA-256 hashes
├── k6/                                   # Grafana k6 benchmark suite
│   ├── rest_benchmark.js                 # REST HTTP/1.1 load testing script
│   ├── grpc_benchmark.js                 # gRPC HTTP/2 load testing script
│   ├── prepare_payloads.py               # Pre-builds binary multipart & Base64 JSON payloads + parity report
│   ├── run_k6_matrix.py                  # 54-execution (18 conditions × 3 repetitions) matrix orchestrator
│   └── payloads/                         # Pre-built payload artifacts & payload_verification_report.json
├── scripts/
│   ├── generate_inventory.py             # Scans Vehicles/ and builds inventory.csv
│   ├── generate_manifests.py             # Deterministic Meet-in-the-Middle subset-sum manifest optimizer
│   ├── capture_network.py                # TShark network packet monitor (BPF filtered & readiness synchronized)
│   ├── monitor_resources.py              # Docker container CPU & RAM monitor (readiness synchronized)
│   ├── test_rest.py                      # Functional test client for REST Gateway
│   ├── test_grpc.py                      # Functional test client for gRPC Gateway
│   └── verify_equivalence.py             # Functional equivalence validator
└── README.md
```

---

## 2. Payload Specifications

Manifests are deterministically selected from `experiment/manifests/inventory.csv` (5,587 valid images across all 7 categories in `Vehicles/`) using a Meet-in-the-Middle subset-sum optimization algorithm (`SEED = 42`, `TARGETS = {1_000_000, 2_000_000, 3_000_000}` bytes):

| Manifest | Image Count | Target Bytes | Exact Bytes | Abs Diff | Deviation | Size (MB) | Size (MiB) | Categories | Selection Seed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `small.csv` | 8 | 1,000,000 B | 1,000,000 B | 0 B | 0.000000% | 1.0000 MB | 0.9537 MiB | 7 / 7 | `1000042` (`42 + 1,000,000`) |
| `medium.csv` | 14 | 2,000,000 B | 2,000,000 B | 0 B | 0.000000% | 2.0000 MB | 1.9073 MiB | 7 / 7 | `2000042` (`42 + 2,000,000`) |
| `large.csv` | 20 | 3,000,000 B | 3,000,000 B | 0 B | 0.000000% | 3.0000 MB | 2.8610 MiB | 7 / 7 | `3000042` (`42 + 3,000,000`) |

> **Definitions**:
> - $1\text{ MB} = 1,000,000\text{ bytes}$
> - $1\text{ MiB} = 1,048,576\text{ bytes}$

---

## 3. Pre-Building k6 Payloads

To eliminate client-side JavaScript encoding overhead during benchmark execution, payloads are pre-built into in-memory binary format:
```bash
python experiment/k6/prepare_payloads.py
```

Outputs generated inside `experiment/k6/payloads/`:
- `small_payload.json` / `small_multipart.bin`
- `medium_payload.json` / `medium_multipart.bin`
- `large_payload.json` / `large_multipart.bin`

Both REST and gRPC use identical image bytes from these pre-built payloads.

---

## 4. Manifest Regeneration

To regenerate the inventory from `Vehicles/`:
```bash
python experiment/scripts/generate_inventory.py
```

To deterministically re-sample experimental manifests:
```bash
python experiment/scripts/generate_manifests.py
```
