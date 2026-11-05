# Experiment Artifacts and Manifests

This directory contains deterministic manifests, dataset management utilities, and load testing scripts for benchmarking REST and gRPC protocols.

## 1. Directory Structure

```text
experiment/
├── manifests/
│   ├── inventory.csv           # Complete dataset inventory of Vehicles/ (791 images)
│   ├── small.csv               # 7 images (951,838 bytes / ~0.95 MB)
│   ├── medium.csv              # 14 images (2,356,176 bytes / ~2.36 MB)
│   └── large.csv               # 21 images (3,161,849 bytes / ~3.16 MB)
├── k6/                         # Grafana k6 benchmark suite
│   ├── rest_benchmark.js       # REST HTTP/1.1 load testing script
│   ├── grpc_benchmark.js       # gRPC HTTP/2 load testing script
│   ├── prepare_payloads.py     # Pre-builds binary multipart & Base64 JSON payloads
│   ├── run_k6_matrix.py        # 18-condition matrix orchestrator
│   └── payloads/               # Pre-built payload artifacts
├── scripts/
│   ├── generate_inventory.py   # Scans Vehicles/ and builds inventory.csv
│   ├── generate_manifests.py   # Deterministically samples small, medium, large sets
│   ├── capture_network.py      # TShark network packet monitor
│   ├── monitor_resources.py    # Container CPU & RAM monitor
│   ├── test_rest.py            # Functional test client for REST Gateway
│   ├── test_grpc.py            # Functional test client for gRPC Gateway
│   └── verify_equivalence.py   # Functional equivalence validator
└── README.md
```

---

## 2. Payload Specifications

Manifests are deterministically selected from `Vehicles/` using a fixed random seed base (`SEED = 42`) and seed offset per payload count:

| Manifest | Image Count | Exact Bytes | Size (MB) | Size (MiB) | Sampling Seed |
|---|---:|---:|---:|---:|---|
| `small.csv` | 7 | 951,838 bytes | 0.9518 MB | 0.9077 MiB | 49 (`42 + 7`) |
| `medium.csv` | 14 | 2,356,176 bytes | 2.3562 MB | 2.2470 MiB | 56 (`42 + 14`) |
| `large.csv` | 21 | 3,161,849 bytes | 3.1618 MB | 3.0154 MiB | 63 (`42 + 21`) |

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
