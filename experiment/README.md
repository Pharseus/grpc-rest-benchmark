# Experiment Artifacts and Manifests

This directory contains deterministic manifests and dataset management scripts for benchmarking REST and gRPC protocols.

## Structure

```
experiment/
├── manifests/
│   ├── inventory.csv   # Complete catalog of all images in Vehicles/
│   ├── small.csv       # 10 images (~1.68 MB)
│   ├── medium.csv      # 50 images (~7.71 MB)
│   └── large.csv       # 100 images (~15.33 MB)
├── scripts/
│   ├── generate_inventory.py   # Scans Vehicles/ and builds inventory.csv
│   ├── generate_manifests.py   # Deterministically samples small, medium, large sets
│   ├── test_rest.py            # Functional test client for REST Gateway / AI Service
│   ├── test_grpc.py            # Functional test client for gRPC Gateway / AI Service
│   └── verify_equivalence.py   # Automated equivalence verification across REST and gRPC
└── README.md
```

## Payload Specification

| Manifest | Image Count | Exact Bytes | Approximate Size | Selection Method |
|---|---|---|---|---|
| `small.csv` | 10 | 1,678,261 bytes | ~1.68 MB (1.60 MiB) | Balanced category sampling, seed=52 |
| `medium.csv` | 50 | 7,714,281 bytes | ~7.71 MB (7.36 MiB) | Balanced category sampling, seed=92 |
| `large.csv` | 100 | 15,330,250 bytes | ~15.33 MB (14.62 MiB) | Balanced category sampling, seed=142 |

Selection is 100% deterministic using a fixed base seed of `42`.

## Regeneration

To regenerate the inventory:
```bash
python experiment/scripts/generate_inventory.py
```

To regenerate the experimental manifests:
```bash
python experiment/scripts/generate_manifests.py
```
