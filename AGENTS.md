# AGENTS.md — Repository Engineering & Experimental Governance

**Project:** `Pharseus/grpc-rest-benchmark`  
**Branch:** `feat/experiment`  
**Thesis:** *Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice*

---

## 1. Purpose of This Document

This document defines the mandatory architectural boundaries, experimental fairness constraints, and operational rules for AI coding agents and human contributors working on this repository.

The actual implementation is the authoritative source of truth. Documentation, manifests, and automated tests must stay synchronized with the codebase at all times.

---

## 2. Non-Negotiable Experimental Fairness Rules

1. **Preserve Original Dataset Images**: Never modify, resize, crop, recompress, or re-encode any image file inside `Vehicles/`.
2. **Preserve Historical Results**: Never delete, overwrite, or alter existing historical benchmark outputs in `results/k6/`, `results/network/`, `results/resources/`, or `results/runs/final_experiment_18cond/`. All new executions must write to an isolated run directory (`results/runs/<run_id>/`).
3. **Never Fabricate Measurements**: Never substitute `0.0` for missing timing metrics, failed runs, or empty network/resource captures. Missing or invalid measurements must be explicitly marked `None` / `UNAVAILABLE` / `FAILED`.
4. **Protocol Equivalence**:
   - REST (`HTTP/1.1 multipart/form-data`) and gRPC (`HTTP/2 Protocol Buffers bytes`) must transmit the exact same sequence of original image bytes for each payload tier (`small`, `medium`, `large`).
   - Both protocol adapters in `ai-service` must submit work to the **same shared in-memory FIFO `InferenceScheduler`** (`queue.Queue`, capacity `100`, `1` worker thread) executing on the same `ModelManager` (`microsoft/resnet-50`, CPU, batch size `16`).
5. **Strict Warm-Up Gate**: Every execution must run an isolated warm-up request before starting resource monitoring, network capture, and measured k6 iterations. If service readiness or the warm-up request fails, the execution must be marked `FAILED` and its measured benchmark must not run.

---

## 3. System Architecture Summary

```text
Grafana k6 Load Generator (Native HTTP/1.1 & gRPC HTTP/2)
   ├── REST: POST http://localhost:8000/predict (multipart/form-data)
   └── gRPC: prediction.PredictionService/Predict @ localhost:50050 (Protobuf bytes)
          │
          ▼
Go Communication Gateway (gateway/)
   ├── REST Server (:8000) -> REST Client -> AI Service (:8001)
   └── gRPC Server (:50050) -> gRPC Client -> AI Service (:50051)
          │
          ▼
Python AI Inference Service (ai-service/)
   ├── FastAPI REST Adapter (app/rest/routes.py)
   ├── gRPC Servicer Adapter (app/grpc/servicer.py)
   └── Shared InferenceScheduler (app/inference/scheduler.py)
          └── Shared InferenceService & ModelManager (microsoft/resnet-50)
```

---

## 4. Experimental Design & Payload Specifications

### 4.1 Experimental Matrix (54 Independent Executions)
- **Protocols (2)**: `rest`, `grpc`
- **Payload Tiers (3)**: `small` (1,000,000 B), `medium` (2,000,000 B), `large` (3,000,000 B)
- **Concurrency Levels (3)**: `5`, `10`, `20` Virtual Users (VUs)
- **Independent Repetitions (3)**: `rep1`, `rep2`, `rep3` (Default: `--repetitions 3`)
- **Total Executions**: `2 × 3 × 3 × 3 = 54` independent benchmark runs
- **Execution Order**: Reproducible counterbalanced interleaving (`--execution-order interleaved --order-seed 42`) alternating REST and gRPC pairs across repetitions to eliminate time-drift bias.

### 4.2 Deterministic Payload Manifests (`experiment/manifests/`)
Selected from `inventory.csv` (5,587 valid images across all 7 vehicle categories in `Vehicles/`) using deterministic Meet-in-the-Middle subset-sum optimization (`SEED = 42`, `TARGETS = {1_000_000, 2_000_000, 3_000_000}` bytes):

| Payload | Manifest | Image Count | Target Bytes | Selected Bytes | Abs Diff | Deviation | Categories Covered |
|---|---|---:|---:|---:|---:|---:|---:|
| **Small** | `small.csv` | 8 | 1,000,000 | 1,000,000 | 0 B | 0.000000% | 7 / 7 |
| **Medium** | `medium.csv` | 14 | 2,000,000 | 2,000,000 | 0 B | 0.000000% | 7 / 7 |
| **Large** | `large.csv` | 20 | 3,000,000 | 3,000,000 | 0 B | 0.000000% | 7 / 7 |

---

## 5. Verification & Test Suite Commands

Run these commands before committing changes or starting a benchmark:

```powershell
# 1. Payload selection, timing integrity, and run isolation unit tests
.\venv\Scripts\python.exe -m unittest tests/test_payload_selection.py tests/test_timing_integrity.py tests/test_run_isolation.py -v

# 2. Adapter parity & overload error mapping smoke tests
.\venv\Scripts\python.exe tests/test_adapters_smoke.py

# 3. Go Gateway unit tests
cd gateway; go test -v ./...
```

