# Experimental Environment Audit Report

**Audit Focus:** Testbed Configuration, Virtualization, Resource Limits & Capture Validation  
**Repository:** `Pharseus/grpc-rest-benchmark`  
**Date:** 2026-11-16  
**Auditor Classification:** Senior Technical Auditor  

---

## 1. System Inventory & Classification

| Component | Audit Observation | Specification / Version | Audit Classification |
|---|---|---|---|
| Operating System | Host OS detected via PowerShell | Windows NT (x86_64 / AMD64) | `VERIFIED` |
| Host CPU Model | Host processor detected via environment | Intel64 Family 6 Model 126 Stepping 5 | `VERIFIED` |
| Host CPU Cores | Logical processor count detected | 8 Cores / Threads | `VERIFIED` |
| Host RAM | Total system memory capacity | Estimated ~16 GB (WMI query restricted) | `PENDING VERIFICATION` |
| Host Python | Host runtime environment | Python 3.13.7 (AMD64 MSC v.1944) | `VERIFIED` |
| Host Go Toolchain | Host compiler version | go1.25.5 windows/amd64 | `VERIFIED` |
| Load Testing Binary | Load generator binary version | Grafana k6 v2.2.0 (commit/00a9a1b7f5) | `VERIFIED` |
| Docker Engine | Container engine runtime version | Docker version 29.7.2 (build a7dcaa6fdb) | `VERIFIED` |
| Docker Compose | Compose orchestrator version | Docker Compose version 5.5.0 | `VERIFIED` |
| AI Service Container | Base container image | `python:3.11-slim` | `VERIFIED` |
| AI Model | Pretrained computer vision model | `microsoft/resnet-50` (PyTorch CPU) | `VERIFIED` |
| AI Concurrency Workers | Dedicated worker threads in scheduler | 1 Worker (`InferenceWorker-1`) | `VERIFIED` |
| AI Queue Capacity | In-memory FIFO queue capacity | 100 tasks (`queue.Queue`) | `VERIFIED` |
| AI Batch Size | Tensor processing sub-batch size | 16 images (`AI_BATCH_SIZE`) | `VERIFIED` |
| Gateway Container | Base container image | `alpine:3.20` (Go static binary) | `VERIFIED` |
| Container Limits | cgroup CPU/Memory limits | `deploy.resources.limits` NOT configured | `VERIFIED` |
| Network Bridge | Docker Linux bridge interface | `br-2fb2597a7ff5` (WSL2 Docker network) | `VERIFIED` |
| Wire Capture Tool | Packet capture tool | TShark (Wireshark CLI via WSL2) | `VERIFIED` |

---

## 2. Resource Constraints & Container Sandboxing

In `docker-compose.yml`:
- Neither `gateway` nor `ai-service` have `cpus`, `mem_limit`, or `deploy.resources.limits` configured.
- Both containers ran with unconstrained access to host CPU and memory.
- **Fairness Guarantee**: While cgroup limits were not imposed, both REST and gRPC ran against the **exact same container instances** under counterbalanced execution order (`--execution-order interleaved --order-seed 42`), preventing systematic thermal or background drift bias.

---

## 3. Network Packet Capture Validation

- **Interface Verification**: `br-2fb2597a7ff5` is confirmed as the Linux bridge corresponding to Docker network `ai-network`.
- **BPF Filters**:
  - REST: `tcp port 8000 or tcp port 8001`
  - gRPC: `tcp port 50050 or tcp port 50051`
- **Capture File Registry**:
  - Located at: `result_final/final_benchmark_54_runs/network/`
  - Count: 54 files
  - Total Size: `3,616,479,400 bytes` (3.62 GB).
  - Status: All 54 capture files were validated as `VALID` with 0 parse errors in their metadata JSON files.
