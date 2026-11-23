# Experimental Environment & Monitoring Infrastructure Audit Report

**Audit Focus:** Testbed Hardware, Container Virtualization, Network Topology & Instrumentation  
**Date:** 2026-11-16  
**Auditor Status:** Senior Technical Auditor  

---

## 1. Experimental Environment Overview

This report provides the technical evidence baseline regarding the hardware platform, host software, containerized microservice runtime, and real-time monitoring harnesses used during the 54-run benchmark execution.

```text
Host System (Windows 11 AMD64, 8 Logical Cores)
  ├── Load Generator: Grafana k6 v2.2.0 (Windows Native)
  │      └── Sends traffic to localhost:8000 (REST) and localhost:50050 (gRPC)
  │
  └── Docker Engine (v29.7.2) via WSL2
         └── Bridge Network: ai-network (br-2fb2597a7ff5)
                ├── Gateway Container (Alpine 3.20, Go 1.25.5 Binary)
                │      ├── REST Server (:8000) -> AI REST Client
                │      └── gRPC Server (:50050) -> AI gRPC Client
                │
                └── AI Service Container (python:3.11-slim)
                       ├── FastAPI REST Adapter (:8001)
                       ├── grpcio Servicer Adapter (:50051)
                       └── Shared FIFO Scheduler + ResNet-50 (CPU)
```

---

## 2. Hardware and Host Platform Specifications

| Component | Specification / Value | Evidence Source | Classification |
|---|---|---|---|
| Host Operating System | Microsoft Windows NT (x86_64 / AMD64) | PowerShell `$env:OS`, `run_metadata.json` | `VERIFIED` |
| Host CPU Architecture | AMD64 (Intel64 Family 6 Model 126 Stepping 5) | PowerShell `$env:PROCESSOR_IDENTIFIER` | `VERIFIED` |
| Host Logical CPU Cores | 8 Logical Processors | PowerShell `$env:NUMBER_OF_PROCESSORS` | `VERIFIED` |
| Host RAM Capacity | ~16 GB (Estimated from system architecture) | WMI query blocked in sandbox | `PENDING VERIFICATION` |
| Host Python Runtime | Python 3.13.7 (AMD64 MSC v.1944) | `run_metadata.json`, `python --version` | `VERIFIED` |
| Host Go Toolchain | Go 1.25.5 (windows/amd64) | `go version` | `VERIFIED` |
| Load Testing Binary | Grafana k6 v2.2.0 (go1.26.5, windows/amd64) | `run_metadata.json`, `k6 version` | `VERIFIED` |
| Container Engine | Docker Engine 29.7.2 (build a7dcaa6fdb) | `run_metadata.json`, `docker --version` | `VERIFIED` |
| Orchestration Tool | Docker Compose v5.5.0 | `run_metadata.json`, `docker compose version` | `VERIFIED` |

---

## 3. Container Runtime & Virtualization

### 3.1 Python AI Service (`ai-service`)
- **Base Image**: `python:3.11-slim` (Debian-based minimal image).
- **Inference Runtime**: PyTorch CPU-only (`torch==2.x`, installed with `--extra-index-url https://download.pytorch.org/whl/cpu`).
- **Deep Learning Model**: `microsoft/resnet-50` via Hugging Face `transformers` (`AutoImageProcessor`, `AutoModelForImageClassification`).
- **Inference Execution Device**: Strictly `cpu` (`settings.DEVICE = "cpu"`).
- **Concurrency & Scheduling**:
  - `AI_INFERENCE_WORKERS = 1` (1 dedicated thread executing in `InferenceScheduler`).
  - `AI_QUEUE_CAPACITY = 100` (`queue.Queue` FIFO admission queue).
  - `AI_BATCH_SIZE = 16` (sub-batch tensor dimension).
  - `AI_GRPC_MAX_WORKERS = 50` (`concurrent.futures.ThreadPoolExecutor`).
- **Resource Constraints**:
  - `deploy.resources.limits` was **NOT configured** in `docker-compose.yml`. Both containers had access to shared host CPU and RAM without artificial cgroup quotas.

### 3.2 Go Gateway (`gateway`)
- **Base Image**: `alpine:3.20` (multi-stage build from `golang:alpine`).
- **Binary**: Statically compiled binary (`CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s"`).
- **Network Interfaces**:
  - Exposes port `8000` for REST HTTP/1.1.
  - Exposes port `50050` for gRPC HTTP/2.
- **Upstream Forwarding**:
  - `AI_REST_ADDR = http://ai-service:8001`
  - `AI_GRPC_ADDR = ai-service:50051`

---

## 4. Monitoring Systems Configuration

### 4.1 Container Resource Utilization (`monitor_resources.py`)
- **Methodology**: Periodic execution of `docker stats --no-stream --format "{{.ID}},{{.Name}},{{.CPUPerc}},{{.MemUsage}},{{.MemPerc}},{{.NetIO}},{{.BlockIO}}"`.
- **Measurement Policy**: Strictly queries Docker engine stats. **Never substitutes host process (`psutil`) metrics**.
- **Sampling Interval**: Exactly `1.0s` polling ticks during each benchmark execution.
- **Monitored Containers**: `gateway`, `ai-service`.
- **Output Artifacts**:
  - CSV file per run: `resources/<exec_id>_resources.csv`.
  - Companion metadata: `resources/<exec_id>_resources_meta.json`.
- **Sampling Semantics**:
  - Peak utilization is calculated as **Sampled Peak** across discrete 1.0s observations.
  - Combined peak memory is calculated as the maximum of synchronous per-timestamp paired sums (`gateway + ai-service`), not the algebraic sum of independent asynchronous peaks.

### 4.2 Network Traffic Capture (`capture_network.py`)
- **Tool**: TShark (Wireshark command-line interface) running inside WSL2.
- **Capture Interface**: Docker Linux bridge interface `br-2fb2597a7ff5` (validated against Docker network `ai-network`). Wildcard interfaces (`any`) and loopback (`lo`) are strictly rejected.
- **BPF Capture Filters**:
  - REST executions: `tcp port 8000 or tcp port 8001`
  - gRPC executions: `tcp port 50050 or tcp port 50051`
- **Capture Isolation**:
  - Monitors launch and signal readiness via `--ready-file` before k6 executes the first measured request.
  - After k6 terminates, the capture process is stopped via process-specific signal, waits for buffer flush, and validates PCAP size and frame counts.
- **PCAP Binary Artifacts**:
  - Stored at: `result_final/final_benchmark_54_runs/network/*.pcap`
  - Count: 54 files
  - Total Size: `3,616,479,400 bytes` (~3.62 GB / 3.37 GiB).
  - Individual files under high concurrency (e.g. `grpc_large_vu20_rep2_network.pcap`) reach up to 168.8 MB, exceeding the 100 MB per-file limit of GitHub. Consequently, `.pcap` binaries are excluded from Git commits and from this lightweight audit package.
  - Full capture verification metadata is preserved in `04_environment_monitoring/network_capture_configuration/*_meta.json`.
