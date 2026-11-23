# Repository Inventory & Version Control Audit Report

**Repository:** `Pharseus/grpc-rest-benchmark`  
**Authoritative Branch:** `feat/experiment`  
**Commit Hash:** `0f4ed0b3df6de307df2c9cb41f14fe037584e8f0`  
**Commit Message:** `result documentation`  
**Audit Timestamp:** 2026-11-16  
**Auditor Classification:** Senior Technical Auditor  

---

## 1. Version Control State

### 1.1 Git Commit & Branch Information
- **Branch**: `feat/experiment` (`VERIFIED`)
- **Head Commit Hash**: `0f4ed0b3df6de307df2c9cb41f14fe037584e8f0` (`VERIFIED`)
- **Commit Date**: 2026-11-15 20:29:43 +0700 (`VERIFIED`)
- **Remote Synchronization**: Synchronized with `origin/feat/experiment` (`VERIFIED`)
- **Working Tree State**:
  - Tracked repository files: Clean (0 uncommitted tracked modifications).
  - Untracked directories:
    - `result_final/final_benchmark_54_runs/logs/` (individual execution logs)
    - `result_final/final_benchmark_54_runs/network/` (54 PCAP files totaling 3.62 GB)
    - `result_final/final_benchmark_54_runs/resources/` (resource monitoring CSVs)
  - Cause: A previous commit `1837af8` committed the 3.62 GB PCAP files, failing on `git push` due to GitHub 100 MB file size restrictions (`GH001`). The commit was cleanly reverted locally to `0f4ed0b` via `git reset HEAD~1` while preserving all experimental data safely on disk.

---

## 2. Documentation Inventory

| Document Path | Status | Verification Detail |
|---|---|---|
| `SSOT.txt` | `NOT AVAILABLE` | Searched working directory, parent folders, and complete Git history (`git log --all --full-history`). No file matching `*ssot*` exists. |
| `README.md` | `VERIFIED` | Present at repository root. Outlines project overview, microservice structure, and quickstart commands. |
| `AGENTS.md` | `VERIFIED` | Present at repository root. Defines non-negotiable experimental fairness rules, dataset protection, and execution constraints. |
| `BLUEPRINT.md` | `VERIFIED` | Present at repository root. Details high-level architecture, gateway proxy design, diagnostic timing fields, and model warm-up gates. |
| `EXPERIMENT_SPECIFICATION.md` | `VERIFIED` | Present at repository root. Contains Specification v2.0 describing 18 parameter conditions, payload definitions, and metrics. |
| `experiment/README.md` | `VERIFIED` | Present in `experiment/`. Describes automation workflows, manifests, and scripts. |
| `experiment/k6/README.md` | `VERIFIED` | Present in `experiment/k6/`. Documents k6 load testing configurations, payload format, and benchmark execution. |

---

## 3. Directory Layout of Repository

```text
Pharseus/grpc-rest-benchmark/
├── ai-service/                           # Python AI Microservice (FastAPI + gRPC + PyTorch)
│   ├── app/
│   │   ├── config/                       # Application configuration
│   │   ├── grpc/                         # gRPC servicer adapter
│   │   ├── inference/                    # Shared inference scheduler, service, and ResNet-50
│   │   ├── rest/                         # FastAPI REST routes adapter
│   │   └── main.py                       # Co-hosting entrypoint
│   ├── proto/                            # Generated Python gRPC stubs
│   ├── Dockerfile                        # Container definition (python:3.11-slim)
│   └── requirements.txt                  # Python dependencies
│
├── gateway/                              # Go Communication Gateway
│   ├── cmd/main.go                       # Gateway entrypoint
│   ├── internal/
│   │   ├── client/                       # HTTP/1.1 and HTTP/2 upstream clients to AI Service
│   │   ├── config/                       # Gateway configuration loader
│   │   ├── grpc/                         # Gateway gRPC server (:50050)
│   │   └── rest/                         # Gateway REST reverse-proxy server (:8000)
│   ├── proto/prediction/                 # Generated Go gRPC stubs
│   ├── Dockerfile                        # Multi-stage Alpine container definition
│   ├── go.mod, go.sum                    # Go module dependencies
│
├── proto/
│   └── prediction.proto                  # Authoritative Protocol Buffers v3 interface
│
├── experiment/                           # Benchmark automation & payload tooling
│   ├── k6/                               # Grafana k6 load test scripts & runner
│   │   ├── payloads/                     # Pre-compiled binary multipart and JSON payloads
│   │   ├── grpc_benchmark.js             # k6 gRPC load script
│   │   ├── rest_benchmark.js             # k6 REST load script
│   │   ├── run_k6_matrix.py              # 54-run testbed orchestrator & report generator
│   │   └── prepare_payloads.py           # Deterministic payload generator
│   ├── manifests/                        # Deterministic subset-sum image manifests
│   │   ├── small.csv                     # 8 images, 1,000,000 B
│   │   ├── medium.csv                    # 14 images, 2,000,000 B
│   │   ├── large.csv                     # 20 images, 3,000,000 B
│   │   └── inventory.csv                 # 5,587 valid dataset images
│   └── scripts/                          # Background monitoring scripts (TShark & Docker stats)
│
├── result_final/final_benchmark_54_runs/ # Authoritative final 54-run experiment results
│   ├── k6/
│   │   ├── raw/                          # 54 raw JSON execution results
│   │   ├── processed/                    # Aggregated CSV summaries & Markdown report
│   │   └── charts/                       # 8 comparative visualization charts
│   ├── network/                          # 54 PCAP capture files (3.62 GB) + 54 metadata JSONs
│   ├── resources/                        # 54 Docker stats CSVs + 54 metadata JSONs
│   ├── logs/                             # 54 execution isolation logs
│   ├── run_metadata.json                 # Execution parameters & environment metadata
│   ├── run_summary.json                  # Condition outcomes register
│   └── execution_order.json              # Interleaved counterbalanced schedule
│
├── Vehicles/                             # Original untouched vehicle dataset (7 categories)
├── docker-compose.yml                    # Microservice composition file
└── AGENTS.md, BLUEPRINT.md, ...          # Specification & governance documentation
```

---

## 4. Evidence Package Assembly Status

All necessary artifacts (excluding the 3.62 GB `.pcap` files and dataset raw images) were copied into `thesis_audit_package/`:
- **Raw Experiment Files**: 54 k6 raw JSON files (`VERIFIED`).
- **Processed Benchmark Reports**: 4 Markdown & CSV summary files (`VERIFIED`).
- **Benchmark Charts**: 8 PNG visualization charts (`VERIFIED`).
- **System Implementation Source Files**: 24 files across infrastructure, protocol, benchmark, gateway, and AI service (`VERIFIED`).
- **Experiment Documentation**: 6 specification files (`VERIFIED`).
- **Monitoring Traceability Artifacts**: 108 metadata JSON files + 2 monitoring scripts (`VERIFIED`).
- **File Integrity**: 100% of copied files verified against original sources using SHA-256 (`VERIFIED`).
