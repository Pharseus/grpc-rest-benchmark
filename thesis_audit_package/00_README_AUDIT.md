# Academic Thesis Technical Audit Package

**Thesis Title:** *Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice*  
**Repository:** `Pharseus/grpc-rest-benchmark`  
**Target Branch:** `feat/experiment`  
**Current Commit:** `0f4ed0b3df6de307df2c9cb41f14fe037584e8f0`  
**Audit Timestamp:** 2026-11-16  
**Auditor Role:** Senior Software Engineer, Research Assistant & Technical Auditor  

---

## 1. Purpose of This Evidence Package

This audit package provides an independent, immutable, and traceable evidence repository to validate the experimental methodology, system architecture, source implementation, experimental environment, and benchmark results supporting the undergraduate thesis.

All findings and artifacts are classified under strict academic audit standards:
- **`VERIFIED`**: Directly confirmed by inspected source code, configuration, logs, or empirical artifacts.
- **`SPECIFIED`**: Formulated in specifications or documentation but not independently confirmed by execution artifacts.
- **`PENDING VERIFICATION`**: Evidence exists but requires manual hardware/host verification.
- **`NOT AVAILABLE`**: Evidence does not exist or was excluded/inaccessible.

---

## 2. Directory Layout

```text
thesis_audit_package/
│
├── 00_README_AUDIT.md                                    # This audit root orientation document
├── SHA256SUMS.txt                                        # Cryptographic checksums of all package artifacts
│
├── 01_experiment_results/                                # Authoritative execution outputs
│   ├── run_metadata.json                                 # Run orchestration configuration & environment
│   ├── run_summary.json                                  # Condition-level execution outcome register
│   ├── execution_order.json                              # Interleaved counterbalanced condition schedule
│   ├── processed/
│   │   ├── k6_final_benchmark_report.md                  # Comprehensive empirical Markdown report
│   │   ├── k6_condition_aggregated_summary.csv           # 18-condition aggregated statistical summary
│   │   ├── k6_raw_executions_summary.csv                 # 54-run individual execution metrics
│   │   └── k6_benchmark_matrix_summary.csv               # Condition matrix index
│   ├── raw/                                              # All 54 original k6 run output JSON files
│   │   ├── grpc_small_vu5_rep1.json ...
│   │   └── rest_large_vu20_rep3.json
│   └── charts/                                           # 8 official comparative visualization charts
│       ├── k6_response_time_comparison.png
│       ├── k6_throughput_comparison.png
│       ├── k6_time_breakdown_comparison.png
│       ├── k6_separated_cpu_comparison.png
│       ├── k6_separated_memory_comparison.png
│       ├── k6_network_capture_traffic_comparison.png
│       ├── k6_client_data_sent_comparison.png
│       └── network_capture_traffic_comparison.png
│
├── 02_implementation/                                    # Exact source code executed during benchmarks
│   ├── infrastructure/
│   │   ├── docker-compose.yml                            # Microservice container topology definition
│   │   ├── gateway.Dockerfile                            # Go Gateway build & runtime container spec
│   │   └── ai-service.Dockerfile                         # Python AI Service build & runtime container spec
│   ├── protocol/
│   │   └── prediction.proto                              # Protocol Buffers v3 interface definition
│   ├── benchmark/
│   │   ├── run_k6_matrix.py                              # Benchmark testbed orchestrator & parser
│   │   ├── rest_benchmark.js                             # k6 REST HTTP/1.1 load scenario script
│   │   ├── grpc_benchmark.js                             # k6 gRPC HTTP/2 load scenario script
│   │   ├── formdata.js                                   # Multipart/form-data generator helper
│   │   ├── prepare_payloads.py                           # Deterministic payload pre-compiler
│   │   ├── small.csv, medium.csv, large.csv              # Subset-sum deterministic image manifests
│   │   ├── manifest_selection_metadata.json              # Exact byte matching verification report
│   │   └── payload_verification_report.json              # SHA-256 byte-for-byte parity certificate
│   ├── gateway/
│   │   ├── main.go                                       # Gateway entrypoint & concurrency lifecycle
│   │   ├── server_rest.go                                # REST reverse-proxy streaming HTTP/1.1 server
│   │   ├── server_grpc.go                                # gRPC passthrough HTTP/2 server
│   │   ├── ai_rest.go                                    # HTTP/1.1 upstream client to AI Service
│   │   ├── ai_grpc.go                                    # HTTP/2 upstream client to AI Service
│   │   ├── config.go                                     # Gateway environment configuration
│   │   ├── go.mod                                        # Go module dependencies
│   │   └── go.sum                                        # Go cryptographic dependency lockfile
│   └── ai_service/
│       ├── main.py                                       # AI Service FastAPI & gRPC co-hosting entrypoint
│       ├── routes.py                                     # FastAPI REST multipart route adapter
│       ├── servicer.py                                   # grpcio Servicer adapter implementation
│       ├── scheduler.py                                  # Shared FIFO queue & worker thread scheduler
│       ├── service.py                                    # Shared inference execution & preprocessing
│       ├── model.py                                      # ResNet-50 ModelManager & deterministic warm-up
│       ├── settings.py                                   # Service configuration & default constants
│       └── requirements.txt                              # Python pip dependencies
│
├── 03_experiment_documentation/                          # Authoritative project specifications
│   ├── README.md                                         # Main repository documentation
│   ├── AGENTS.md                                         # Experimental fairness rules & invariants
│   ├── BLUEPRINT.md                                      # Detailed architectural blueprint
│   ├── EXPERIMENT_SPECIFICATION.md                       # Experiment design specifications v2.0
│   ├── experiment_README.md                              # Experiment automation guide
│   └── k6_README.md                                      # k6 load testing execution guide
│
├── 04_environment_monitoring/                            # Monitoring infrastructure & run metadata
│   ├── environment_report.md                             # Comprehensive environmental audit summary
│   ├── docker_stats/
│   │   ├── monitor_resources.py                          # Docker stats resource sampler script
│   │   └── [54 execution *_resources_meta.json files]     # Per-run resource monitoring metadata
│   └── network_capture_configuration/
│       ├── capture_network.py                            # TShark packet capture orchestrator script
│       └── [54 execution *_network_meta.json files]       # Per-run TShark bridge capture metadata
│
└── 05_audit_reports/                                     # Formal technical audit reports
    ├── repository_inventory.md                           # Inventory, file verification & commit status
    ├── experiment_integrity_audit.md                     # Matrix validation, run counts & discrepancies
    ├── architecture_audit.md                             # End-to-end request flow & protocol comparison
    ├── timing_metrics_audit.md                           # Diagnostic timings, inequalities & residuals
    ├── environment_audit.md                              # Host/container environment & monitoring setup
    ├── discrepancies_and_missing_evidence.md             # Formal discrepancy matrix & required follow-ups
    └── k6_threshold_audit.md                             # Grafana k6 threshold validation & schema interpretation
```

---

## 3. Executive Audit Summary

1. **Experimental Completion**: All 54 planned runs (18 conditions × 3 independent repetitions) are present with valid k6 raw JSON outputs, resource monitoring logs, and wire capture metadata.
2. **Success Rate**: 1,890 of 1,890 total issued requests across the 54 executions were completed with 100% success rate (0 HTTP/gRPC errors).
3. **Core Architectural Parity**: Both protocols were validated to share the identical in-memory FIFO `InferenceScheduler` (capacity 100, 1 worker thread) executing on the identical CPU PyTorch ResNet-50 pipeline.
4. **Primary Discrepancies**:
   - `SSOT.txt` v1.1 is `NOT AVAILABLE` in the repository or commit history.
   - Workload iterations per VU was configured to **3** (1,890 total requests), whereas `EXPERIMENT_SPECIFICATION.md` v2.0 text overview had specified **10** (6,300 total requests).
   - `run_summary.json` displays 36 runs as `SKIPPED` because the final execution run used `--resume true` on pre-completed batches; all 54 executions were verified present and passed.
   - Large `.pcap` files (3.62 GB total) are stored locally in `result_final/final_benchmark_54_runs/network/` but excluded from Git and ZIP archives due to size constraints.
