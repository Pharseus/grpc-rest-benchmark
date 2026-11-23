# BLUEPRINT.md — System Architecture & Experimental Blueprint

**Repository:** `Pharseus/grpc-rest-benchmark`  
**Branch:** `feat/experiment`  
**Thesis:** *Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice*

---

# 1. Research Purpose

This repository implements the empirical evaluation testbed for an undergraduate thesis:

**"Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice"**

The primary research objective is to empirically compare the performance of:

1. **REST API over HTTP/1.1** (using binary `multipart/form-data`)
2. **gRPC over HTTP/2** (using Protocol Buffers binary `bytes`)

when transmitting multi-image binary payloads between microservices in an AI-oriented microservice architecture.

The research focus is strictly **communication protocol performance**, end-to-end latency, throughput, resource utilization, and network framing overhead. Machine learning model architecture development, fine-tuning, and classification accuracy are kept strictly controlled and are outside the primary research scope.

---

# 2. Experimental Variables

## 2.1 Independent Variable
Communication protocol:
- **REST**: HTTP/1.1 binary transmission using `multipart/form-data`.
- **gRPC**: HTTP/2 binary transmission using Protocol Buffers (`bytes` payload fields).

## 2.2 Controlled Variables
The experimental testbed enforces strict equivalence across all non-protocol factors:
- Original dataset (`Vehicles/` across 7 vehicle categories).
- Selected image files, file ordering, SHA-256 hashes, and raw original byte counts per payload scenario.
- Gateway proxy responsibilities (streaming reverse proxy in Go without preprocessing, caching, or persistence).
- AI Service implementation and runtime environment.
- Pretrained model weights (`microsoft/resnet-50`, PyTorch CPU inference, sub-batch size 16).
- Image decoding (Pillow RGB decoding in memory) and preprocessing (Hugging Face `AutoImageProcessor`).
- **Standardized Shared Inference Execution**: Both protocol adapters submit work to the same in-memory FIFO `InferenceScheduler` (`queue.Queue`, capacity 100, 1 dedicated worker thread).
- Docker network environment (`ai-network` bridge) and host hardware execution.
- Load generator configurations (Grafana k6 with identical VU concurrency and iterations).

## 2.3 Dependent Variables
The final benchmark evaluates:
1. **Client-Observed Response Time / Latency**: Roundtrip duration (Mean, Median, Min, Max, P90, P95, P99) in milliseconds (ms).
2. **Throughput**: Successfully completed requests per second (req/s).
3. **Resource Utilization**: CPU utilization (%) and Memory usage (MiB) for Gateway and AI Service containers separately.
4. **Network Traffic & Framing Overhead**: Total transferred data (MB), captured network bytes, and packet frames via TShark.
5. **Server Timing Breakdowns**: Component and aggregate timings (`adapter_input_materialization_ms`, `queue_wait_ms`, `preprocessing_ms`, `inference_ms`, `total_ms`, `handler_processing_ms`, and `mean_outside_handler_residual_ms`).

---

# 3. High-Level Architecture

```text
Grafana k6 Load Generator (Native HTTP/1.1 & gRPC HTTP/2)
          │
          +------------------+
          │                  │
        REST                gRPC
      HTTP/1.1              HTTP/2
          │                  │
          ▼                  ▼
     REST Gateway       gRPC Gateway (Go)
          │                  │
       HTTP/1.1            HTTP/2
          │                  │
          ▼                  ▼
     REST Adapter       gRPC Adapter (FastAPI / gRPC Python)
          │                  │
          +--------+---------+
                   │
                   ▼
      Shared Inference Scheduler (FIFO Queue, 1 Worker)
                   │
                   ▼
        Shared Inference Service
                   │
                   ▼
         Image Preprocessing (Pillow + Hugging Face)
                   │
                   ▼
         Pretrained ResNet-50 (PyTorch)
                   │
                   ▼
               Prediction
```

---

# 4. REST Communication Path

- **Client to Gateway**: HTTP/1.1 `POST http://localhost:8000/predict` (`multipart/form-data`).
- **Gateway to AI Service**: HTTP/1.1 `POST http://ai-service:8001/predict` (`multipart/form-data`).
- **Gateway Behavior**: Pure streaming reverse proxy. Reads the incoming request body and pipes it directly to the upstream AI service without buffering to disk or modifying bytes.
- **AI Service Handling**: FastAPI route `predict_rest` reads incoming `UploadFile` streams into memory, constructs `List[Tuple[str, bytes]]`, and submits the task non-blockingly to `InferenceScheduler`.
- **Response**: JSON payload containing `predictions`, `images_received`, `bytes_received`, and `timing`.

---

# 5. gRPC Communication Path

- **Client to Gateway**: HTTP/2 `prediction.PredictionService/Predict` @ `localhost:50050`.
- **Gateway to AI Service**: HTTP/2 `prediction.PredictionService/Predict` @ `ai-service:50051`.
- **Gateway Behavior**: Go gRPC server unmarshals the incoming `PredictionRequest` and forwards it directly to the downstream AI Service using a persistent client connection.
- **AI Service Handling**: Python `PredictionServicer.Predict` unmarshals `request.images` into `List[Tuple[str, bytes]]` and submits the task to the same `InferenceScheduler`.
- **Response**: Protobuf `PredictionResponse` containing `predictions`, `images_received`, `bytes_received`, and `timing`.

---

# 6. Technology Stack

- **Communication Gateway**: Go 1.24+ (`net/http` standard library for REST, `google.golang.org/grpc` for gRPC).
- **AI Inference Service**: Python 3.11+ (FastAPI + Uvicorn for REST, `grpcio` for gRPC, PyTorch 2.1+, Hugging Face Transformers).
- **Pretrained AI Model**: `microsoft/resnet-50` (50-layer Residual Network for ImageNet classification).
- **Load Generation**: Grafana k6 (Go-based high-concurrency runner with native `k6/http` and `k6/net/grpc`).
- **Monitoring & Capture**: `docker stats` via `monitor_resources.py` and TShark packet capture via `capture_network.py`.
- **Orchestration**: Docker Compose v2 (`ai-network` bridge).

---

# 7. AI Model Design

- **Model**: `microsoft/resnet-50` downloaded from Hugging Face Hub and cached in Docker volume `model-cache`.
- **Inference Hardware**: CPU inference using PyTorch (`device="cpu"`).
- **Execution Mode**: Evaluation mode (`model.eval()`, `torch.no_grad()`).
- **Batch Processing**: Configured sub-batch size `AI_BATCH_SIZE = 16`. Payloads exceeding 16 images (such as Large with 20 images) are automatically partitioned into sub-batches of 16 and 4.
- **Deterministic Predictions**: Given the same input images, the model produces identical class IDs and prediction labels for both REST and gRPC.

---

# 8. AI Service Design

The Python AI Service (`ai-service/app/`) runs two server entrypoints concurrently:
1. **FastAPI Web Server** on port `8001` (handled by Uvicorn).
2. **gRPC Server** on port `50051` (handled by `grpcio.server` ThreadPoolExecutor with 50 worker threads).

Both adapters are decoupled from inference logic and converge onto the shared inference execution subsystem.

---

# 9. Shared Inference Design

To ensure experimental fairness and eliminate concurrency artifacts between FastAPI's asyncio loop and gRPC's thread pool:
1. **Single FIFO Queue**: `queue.Queue(maxsize=100)`.
2. **Dedicated Worker Thread**: Exactly `1` worker thread (`InferenceWorker-1`) executing inference sequentially.
3. **Task Wrapper**: Each request is encapsulated as an `InferenceTask` with enqueue timestamp `t_enqueued` and `concurrent.futures.Future()`.
4. **Queue Admission Policy**: If queue capacity is exceeded, `QueueFullError` is raised.
   - REST maps `QueueFullError` to `HTTP 503 Service Unavailable`.
   - gRPC maps `QueueFullError` to `grpc.StatusCode.RESOURCE_EXHAUSTED`.
5. **Queue Wait Timing**: The worker measures exact time spent in queue ($t_{\text{worker\_start}} - t_{\text{enqueued}}$) and records it as `queue_wait_ms`.

---

# 10. AI Model Lifecycle

1. **Initialization**: `ModelManager` singleton downloads/loads weights during service startup.
2. **Warm-Up Execution**: A synthetic inference pass runs during startup before marking `ready = True`.
3. **Readiness Probe**: Endpoint `http://localhost:8001/ready` returns HTTP 200 only when model weights are in memory and scheduler is running.
4. **Graceful Shutdown**: Scheduler worker is stopped cleanly on container SIGTERM.

---

# 11. Model Warm-Up & Strict Readiness Gate

1. **Startup Warm-Up**: AI service container executes an internal dummy forward pass to warm up PyTorch CPU kernels before declaring readiness.
2. **Pre-Run Readiness Check**: Prior to each benchmark condition, orchestrator polls `http://localhost:8000/ready` and `localhost:50050` TCP socket.
3. **Strict Warm-Up Validation Gate**:
   - Executes 1 isolated warm-up request (`VUS=1, ITERATIONS=1`) using k6 before each condition.
   - Verifies process returncode `0`, HTTP 200 / gRPC OK, and `successful_requests >= 1`.
   - If warm-up fails, the condition is marked `FAILED` and its measured benchmark execution is blocked.
   - Warm-up results are written to `warmup_summary.json` and are strictly excluded from measured statistics.

---

# 12. Multiple Image Processing

Payloads consist of multiple independent image files.
- Each image is decoded in memory using Pillow `Image.open(io.BytesIO(content)).convert("RGB")`.
- Images are batched into tensors via Hugging Face `AutoImageProcessor`.
- Output predictions contain top-1 classification per image.

---

# 13. Logical AI Response

Both protocols return structurally equivalent logical payloads:
- `images_received` (integer count).
- `bytes_received` (integer sum of original image bytes).
- `predictions` (array of `index`, `class_id`, `label`).
- `timing` (`DiagnosticTiming` breakdown).

---

# 14. Protocol Buffer Design

Defined in `proto/prediction.proto`:
```protobuf
syntax = "proto3";

package prediction;

option go_package = "gateway/proto/prediction";

message ImagePayload {
    string filename = 1;
    bytes content = 2;
}

message PredictionRequest {
    repeated ImagePayload images = 1;
}

message Prediction {
    int32 index = 1;
    int32 class_id = 2;
    string label = 3;
}

message DiagnosticTiming {
    double preprocessing_ms = 1;
    double inference_ms = 2;
    double total_ms = 3;
    double adapter_input_materialization_ms = 4;
    double queue_wait_ms = 5;
    double handler_processing_ms = 6;
}

message PredictionResponse {
    repeated Prediction predictions = 1;
    int32 images_received = 2;
    int64 bytes_received = 3;
    DiagnosticTiming timing = 4;
}

service PredictionService {
    rpc Predict (PredictionRequest) returns (PredictionResponse);
}
```

---

# 15. Gateway Design

Implemented in Go 1.24 (`gateway/`):
- **REST Gateway (`:8000`)**: Implemented via `net/http`. Streams incoming multipart requests directly to `http://ai-service:8001/predict` and streams responses back to clients.
- **gRPC Gateway (`:50050`)**: Implemented via `google.golang.org/grpc`. Receives `PredictionRequest` and forwards it directly to `ai-service:50051`.
- **Max Message Size**: Configured to `100 MB` (`MaxRecvMsgSize` / `MaxSendMsgSize`) to support multi-megabyte payloads.
- **Zero Processing Guarantee**: The Gateway never deserializes image contents, alters bytes, or writes files to disk.

---

# 16. Dataset

- Source directory: `Vehicles/`
- 7 Vehicle Categories: `Auto Rickshaws`, `Bikes`, `Cars`, `Motorcycles`, `Planes`, `Ships`, `Trains`.
- Original images must never be modified, resized, cropped, or recompressed.

---

# 17. Dataset Inventory

- Generated by: `experiment/scripts/generate_inventory.py`.
- Inventory file: `experiment/manifests/inventory.csv`.
- Total valid images: 5,587.

---

# 18. Experimental Payloads

Payload tiers are defined using decimal MB ($1\text{ MB} = 1,000,000\text{ bytes}$):
- **Small**: Target $1,000,000\text{ bytes}$ ($1.00\text{ MB}$).
- **Medium**: Target $2,000,000\text{ bytes}$ ($2.00\text{ MB}$).
- **Large**: Target $3,000,000\text{ bytes}$ ($3.00\text{ MB}$).
- **Tolerance**: Initial acceptable range $\pm 1\%$ of target size ($990,000\text{--}1,010,000$ B; $1,980,000\text{--}2,020,000$ B; $2,970,000\text{--}3,030,000$ B).
- **Optimization Goal**: Minimize absolute byte difference $| \text{total\_bytes} - \text{target\_bytes} |$.

---

# 19. Deterministic Manifests

Manifests are generated by `experiment/scripts/generate_manifests.py` using Meet-in-the-Middle subset-sum optimization (`SEED = 42`):

| Manifest | Target Bytes | Actual Bytes | Abs Diff | Deviation | Images | Categories Covered | Selection Seed |
|---|---:|---:|---:|---:|---:|---:|---:|
| `small.csv` | 1,000,000 B | 1,000,000 B | 0 B | 0.000000% | 8 | 7 / 7 (All) | `1000042` |
| `medium.csv` | 2,000,000 B | 2,000,000 B | 0 B | 0.000000% | 14 | 7 / 7 (All) | `2000042` |
| `large.csv` | 3,000,000 B | 3,000,000 B | 0 B | 0.000000% | 20 | 7 / 7 (All) | `3000042` |

Audit metadata and SHA-256 hashes are recorded in `experiment/manifests/manifest_selection_metadata.json`.

---

# 20. Project Structure

```text
.
├── AGENTS.md
├── BLUEPRINT.md
├── README.md
├── EXPERIMENT_SPECIFICATION.md
├── docker-compose.yml
├── run_experiment.py
│
├── Vehicles/                   # 5,587 vehicle images across 7 categories
├── gateway/                    # Go 1.24 Communication Gateway (:8000, :50050)
├── ai-service/                 # Python 3.11 AI Inference Service (:8001, :50051)
├── proto/                      # prediction.proto
│
├── experiment/
│   ├── manifests/              # inventory.csv, small.csv, medium.csv, large.csv
│   ├── k6/                     # rest_benchmark.js, grpc_benchmark.js, run_k6_matrix.py
│   └── scripts/                # generate_manifests.py, monitor_resources.py, capture_network.py
│
├── results/                    # Run outputs (runs/<run_id>/) and historical archives
└── tests/                      # Verification and regression test suite
```

---

# 21. Configuration

Environment configuration is managed via `.env` / `.env.example`:
- `GATEWAY_REST_PORT=8000`
- `GATEWAY_GRPC_PORT=50050`
- `AI_REST_PORT=8001`
- `AI_GRPC_PORT=50051`
- `AI_MODEL=microsoft/resnet-50`
- `AI_BATCH_SIZE=16`
- `AI_INFERENCE_WORKERS=1`
- `AI_QUEUE_CAPACITY=100`

---

# 22. Docker Architecture

Containers run inside `ai-network` bridge:
- `gateway`: Exposes `:8000` (REST) and `:50050` (gRPC) to host.
- `ai-service`: Exposes `:8001` (REST) and `:50051` (gRPC) to host for testing.
- Named volume `ai_model_cache` persists Hugging Face weights.

---

# 23. Health and Readiness

- REST Gateway Health: `GET http://localhost:8000/health` (returns HTTP 200).
- REST Gateway Readiness: `GET http://localhost:8000/ready` (queries downstream `ai-service:8001/ready`).
- gRPC Port Readiness: TCP connection to `localhost:50050`.

---

# 24. Diagnostic Timing

Timing boundaries are strictly separated into Component Metrics and Composite Envelopes:

```text
========================================================================================
CLIENT (k6): http_req_duration / grpc_req_duration (End-to-End Latency)
========================================================================================
  |
  +-- [Estimated Outside-Handler Residual: mean_outside_handler_residual_ms]
  |   (Network transit, OS socket buffers, Gateway proxy latency, ASGI / Cython wire framing)
  |
  +-- [Server Handler Processing: handler_processing_ms] (Aggregate Metric)
        |
        +-- [Adapter Input Materialization: adapter_input_materialization_ms] (Component Metric)
        |   (REST: reading UploadFile stream into memory; gRPC: unpacking proto images)
        |
        +-- [Shared Scheduler Total: total_ms] (Aggregate Metric)
              |
              +-- [Queue Wait Time: queue_wait_ms] (Component Metric)
              |   (Time waiting in shared FIFO queue before worker begins processing)
              |
              +-- [Preprocessing Time: preprocessing_ms] (Component Metric)
              |   (Pillow RGB decoding + Hugging Face image processor + device transfer)
              |
              +-- [Inference Time: inference_ms] (Component Metric)
              |   (PyTorch model forward pass + argmax logits label mapping)
              |
              +-- [Internal scheduler glue overhead]
```

---

# 25. Results Organization

- Historical results remain protected in `results/k6/`, `results/resources/`, `results/network/`, and `results/runs/final_experiment_18cond/`.
- Every new execution writes exclusively to an isolated directory `results/runs/<run_id>/`:
  - `k6/raw/<exec_id>.json`
  - `resources/<exec_id>_resources.csv`
  - `network/<exec_id>_network.pcap` and `<exec_id>_network_summary.csv`
  - `logs/<exec_id>/k6.log`, `resource_monitor.log`, `tshark.log`
  - `k6/processed/k6_raw_executions_summary.csv`
  - `k6/processed/k6_condition_aggregated_summary.csv`
  - `k6/processed/k6_final_benchmark_report.md`

---

# 26. Experimental Matrix & Execution

- **Protocols (2)**: `rest`, `grpc`
- **Payload Sizes (3)**: `small` (1,000,000 B), `medium` (2,000,000 B), `large` (3,000,000 B)
- **Concurrency Levels (3)**: `5`, `10`, `20` Virtual Users (VUs)
- **Independent Repetitions (3)**: `rep1`, `rep2`, `rep3`
- **Total Executions**: $2 \times 3 \times 3 \times 3 = 54$ independent benchmark runs.
- **Execution Order**: Reproducible counterbalanced interleaving (`--execution-order interleaved --order-seed 42`), alternating REST and gRPC order across repetitions to eliminate time-drift bias.
- **Workload Type**: Constant work per user load testing (`per-vu-iterations`: 10 iterations per VU -> 50, 100, 200 requests for VU 5, 10, 20).

---

# 27. Metrics & Measurement Integrity

1. **Docker Container Monitoring (`monitor_resources.py`)**:
   - Queries `docker stats --no-stream` with container ID and name tracking.
   - Rejects host `psutil` fallback; marks `UNAVAILABLE` if container stats fail.
   - Synchronizes startup via `--ready-file` before k6 starts.
2. **Network Packet Capture (`capture_network.py`)**:
   - Attaches TShark to Docker bridge with BPF port filters (`tcp port 8000 or tcp port 8001` for REST; `tcp port 50050 or tcp port 50051` for gRPC).
   - Signals `--ready-file` only after PCAP header initialization.
   - Process-specific termination targeting only its own PCAP output.
   - Parses captures via `tshark -r <pcap> -q -z io,stat,0`; marks `INVALID_EMPTY` or `PARSE_ERROR` on failure without masking zero.
3. **Two-Tier Aggregation**:
   - Raw executions table retains all 54 observations.
   - Aggregated table computes Mean, SD, Min, Median, and Max across valid repetitions per condition, excluding failed runs.

---

# 28. Functional Validation Requirements

Before starting benchmarks:
1. `test_payload_selection.py`: Validates manifest images, hashes, and REST/gRPC payload equivalence.
2. `test_timing_integrity.py`: Validates scheduler FIFO ordering, worker concurrency, and timing boundaries.
3. `test_run_isolation.py`: Validates output directory isolation, schedule generation, warm-up blocking, and aggregation.
4. `test_adapters_smoke.py`: Verifies REST and gRPC end-to-end functionality and overload error mapping.
5. Go tests (`gateway/proto/prediction/prediction_test.go`).

---

# 29. Documentation Requirements

All documentation must stay synchronized with code:
- `README.md`: General user reference and quickstart.
- `BLUEPRINT.md`: Comprehensive 30-section experimental architecture blueprint.
- `AGENTS.md`: Mandatory research fairness rulebook and agent operational constraints.
- `EXPERIMENT_SPECIFICATION.md`: Research experimental specification.
- `PANDUAN_BIMBINGAN_DAN_EKSEKUSI_COLAB.md`: Thesis supervision and defense guide.

---

# 30. Research Principles

1. **Equivalence Principle**: Keep the environment, dataset, images, model weights, and inference logic identical while changing only the communication protocol stack.
2. **No Data Fabrication**: Never substitute 0.0 or synthetic values for missing metrics.
3. **Preserve Original Datasets**: Never modify or re-encode images in `Vehicles/`.
4. **Preserve Historical Results**: Never overwrite historical benchmark directories.
5. **Separation of Measurements**: Distinguish original image bytes, application framing, network packet volume, and outside-handler residual latency.
