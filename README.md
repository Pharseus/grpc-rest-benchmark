# Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice

This repository contains the empirical evaluation testbed for benchmarking **REST (HTTP/1.1)** against **gRPC (HTTP/2 + Protocol Buffers)** in an AI-oriented microservices architecture transmitting image payloads.

> **Methodological Framing**:
> The experiment compares REST and gRPC communication performance under a **standardized application-level inference execution mechanism**. Protocol-specific communication, serialization, and runtime behavior remain different and are evaluated as part of the tested implementations. This design does not claim to produce a measurement of pure wire protocol overhead, but rather evaluates each protocol's end-to-end performance stack within a realistic microservice architecture.

---

## 1. Research Purpose & Variables

The primary research objective is to empirically evaluate communication protocol performance when exchanging binary image payloads between a communication Gateway and an AI inference service.

- **Independent Variable**: Communication protocol
  - **REST**: HTTP/1.1 with binary multipart/form-data payload.
  - **gRPC**: HTTP/2 with Protocol Buffers (`bytes` payload fields).
- **Controlled Variables**:
  - Exact image dataset and binary payloads (`small`: 8 images / 1,000,000 B; `medium`: 14 images / 2,000,000 B; `large`: 20 images / 3,000,000 B across all 7 vehicle categories).
  - Pretrained model instance (`microsoft/resnet-50`, CPU, batch size 16).
  - Image decoding (Pillow) and preprocessing (Hugging Face `AutoImageProcessor`).
  - **Standardized Shared Inference Execution**: Both protocol adapters submit work to the same in-memory FIFO scheduler, with identical queue capacity, worker configuration, admission/overload policies, and timing boundaries.
  - Gateway proxy architecture, network configuration, and Docker container limits.

---

## 2. High-Level Architecture

```text
Load Generator (Grafana k6)
          |
          +------------------+
          |                  |
        REST                gRPC
      HTTP/1.1              HTTP/2
          |                  |
          v                  v
     REST Gateway       gRPC Gateway (Go)
          |                  |
       HTTP/1.1            HTTP/2
          |                  |
          v                  v
     REST Adapter       gRPC Adapter (FastAPI / gRPC Python)
          |                  |
          +--------+---------+
                   |
                   v
      Shared Inference Scheduler (FIFO Queue, 1 Worker)
                   |
                   v
        Shared Inference Service
                   |
                   v
         Image Preprocessing (Pillow + Hugging Face)
                   |
                   v
         Pretrained ResNet-50 (PyTorch)
                   |
                   v
               Prediction
```

---

## 3. Technology Stack & Execution Architecture

- **Gateway Service**: Go 1.24+ (Standard library `net/http` for HTTP/1.1 + `google.golang.org/grpc` for HTTP/2).
- **AI Service**: Python 3.11+ (FastAPI + Uvicorn + `grpcio` + PyTorch + Hugging Face Transformers).
- **Inference Execution**: `InferenceScheduler` managing a shared FIFO queue (`queue.Queue`) and dedicated worker thread pool (`threading.Thread`).
- **AI Workload**: `microsoft/resnet-50` (pretrained ImageNet classifier).
- **Load Testing**: Grafana k6 with native `k6/http` and `k6/net/grpc`.
- **System Monitoring**: `docker stats` via `monitor_resources.py` and TShark packet capture via `capture_network.py`.
- **Protobuf**: Protocol Buffers v3 (`proto/prediction.proto`).
- **Orchestration**: Docker & Docker Compose (`ai-network` bridge).

---

## 4. Directory Structure

```text
.
├── README.md                   # Authoritative repository guide and architecture
├── TASKS/                      # Task specifications and audit tracking
├── .env.example                # Sample environment variables
├── .env                        # Local active environment variables
├── docker-compose.yml          # Container orchestration (ai-service & gateway)
│
├── Vehicles/                   # Vehicle image dataset
│
├── gateway/                    # Go Communication Gateway
│   ├── cmd/main.go             # Server entrypoint (REST:8000, gRPC:50050)
│   ├── internal/
│   │   ├── client/             # Upstream AI clients (REST & gRPC)
│   │   ├── config/             # Environment configuration
│   │   ├── grpc/               # gRPC forwarding server
│   │   └── rest/               # REST multipart forwarding handler
│   ├── proto/prediction/       # Generated Go Protobuf stubs
│   └── Dockerfile
│
├── ai-service/                 # Python AI Inference Service
│   ├── app/
│   │   ├── main.py             # Uvicorn + gRPC server runner + scheduler lifecycle
│   │   ├── config/             # Pydantic settings
│   │   ├── inference/
│   │   │   ├── model.py        # ResNet-50 model manager (singleton)
│   │   │   ├── scheduler.py    # Shared FIFO InferenceScheduler
│   │   │   └── service.py      # Shared inference preprocessing & model execution
│   │   ├── rest/               # REST route (/predict, /health, /ready)
│   │   └── grpc/               # gRPC PredictionServiceServicer
│   ├── proto/                  # Generated Python Protobuf stubs
│   └── Dockerfile
│
├── proto/
│   └── prediction.proto        # Protocol Buffers schema definition
│
├── experiment/                 # Manifests and load testing tools
│   ├── manifests/              # inventory.csv, small.csv, medium.csv, large.csv
│   ├── k6/                     # Grafana k6 benchmark suite
│   │   ├── rest_benchmark.js   # k6 script for REST HTTP/1.1
│   │   ├── grpc_benchmark.js   # k6 script for gRPC HTTP/2
│   │   ├── prepare_payloads.py # Pre-builds k6 JSON and multipart binary payloads
│   │   ├── run_k6_matrix.py    # Full 18-condition matrix orchestrator
│   │   └── payloads/           # Pre-built payload artifacts
│   └── scripts/
│       ├── generate_inventory.py   # Dataset scanner
│       ├── generate_manifests.py   # Deterministic manifest generator
│       ├── capture_network.py      # TShark network packet monitor
│       └── monitor_resources.py    # Container CPU & RAM monitor
│
├── results/                    # Benchmark measurement artifacts
│   ├── k6/raw/                 # Raw k6 JSON export files per condition
│   ├── k6/processed/           # Summary CSV and benchmark markdown report
│   ├── k6/charts/              # Visual comparative PNG charts
│   ├── network/                # PCAP packet captures and summary CSVs
│   └── resources/              # Docker resource utilization time-series CSVs
│
└── tests/
    ├── test_payload_selection.py # Payload optimization, SHA-256 & REST/gRPC parity unit tests
    ├── test_run_isolation.py     # Repetitions, schedule, warm-up & artifact validation unit tests
    ├── test_timing_integrity.py  # Automated scheduler, queue wait & boundary unit test
    └── test_adapters_smoke.py    # Cross-adapter smoke test & overload error mapping test
```

> **Documentation Synchronization**: Governance and architecture specifications are maintained in `AGENTS.md`, `BLUEPRINT.md`, `EXPERIMENT_SPECIFICATION.md`, and `TASKS/FINAL_EXPERIMENT_AUDIT.md`.

---

## 5. Standardized Inference Execution Architecture

To eliminate confounding variables resulting from disparate server-side concurrency models, both REST and gRPC adapters submit inference tasks to a single, shared in-memory scheduler:

1. **Shared FIFO Queue**: Tasks are enqueued in a thread-safe `queue.Queue(maxsize=settings.AI_QUEUE_CAPACITY)`. The default capacity is set to `100`, providing ample headroom for the maximum benchmark concurrency (VU 20).
2. **Fixed Worker Count**: The scheduler uses a fixed pool of `settings.AI_INFERENCE_WORKERS = 1` worker thread by default, matching the baseline serialized execution model without bias.
3. **Queue Admission & Overload Policy**:
   - Both adapters invoke `inference_scheduler.submit(items)`.
   - If the queue is at capacity, `QueueFullError` is raised.
   - **REST** maps `QueueFullError` to `HTTP 503 Service Unavailable`.
   - **gRPC** maps `QueueFullError` to `grpc.StatusCode.RESOURCE_EXHAUSTED`.
4. **Symmetrical Non-Blocking Asynchronous Handlers**:
   - In **REST**, `predict_rest` awaits the scheduler task future non-blockingly via `await asyncio.wrap_future(future)`. This keeps the FastAPI/Uvicorn event loop completely unblocked, allowing concurrent incoming REST requests to materialize their input and queue in the shared FIFO queue alongside gRPC requests.
   - In **gRPC**, `Predict` awaits `future.result()` in its worker thread. The gRPC server is configured with `settings.AI_GRPC_MAX_WORKERS = 50` (well above VU 20), guaranteeing that gRPC handler threads never become an upstream bottleneck before requests reach the shared scheduler.
5. **Shared Model Instance**: Both protocols execute on the exact same `ModelManager` singleton and PyTorch ResNet-50 weights in CPU memory.

---

## 6. Server Timing & Metric Definitions

Timing measurements distinguish strictly between **Component Metrics** (mutually disjoint, non-overlapping phases) and **Aggregate Metrics** (composite envelopes encompassing multiple phases):

```text
========================================================================================
CLIENT (k6): http_req_duration / grpc_req_duration (End-to-End Latency)
========================================================================================
  |
  +-- [Estimated Response-Time Residual (Outside Handler)]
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

### Component Metrics (Mutually Disjoint)
1. **`adapter_input_materialization_ms`**: Time spent converting protocol-specific input into the common internal Python structure `List[Tuple[str, bytes]]`.
   - *REST*: Reading file bytes from FastAPI `UploadFile`.
   - *gRPC*: Iterating through Protobuf `PredictionRequest.images` objects.
   - *Boundary*: Starts at input extraction entry, ends when the in-memory tuple list is constructed. Excludes framework wire deserialization.
2. **`queue_wait_ms`**: Duration from task admission into the shared FIFO queue until an inference worker begins processing it (`t_worker_start - t_enqueued`). Measured exclusively by the scheduler.
3. **`preprocessing_ms`**: In-memory Pillow image decoding to RGB, Hugging Face `AutoImageProcessor` normalization, tensor generation, and device transfer.
4. **`inference_ms`**: Model forward pass under `torch.no_grad()` and prediction label extraction.

### Aggregate Metrics (Composite Envelopes)
5. **`total_ms`**: Aggregate lifetime inside the shared scheduler ($t_{\text{queue}} + t_{\text{prep}} + t_{\text{inf}} + \text{glue}$). Measured from task enqueue timestamp until inference result is ready.
6. **`handler_processing_ms`**: Total duration of the application handler ($t_{\text{mat}} + \text{total\_ms} + \text{response packaging}$).

### Outside Handler Scope (Residual Overhead)
- **Framework Wire Serialization / Deserialization**: Low-level ASGI/Starlette parsing for REST, gRPC C-core Protobuf packing/unpacking for gRPC.
- **Socket I/O & Network Transit**: OS socket buffers, Docker bridge network latency, TCP transmission time.
- **Gateway Reverse Proxy Overhead**: Go Gateway connection pooling, forwarding, and reverse proxying.
- **`mean_estimated_outside_handler_residual_ms` (Estimated Outside-Handler Residual)**: Calculated as $\text{k6\_duration} - \text{handler\_processing\_ms}$ (with backward-compatible aliases `mean_outside_handler_residual_ms` and `mean_network_transit_ms`). It represents an upper-bound residual encompassing all elements outside `handler_processing_ms`, not pure physical wire propagation time. Negative residuals are preserved as anomalies without clamping.

---

## 7. Experimental Configuration (18 Conditions × 3 Repetitions = 54 Executions)

| Payload | Manifest | Image Count | Target Bytes | Selected Bytes | Abs Diff | Deviation | Selection Method |
|---|---|---:|---:|---:|---:|---:|---|
| **Small** | `small.csv` | 8 | 1,000,000 B | 1,000,000 B | 0 B | 0.000000% | Meet-in-the-Middle subset-sum across all 7 categories (seed=1000042) |
| **Medium** | `medium.csv` | 14 | 2,000,000 B | 2,000,000 B | 0 B | 0.000000% | Meet-in-the-Middle subset-sum across all 7 categories (seed=2000042) |
| **Large** | `large.csv` | 20 | 3,000,000 B | 3,000,000 B | 0 B | 0.000000% | Meet-in-the-Middle subset-sum across all 7 categories (seed=3000042) |

- **Protocols**: REST (`HTTP/1.1 multipart/form-data`), gRPC (`HTTP/2 Protocol Buffers bytes`)
- **Concurrencies**: 5, 10, 20 Virtual Users (VUs)
- **Independent Repetitions**: 3 (`--repetitions 3`) -> `2 × 3 × 3 × 3 = 54` independent benchmark executions (`{proto}_{payload}_vu{conc}_rep{rep}`)
- **Execution Order**: Reproducible counterbalanced interleaving (`--execution-order interleaved --order-seed 42`) alternating REST and gRPC pairs across repetitions
- **Workload Model**: Constant work per user using `per-vu-iterations` executor with exactly 10 iterations per VU (`--iterations-per-vu 10`). Each VU sequentially executes 10 iterations with 1 request per iteration. Total requests scale proportionally with concurrency:
  - 5 VUs: 50 requests
  - 10 VUs: 100 requests
  - 20 VUs: 200 requests
- **Cooldown**: 30-second stabilization pause between executions, followed by active readiness verification (`/ready`)
- **Warm-Up**: 1 strictly validated request per execution prior to starting resource/network monitors (marks execution `FAILED` and halts measurement if warm-up fails)
- **Resource Monitoring & Sampled Peak**: Container CPU and memory sampled at 1.0s interval via `docker stats --no-stream` (`monitor_resources.py`). Orchestrator verifies readiness only after both Gateway and AI Service yield valid CPU and memory samples. Metrics represent discrete **Sampled Peak** observations, with combined peak memory calculated synchronously as the maximum of per-timestamp paired sums. Missing values remain `None`/`NaN` (never coerced to `0.0`) and mark the execution `INCOMPLETE`.
- **Network Traffic & Decoupling**: Captured on the validated Docker bridge interface (`ai-network`) via TShark (`capture_network.py`) with strict prohibition of silent fallbacks to loopback (`lo`) or wildcard (`any`). TShark wire volume (`network_mb` with `sd_network_mb`) and k6 client data sent (`data_sent_mb` with `sd_data_sent_mb`) are calculated in binary Mebibytes (MiB, 1024^2 bytes) and strictly decoupled in analysis, charting, and error bars.

---

## 8. Setup & Execution

### 8.1 Building & Starting Services
```bash
docker compose up -d --build
```

Verify service readiness:
```bash
curl http://localhost:8000/ready
```

### 8.2 Running Automated Tests
```bash
# Payload selection, run isolation, and scheduler timing integrity unit tests
python -m unittest tests/test_payload_selection.py tests/test_run_isolation.py tests/test_timing_integrity.py -v

# Cross-adapter smoke test & overload error mapping test
python tests/test_adapters_smoke.py

# Go Gateway tests
cd gateway && go test -v ./... && cd ..
```

### 8.3 Running the Benchmark
```bash
# Single-condition debug execution (1 repetition)
python experiment/k6/run_k6_matrix.py --run-id debug_smoke --protocols rest --payloads small --concurrencies 5 --repetitions 1 --iterations-per-vu 10

# Full 54-execution final benchmark (18 conditions × 3 repetitions)
python run_experiment.py --run-id final_experiment_54runs --repetitions 3 --iterations-per-vu 10 --execution-order interleaved --order-seed 42
```
