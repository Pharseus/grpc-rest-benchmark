# Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice

This repository contains the experimental implementation and evaluation testbed for benchmarking **REST (HTTP/1.1)** against **gRPC (HTTP/2 + Protocol Buffers)** in an AI-oriented microservices architecture transmitting image payloads.

---

## 1. Research Purpose

The primary research objective is to empirically evaluate communication protocol performance when exchanging image payloads between a communication Gateway and an AI inference service.

The primary research focus is **communication protocol performance** (Response Time, Latency, Throughput, Network Traffic, CPU & Memory Utilization). AI model development and classification accuracy are controlled variables.

---

## 2. High-Level Architecture

```
                    CLIENT / LOAD GENERATOR
                              |
                    +---------+---------+
                    |                   |
                   REST                gRPC
                 HTTP/1.1             HTTP/2
                    |                   |
                    v                   v
              REST Gateway        gRPC Gateway (Go)
                    |                   |
                 HTTP/1.1             gRPC
                    |                   |
                    +---------+---------+
                              |
                              v
                         AI SERVICE (Python)
                              |
                    +---------+---------+
                    |                   |
               REST Adapter        gRPC Adapter
                    |                   |
                    +---------+---------+
                              |
                              v
                    Shared Inference Service
                              |
                              v
                       Image Preprocessing
                              |
                              v
                    Pretrained ResNet-50
                              |
                              v
                          Prediction
```

---

## 3. Technology Stack

- **Gateway Service**: Go 1.24+ (Standard HTTP/1.1 + `google.golang.org/grpc`)
- **AI Service**: Python 3.11+ (FastAPI + `grpcio` + PyTorch + Hugging Face Transformers)
- **AI Workload**: `microsoft/resnet-50` (pretrained ImageNet classifier)
- **Protobuf**: Protocol Buffers v3 (`proto/prediction.proto`)
- **Orchestration**: Docker & Docker Compose

---

## 4. Directory Structure

```
.
├── AGENTS.md                   # Experimental fairness and coding rules
├── BLUEPRINT.md                # Comprehensive experimental thesis blueprint
├── README.md                   # Documentation and user guide
├── .env.example                # Sample environment variables
├── .env                        # Local active environment variables
├── .gitignore
├── docker-compose.yml          # Container orchestration
│
├── Vehicles/                   # Vehicle image dataset (JPG/PNG)
│
├── gateway/                    # Go Communication Gateway
│   ├── cmd/main.go             # Server launcher (REST + gRPC)
│   ├── internal/
│   │   ├── config/             # Config loader
│   │   ├── client/             # Upstream AI clients (REST & gRPC)
│   │   ├── rest/               # REST HTTP/1.1 forwarding handler
│   │   └── grpc/               # gRPC HTTP/2 forwarding server
│   ├── proto/prediction/       # Generated Go Protobuf stubs
│   ├── Dockerfile
│   ├── go.mod
│   └── go.sum
│
├── ai-service/                 # Python AI Inference Service
│   ├── app/
│   │   ├── main.py             # FastAPI + gRPC server runner
│   │   ├── config/             # Pydantic settings
│   │   ├── inference/          # ResNet-50 model manager & shared inference
│   │   ├── rest/               # REST routes (/predict, /health, /ready)
│   │   └── grpc/               # gRPC servicer implementation
│   ├── proto/                  # Generated Python Protobuf stubs
│   ├── Dockerfile
│   └── requirements.txt
│
├── proto/
│   └── prediction.proto        # Protocol Buffers schema definition
│
├── experiment/                 # Manifests and validation tools
│   ├── manifests/              # inventory.csv, small.csv, medium.csv, large.csv
│   ├── scripts/
│   │   ├── generate_inventory.py   # Dataset scanner
│   │   ├── generate_manifests.py   # Deterministic manifest generator
│   │   ├── test_rest.py            # REST client tester
│   │   ├── test_grpc.py            # gRPC client tester
│   │   └── verify_equivalence.py   # Phase 2 equivalence validator
│   └── README.md
│
└── results/                    # Future benchmark data directories
    ├── raw/ (rest, grpc)
    ├── processed/
    ├── network/
    ├── resources/
    └── charts/
```

---

## 5. Model Lifecycle & Shared Inference

1. **Startup Sequence**:
   - `AutoImageProcessor` loads `microsoft/resnet-50`.
   - `AutoModelForImageClassification` loads pretrained weights.
   - Model is switched to `eval()` mode.
   - Inference runs under `torch.no_grad()`.
   - **Deterministic Warm-Up**: A synthetic RGB tensor passes through preprocessing and inference to trigger graph/kernel caching.
   - Service flags ready (`/ready` returns HTTP 200).
2. **Shared Inference**:
   - Both REST (`multipart/form-data`) and gRPC (`repeated ImagePayload`) adapters convert requests into in-memory `[(filename, bytes)]`.
   - They invoke the identical `SharedInferenceService.predict()` method.
   - In-memory decoding via Pillow (no disk I/O).
   - Batching applied identically via `AI_BATCH_SIZE`.
   - Identical label mapping and diagnostic timings recorded.

---

## 6. Setup & Execution

### 6.1 Configuration

Copy sample environment file:
```bash
cp .env.example .env
```

Default port mapping:
- **Gateway REST**: `8000`
- **Gateway gRPC**: `50050`
- **AI Service REST**: `8001`
- **AI Service gRPC**: `50051`

### 6.2 Running with Docker Compose

To build and start the testbed in background:
```bash
docker compose up -d --build
```

Check logs:
```bash
docker compose logs -f ai-service
docker compose logs -f gateway
```

Verify readiness:
```bash
curl http://localhost:8000/ready
```

---

## 7. Dataset & Manifest Management

1. **Generate Dataset Inventory**:
   ```bash
   python experiment/scripts/generate_inventory.py
   ```
2. **Generate Experimental Manifests**:
   ```bash
   python experiment/scripts/generate_manifests.py
   ```
   Outputs:
   - `small.csv`: 10 images (~1.68 MB)
   - `medium.csv`: 50 images (~7.71 MB)
   - `large.csv`: 100 images (~15.33 MB)

---

## 8. Functional Validation (Phase 2)

### Individual Client Tests
- **Test REST Gateway**:
  ```bash
  python experiment/scripts/test_rest.py --manifest experiment/manifests/small.csv
  ```
- **Test gRPC Gateway**:
  ```bash
  python experiment/scripts/test_grpc.py --manifest experiment/manifests/small.csv
  ```

### Automated Equivalence Verification
Runs identical inputs through REST and gRPC gateways, asserting identical image counts, byte counts, predictions, and confirming dataset integrity:
```bash
python experiment/scripts/verify_equivalence.py
```
