# AGENTS.md — Experimental Fairness & Coding Rulebook

This repository serves as the empirical testbed for the undergraduate thesis:
**"Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice"**.

Any AI coding assistant, contributor, or developer modifying this repository must strictly adhere to the rules below.

---

## 1. Core Research Principle

The sole independent variable under study is the **communication protocol**:
- **REST** over HTTP/1.1 (binary multipart/form-data)
- **gRPC** over HTTP/2 (Protocol Buffers `bytes`)

The AI workload (ResNet-50 inference) is a **controlled variable** representing a realistic microservice workload. AI model development, fine-tuning, and accuracy comparisons are strictly outside the research scope.

---

## 2. Experimental Fairness & Equivalence Rules

1. **Shared Inference Pipeline**:
   - Both REST and gRPC adapters must delegate to the **exact same** in-memory decoding, preprocessing, model execution, and prediction extraction functions (`app.inference.service.inference_service`).
   - Adapters must only handle protocol translation (serializing/deserializing payloads).
   - Under no circumstances may one protocol employ optimizations (e.g. quantization, threading tricks, caching) not shared by the other.

2. **Controlled Workload**:
   - The same dataset, image files, file order, and binary bytes must be transmitted for both protocols.
   - Batch size (`AI_BATCH_SIZE`) must be identical across both protocol paths.
   - Pretrained weights (`microsoft/resnet-50`) must be loaded once at startup and put into `.eval()` mode with `torch.no_grad()`.

3. **Gateway Responsibilities**:
   - The Go Gateway must **only forward** communication.
   - The Gateway must **NEVER** perform ML inference, image preprocessing, image compression, Base64 conversion, or modification of image bytes.
   - The Gateway must **NEVER** save images to persistent disk storage.

4. **Lifecycle & Startup Isolation**:
   - Model loading, weight caching, processor initialization, and warm-up must be completed during startup before declaring readiness (`/ready`).
   - Startup time and model download time must never be measured as part of request round-trip latency.

5. **No Artificial Bias**:
   - Do not inject artificial sleeps or delays into either pathway.
   - Do not add resource limits (CPU/memory caps) that favor one service or protocol during functional equivalence testing.

6. **Dataset Integrity**:
   - Dataset files in `Vehicles/` must never be altered, compressed, moved, or deleted.
   - Manifest files in `experiment/manifests/` must remain deterministic and reference original files.

---

## 3. Architecture Constraints

- **Gateway**: Go (HTTP/1.1 standard library + `google.golang.org/grpc`).
- **AI Service**: Python (FastAPI + `grpcio` + PyTorch + Hugging Face Transformers).
- **Protobuf**: Defined in `proto/prediction.proto`. Generated stubs for Go (`gateway/proto/prediction`) and Python (`ai-service/proto`).
- **Containerization**: Managed via `docker-compose.yml` with isolated Docker network.
