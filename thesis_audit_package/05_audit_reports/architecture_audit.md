# System Architecture & Implementation Audit Report

**Audit Focus:** Microservice Topology, Communication Boundaries, Request Lifecycle & Protocol Parity  
**Repository:** `Pharseus/grpc-rest-benchmark`  
**Target Codebase:** `gateway/`, `ai-service/`, `proto/`, `docker-compose.yml`  
**Audit Timestamp:** 2026-11-16  
**Auditor Classification:** Senior Technical Auditor  

---

## 1. End-to-End Request Lifecycle

The system implements a multi-tier microservice architecture:

```text
+-------------------------------------------------------------------------+
|                       Grafana k6 Load Generator                         |
+-------------------------------------------------------------------------+
       │ (REST: HTTP/1.1 multipart/form-data)    │ (gRPC: HTTP/2 Protobuf)
       │ POST http://localhost:8000/predict      │ Predict @ localhost:50050
       ▼                                         ▼
+─────────────────────────────────────────────────────────────────────────+
|                           Go Gateway (gateway/)                         |
|                                                                         |
|  [REST Server: :8000]                   [gRPC Server: :50050]           |
|    - net/http Server                      - google.golang.org/grpc      |
|    - Reads Content-Type boundary          - Deserializes PredictionReq  |
|    - Direct stream forward (io.Copy)      - Direct forward to AI Client |
|         │ (HTTP/1.1 multipart/form-data)       │ (HTTP/2 Protobuf)      |
|         │ POST http://ai-service:8001/predict  │ Predict @ ai-serv:50051|
+─────────┼──────────────────────────────────────┼────────────────────────+
          │                                      │
          ▼                                      ▼
+─────────────────────────────────────────────────────────────────────────+
|                      Python AI Service (ai-service/)                    |
|                                                                         |
|  [REST Adapter: :8001]                  [gRPC Servicer: :50051]         |
|    - FastAPI / Uvicorn                    - grpcio ThreadPoolExecutor   |
|    - await file.read()                    - Unpack request.images bytes |
|    - Mat: adapter_input_materialization_ms- Mat: adapter_materialization|
|         │                                      │                        |
|         └───────────────────┬──────────────────┘                        |
|                             ▼                                           |
|       +───────────────────────────────────────────────+                 |
|       | Shared FIFO InferenceScheduler (scheduler.py) |                 |
|       |   - queue.Queue(maxsize=100)                  |                 |
|       |   - 1 Dedicated Worker Thread                 |                 |
|       |   - Metrics: queue_wait_ms, total_ms          |                 |
|       +─────────────────────┬─────────────────────────+                 |
|                             ▼                                           |
|       +───────────────────────────────────────────────+                 |
|       | Shared Inference Execution (service.py)       |                 |
|       |   - In-memory Pillow RGB Image Decoding       |                 |
|       |   - HF AutoImageProcessor (Batch Size: 16)    |                 |
|       |   - Metric: preprocessing_ms                  |                 |
|       |   - PyTorch ResNet-50 Forward Pass (CPU)      |                 |
|       |   - Metric: inference_ms                      |                 |
|       +─────────────────────┬─────────────────────────+                 |
|                             │                                           |
|         ┌───────────────────┴──────────────────┐                        |
|         ▼                                      ▼                        |
|    JSONResponse                         PredictionResponse (Protobuf)   |
|    (handler_processing_ms)              (handler_processing_ms)         |
+─────────┼──────────────────────────────────────┼────────────────────────+
          │ (HTTP/1.1 Stream Copy)               │ (HTTP/2 Unary Response)
          ▼                                      ▼
     Go REST Gateway                        Go gRPC Gateway
          │                                      │
          ▼                                      ▼
     k6 REST Client                         k6 gRPC Client
```

---

## 2. Answers to Implementation Questions

### 1. Which protocol does k6 use to communicate with the Gateway?
- **REST**: k6 sends HTTP/1.1 requests with binary `multipart/form-data` via `http.post(targetUrl, mp.body, { headers: { 'Content-Type': 'multipart/form-data; boundary=' + mp.boundary } })` targeting `http://localhost:8000/predict`.
  - Evidence: `experiment/k6/rest_benchmark.js` lines 89-94.
- **gRPC**: k6 uses `k6/net/grpc` to establish an HTTP/2 TCP connection and invokes unary RPC `prediction.PredictionService/Predict` targeting `localhost:50050`.
  - Evidence: `experiment/k6/grpc_benchmark.js` lines 82-94.

### 2. Which protocol does the Gateway use to communicate with the AI Service?
- **REST**: The Go Gateway uses `http.Client` (`AIRESTClient.ForwardPredict`) to issue an HTTP/1.1 POST request to `http://ai-service:8001/predict`.
  - Evidence: `gateway/internal/client/ai_rest.go` lines 37-56; `docker-compose.yml` line 40 (`AI_REST_ADDR=http://ai-service:8001`).
- **gRPC**: The Go Gateway uses `google.golang.org/grpc` (`AIGRPCClient.Predict`) to forward the unary RPC over HTTP/2 to `ai-service:50051`.
  - Evidence: `gateway/internal/client/ai_grpc.go` lines 29-43; `docker-compose.yml` line 41 (`AI_GRPC_ADDR=ai-service:50051`).

### 3. Are REST and gRPC tested through equivalent request-processing paths?
- **At the Go Gateway**:
  - The REST Gateway operates as a pure streaming reverse proxy: it forwards the incoming multipart `io.Reader` directly to the AI Service without parsing form fields or buffering images into Go memory (`io.Copy`).
  - The gRPC Gateway parses the incoming Protobuf frame into a Go struct `pb.PredictionRequest`, validates that `len(req.Images) > 0`, and passes the pointer to `aiClient.Predict`.
- **At the AI Service**:
  - **Identical Downstream Execution**: Both adapters unpack their respective inputs into identical Python tuples `List[Tuple[str, bytes]]` (filename, binary content).
  - Both submit these tuples to the **identical single global FIFO queue** (`inference_scheduler.submit(items)`).
  - The single worker thread executes the identical Pillow decoding, Hugging Face tensor preprocessing, and PyTorch ResNet-50 inference.
  - Therefore, non-protocol processing downstream of the adapter boundary is 100% equivalent.

### 4. Where does image deserialization or materialization happen?
- **REST**:
  - Go Gateway: Does **not** deserialize images.
  - AI Service: FastAPI parses the multipart stream into `List[UploadFile]`. In `ai-service/app/rest/routes.py` lines 40-42, `await file.read()` reads the binary stream into memory.
  - Image pixel decoding happens inside `SharedInferenceService.execute` via `Image.open(io.BytesIO(content)).convert("RGB")` (`ai-service/app/inference/service.py` line 52).
- **gRPC**:
  - Go Gateway: Deserializes wire Protobuf into `pb.PredictionRequest` in Go memory.
  - AI Service: `grpcio` deserializes HTTP/2 frames into `prediction_pb2.PredictionRequest`. In `ai-service/app/grpc/servicer.py` line 30, image bytes are unpacked into tuples `[(img.filename, img.content) for img in request.images]`.
  - Image pixel decoding occurs identically in `SharedInferenceService.execute` via Pillow.

### 5. How are images transferred and encoded?
- **REST**:
  - Standard MIME `multipart/form-data` (RFC 7578).
  - Each part contains `Content-Disposition: form-data; name="images"; filename="..."`, `Content-Type: image/jpeg`, followed by raw binary image bytes.
- **gRPC**:
  - Protocol Buffers v3 (`proto/prediction.proto`).
  - Encoded into `repeated ImagePayload images`, where `ImagePayload` contains `string filename = 1` and `bytes content = 2`. Transmitted over HTTP/2 binary DATA frames.

### 6. Is there a shared inference scheduler?
- **Yes**. `InferenceScheduler` in `ai-service/app/inference/scheduler.py` is instantiated once as a global singleton (`inference_scheduler = InferenceScheduler()`).
- Configuration:
  - Workers: 1 worker thread (`InferenceWorker-1`).
  - Queue: `queue.Queue(maxsize=100)` (FIFO).
  - Both REST (`routes.py` line 47) and gRPC (`servicer.py` line 35) submit tasks via `inference_scheduler.submit(items)`.

### 7. How does batching work?
- **Inter-Request Scheduling**: Serialized through the single FIFO queue (1 request processed at a time).
- **Intra-Request Micro-Batching**: In `SharedInferenceService.execute` (`service.py` lines 63-67), the multi-image payload is partitioned into chunks of size `AI_BATCH_SIZE = 16`:
  - Small (8 images): 1 batch of 8 images.
  - Medium (14 images): 1 batch of 14 images.
  - Large (20 images): 2 batches (batch 1: 16 images, batch 2: 4 images).

### 8. Where does preprocessing occur?
- Inside `ai-service/app/inference/service.py::SharedInferenceService.execute` lines 48-69.
- Actions:
  1. Pillow `Image.open(io.BytesIO(content)).convert("RGB")`.
  2. Hugging Face `AutoImageProcessor` batch tensor conversion (resizing to 224x224, standardizing tensor dimensions).
  3. Transfer to inference device (`inputs = {k: v.to(device) for k, v in inputs.items()}`).

### 9. Where does model inference occur?
- Inside `ai-service/app/inference/service.py::SharedInferenceService.execute` lines 71-86.
- Implementation:
  `with torch.no_grad(): outputs = model(**inputs); preds = outputs.logits.argmax(dim=-1).tolist()`
- Model: `microsoft/resnet-50` loaded on CPU in evaluation mode (`model.eval()`).

### 10. How is the response returned to the client?
- **REST**:
  - `SharedInferenceService` returns a dictionary of predictions and timings.
  - `predict_rest` constructs `JSONResponse(content=result)`.
  - Uvicorn/FastAPI serializes to JSON over HTTP/1.1.
  - Go Gateway receives upstream response and streams it back to k6 via `io.Copy(w, upstreamResp.Body)`.
- **gRPC**:
  - `PredictionServicer.Predict` converts the dictionary into a `prediction_pb2.PredictionResponse`.
  - Python `grpcio` serializes Protobuf message and sends it over HTTP/2.
  - Go Gateway forwards the Protobuf response directly to k6.

### 11. Are there protocol-specific differences beyond serialization and transport?
- **Yes**:
  1. **Gateway Streaming vs Buffering**:
     - REST Gateway streams the raw HTTP request body directly upstream without reading bytes into Go userland memory (`io.Copy`).
     - gRPC Gateway parses the full Protobuf message into Go memory before forwarding.
  2. **Connection Lifecycle**:
     - REST creates/reuses connections from an HTTP connection pool (`MaxIdleConns: 100`).
     - gRPC maintains a single persistent multiplexed HTTP/2 connection per VU across all 3 iterations.
  3. **Concurrency Adapter Model**:
     - REST adapter is an `async def` route awaiting `asyncio.wrap_future(future)`.
     - gRPC adapter is a synchronous servicer running in a `ThreadPoolExecutor(max_workers=50)` calling `future.result()`.

### 12. Does the implementation match the architecture described in the documentation?
- **Matches**:
  - Topology (k6 -> Gateway -> AI Service).
  - Port assignments (:8000, :50050, :8001, :50051).
  - Shared FIFO scheduler (1 worker, capacity 100).
  - ResNet-50 CPU inference with sub-batch size 16.
  - Payload manifests (Small 8, Medium 14, Large 20 images with 0 byte error).
- **Discrepancies**:
  - Documented 10 iterations per VU vs actual 3 iterations per VU.
  - `run_summary.json` reporting 36 skipped conditions due to `--resume true`.
