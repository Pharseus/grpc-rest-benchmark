# Grafana k6 Load Testing Suite

This directory contains the native **Grafana k6** load testing suite for benchmarking **REST (HTTP/1.1 multipart/form-data)** and **gRPC (HTTP/2 + Protocol Buffers `bytes`)** in the microservice testbed.

---

## 1. Why Grafana k6 (Replaces Apache JMeter)

Grafana k6 was chosen to replace Apache JMeter for the following reasons:
1. **Native HTTP/2 & Protobuf Support**: Native `k6/net/grpc` client interacts directly over HTTP/2 using compiled Go networking routines, avoiding third-party Java sampler plugins.
2. **Zero JVM / Threading Overhead**: k6 runs as a compiled single Go binary with goroutine-based Virtual Users (VUs), minimizing load generator resource contention.
3. **High-Performance In-Memory Payloads**: Pre-built binary multipart payloads and ProtoJSON structures are loaded once via `SharedArray`, eliminating runtime base64/multipart encoding overhead during measurement.

---

## 2. Directory Files

| File | Purpose |
|---|---|
| `prepare_payloads.py` | Generates pre-built JSON and binary multipart payloads from `experiment/manifests/`. |
| `rest_benchmark.js` | k6 scenario executing `POST http://localhost:8000/predict` using pre-built binary multipart payload. |
| `grpc_benchmark.js` | k6 scenario invoking `prediction.PredictionService/Predict` via `localhost:50050` with connection reuse. |
| `formdata.js` | Fallback multipart builder using typed `Uint8Array`. |
| `run_k6_matrix.py` | Full experimental matrix runner orchestrating 54 executions (18 conditions × 3 repetitions), strict warm-up validation, synchronized resource & network monitoring, and two-tier aggregation. |
| `payloads/` | Pre-built payload artifacts (`*.json`, `*.multipart.bin`, `payload_verification_report.json`). |

---

## 3. Metric Collection & Diagnostic Trends

Both `rest_benchmark.js` and `grpc_benchmark.js` register symmetrical diagnostic metric Trends, categorized into Component Metrics (disjoint) and Aggregate Metrics (composite):

### Component Metrics (Mutually Disjoint)
| k6 Trend / Metric | Unit | Description |
|---|---|---|
| `server_adapter_materialization_ms` / `server_deserialization_ms` | ms | Time spent converting protocol-specific input into internal Python tuples in memory. |
| `server_queue_wait_ms` | ms | Time spent waiting in the shared FIFO queue before worker begins inference execution. |
| `server_preprocessing_ms` | ms | Time spent in Pillow RGB decoding and Hugging Face processor tensor transformations. |
| `server_inference_ms` | ms | Time spent executing PyTorch ResNet-50 model forward pass and prediction mapping. |

### Aggregate Metrics (Composite Envelopes)
| k6 Trend / Metric | Unit | Description |
|---|---|---|
| `http_req_duration` / `grpc_req_duration` | ms | End-to-end client-observed request duration (includes network, gateway, and server time). |
| `server_total_ms` | ms | Total time inside the shared scheduler ($t_{\text{queue}} + t_{\text{prep}} + t_{\text{inf}} + \text{glue}$). |
| `server_handler_processing_ms` | ms | Total duration of the server application handler ($t_{\text{mat}} + \text{total\_ms} + \text{response packaging}$). |
| `successful_requests` | count | Counter of HTTP 200 / gRPC OK responses with verified image count. |

> **Metodologi Residual (Outside Handler Scope)**:
> Selisih $\text{mean\_latency\_ms} - \text{mean\_processing\_ms}$ dicatat sebagai **Estimated Response-Time Residual**.
> Komponen yang berada di luar cakupan `handler_processing_ms` meliputi:
> 1. Serialisasi / deserialisasi wire framework (ASGI/Starlette framing untuk REST, gRPC C-core wire packing untuk gRPC).
> 2. Buffer socket OS dan latensi transmisi jaringan Docker bridge.
> 3. Latensi proxy forwarding dan connection pooling pada Go Gateway.

---

## 4. Usage Instructions

### 4.1 Pre-Build Payloads
```bash
python experiment/k6/prepare_payloads.py
```

### 4.2 Smoke Testing (Single Request, 1 VU)
```bash
# REST Gateway smoke test
k6 run --quiet --env VUS=1 --env ITERATIONS=1 experiment/k6/rest_benchmark.js

# gRPC Gateway smoke test
k6 run --quiet --env VUS=1 --env ITERATIONS=1 experiment/k6/grpc_benchmark.js
```

### 4.3 Orchestrated Matrix Execution (54 Runs = 18 Conditions × 3 Repetitions)
```bash
python experiment/k6/run_k6_matrix.py --run-id final_experiment_54runs --iterations-per-vu 10 --cooldown 30 --repetitions 3 --execution-order interleaved --order-seed 42
```
- `--repetitions 3`: Executes 3 independent repetitions per condition (`{proto}_{payload}_vu{conc}_rep{rep}`).
- `--execution-order interleaved --order-seed 42`: Reproducibly interleaves REST and gRPC conditions and alternates protocol-first order across repetitions.
- `--iterations-per-vu 10`: Exactly 10 iterations per VU (`per-vu-iterations` executor), producing 50 requests for VU 5, 100 requests for VU 10, and 200 requests for VU 20.
- `--cooldown 30`: 30-second stabilization pause between executions, followed by active `/ready` health checks.
- `--resume`: Skips executions already completed (`COMPLETED`) in an existing run directory.

### 4.4 Single-Condition Debug Run
```bash
python experiment/k6/run_k6_matrix.py --run-id debug_rest_small --protocols rest --payloads small --concurrencies 5 --repetitions 1
```

---

## 5. Historical Data Notice

Historical results stored in `results/k6/processed/k6_benchmark_matrix_summary.csv` record `mean_deser_ms = 0.0` because the Docker container running during that historical benchmark had not been rebuilt after commit `ef193e1`. The historical results are preserved intact.
