# Timing Metrics & Observability Audit Report

**Audit Focus:** Diagnostic Metrics, Event Boundaries, Inequality Verification & Latency Decomposition  
**Repository:** `Pharseus/grpc-rest-benchmark`  
**Target Codebase:** `ai-service/app/`, `gateway/`, `experiment/k6/`  
**Audit Timestamp:** 2026-11-16  
**Auditor Classification:** Senior Technical Auditor  

---

## 1. Diagnostic Timing Metrics Definitions

The benchmark instrumentation tracks fine-grained execution phases inside the microservice and at the client:

| Metric Name | Measured At | Start Event | End Event | Meaning & Components Included | Evidence Source |
|---|---|---|---|---|---|
| `adapter_input_materialization_ms` | AI Service (Python Adapter) | Entry before reading/unpacking incoming request input | Completion of converting input into in-memory `List[Tuple[str, bytes]]` | Protocol adapter overhead to transform framework request objects into standardized tuples. (REST alias: `deserialization_ms`). | `ai-service/app/rest/routes.py` L38-43; `ai-service/app/grpc/servicer.py` L29-31 |
| `queue_wait_ms` | AI Service (Scheduler) | Task enqueued into `queue.Queue` (`t_enqueued`) | Worker thread dequeues task (`t_worker_start`) | Time spent waiting in the shared FIFO queue behind concurrent requests. | `ai-service/app/inference/scheduler.py` L21, L104-105 |
| `preprocessing_ms` | AI Service (Worker Thread) | Worker thread begins decoding image bytes | Pillow RGB conversion + Hugging Face processor batch tensor encoding completed | Image decompression from bytes and resizing/normalization to PyTorch tensors. | `ai-service/app/inference/service.py` L48-69 |
| `inference_ms` | AI Service (Worker Thread) | PyTorch forward pass start | ResNet-50 forward pass completed & argmax extracted | Pure deep learning model execution time on CPU (`model(**inputs)`). | `ai-service/app/inference/service.py` L71-86 |
| `total_ms` | AI Service (Scheduler) | Task admission to scheduler queue (`t_enqueued`) | Inference execution completed in worker thread | Total scheduler turnaround time = `queue_wait_ms` + `preprocessing_ms` + `inference_ms` + worker dispatch. | `ai-service/app/inference/service.py` L87, L97 |
| `handler_processing_ms` | AI Service (Route/Servicer) | Entry of handler function (`t_handler_start`) | Response object constructed before wire serialization | Total server-side application processing time = materialization + async/thread scheduling + `total_ms` + response packaging. (REST alias: `server_processing_ms`). | `ai-service/app/rest/routes.py` L30, L64; `ai-service/app/grpc/servicer.py` L20, L58 |
| `mean_estimated_outside_handler_residual_ms` | Analysis Post-Processor | AI Service handler returns response | Client k6 receives complete response | Estimated outside-handler overhead = `mean_latency_ms - mean_handler_processing_ms`. Encompasses wire framing, socket I/O, Gateway proxying, and network transit. | `experiment/k6/run_k6_matrix.py` L1905; `k6_final_benchmark_report.md` L8 |
| `http_req_duration` / `grpc_req_duration` | Client (Grafana k6) | k6 initiates sending request bytes over TCP socket | k6 receives complete response stream | Full client-observed end-to-end roundtrip response time (`mean_latency_ms`). | `experiment/k6/rest_benchmark.js` L89; `experiment/k6/grpc_benchmark.js` L92 |

---

## 2. Verification of Expected Timing Relationships

### 2.1 Theoretical Foundations

1. **Handler Processing Inequality**:
   $$\text{handler\_processing\_ms} \ge \text{adapter\_input\_materialization\_ms} + \text{total\_ms}$$
   - **Proof**: `handler_processing_ms` measures the interval from handler invocation to response return. Materialization occurs first, followed by task queuing and execution (`total_ms`), followed by response construction. Therefore, the handler duration encompasses materialization and total scheduler duration plus internal event loop/thread synchronization overhead.

2. **Total Scheduler Processing Inequality**:
   $$\text{total\_ms} \ge \text{queue\_wait\_ms} + \text{preprocessing\_ms} + \text{inference\_ms}$$
   - **Proof**: `total_ms` is measured from task admission (`t_enqueued`) until inference completion. The task waits in the FIFO queue for `queue_wait_ms`, then the worker executes preprocessing (`preprocessing_ms`) followed by inference (`inference_ms`).

### 2.2 Empirical Audit Across All 54 Benchmark Runs

An automated script evaluated the inequalities across all 54 raw JSON execution results in `result_final/final_benchmark_54_runs/k6/raw/*.json`:
- **Handler Inequality Violations**: Exactly **0** violations detected across 54 runs (`VERIFIED`).
- **Total Scheduler Inequality Violations**: Exactly **0** violations detected across 54 runs (`VERIFIED`).

---

## 3. Critical Measurement Boundary Distinctions

### 3.1 End-to-End Latency vs Pure Network Latency
- **Common Academic Pitfall**: Describing client-observed response time (`mean_latency_ms`) as "network latency".
- **Auditor Clarification**: In this architecture, `mean_latency_ms` includes:
  1. Client serialization and socket transmission time.
  2. Gateway reverse proxy transit and socket transmission.
  3. AI Service adapter materialization.
  4. AI Service FIFO queue wait time (under concurrency, this represents up to **85% - 92%** of total response time).
  5. Image decoding and tensor preprocessing.
  6. ResNet-50 CPU inference.
  7. Return serialization and reverse network transmission.
- Pure network wire transit represents only a fraction of the response time. The metric `mean_estimated_outside_handler_residual_ms` isolates the combined outside-handler overhead (Gateway + network + socket I/O + serialization).

### 3.2 Queue Wait Dominance Under Concurrency
- At Concurrency VU 5 (Small Payload):
  - Mean latency: ~3,450 ms
  - Inference time: ~750 ms
  - Queue wait time: ~2,600 ms (75.3% of total time)
- At Concurrency VU 20 (Large Payload):
  - Mean latency: ~42,500 ms
  - Inference time: ~2,350 ms
  - Queue wait time: ~39,800 ms (**93.6% of total response time**)
- **Reason**: The shared FIFO scheduler intentionally uses 1 worker thread (`AI_INFERENCE_WORKERS = 1`) to ensure strict determinism and eliminate multi-threaded cache contention on ResNet-50. Under 20 concurrent VUs, requests queue behind one another in FIFO order.
