# EXPERIMENT SPECIFICATION
## Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice

**Version:** 2.0 – Finalized Pre-Benchmark Specification  
**Status:** Verified against implementation  
**Repository:** `Pharseus/grpc-rest-benchmark`  
**Branch:** `feat/experiment`

---

## 1. Experiment Objective

The experiment aims to quantitatively compare REST and gRPC communication protocols in a microservice architecture when transferring large image payloads.

The comparison focuses on:

1. Communication performance, measured through response time, latency-related measurements, and throughput.
2. Resource utilization, measured through CPU and memory consumption.
3. Network communication characteristics, including the amount of data transferred.

The AI service uses a controlled processing workload so that the experiment primarily evaluates communication and service resource characteristics rather than machine-learning model accuracy or inference performance.

## 2. Experimental Design

This study uses a controlled comparative experimental design.

The two protocol implementations are tested under equivalent workload conditions. The primary independent variables are:

- Communication protocol: REST and gRPC.
- Number of virtual users: 5, 10, and 20.
- Image payload size: 1 MB, 2 MB, and 3 MB.

The dependent variables are:

- Client-observed response time.
- Throughput.
- CPU utilization.
- Memory utilization.
- Network traffic.
- Application-level processing timing, where available.

Other relevant conditions, including service logic, input data, processing workload, infrastructure, and test configuration, must be kept equivalent between protocol implementations.

## 3. Experiment Parameters

### 3.1 Protocol Configuration

| Parameter | REST | gRPC |
|---|---|---|
| Transport protocol | HTTP/1.1 | HTTP/2 |
| Serialization | `multipart/form-data` binary fields (`images`) | Protocol Buffers v3 (`PredictionRequest.images` `bytes`) |
| Gateway implementation | Go Gateway (`:8000` -> `:8001`) | Go Gateway (`:50050` -> `:50051`) |
| AI service | Python FastAPI Adapter (`ai-service`) | Python `grpcio` Servicer (`ai-service`) |
| Processing workload | Shared FIFO `InferenceScheduler` (1 worker, queue cap 100) + `microsoft/resnet-50` (CPU, batch size 16) | Shared FIFO `InferenceScheduler` (1 worker, queue cap 100) + `microsoft/resnet-50` (CPU, batch size 16) |

The exact same manifest and original image bytes are used for both protocols (`small.csv`: 8 images / `1,000,000` B; `medium.csv`: 14 images / `2,000,000` B; `large.csv`: 20 images / `3,000,000` B, each with `0` bytes deviation from target across all 7 vehicle categories). Pre-built application payloads (`*_multipart.bin` and `*_payload.json`) are verified for SHA-256 byte-for-byte parity in `experiment/k6/payloads/payload_verification_report.json`.

### 3.2 Workload Matrix

| Parameter | Values |
|---|---|
| Protocols | REST (HTTP/1.1 multipart/form-data) and gRPC (HTTP/2 Protocol Buffers) |
| Payload size | Small (1 MB), Medium (2 MB), Large (3 MB) |
| Virtual Users (VUs) | 5, 10, 20 |
| Workload Executor | `per-vu-iterations` |
| Iterations per VU | 10 |
| Requests per execution | 50 (VU 5), 100 (VU 10), 200 (VU 20) |
| Repetitions | 3 |
| Load testing tool | Grafana k6 |

There are 18 unique condition combinations (2 protocols × 3 payload sizes × 3 VU levels).

Total executions:

`2 protocols × 3 payload sizes × 3 VU levels × 3 repetitions = 54 executions`

**Workload Model Semantics:**
Each Virtual User executes exactly 10 sequential iterations, issuing exactly one benchmark request per iteration. This simulates an increasing concurrent user load while keeping the workload per user constant (10 requests per VU). Consequently, total requests scale directly with concurrency:
- 5 VUs: $5 \times 10 = 50$ requests
- 10 VUs: $10 \times 10 = 100$ requests
- 20 VUs: $20 \times 10 = 200$ requests

This design does not fix total request count across concurrency levels; total requests intentionally increase with VU. Both REST and gRPC execute identical workload semantics. For gRPC, each VU maintains a persistent connection across its 10 iterations, isolated from other VUs, and closes the connection cleanly upon completing its workload.

### 3.3 Repetition Strategy

Each protocol and workload combination is executed three independent times.

The three repetitions are intended to reduce dependence on a single execution and provide an indication of run-to-run variability.

To reduce possible execution-order bias, the order of REST and gRPC tests should be alternated or balanced across repetitions.

The study prioritizes execution efficiency. Therefore, three repetitions are selected as a practical compromise, not as a universal statistical requirement.

## 4. Controlled Variables

The following conditions must be kept equivalent between REST and gRPC:

1. Identical logical image inputs for corresponding payload sizes.
2. Equivalent payload content and payload size.
3. Same number of virtual users.
4. Same k6 workload duration and execution configuration.
5. Same Gateway and AI Service hardware environment.
6. Same application business logic and processing workload.
7. Same AI service processing behavior.
8. Same Docker resource allocation and service configuration.
9. Same monitoring and measurement procedures.
10. Same container initialization and readiness conditions.

Any unavoidable differences introduced by the protocol itself, such as HTTP/1.1 versus HTTP/2 and REST serialization versus Protobuf serialization, are part of the comparison.

## 5. Test Procedure

For each workload combination:

1. Prepare the corresponding payload and verify its size.
2. Ensure the Gateway and AI Service are running and ready.
3. Apply the same test configuration to the selected protocol.
4. Execute the k6 workload.
5. Collect k6 output and application-level timing data.
6. Collect CPU, memory, and network measurements using the selected monitoring method.
7. Save the raw results with a unique identifier containing protocol, VU, payload size, and repetition number.
8. Allow the environment to return to a comparable baseline before the next execution.

The existing 30-second cooldown between VU levels is retained as the current implementation setting. Whether additional cooldown or container restart is necessary between independent repetitions must be confirmed during the pilot test.

The test duration, ramp-up behavior, warm-up procedure, and container reset procedure must be finalized and applied identically to both protocols.

## 6. Measurement Definitions

### 6.1 Response Time and Internal Timing Boundaries

Response time is measured from the client perspective using k6 (`http_req_duration` for REST, `grpc_req_duration` for gRPC). It represents the elapsed time from sending a request until the complete response is received, and **remains the primary protocol comparison metric**.

Internal diagnostic timings recorded by the AI Service fall into two distinct categories:
- **Comparable Shared Inference Metrics** (`queue_wait_ms`, `preprocessing_ms`, `inference_ms`, `total_ms`): Measured identically inside the shared `InferenceScheduler` and `SharedInferenceService` for both protocols.
- **Adapter-Local Non-Comparable Metrics** (`adapter_input_materialization_ms`, `handler_processing_ms`): Not directly comparable across protocols because framework parsing/deserialization occurs *before* handler entry (`python-multipart` in FastAPI vs. `grpcio` C-core Protobuf in gRPC) and response serialization/transmission occurs *after* handler timing stops. Legacy aliases (`deserialization_ms`, `server_processing_ms`) are retained only for backward compatibility and do not measure wire deserialization.
- **Outside-Handler Residual** (`mean_estimated_outside_handler_residual_ms = mean_latency_ms - mean_handler_processing_ms`): Encompasses Gateway forwarding, framework parsing/serialization, socket I/O, and network transit; it must not be interpreted as pure physical network latency.

### 6.2 Throughput

Throughput represents the number of successfully completed requests per unit of time.

The calculation and reporting unit must be consistent across both protocols.

### 6.3 CPU Utilization, WSL2 Resource Pool, and Sampled Peak Semantics

The benchmark executes Docker containers (`gateway` and `ai-service`) inside a **WSL2 Linux virtual machine** configured with **4 logical processors (`processors=4`) and 4 GB memory (`memory=4GB`, ~3.8 GiB visible in Linux; `swap=4GB`)**. Neither container defines individual Docker Compose `cpus` or `mem_limit` caps (`NanoCpus=0`, `Memory=0`); both containers share the WSL2 resource pool.

CPU utilization is collected directly for the Gateway and AI Service Docker containers via periodic `docker stats --no-stream` polling (`monitor_resources.py`).

**Methodology, Readiness, and Limitations:**
- **Docker Multi-Core CPU Convention**: Docker `CPUPerc` reports utilization normalized to **one logical CPU core = 100%**. Multi-threaded CPU inference in `ai-service` can therefore exceed `100%` (up to ~200–225% across multiple vCPUs).
- **Configured vs. Effective Sampling Interval**: `monitor_resources.py` is configured with `--interval 1.0` (`configured_sampling_interval_sec`), but each `wsl docker stats --no-stream` invocation incurs Docker's internal 1.0-second delta window plus WSL process startup overhead, yielding an **effective observed sampling cadence of ~2.0–2.1 seconds** (`effective_sampling_interval_sec`).
- **Sampled Peak Semantics**: Reported peak CPU values (`gateway_peak_cpu_percent`, `ai_peak_cpu_percent`) represent the maximum sampled value observed across discrete polling ticks during the measured benchmark, not continuous kernel hardware counters or instantaneous maxima. Peaks may underestimate transient spikes that occur between polling intervals.
- **Readiness Gate**: The resource monitor signals readiness (`--ready-file`) only after collecting valid, parseable samples from **both** target containers (`gateway` and `ai-service`). If either container fails to report valid samples within a 10.0-second timeout, the orchestrator safely halts execution before launching k6.
- **Completeness Criteria**: An execution artifact is considered valid only when both Gateway and AI Service have valid CPU and memory measurements. Missing values remain explicitly `None` / `NaN` (never coerced to `0.0`). Incomplete resource captures mark the execution as `INCOMPLETE` while preserving diagnostic records for inspection.

### 6.4 Memory Utilization and Sampled Peak Semantics

Memory consumption is collected synchronously alongside CPU utilization via `docker stats --no-stream` at the same discrete polling cadence (`1.0s` configured, `~2.0–2.1s` effective).

**Methodology, Readiness, and Limitations:**
- **Sampled Peak Semantics**: Reported individual peak memory values (`gateway_peak_mem_mib`, `ai_peak_mem_mib`) represent the highest discrete observation recorded for each respective container during the run.
- **Synchronized Combined Peak Memory**: Calculated as the maximum of per-timestamp paired sums (`gateway_mem + ai_service_mem`) observed at identical polling ticks. It does NOT algebraically sum independent individual maxima, which may occur at different timestamps. If no timestamps contain valid paired samples from both containers, combined peak memory remains `None`.
- **Memory Unit Conversions to Binary MiB**: Container memory utilization is parsed and standardized to binary Mebibytes (MiB, 1,048,576 bytes) with strict unit and capitalization matching:
  - B = bytes / 1,048,576
  - KiB = value / 1,024
  - MiB = value
  - GiB = value × 1,024
  - kB, KB = value × 1,000 / 1,048,576
  - MB = value × 1,000,000 / 1,048,576
  - GB = value × 1,000,000,000 / 1,048,576
  Ambiguous or bit-based units (b, Mb, Gb, kb, mb, gb, etc.) are strictly rejected (return None) to prevent conflating bits (b) with bytes (B) or megabits/gigabits with megabytes/gigabytes. Malformed suffixes, unknown units, negative values, and non-finite numbers (`inf`, `NaN`) are strictly rejected and return `None`.
- **Completeness Criteria**: Evaluated independently from CPU. If memory data is missing while CPU is present (or vice-versa), the missing metric remains `None` and the artifact is marked `INCOMPLETE`.

### 6.5 Network Traffic, Interface Validation, and Unit Consistency

Network traffic is measured directly on the Docker bridge interface (`ai-network`) using TShark packet capture (`capture_network.py`).

**Interface Validation and Strict Fallback Prohibition:**
- **Interface Verification**: Before launching capture, `capture_network.py` verifies the interface using OS/TShark inspection (`validate_interface_exists`).
- **Prohibition of Loopback and Wildcard Fallbacks**: Silent fallback to loopback (`lo`, `loopback`) or wildcard/catch-all (`any`) is strictly prohibited. If the Docker bridge interface cannot be verified, the capture script aborts with an explicit failure without touching `--ready-file`, preventing unmonitored benchmark runs.

**Decoupling of Network Capture and Client Data Transfer:**
- **`network_mb` (Wire Traffic, MiB)**: Total byte volume captured by TShark on the virtual bridge interface including TCP framing, TLS/HTTP/2 headers, and application payload. Calculated in binary Mebibytes ($Bytes / 1024^2$, MiB). Reported with repetition-level standard deviation (`sd_network_mb`).
- **`network_mb_decimal` (Wire Traffic, decimal MB)**: Companion metric calculated in decimal Megabytes ($Bytes / 10^6$, MB).
- **`data_sent_mb` (k6 Application Payload, MiB)**: HTTP/1.1 or gRPC request payload volume transmitted from the k6 load generator client, calculated in binary Mebibytes ($Bytes / 1024^2$, MiB).
- **Independent Analysis and Charting**: `network_mb` and `data_sent_mb` are never conflated or used as fallback substitutes for one another. Charts are generated separately (`network_capture_traffic_comparison.png` vs `k6_client_data_sent_comparison.png`), labeled explicitly with `(MiB)` units, and error bars (`sd_network_mb`) are never transferred to `data_sent_mb`.

### 6.6 Application-Level Processing Timing and Residual Overhead

The application instrumentation records the following timing fields:

- `adapter_input_materialization_ms`
- `queue_wait_ms`
- `handler_processing_ms`
- `preprocessing_ms`
- `inference_ms`
- `total_ms`

REST-specific aliases include:

- `deserialization_ms`
- `server_processing_ms`

These measurements are used to understand the internal processing path. Their definitions and boundaries are verified against the actual code before interpreting them.

#### Estimated Outside-Handler Residual (`mean_estimated_outside_handler_residual_ms`)
The residual is calculated as:
$$\text{mean\_estimated\_outside\_handler\_residual\_ms} = \text{mean\_latency\_ms} - \text{mean\_handler\_processing\_ms}$$
This metric represents the time spent outside the measured AI service handler boundary. It includes:
1. Low-level wire serialization, socket reading/writing, and framing (ASGI/Starlette for REST, gRPC C-core wire handling for gRPC).
2. Go Gateway reverse proxy forwarding, connection pooling, and payload streaming.
3. Operating system socket buffers and Docker bridge virtual network transit.

**Measurement Integrity Rules for Residuals:**
- The residual must **never** be labeled as "pure network latency" because it encompasses gateway processing, framework overhead, serialization, buffering, and scheduling latency.
- Negative residuals must **never** be silently clamped to zero (`0.0`). A negative residual indicates an anomaly (e.g. clock drift or mismatched timing records) and is preserved as an anomaly or logged as a measurement-integrity warning.
- Legacy aliases (`mean_outside_handler_residual_ms` and `mean_network_transit_ms`) are retained solely for backward compatibility with older result schemas.

TCP RTT obtained from packet capture must not be treated as equivalent to client-observed response time or pure application processing time.

## 7. Data Organization

Each execution has a unique identifier following the implemented convention:

`{protocol}_{payload}_vu{conc}_rep{repetition}`

Examples:

- `rest_small_vu5_rep1`
- `grpc_small_vu5_rep1`
- `rest_medium_vu10_rep2`
- `grpc_large_vu20_rep3`

Raw results are preserved separately from processed results inside each isolated run directory `results/runs/<run_id>/`:

- `k6/raw/` — original k6 JSON outputs (`{exec_id}.json`), execution metadata (`{exec_id}_meta.json`), and warm-up JSON outputs (`{exec_id}_warmup.json`).
- `k6/processed/` — per-execution dataset (`k6_raw_executions_summary.csv`), across-repetition condition summary (`k6_condition_aggregated_summary.csv`), and Markdown report (`k6_final_benchmark_report.md`).
- `k6/charts/` — comparative charts with repetition error bars (`±1 SD`).
- `network/` — TShark PCAP captures (`{exec_id}.pcap`), packet summary CSVs (`{exec_id}_summary.csv`), and capture metadata (`{exec_id}_meta.json`).
- `resources/` — Docker container resource time-series CSVs (`{exec_id}.csv`) and metadata (`{exec_id}_meta.json`).
- `logs/` — execution schedule (`execution_schedule.json`), master log (`experiment.log`), and per-execution isolation logs (`{exec_id}.log`).

Each execution record includes the protocol, VU, payload size, repetition number, schedule index, timestamp, configuration, and execution status (`COMPLETED`, `FAILED`, `INCOMPLETE`).

Failed or invalid executions are documented in the output tables and logs rather than silently discarded or zero-imputed.

## 8. Data Analysis

For each protocol and workload combination, report:

- Mean response time.
- Median response time.
- Minimum and maximum response time.
- Standard deviation, where appropriate.
- Throughput.
- CPU utilization.
- Memory utilization.
- Network traffic.

The three independent run-level results should be retained and presented. Request-level measurements within a run should not be confused with independent experimental repetitions.

Comparisons should be made between REST and gRPC under the same VU and payload conditions.

If a run fails or produces incomplete measurements, investigate and document the cause before deciding whether it should be repeated.

## 9. Validity and Limitations

The experiment is conducted on a local ASUS laptop using Docker. Therefore, the findings describe performance under the tested hardware, software, and workload conditions.

The AI service uses a controlled processing workload. Consequently, the findings should not be generalized as a comparison of real-world AI inference performance.

The results are intended to compare the communication and resource characteristics of the tested REST and gRPC implementations.

Three repetitions provide limited information about variability. The study should report this limitation and avoid overstating statistical certainty.

## 10. Items Finalized for the Main Experiment

The following details have been verified against the current implementation:

- [x] Exact k6 test duration and request execution model: Closed-model workload with constant work per user (`per-vu-iterations`: 10 iterations per VU -> VU 5 = 50 requests, VU 10 = 100 requests, VU 20 = 200 requests; maxTimeout = 30m).
- [x] Ramp-up and warm-up configuration: 1 isolated warm-up request per execution validated before monitors start; execution marked `FAILED` and halted if warm-up fails.
- [x] Exact REST request body format and gRPC message structure: Pre-built `multipart/form-data` binary (`*_multipart.bin`) vs Protobuf `PredictionRequest` (`*_payload.json`).
- [x] Payload generation and byte-size verification: Deterministic Meet-in-the-Middle subset-sum selection (`SEED = 42`) achieving exact `1,000,000` B (8 images), `2,000,000` B (14 images), and `3,000,000` B (20 images) across all 7 categories (`0.000000%` deviation).
- [x] Whether containers are restarted between runs: Containers are kept warm across runs to avoid cold-start ResNet-50 initialization overhead; `/ready` health checks are enforced before every run.
- [x] Cooldown procedure between independent repetitions: 30-second stabilization cooldown (`--cooldown 30`) after background monitors flush and terminate.
- [x] CPU and memory monitoring method and sampling interval: Direct `docker stats` polling at fixed 1.0s interval recording container IDs, separated Gateway & AI Service CPU/memory, and synchronized paired combined totals without host `psutil` fallback; readiness gate strictly requires initial valid CPU and memory samples from both containers before k6 launch (`--ready-file` synchronized); reported peaks represent discrete "Sampled Peaks" with combined peak memory calculated as max of per-timestamp paired sums; missing metrics remain `None`/`NaN` and mark execution `INCOMPLETE`.
- [x] Network capture scope, filters, and byte-counting method: TShark packet capture on validated Docker bridge interface (`ai-network`) with BPF port filter (`tcp port 8000 or tcp port 8001` for REST, `tcp port 50050 or tcp port 50051` for gRPC); explicit rejection of loopback (`lo`) and wildcard (`any`) interfaces; synchronized via `--ready-file`; calculated in binary Mebibytes (MiB, 1024^2 bytes) alongside companion decimal MB; strictly decoupled from client-side `data_sent_mb` in reporting, charting, and standard deviation error bars.
- [x] Definition and calculation of every reported metric: Disjoint component metrics (`adapter_input_materialization_ms`, `queue_wait_ms`, `preprocessing_ms`, `inference_ms`), composite envelopes (`total_ms`, `handler_processing_ms`), and estimated outside-handler residual (`mean_estimated_outside_handler_residual_ms`, unclamped).
- [x] Error handling and criteria for invalid executions: Missing/failed metrics remain `None` / `UNAVAILABLE`; failed runs are excluded from condition means/SDs without zero-imputation; independent per-metric validity filtering in analysis and charts.
- [x] Consistent readiness checks before each run: Active HTTP `/ready` verification on Gateway (`:8000`) and AI Service (`:8001`) before warm-up and after cooldown.

**Finalization rule:** Once these items are verified, freeze the experiment configuration. Any subsequent change that affects workload, implementation, or measurement must be documented and evaluated for whether affected experiments need to be repeated.