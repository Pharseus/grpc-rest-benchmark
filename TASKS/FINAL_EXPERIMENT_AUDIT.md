# Final Experimental Implementation & Documentation Audit
## Thesis: Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice

You are assigned to finalize an undergraduate thesis experimental repository.

Repository: `Pharseus/grpc-rest-benchmark`

Target branch: `feat/experiment`

Current known HEAD (verify before making changes): `ef193e1`

Your responsibility is to act as TWO specialists:

1. **Research Methodology Reviewer** — evaluates whether the implementation, experimental procedure, measurements, and terminology are scientifically defensible.
2. **Senior Backend & Performance Engineer** — audits and improves the Go Gateway, Python AI Service, k6 scripts, Protobuf definitions, measurement pipeline, and automation.

Your goal is to make the repository technically reliable, reproducible, and fully documented so that the researcher can confidently explain the implementation during thesis supervision and examination.

This is not a request to redesign the research or introduce unnecessary complexity.

---

# 1. Research Context and Actual Experimental Configuration

The research compares:

- REST API using HTTP/1.1 and multipart/form-data binary image uploads.
- gRPC using HTTP/2 and Protocol Buffers with `bytes` fields.

Architecture:

```text
Load Generator (Grafana k6)
          |
          +------------------+
          |                  |
        REST                gRPC
      HTTP/1.1              HTTP/2
          |                  |
          v                  v
      REST Gateway       gRPC Gateway
          |                  |
          v                  v
          REST AI Service    gRPC AI Service
                  |
                  v
          Shared Inference Service
                  |
                  v
             ResNet-50
                  |
                  v
              Prediction
```

The latest actual experiment configuration is:

| Parameter | Actual configuration |
|---|---|
| Environment | Local machine |
| Infrastructure | Docker / Docker Compose |
| Load testing | Grafana k6 |
| REST | HTTP/1.1 multipart/form-data |
| gRPC | HTTP/2 + Protobuf |
| Virtual Users | 5, 10, 20 |
| Payload Small | Approximately 1 MB |
| Payload Medium | Approximately 2 MB |
| Payload Large | Approximately 3 MB |
| Cooldown | 30 seconds |
| Number of protocols | 2 |
| Number of payload scenarios | 3 |
| Number of concurrency scenarios | 3 |
| Total experimental conditions | 18 |

The three payload manifests currently contain different numbers of images. Inspect the actual manifest files and record their exact image counts and byte sizes. Do not assume that the target MB values are the exact payload sizes.

Important: The experiment has already been executed locally and completed successfully.

**Do not execute the full 18-condition experiment automatically.**

Do not overwrite, delete, fabricate, or modify historical experimental results.

Before changing anything that may alter benchmark results, assess whether the change requires a new experimental run.

---

# 2. Core Research Principles

The central independent variable is the communication protocol.

The following should remain controlled:

- Dataset and original image bytes.
- Image ordering.
- Payload grouping.
- Number of images per scenario.
- Gateway responsibilities.
- AI Service implementation.
- Model and pretrained weights.
- Image decoding and preprocessing.
- Inference implementation.
- Batch size.
- Prediction extraction.
- Docker environment.
- Hardware and software configuration.
- Request count and workload configuration for equivalent REST/gRPC conditions.

Both protocols must ultimately use the same shared inference implementation.

AI model training, fine-tuning, model accuracy comparison, and model architecture comparison are outside the scope of this research.

The current implementation uses actual ResNet-50 inference, not the original mock/static-delay approach.

Treat real inference as the current implementation. Do not silently revert to mock inference or introduce artificial delays.

---

# 3. Phase A — Repository and Methodology Audit

Before modifying any source code, inspect the complete repository.

At minimum, review:

```text
AGENTS.md
BLUEPRINT.md
README.md
docker-compose.yml

proto/prediction.proto

gateway/

ai-service/

experiment/manifests/
experiment/k6/
experiment/scripts/

run_experiment.py
run_experiment.ps1
run_experiment.sh

results/
```

Inspect generated Protobuf files and their generation commands.

Identify all outdated documentation and contradictory descriptions.

Create a mapping table:

| Research requirement | Current implementation | Current documentation | Required action |
|---|---|---|---|
| REST communication | Actual code | Documented design | Keep / Update |
| gRPC communication | Actual code | Documented design | Keep / Update |
| AI workload | Actual code | Documented design | Keep / Update |
| Payload configuration | Manifest | Documented values | Keep / Update |
| VU configuration | k6 scripts | Documented values | Keep / Update |
| Cooldown | Orchestrator | Documented procedure | Keep / Update |
| Response Time | k6 | Documented definition | Validate |
| Processing Time | REST and gRPC timing | Documented definition | Validate |
| Throughput | k6 | Documented definition | Validate |
| Network Traffic | TShark | Documented definition | Validate |
| CPU and Memory | Docker Stats | Documented definition | Validate |

Do not assume that comments, README files, or old implementation blueprints are more authoritative than the actual experiment configuration.

Use the actual implementation and available execution evidence as the basis for documentation.

---

# 4. Phase B — Critical Review of Processing Time Measurement

This is a high-priority task.

The researcher received feedback from the thesis supervisor to include processing time for both REST and gRPC.

Some instrumentation has already been added. Review it carefully before extending it.

## 4.1 Current implementation findings

REST currently records:

- `deserialization_ms`
- `server_processing_ms`

gRPC currently measures request conversion time in `servicer.py` and adds it to `timing.total_ms`.

However, the current implementation is not fully symmetric:

- `prediction.proto` currently does not expose a separate deserialization/conversion timing field.
- `grpc_benchmark.js` does not register a `server_deserialization_ms` Trend.
- `rest_benchmark.js` does register this metric.
- The aggregation pipeline consequently receives different diagnostic timing fields from the two protocols.

Also, the term `deserialization_ms` needs careful examination.

For REST, the timing measures reading uploaded image bytes from FastAPI `UploadFile` objects.

For gRPC, the timing measures converting an already decoded Protobuf request into the internal Python tuple representation.

The Protobuf wire-level decoding has already occurred before the gRPC servicer receives the request.

Do not inaccurately claim that the gRPC measurement includes the framework's complete Protobuf wire deserialization.

## 4.2 Establish consistent measurement definitions

Review and implement clear measurement boundaries.

At minimum, distinguish:

**A. Adapter Input Materialization Time**

Measures the protocol-adapter work required to convert the received request into the common internal representation.

Examples:

- REST: reading uploaded file contents into in-memory bytes.
- gRPC: mapping Protobuf image objects into the common `(filename, bytes)` representation.

Use a precise and consistent name such as:

`adapter_input_materialization_ms`

Do not describe it as complete network deserialization.

**B. Preprocessing Time**

Must include the actual preprocessing stages:

- Image decoding.
- RGB conversion.
- Hugging Face image processor transformations.
- Creation of model input tensors.

Inspect `ai-service/app/inference/service.py`.

Currently, the Hugging Face processor invocation appears inside the inference timer rather than the preprocessing timer.

Correct the timing boundaries without changing the actual preprocessing behavior.

**C. Inference Time**

Measures actual model execution and appropriate prediction extraction.

**D. Shared AI Processing Time**

Measures the common inference implementation.

It must be produced by the same shared inference function used by both protocols.

**E. Queue Wait Time**

Inspect the existing `threading.Lock()` behavior.

The current total timer starts after acquiring the lock, which may exclude time spent waiting for the lock.

Determine how queue waiting should be measured and documented.

Do not silently treat queue waiting as network latency.

**F. Server Handler Processing Time**

Establish a consistent application-level timing boundary for both protocols.

A reasonable boundary is:

- Start when the protocol handler begins executing.
- End immediately before the handler returns its response.

Document what is included and excluded.

The framework's incoming wire decoding and outgoing wire serialization should not be claimed as measured unless they are explicitly instrumented.

The resulting timing fields should have the same semantic definitions across REST and gRPC.

## 4.3 Protobuf changes

Review:

`proto/prediction.proto`

If additional timing information is needed:

- Add fields rather than reusing existing field numbers.
- Preserve existing field numbers.
- Use appropriate numeric types.
- Keep schema definitions understandable.
- Regenerate Python and Go Protobuf code.
- Document the regeneration procedure.

Suggested logical fields:

```text
preprocessing_ms
inference_ms
total_ms
adapter_input_materialization_ms
queue_wait_ms
handler_processing_ms
```

The final schema design is your responsibility, provided that the measurement semantics are consistent and backward compatibility is considered.

## 4.4 k6 metric collection

Both scripts must collect equivalent diagnostic metrics:

```text
experiment/k6/rest_benchmark.js
experiment/k6/grpc_benchmark.js
```

Ensure that:

- Both protocols export equivalent server-side processing fields.
- Missing measurements are not silently represented as valid zero values.
- REST and gRPC metrics use consistent names.
- Summary statistics are correctly calculated.
- All timing fields are documented with units in milliseconds.

The aggregation pipeline must correctly read the same semantic fields from both protocols.

---

# 5. Phase C — Audit All Performance Metrics

The experiment evaluates several dependent variables.

Validate the implementation of every metric.

## 5.1 Response Time

Use k6 client-side request duration as the primary end-to-end request measurement.

Verify:

- REST uses the correct k6 metric.
- gRPC uses the correct k6 metric.
- Both measurements include the complete client-observed request lifecycle within their respective k6 instrumentation boundaries.
- Mean, median, minimum, maximum, P90, P95, and P99 are correctly extracted.
- Failed requests are handled transparently.

Do not automatically call the client-side duration pure network latency.

## 5.2 Processing Time

Use the corrected server-side timing implementation.

Keep these concepts distinct:

- Adapter input materialization.
- Preprocessing.
- Inference.
- Queue waiting.
- Shared AI processing.
- Server handler processing.

If a residual is calculated by subtracting server processing time from client response time, do not label it as pure network latency.

At most, describe it as an estimated response-time residual, with its limitations documented.

## 5.3 Throughput

Verify that the throughput calculation is based on successful completed requests per unit time.

Check:

- Total iterations.
- Successful requests.
- Failed requests.
- Measurement duration.
- Requests per second.

Do not calculate throughput from an inconsistent numerator and denominator.

## 5.4 Network Traffic

Inspect:

`experiment/scripts/capture_network.py`

The current TShark implementation uses packet capture and I/O statistics.

Clearly distinguish:

1. Original image bytes from manifests.
2. k6 client-to-Gateway data transfer.
3. Total packet bytes captured by TShark.
4. Packet and protocol overhead.

Do not treat total captured packet bytes as the original image payload size.

Inspect the capture interface to establish whether the captured traffic actually includes the intended Docker Gateway-to-AI-Service communication.

Review fallback behavior.

Do not silently substitute k6 client traffic for TShark traffic and report them as the same measurement.

If packet capture fails, mark the result as unavailable and report the failure explicitly.

Do not generate synthetic network metrics.

## 5.5 CPU and Memory

Inspect:

`experiment/scripts/monitor_resources.py`

and the resource parser in:

`experiment/k6/run_k6_matrix.py`

Preserve separate measurements for:

- Gateway CPU utilization.
- AI Service CPU utilization.
- Gateway Memory usage.
- AI Service Memory usage.

Clearly distinguish average, peak, and other aggregation values.

Do not accidentally report the maximum of two containers as their combined memory consumption.

Verify memory unit conversion and CPU aggregation logic.

---

# 6. Phase D — Benchmark Orchestrator Reliability

Review:

```text
run_experiment.py
experiment/k6/run_k6_matrix.py
```

The actual configuration must remain:

```python
PROTOCOLS = ["rest", "grpc"]
PAYLOADS = ["small", "medium", "large"]
CONCURRENCIES = [5, 10, 20]
```

Cooldown:

```text
30 seconds
```

Check the following issues carefully.

## 6.1 Request count

The current orchestrator uses:

```python
target_iterations = max(args.requests, conc)
```

With the default `--requests 10`, this results in:

| VU | Total iterations |
|---:|---:|
| 5 | 10 |
| 10 | 10 |
| 20 | 20 |

> **Finalized Update (Workload Model Resolution)**:  
> The legacy formula `target_iterations = max(args.requests, conc)` under `shared-iterations` distributed total iterations across VUs (e.g. 5 VUs executing 2 iterations each). This has been transitioned to k6's `per-vu-iterations` executor with `--iterations-per-vu 10`:
> - 5 VUs: $5 \times 10 = 50$ requests
> - 10 VUs: $10 \times 10 = 100$ requests
> - 20 VUs: $20 \times 10 = 200$ requests  
> This ensures constant work per virtual user under increasing concurrency, eliminating shared-iteration confounding while preserving historical result directories intact.

Verify and document this behavior.

Do not silently change request counts because historical results may have been generated using this configuration.

Confirm whether REST and gRPC receive the same total iteration count for equivalent conditions.

If a change is necessary, explain its implications for historical results before changing it.

## 6.2 Cooldown

The current 30-second cooldown is applied before each experimental condition.

Document the actual behavior precisely.

Do not claim that cooldown guarantees garbage collection, complete memory reclamation, or a complete reset of all network connections.

Describe it as a stabilization/recovery interval unless additional evidence supports stronger claims.

## 6.3 Test ordering

Inspect the actual order in which conditions are executed.

Determine whether REST and gRPC are executed in separate blocks or interleaved.

Document the existing order.

Do not change the historical experimental sequence without assessing its impact on reproducibility and whether a new run would be required.

## 6.4 Warm-up

Check that warm-up is performed before collecting benchmark measurements.

A failed warm-up must not silently allow the actual benchmark to proceed.

Clearly separate warm-up traffic from measured benchmark traffic.

## 6.5 Failure handling

This is mandatory.

The runner must not mark a failed experiment as completed.

Validate:

- k6 return code.
- Summary JSON existence.
- Summary JSON validity.
- Expected number of iterations.
- Successful request count.
- Success rate.
- Availability of resource data.
- Availability of packet capture data.

If an experiment fails, preserve its failure status and diagnostic information.

Do not insert fake zero measurements as if they were valid observations.

A completed matrix should explicitly identify all 18 valid conditions.

---

# 7. Phase E — Manifest and Payload Reproducibility

Review:

```text
experiment/scripts/generate_manifests.py
experiment/k6/prepare_payloads.py
experiment/manifests/
```

Confirm:

- Deterministic selection.
- Fixed random seed.
- Image ordering.
- Manifest integrity.
- Exact total byte count.
- Number of images.
- Generated payload integrity.
- REST and gRPC use identical original image bytes.

Check whether pre-generated k6 payload files can become stale when manifests change.

Prefer validation using manifest hashes or another reproducible mechanism.

Do not regenerate existing historical manifests or payload data automatically.

Document the exact payload sizes using actual manifests, not approximate labels alone.

Use explicit units:

- MB = 1,000,000 bytes.
- MiB = 1,048,576 bytes.

---

# 8. Phase F — Documentation Finalization

This is a major deliverable.

The repository must tell one consistent story.

Review and update:

1. `README.md`
2. `BLUEPRINT.md`
3. `AGENTS.md`
4. `experiment/README.md`
5. `experiment/k6/README.md`
6. Relevant inline code documentation.

Remove or update outdated references to:

- Apache JMeter as the actual load testing tool.
- Google Colab as the final experimental environment.
- Old payload sizes.
- Old VU configurations.
- Old image counts.
- Old cooldown values.
- Old experimental execution commands.
- Mock AI inference as the current implementation.

Keep historical context only when it is explicitly labeled as historical or superseded.

## Documentation responsibilities

### README.md

For human readers and thesis supervisors.

Explain:

- Research objective.
- Architecture.
- REST and gRPC request flows.
- Technology stack.
- AI Service and ResNet-50.
- Experimental configuration.
- Execution instructions.
- Metrics.
- Output directories.
- Current limitations.

### BLUEPRINT.md

Should represent the actual finalized experimental design.

It must include:

- Independent variable.
- Controlled variables.
- Dependent variables.
- Actual architecture.
- Exact payload configuration.
- Actual concurrency levels.
- Load testing procedure.
- Cooldown procedure.
- Warm-up procedure.
- Measurement definitions.
- Resource monitoring.
- Network traffic capture.
- Experimental limitations.

Remove outdated planned configurations that contradict the actual implementation.

### AGENTS.md

Should serve as the authoritative engineering and research fairness rulebook for future coding agents.

Include:

- Core research principles.
- Controlled variables.
- Protocol equivalence requirements.
- Restrictions on artificial optimization.
- Measurement rules.
- Dataset integrity.
- Documentation requirements.
- Restrictions against fabricating or changing experimental results.

### experiment/k6/README.md

Explain:

- Why Grafana k6 replaced JMeter.
- REST benchmark script.
- gRPC benchmark script.
- Payload preparation.
- Experimental matrix.
- Actual command-line parameters.
- Cooldown.
- Warm-up.
- Result generation.

Documentation should be precise enough that another developer can understand and reproduce the experiment without needing undocumented personal knowledge.

---

# 9. Phase G — Local Environment and Portability

Review Windows, WSL, and Docker-related scripts.

In particular, inspect:

`experiment/scripts/capture_network.py`

Check for:

- Hard-coded machine-specific paths.
- Hard-coded WSL paths.
- Assumed Docker network names.
- Incorrect interface fallback.
- Incorrect packet capture destination.
- Unsafe process termination.
- Unused variables.

Make the implementation portable using configuration or runtime path discovery.

Do not break the current local Windows + WSL + Docker workflow.

Also verify that Docker images actually contain the latest source code before the experiment runner begins.

Do not assume that `docker compose up -d` automatically rebuilds existing images.

---

# 10. Phase H — Testing and Validation

After implementing improvements, run appropriate validation tests.

Required checks:

1. Python syntax validation.
2. Go compilation and tests.
3. Protobuf generation validation.
4. k6 script validation.
5. Manifest validation.
6. Payload consistency validation.
7. REST smoke test.
8. gRPC smoke test.
9. Processing-time field validation.
10. Summary JSON parsing validation.
11. Resource aggregation validation.
12. Documentation consistency checks.

Use minimal smoke tests where possible.

For REST and gRPC, verify that:

- Both accept equivalent input.
- Both receive the expected number of images.
- Both report the same original byte count.
- Both use shared inference.
- Both return equivalent logical prediction results.
- Both expose the expected timing fields.
- Timing values are finite and non-negative.
- The aggregation pipeline can parse them correctly.

**Do not run the full 18-condition benchmark matrix unless explicitly authorized by the researcher.**

The purpose of this task is to finalize code and documentation first.

If a code change affects historical measurements, clearly identify which data must be regenerated.

Never overwrite historical results.

---

# 11. Academic Integrity and Documentation Rules

The following restrictions are mandatory.

1. Never fabricate experimental data.
2. Never claim a measurement is implemented when it is not.
3. Never describe estimated response-time residuals as direct packet latency.
4. Never describe captured packet bytes as raw image payload bytes.
5. Never claim the 30-second cooldown guarantees GC completion.
6. Never describe a code parameter as an executed experimental parameter without evidence.
7. Never silently modify the completed experimental conditions.
8. Never change the underlying AI workload or introduce protocol-specific optimizations.
9. Never remove limitations simply to make the implementation appear stronger.
10. Never change the thesis methodology based on assumptions instead of actual code and experimental evidence.

When a methodological decision cannot be resolved from the repository, document the uncertainty and ask the researcher before making a consequential change.

---

# 12. Expected Deliverables

At the end of the task, provide:

## A. Implementation Summary

Explain the files modified and the purpose of each change.

## B. Research Methodology Alignment Matrix

| Component | Implementation status | Documentation status | Result |
|---|---|---|---|
| Architecture | | | |
| REST | | | |
| gRPC | | | |
| AI workload | | | |
| Payload | | | |
| VU | | | |
| Cooldown | | | |
| Response Time | | | |
| Processing Time | | | |
| Throughput | | | |
| Network Traffic | | | |
| CPU | | | |
| Memory | | | |

## C. Processing Time Explanation

Provide a clear explanation of:

- What is measured on REST.
- What is measured on gRPC.
- Which stages are shared.
- Which stages are protocol-specific.
- What is included and excluded from server handler processing time.
- Why the measurements are comparable or where their limitations remain.

This explanation must be suitable for the researcher to present to their thesis supervisor.

## D. Final Experimental Configuration

Provide the exact actual configuration:

- Hardware and runtime environment.
- Docker architecture.
- Protocols.
- Payload image counts.
- Exact payload bytes.
- VUs.
- Total iterations per condition.
- Cooldown.
- Warm-up.
- Measurement tools.
- Result output locations.

Do not guess missing details.

## E. Validation Results

Show which checks passed and which failed.

Do not report a test as passed without actually running it.

## F. Remaining Issues

List unresolved methodological or technical limitations.

Distinguish:

- Critical issues.
- Improvements that are recommended.
- Documentation-only adjustments.
- Issues requiring a new experimental run.

## G. Final Recommendation

Answer this question explicitly:

"Is the current implementation and documentation sufficiently finalized to serve as the authoritative basis for revising the thesis methodology and writing the results chapter?"

Use one of:

- READY
- READY WITH DOCUMENTED LIMITATIONS
- NOT READY

Explain the reasoning.

---

# 13. Working Instructions

Work incrementally and keep changes focused.

Before editing, establish the actual repository state and branch.

Do not modify unrelated application functionality.

Do not change the research objective.

Do not run the full experiment automatically.

Do not commit or push changes unless explicitly requested.

Prioritize methodological correctness over code cleverness.

**The final goal is not merely to make the benchmark code run. It is to make every measurement explainable, every experimental condition reproducible, and every statement in the repository defensible during thesis supervision and examination.**

---

# 14. Post-Audit Implementation Resolution Summary

All items identified in this audit and the Final Experiment Readiness specification have been resolved in the repository:

1. **Three Independent Repetitions (54 Executions)**: Implemented in `experiment/k6/run_k6_matrix.py` and `run_experiment.py` (`--repetitions 3`, `--execution-order interleaved`, `--order-seed 42`), generating unique execution IDs (`{proto}_{payload}_vu{conc}_rep{rep}`) with two-tier aggregation (`k6_raw_executions_summary.csv` and `k6_condition_aggregated_summary.csv`).
2. **Strict Warm-Up Gate**: `execute_and_validate_warmup` validates service readiness (`/ready`), k6 return code, and `successful_requests >= 1` before starting monitors or measured iterations. Failed warm-ups halt the condition and record `FAILED`.
3. **Exact Decimal MB Payload Selection**: `experiment/scripts/generate_manifests.py` uses deterministic Meet-in-the-Middle subset-sum optimization (`SEED = 42`) across all 5,587 valid images (7 categories) in `inventory.csv`, achieving `0` bytes deviation (`0.000000%`) for `small.csv` (`1,000,000` B, 8 images), `medium.csv` (`2,000,000` B, 14 images), and `large.csv` (`3,000,000` B, 20 images).
4. **Network & Resource Monitor Synchronization**: `capture_network.py` (BPF port filter `8000/8001` or `50050/50051`, targeted `pkill -INT -f`, PCAP header readiness check) and `monitor_resources.py` (direct `docker stats` without host `psutil` fallback) synchronize with `run_k6_matrix.py` via `--ready-file` before k6 starts.
5. **Timing Metric Integrity**: Fixed `server_total_ms` in `rest_benchmark.js` and `grpc_benchmark.js` to record `t.total_ms` distinctly from `server_handler_processing_ms`, removed `|| 0` substitution, and documented `mean_outside_handler_residual_ms`.