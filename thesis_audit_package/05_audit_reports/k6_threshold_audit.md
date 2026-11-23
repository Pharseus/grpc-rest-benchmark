# Grafana k6 Threshold Status & Pass/Fail Interpretation Audit Report

**Audit Focus:** Independent Verification of Threshold Configurations, Evaluation Logic & JSON Representation  
**Repository:** `Pharseus/grpc-rest-benchmark`  
**Dataset Directory:** `result_final/final_benchmark_54_runs/k6/raw/`  
**Audit Timestamp:** 2026-11-16  
**Auditor Classification:** Senior Technical Auditor  

---

## 1. Executive Summary

This independent audit investigated the threshold configuration and evaluation status across all 54 raw k6 JSON execution outputs.

### Key Audit Findings

1. **Configured Thresholds**:
   - **REST Benchmark** (`rest_benchmark.js` lines 80–84):
     - `http_req_failed`: `['rate<0.05']` (Failure rate must remain below 5%).
     - `checks`: `['rate==1.0']` (100% of functional assertions must pass).
   - **gRPC Benchmark** (`grpc_benchmark.js` lines 70–74):
     - `grpc_req_duration`: `['p(95)<180000']` (95th percentile response time must remain below 180 seconds).
     - `checks`: `['rate==1.0']` (100% of functional assertions must pass).
2. **Evaluated Status**: Across all 54 raw execution files, every threshold has an exported value of `false` (e.g. `"rate==1.0": false`, `"rate<0.05": false`, `"p(95)<180000": false`).
3. **Investigation Verdict**:
   - The `false` boolean in k6 summary JSON is **NOT a benchmark failure** and **NOT a threshold misconfiguration**.
   - In Grafana k6's internal Go architecture (`go.k6.io/k6/stats`), the exported map represents `Threshold.Failed`:
     - **`false` = FAILED IS FALSE (The threshold requirement WAS SATISFIED / PASSED)**.
     - **`true` = FAILED IS TRUE (The threshold WAS BREACHED / FAILED)**.
4. **Independent Corroboration**:
   - All 54 k6 processes exited with exit code `0`. (k6 terminates with exit code `99` if any threshold fails).
   - Exactly 3,780 of 3,780 checks passed (0 failed).
   - Exactly 0 failed HTTP requests occurred across all 27 REST executions (`value: 0.0 < 0.05`).
   - The maximum observed gRPC P95 response time was 55,508.06 ms, well below the 180,000 ms ceiling.

---

## 2. Threshold Configuration by Protocol

### 2.1 REST Load Scenario (`experiment/k6/rest_benchmark.js`)
```javascript
export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
  scenarios: {
    benchmark: {
      executor: 'per-vu-iterations',
      vus: vus,
      iterations: iterationsPerVu,
      maxDuration: '10m',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.05'],
    checks: ['rate==1.0'],
  },
};
```

### 2.2 gRPC Load Scenario (`experiment/k6/grpc_benchmark.js`)
```javascript
export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
  scenarios: {
    benchmark: {
      executor: 'per-vu-iterations',
      vus: vus,
      iterations: iterationsPerVu,
      maxDuration: '10m',
    },
  },
  thresholds: {
    grpc_req_duration: ['p(95)<180000'],
    checks: ['rate==1.0'],
  },
};
```

---

## 3. Independent Audit of All 54 Raw JSON Files

An automated audit script inspected the `metrics` tree of all 54 raw JSON files:

| Metric Inspected | Mathematical Expression | Raw Metric Values Observed | Threshold Status in JSON | Process Exit Code | Interpretation |
|---|---|---|---|---|---|
| `checks` (REST) | `rate==1.0` | `passes: 30–120`, `fails: 0`, `value: 1.0` | `false` | `0` | **PASSED** (100% check pass rate) |
| `checks` (gRPC) | `rate==1.0` | `passes: 30–120`, `fails: 0`, `value: 1.0` | `false` | `0` | **PASSED** (100% check pass rate) |
| `http_req_failed` (REST) | `rate<0.05` | `passes: 0`, `fails: 15–60`, `value: 0.0` | `false` | `0` | **PASSED** (0.0% failure rate < 5%) |
| `grpc_req_duration` (gRPC) | `p(95)<180000` | Min: 4,079 ms, Max: 55,508 ms | `false` | `0` | **PASSED** (All P95 < 180,000 ms) |

### Total Population Statistics
- Total threshold evaluations: **108** (2 thresholds × 54 runs).
- Thresholds with `failed == true`: **0** (0.0%).
- Thresholds with `failed == false`: **108** (100.0%).
- Total functional check assertions: **3,780** (1,890 requests × 2 checks).
- Passed checks: **3,780** (100.0%).
- Failed checks: **0** (0.0%).

---

## 4. Deep-Dive: k6 Threshold JSON Schema & Representation Convention

### 4.1 Why Does k6 Export `false` for Passed Thresholds?
In Grafana k6's internal implementation:
1. Each configured threshold is represented by an internal Go struct tracking whether a breach has occurred:
   ```go
   type Threshold struct {
       // ...
       Failed bool
   }
   ```
2. When the test finishes, k6 evaluates each metric sample against the threshold condition:
   - If the metric satisfies the condition, `Threshold.Failed` is assigned `false`.
   - If the metric violates the condition, `Threshold.Failed` is assigned `true`.
3. In the summary JSON export format (`--summary-export` / `handleSummary`):
   k6 serializes thresholds as a `map[string]bool` where the key is the threshold expression and the value is the `Failed` flag:
   ```json
   "thresholds": {
     "rate==1.0": false
   }
   ```
4. **Auditor Misinterpretation Risk**: An external reader unfamiliar with k6's schema might misinterpret `"rate==1.0": false` as *"the condition `rate==1.0` evaluated to false (failed)"*.
5. **Authoritative Clarification**: In k6 summary JSON, the boolean represents the **failure state**. Therefore:
   - `"rate==1.0": false` strictly means **`Failed: false` (Passed)**.
   - `"rate<0.05": false` strictly means **`Failed: false` (Passed)**.
   - `"p(95)<180000": false` strictly means **`Failed: false` (Passed)**.

### 4.2 Exit Code Corroboration
Grafana k6 specifies distinct process exit codes:
- `0`: Normal exit, all thresholds met.
- `99`: One or more thresholds failed (breached).

Across all 54 executions in `result_final/final_benchmark_54_runs/`:
- In every execution log (`logs/<exec_id>/k6.log`), k6 returned returncode `0`.
- In `run_summary.json`, every condition record has `"return_code": 0`.
- If any threshold had been violated, k6 would have exited with code `99`, and `validate_condition_artifacts` would have flagged the execution as `FAILED`.

---

## 5. Functional Checks & Request Success Metrics

Both load scripts configure two functional check assertions per request:
1. **Status Code Check**:
   - REST: `check(res, { 'status is 200': (r) => r.status === 200 })`
   - gRPC: `check(response, { 'status is OK': (r) => ... && r.status === grpc.StatusOK })`
2. **Payload Completeness Check**:
   - REST: `check(res, { 'all images received': () => parsed.images_received === payloadItems.length && parsed.bytes_received === expectedBytes })`
   - gRPC: `check(response, { 'all images received': (r) => imgsRecv === payloadItems.length && bytesRecv === expectedBytes })`

### Empirical Verification
- In all 27 REST executions:
  - 100% of requests returned HTTP 200.
  - 100% of requests confirmed exact image counts (8, 14, 20) and exact byte counts (1,000,000 B, 2,000,000 B, 3,000,000 B).
- In all 27 gRPC executions:
  - 100% of requests returned gRPC Status OK (0).
  - 100% of requests confirmed exact image counts and exact byte counts.
- **Total Functional Checks**: 3,780 passed, 0 failed.

---

## 6. Conclusion & Recommendation for Thesis Chapters

1. **Threshold Validity**: All configured thresholds were rigorously evaluated and 100% passed across all 54 executions.
2. **Zero Failures**: No performance or functional threshold was breached at any concurrency level (up to 20 VUs) or payload size (up to 3 MB).
3. **Thesis Presentation Guidance**: In the thesis results chapter, the author should state that:
   - *"All 54 experimental executions satisfied all configured Grafana k6 thresholds with zero threshold breaches and zero failed assertions across 3,780 functional checks, confirming 100% functional and operational reliability across both protocol adapters."*
