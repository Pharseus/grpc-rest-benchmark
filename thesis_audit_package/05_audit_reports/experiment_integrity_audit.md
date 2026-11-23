# Experiment Integrity Audit Report

**Audit Focus:** Benchmark Matrix Completeness, Execution Validity, Batch Reconciliation & Request Accounting  
**Repository:** `Pharseus/grpc-rest-benchmark`  
**Target Dataset Directory:** `result_final/final_benchmark_54_runs/`  
**Audit Timestamp:** 2026-11-16  
**Auditor Classification:** Senior Technical Auditor  

---

## 1. Executive Summary & Status Conclusion

This audit evaluates the experimental integrity and execution accounting of the 54-run benchmark dataset supporting the academic thesis *"Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice"*.

### Definitive Reconciliation Conclusion

> **"The 36 SKIPPED entries represent executions already completed and validated in previous batches. They were skipped by the resume mechanism during the final orchestrator session. The overall experiment dataset contains 54 completed executions."**

This conclusion is conclusively supported by direct empirical and source-code evidence:
1. **Matrix Completeness**: All 18 parameter combinations (2 protocols × 3 payload sizes × 3 VU concurrency levels) were executed across 3 independent repetitions (`rep1`, `rep2`, `rep3`), totaling exactly 54 executions.
2. **Artifact Completeness**: Exactly 54 raw k6 JSON result files, 54 Docker resource CSVs, 54 network PCAP captures, 54 resource metadata JSONs, 54 network capture metadata JSONs, and 54 execution log directories are present and verified on disk.
3. **Execution Success**: 1,890 of 1,890 total requests completed with 100% success rate (0 HTTP/gRPC errors). All 54 pre-benchmark warm-up validation requests passed cleanly.
4. **Batch Resume Architecture**: The orchestrator (`run_k6_matrix.py`) was executed in batches of 18 executions using `--resume` and `--exit-when-iteration 18` (an explicit alias for `--max-executions 18`). The 36 entries marked `SKIPPED` in `run_summary.json` reflect previously validated runs that were skipped by design during the final batch session.

---

## 2. Multi-Level Status Distinction

To resolve potential confusion between orchestrator session counters and overall dataset completeness, the audit establishes four distinct status perspectives:

| Status Perspective | Outcome / Value | Description & Verification Evidence |
|---|---|---|
| **Final-Session Execution Status** | **18 PASSED, 36 SKIPPED, 0 FAILED** | Refers strictly to the third and final orchestrator CLI invocation (`--resume --exit-when-iteration 18`). In this session, the first 36 executions were skipped because they already existed on disk, and the remaining 18 executions (Repetition 3) were executed and passed. |
| **Historical Execution Status** | **36 PASSED & Validated** | Refers to Batches 1 and 2 (Repetitions 1 and 2). Before skipping, the resume mechanism in `run_k6_matrix.py` (lines 2243–2247) invoked `validate_condition_artifacts` on each historical run and confirmed that all 36 had valid artifacts and a 100% success rate. |
| **Overall Experiment Completeness** | **54 / 54 Completed (100%)** | All 18 unique experimental conditions are represented across 3 full, independent repetitions. There are zero missing conditions, zero dropped repetitions, and zero unexecuted matrix cells. |
| **Raw Artifact Validity** | **54 / 54 Valid (100%)** | Every single one of the 54 executions has a non-empty, parseable raw k6 JSON report with valid metric trends, valid container CPU/memory measurements, and verified network packet capture data. |

---

## 3. Orchestrator Architecture & Resume Implementation

Source code inspection of `experiment/k6/run_k6_matrix.py` clarifies the exact mechanism that produced `run_summary.json`:

### 3.1 CLI Arguments Definition
In `run_k6_matrix.py` (lines 2021–2029):
```python
parser.add_argument("--resume", action="store_true", help="Skip executions already validated in selected run directory")
parser.add_argument(
    "--max-executions",
    "--exit-when-iteration",
    dest="max_executions",
    type=int,
    default=None,
    help="Maximum number of executions to run in this session before exiting cleanly (e.g., 18)",
)
```
`--exit-when-iteration` is an official, built-in CLI alias for `--max-executions`.

### 3.2 Pre-Execution Validation Gate
When `--resume` is supplied, lines 2236–2248 read the existing summary CSV:
```python
if summary_csv.exists() and args.resume:
    with open(summary_csv, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            eid = row.get("execution_id") or row.get("condition_id")
            if eid:
                summary_data[eid] = row
                val_stat, _, _ = validate_condition_artifacts(
                    eid, run_paths, 0, {"success_rate": float(row.get("success_rate") or 0.0)}
                )
                if val_stat == "PASSED":
                    completed_executions.add(eid)
    logger.log(f"Resume requested: {len(completed_executions)} executions already validated as PASSED in this run.")
```
An execution is **only** added to `completed_executions` if `validate_condition_artifacts` confirms:
1. `k6_json` exists, is non-empty, and contains a valid `metrics` dictionary.
2. `resource_csv` exists, is non-empty, and has valid CPU and memory data for both `gateway` and `ai-service`.
3. `network_pcap` exists and is larger than 24 bytes (header size).
4. `network_summary_csv` exists and contains non-zero network frames and bytes.
5. Success rate is 100%.

### 3.3 Loop Skip & Status Generation
During the schedule loop (lines 2285–2312):
```python
if exec_id in completed_executions:
    logger.log(f"[{idx}/{len(schedule)}] Skipping already completed execution: {exec_id}")
    executions_summary.append({
        "execution_id": exec_id,
        ...
        "status": "SKIPPED",
        "return_code": 0,
        "duration_sec": 0.0,
        "failure_reason": "Skipped via --resume (already completed)",
        ...
    })
    continue
```
At the end of the session, lines 2842–2868 compute:
```python
passed_count = sum(1 for c in executions_summary if c["status"] == "PASSED")
skipped_count = sum(1 for c in executions_summary if c["status"] == "SKIPPED")
```
Because the orchestrator's `executions_summary` tracks events *within the current session*, `skipped_count` received 36, and `passed_count` received 18. However, `summary_data` (lines 2830–2838) merged all 36 historical records with the 18 new records, resulting in 54 fully aggregated executions in `k6_condition_aggregated_summary.csv` and `k6_final_benchmark_report.md`.

---

## 4. Complete Execution Registry (54 Executions)

The interleaved schedule configured with seed `42` partitions exactly into 3 batches of 18 executions:
- **Batch 1 (Sequences 1–18)**: Repetition 1 (18 conditions)
- **Batch 2 (Sequences 19–36)**: Repetition 2 (18 conditions)
- **Batch 3 (Sequences 37–54)**: Repetition 3 (18 conditions)

| Seq | Execution ID | Condition | Protocol | Payload | VUs | Rep | Final-Session Status | Historical Completion Status | Raw Artifacts Verified |
|---|---|---|---|---|---:|---:|---|---|---|
| 1 | `rest_large_vu5_rep1` | `rest_large_vu5` | REST | Large | 5 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 2 | `grpc_large_vu5_rep1` | `grpc_large_vu5` | gRPC | Large | 5 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 3 | `grpc_large_vu20_rep1` | `grpc_large_vu20` | gRPC | Large | 20 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 4 | `rest_large_vu20_rep1` | `rest_large_vu20` | REST | Large | 20 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 5 | `rest_large_vu10_rep1` | `rest_large_vu10` | REST | Large | 10 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 6 | `grpc_large_vu10_rep1` | `grpc_large_vu10` | gRPC | Large | 10 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 7 | `grpc_small_vu20_rep1` | `grpc_small_vu20` | gRPC | Small | 20 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 8 | `rest_small_vu20_rep1` | `rest_small_vu20` | REST | Small | 20 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 9 | `rest_medium_vu5_rep1` | `rest_medium_vu5` | REST | Medium | 5 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 10 | `grpc_medium_vu5_rep1` | `grpc_medium_vu5` | gRPC | Medium | 5 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 11 | `grpc_small_vu10_rep1` | `grpc_small_vu10` | gRPC | Small | 10 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 12 | `rest_small_vu10_rep1` | `rest_small_vu10` | REST | Small | 10 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 13 | `rest_medium_vu20_rep1` | `rest_medium_vu20` | REST | Medium | 20 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 14 | `grpc_medium_vu20_rep1` | `grpc_medium_vu20` | gRPC | Medium | 20 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 15 | `grpc_medium_vu10_rep1` | `grpc_medium_vu10` | gRPC | Medium | 10 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 16 | `rest_medium_vu10_rep1` | `rest_medium_vu10` | REST | Medium | 10 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 17 | `rest_small_vu5_rep1` | `rest_small_vu5` | REST | Small | 5 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 18 | `grpc_small_vu5_rep1` | `grpc_small_vu5` | gRPC | Small | 5 | 1 | SKIPPED | Validated Pre-existing (Batch 1) | `VERIFIED` |
| 19 | `grpc_medium_vu10_rep2` | `grpc_medium_vu10` | gRPC | Medium | 10 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 20 | `rest_medium_vu10_rep2` | `rest_medium_vu10` | REST | Medium | 10 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 21 | `rest_medium_vu20_rep2` | `rest_medium_vu20` | REST | Medium | 20 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 22 | `grpc_medium_vu20_rep2` | `grpc_medium_vu20` | gRPC | Medium | 20 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 23 | `grpc_small_vu5_rep2` | `grpc_small_vu5` | gRPC | Small | 5 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 24 | `rest_small_vu5_rep2` | `rest_small_vu5` | REST | Small | 5 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 25 | `rest_small_vu20_rep2` | `rest_small_vu20` | REST | Small | 20 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 26 | `grpc_small_vu20_rep2` | `grpc_small_vu20` | gRPC | Small | 20 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 27 | `grpc_large_vu20_rep2` | `grpc_large_vu20` | gRPC | Large | 20 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 28 | `rest_large_vu20_rep2` | `rest_large_vu20` | REST | Large | 20 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 29 | `rest_medium_vu5_rep2` | `rest_medium_vu5` | REST | Medium | 5 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 30 | `grpc_medium_vu5_rep2` | `grpc_medium_vu5` | gRPC | Medium | 5 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 31 | `grpc_large_vu10_rep2` | `grpc_large_vu10` | gRPC | Large | 10 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 32 | `rest_large_vu10_rep2` | `rest_large_vu10` | REST | Large | 10 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 33 | `rest_small_vu10_rep2` | `rest_small_vu10` | REST | Small | 10 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 34 | `grpc_small_vu10_rep2` | `grpc_small_vu10` | gRPC | Small | 10 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 35 | `grpc_large_vu5_rep2` | `grpc_large_vu5` | gRPC | Large | 5 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 36 | `rest_large_vu5_rep2` | `rest_large_vu5` | REST | Large | 5 | 2 | SKIPPED | Validated Pre-existing (Batch 2) | `VERIFIED` |
| 37 | `rest_large_vu10_rep3` | `rest_large_vu10` | REST | Large | 10 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 38 | `grpc_large_vu10_rep3` | `grpc_large_vu10` | gRPC | Large | 10 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 39 | `grpc_large_vu20_rep3` | `grpc_large_vu20` | gRPC | Large | 20 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 40 | `rest_large_vu20_rep3` | `rest_large_vu20` | REST | Large | 20 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 41 | `rest_small_vu10_rep3` | `rest_small_vu10` | REST | Small | 10 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 42 | `grpc_small_vu10_rep3` | `grpc_small_vu10` | gRPC | Small | 10 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 43 | `grpc_medium_vu20_rep3` | `grpc_medium_vu20` | gRPC | Medium | 20 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 44 | `rest_medium_vu20_rep3` | `rest_medium_vu20` | REST | Medium | 20 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 45 | `rest_small_vu5_rep3` | `rest_small_vu5` | REST | Small | 5 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 46 | `grpc_small_vu5_rep3` | `grpc_small_vu5` | gRPC | Small | 5 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 47 | `grpc_small_vu20_rep3` | `grpc_small_vu20` | gRPC | Small | 20 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 48 | `rest_small_vu20_rep3` | `rest_small_vu20` | REST | Small | 20 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 49 | `rest_medium_vu5_rep3` | `rest_medium_vu5` | REST | Medium | 5 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 50 | `grpc_medium_vu5_rep3` | `grpc_medium_vu5` | gRPC | Medium | 5 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 51 | `grpc_large_vu5_rep3` | `grpc_large_vu5` | gRPC | Large | 5 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 52 | `rest_large_vu5_rep3` | `rest_large_vu5` | REST | Large | 5 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 53 | `rest_medium_vu10_rep3` | `rest_medium_vu10` | REST | Medium | 10 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |
| 54 | `grpc_medium_vu10_rep3` | `grpc_medium_vu10` | gRPC | Medium | 10 | 3 | PASSED | Executed in Final Batch (Batch 3) | `VERIFIED` |

---

## 5. Discrepancy Analysis: Workload Iteration Accounting

| Metric / Parameter | Specified in `EXPERIMENT_SPECIFICATION.md` | Actual in `run_metadata.json` & Raw Runs | Discrepancy Status |
|---|---|---|---|
| Workload Executor | `per-vu-iterations` | `per-vu-iterations` | Identical (`VERIFIED`) |
| Iterations per VU | 10 iterations per VU | **3 iterations per VU** | **DISCREPANCY** (`VERIFIED`) |
| Requests per VU 5 Run | 50 requests ($5 	imes 10$) | **15 requests** ($5 	imes 3$) | **DISCREPANCY** (`VERIFIED`) |
| Requests per VU 10 Run | 100 requests ($10 	imes 10$) | **30 requests** ($10 	imes 3$) | **DISCREPANCY** (`VERIFIED`) |
| Requests per VU 20 Run | 200 requests ($20 	imes 10$) | **60 requests** ($20 	imes 3$) | **DISCREPANCY** (`VERIFIED`) |
| Total Requests per Rep | 2,100 requests | **630 requests** | **DISCREPANCY** (`VERIFIED`) |
| Total Requests across 54 Runs | 6,300 requests | **1,890 requests** | **DISCREPANCY** (`VERIFIED`) |

### Request & Check Accounting Verification
Across all 54 raw JSON files:
- **Total Requests**: Exactly 1,890 requests.
- **Successful Requests**: Exactly 1,890 requests (100.0% success rate).
- **Failed Requests**: Exactly 0 requests (0.0% error rate).
- **Total Validated Checks**: Exactly 3,780 checks passed (1,890 requests × 2 checks/request), exactly 0 checks failed.
