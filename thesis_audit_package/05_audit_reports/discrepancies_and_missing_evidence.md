# Discrepancies & Missing Evidence Audit Report

**Audit Focus:** Discrepancy Matrix, Specification Conflicts, Missing Files & Actionable Remediations  
**Repository:** `Pharseus/grpc-rest-benchmark`  
**Date:** 2026-11-16  
**Auditor Classification:** Senior Technical Auditor  

---

## 1. Discrepancy & Evidence Matrix

| ID | Topic | Expected / Documented | Actual Evidence | Status | Required Follow-up / Thesis Guidance |
|---|---|---|---|---|---|
| **DISC-01** | **Missing SSOT Document** | Technical Single Source of Truth `SSOT.txt` v1.1. | File `SSOT.txt` is missing from the repository root, subdirectories, and full Git history (`NOT AVAILABLE`). | `NOT AVAILABLE` | Thesis author should provide `SSOT.txt` v1.1 if an external copy exists, or formally designate `BLUEPRINT.md` and `EXPERIMENT_SPECIFICATION.md` v2.0 as the active authoritative specifications. |
| **DISC-02** | **Workload Iteration Count** | `EXPERIMENT_SPECIFICATION.md` v2.0 Section 3.2 specifies 10 iterations per VU (6,300 total requests). | All 54 raw k6 JSON logs, `run_metadata.json`, and CSV summaries executed **3 iterations per VU** (1,890 total requests). | `VERIFIED DISCREPANCY` | **Mandatory**: Update thesis methodology chapter to state 3 iterations per VU (1,890 requests). Do not claim 10 iterations were executed. |
| **DISC-03** | **`run_summary.json` Skipped Count** | Expected all completed runs to be marked `PASSED` in `run_summary.json`. | `run_summary.json` displays 18 passed, 36 skipped (`failure_reason: Skipped via --resume (already completed)`). | `VERIFIED RECONCILIATION` | Fully reconciled by code inspection of `run_k6_matrix.py` (lines 2021–2029, 2236–2248, 2285–2312, 2842–2868). The benchmark ran in 18-run batches with `--resume` and `--exit-when-iteration 18`. The 36 skipped entries represent runs previously completed and validated. All 54 executions exist and are valid. |
| **DISC-04** | **Report Header Text Inconsistency** | `k6_final_benchmark_report.md` Section 1 text overview states "10 iterations per VU". | Section 2 and Table 3 in the same report explicitly report 3 iterations per VU (15, 30, 60 requests). | `VERIFIED DISCREPANCY` | Correct boilerplate report header text in future script runs. Tables and raw JSON are authoritative. |
| **DISC-05** | **Host RAM Hardware Specification** | Host physical memory capacity in GB. | Host WMI/CIM queries blocked by sandbox environment; exact RAM capacity unconfirmed from code. | `PENDING VERIFICATION` | Manually record host RAM capacity (e.g. 16 GB DDR4/DDR5) in the thesis methodology chapter. |
| **DISC-06** | **Docker Container Resource Limits** | Standard microservice benchmarks often set CPU/RAM cgroup limits. | No `deploy.resources.limits` configured in `docker-compose.yml`. | `VERIFIED SPECIFICATION` | Clarify in thesis Chapter 3 that services operated on shared host hardware without artificial cgroup throttling. |
| **DISC-07** | **Network Capture PCAP Exclusion** | Complete raw network capture files available in Git remote. | 54 `.pcap` files total 3.62 GB with individual files > 100 MB, causing Git push failure (`GH001`). | `VERIFIED RESOLUTION` | Explain that `.pcap` files remain safe on local disk in `result_final/final_benchmark_54_runs/network/` and that the evidence package provides comprehensive per-run metadata JSONs. |
| **DISC-08** | **k6 Threshold JSON Boolean Representation** | Expected threshold pass to be represented as `true` in summary JSON. | In all 54 raw JSON files, threshold status is stored as `false` (e.g. `"rate==1.0": false`). | `VERIFIED CONVENTION` | Clarified in dedicated report `05_audit_reports/k6_threshold_audit.md`. In Grafana k6, the JSON export field represents `Threshold.Failed`; boolean `false` denotes **FAILED = FALSE (PASSED)**. Supported by exit code 0 and 0 threshold breaches across all 54 runs. |

---

## 2. Methodology & Academic Review Readiness

### 2.1 Critical Methodological Validity Assessment
- **Internal Validity**: The experimental comparison between REST and gRPC is methodologically solid:
  - Both protocols were tested under **identical workload conditions** (3 iterations per VU, identical payload bytes, identical concurrency, identical shared scheduler, identical ResNet-50 inference).
  - The counterbalanced interleaved execution schedule eliminated time-drift and thermal bias.
  - 100% of the 1,890 requests succeeded with 0 errors.
- **Academic Recommendation**: The research is **READY FOR METHODOLOGY AND IMPLEMENTATION REVIEW**, provided that the thesis text adopts the verified empirical parameters (3 iterations per VU, 1,890 total requests) rather than outdated specification drafts.
