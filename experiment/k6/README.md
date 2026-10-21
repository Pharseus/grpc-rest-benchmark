# Grafana k6 Load Testing Suite (Replaces Apache JMeter)

This directory contains the native **Grafana k6** load testing suite for benchmarking **REST (HTTP/1.1 multipart/form-data)** and **gRPC (HTTP/2 + Protocol Buffers `bytes`)** without external plugins or JVM overhead.

## Files
- `prepare_payloads.py`: Pre-builds in-memory payloads from `experiment/manifests/{small,medium,large}.csv`:
  - `payloads/{small,medium,large}_payload.json` (Base64 ProtoJSON representation for `k6/net/grpc`)
  - `payloads/{small,medium,large}_multipart.bin` (Binary `multipart/form-data` payload for `k6/http`)
- `rest_benchmark.js`: k6 load test script for REST (`POST http://localhost:8000/predict`).
- `grpc_benchmark.js`: k6 load test script for gRPC (`prediction.PredictionService/Predict` at `localhost:50050`).
- `formdata.js`: High-performance `Uint8Array` multipart builder fallback.
- `run_k6_matrix.py`: Full 18-condition experimental orchestrator (2 protocols × 3 payloads × 3 concurrency levels) integrated with `monitor_resources.py`, `capture_network.py`, chart generation, and Markdown report generation.

## Quick Usage
```bash
# 1. Pre-build payloads
python3 experiment/k6/prepare_payloads.py

# 2. Smoke test (1 VU, 1 iteration)
k6 run --quiet --env VUS=1 --env ITERATIONS=1 experiment/k6/rest_benchmark.js
k6 run --quiet --env VUS=1 --env ITERATIONS=1 experiment/k6/grpc_benchmark.js

# 3. Full 18-condition matrix
python3 experiment/k6/run_k6_matrix.py --requests 10 --cooldown 5
```
