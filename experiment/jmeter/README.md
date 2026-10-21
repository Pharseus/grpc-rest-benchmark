# Apache JMeter Benchmark Configuration (Deprecated in favor of Grafana k6)

> **Note:** Due to Apache JMeter lacking native gRPC HTTP/2 support (requiring third-party plugins with binary `bytes` limitations), the primary load generator for this study has been migrated to **Grafana k6** in [`experiment/k6/`](../k6/README.md) and [`Colab_k6_Benchmark_Runner.ipynb`](../../Colab_k6_Benchmark_Runner.ipynb).

## Legacy Contents
- `rest_benchmark_plan.jmx`: Legacy JMeter Test Plan for REST Gateway testing.
