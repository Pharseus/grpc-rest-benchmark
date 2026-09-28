# Apache JMeter Benchmark Configuration

This directory contains test plans for executing load tests using Apache JMeter.

## Contents
- `rest_benchmark_plan.jmx`: JMeter Test Plan for REST Gateway testing with parameterizable threads, ramp-up time, loop count, and host/port.

## Running Headless via CLI
```bash
jmeter -n -t experiment/jmeter/rest_benchmark_plan.jmx -l results/raw/rest/jmeter_output.csv -e -o results/processed/jmeter_dashboard/ -JTHREADS=10 -JLOOPS=5
```

## Note on gRPC in JMeter
gRPC testing in Apache JMeter requires the third-party `jmeter-grpc-request` plugin. Alternatively, the automated Python harness (`experiment/scripts/run_benchmark.py` and `experiment/scripts/run_pilot.py`) natively executes both REST and gRPC with exact concurrency control without requiring external plugins.
