# Benchmark 2: End-to-End Latency

## Objective
Measure the time taken for earthquake events to travel from Kafka broker arrival to availability in the benchmark Gold Delta Lake table.

## Experimental Setup
- Dataset: Historical earthquake catalogue (2022–2026)
- Events published: 136,891
- Kafka topic: `earthquakes-latency-benchmark`
- Kafka timestamp configuration: `LogAppendTime`
- Stream processor: Apache Spark Structured Streaming 4.0.0
- Storage: Delta Lake on MinIO
- Trigger interval: 5 seconds
- Replay rate: Maximum producer rate

## Results

| Metric | Result |
|---|---:|
| Events published | 136,891 |
| Events measured | 136,891 |
| Average latency | 24,212.57 ms |
| P50 latency | 24,319.802 ms |
| P95 latency | 31,369.802 ms |
| P99 latency | 31,825.802 ms |
| Maximum latency | 31,954.802 ms |

## Observations
All published events received latency measurements. Spark processed the replay in two batches, and the benchmark Gold Delta table was successfully populated.

The measured latency includes Spark micro-batch scheduling, data validation, and Delta Lake writes to MinIO.

The processing-time trigger was 5 seconds, but the observed batches took longer than the trigger interval, indicating that the workload exceeded the configured trigger cadence.

## Conclusion
The benchmark successfully measured end-to-end Kafka-to-Gold availability latency for 136,891 earthquake events. The average measured latency was approximately 24.21 seconds, with P95 latency of approximately 31.37 seconds.

**Note:** The benchmark Gold table represents validated event records. It is separate from the production clustering Gold tables. Results represent this experimental setup and should not be interpreted as universal system latency.