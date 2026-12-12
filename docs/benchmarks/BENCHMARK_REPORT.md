# Performance and Evaluation Report
## Real-Time Earthquake and Aftershock Monitoring Platform

## 1. Overview

This report evaluates the performance, scalability, clustering quality, predictive capability, and data quality of the Real-Time Earthquake Streaming Platform.

Six benchmarking experiments were conducted to evaluate different components of the system:

1. Kafka ingestion throughput
2. End-to-end processing latency
3. Earthquake clustering scalability
4. Cluster detector quality
5. Machine learning prediction performance
6. Historical data quality

The experiments use historical earthquake data obtained from the USGS catalogue and the platform's processing and clustering components.

---

## 2. Kafka Ingestion Throughput

### Objective

Measure how efficiently the Kafka ingestion pipeline can publish historical earthquake events to a Kafka topic.

### Methodology

- Created a dedicated Kafka benchmark topic.
- Replayed historical earthquake records using a Kafka producer.
- Tested multiple dataset sizes.
- Measured total publishing time, throughput, and successful message delivery.

### Results

| Dataset size | Throughput (events/sec) | Duration |
|---|---:|---:|
| 1,000 events | 3,907.27 | 0.256 sec |
| 10,000 events | 11,140.13 | 0.898 sec |
| 136,891 events | 12,640.31 | 10.830 sec |

### Full Catalogue Result

- Total events: 136,891
- Successfully published: 100%
- Failed messages: 0
- Throughput: 12,640.31 events/sec

### Conclusion

Kafka successfully handled the complete historical dataset with zero producer-reported failures. Throughput increased with dataset size, indicating that larger replay batches achieved better publishing efficiency.

---

## 3. End-to-End Processing Latency

### Objective

Measure the time taken for an earthquake event to move from Kafka broker acceptance to availability in the benchmark Gold event table.

### Methodology

A separate benchmark processing pipeline was used to avoid interfering with the main production-like streaming pipeline.

- Kafka broker append timestamps were used as the starting timestamps.
- Spark Structured Streaming consumed the benchmark topic.
- Events passed through the benchmark Bronze, Silver, and Gold processing stages.
- Latency was measured until the corresponding benchmark Gold write completed.

### Results

| Metric | Latency |
|---|---:|
| Average | 24,212.57 ms |
| P50 | 24,319.80 ms |
| P95 | 31,369.80 ms |
| P99 | 31,825.80 ms |
| Maximum | 31,954.80 ms |

### Processing Summary

- Total events replayed: 136,891
- Events processed: 136,891
- Producer-reported failures: 0
- Producer throughput: 8,713.09 events/sec

### Conclusion

The benchmark successfully processed all replayed events through the benchmark Gold event table.

The measured latency includes Spark scheduling, validation, processing, and Delta Lake/MinIO write operations.

**Important limitation:** This measures availability in the benchmark Gold event table, not the completion time of the production earthquake-clustering and cluster-membership pipeline. It should therefore not be described as the complete production cluster-detection latency.

---

## 4. Earthquake Clustering Scalability

### Objective

Evaluate the computational performance of the Gardner–Knopoff-inspired clustering implementation and its spatially optimized version.

### Methodology

Two implementations were evaluated:

1. Original implementation using nested event comparisons and Haversine distance calculations.
2. Optimized implementation using a BallTree spatial index with the Haversine metric.

Both implementations use the same simplified greedy clustering rules.

The benchmark compared execution time and cluster membership.

### Original vs Optimized Results

| Events | Original runtime (sec) | Optimized runtime (sec) | Speedup |
|---:|---:|---:|---:|
| 1,000 | 0.1775 | 0.0762 | 2.33× |
| 2,000 | 0.5176 | 0.0931 | 5.56× |
| 3,000 | 1.1878 | 0.1397 | 8.51× |
| 5,000 | 3.2909 | 0.2580 | 12.76× |
| 10,000 | 14.7062 | 0.4977 | 29.55× |

### Key Findings

- The optimized implementation achieved a 96.62% runtime reduction at 10,000 events.
- Exact cluster membership matched between the original and optimized implementations on the tested samples.
- The speedup increased as dataset size grew.

### 100K Historical Dataset Benchmark

| Metric | Result |
|---|---:|
| Events processed | 100,000 |
| Execution time | 6.530 sec |
| Throughput | 15,314.22 events/sec |
| Peak process RSS | 380.69 MB |
| Additional peak RSS | 17.33 MB |
| Clusters detected | 9,450 |
| Clustered events | 76,333 |
| Unclustered events | 23,667 |

### Full Historical Catalogue Benchmark

| Metric | Result |
|---|---:|
| Events processed | 136,891 |
| Execution time | Approximately 6.59 sec |
| Clusters detected | 11,972 |
| Clustered events | 109,742 |
| Unclustered events | 27,149 |
| Peak process RSS | Approximately 413.23 MB |

### Conclusion

The BallTree-based implementation substantially reduced clustering execution time compared with the original nested-scan implementation.

The 100K and full-catalogue tests demonstrate that the optimized implementation can process a considerably larger historical dataset.

The 1M-event benchmark remains pending and is not included in the completed results.

---

## 5. Cluster Detector Quality Evaluation

### Objective

Evaluate how closely the candidate earthquake clustering detector agrees with the simplified Gardner–Knopoff reference implementation.

### Methodology

- Used the 2025 historical earthquake dataset.
- Selected the latest chronological 10% as the held-out evaluation sample.
- Evaluated 2,933 events.
- Compared event-pair membership between the candidate detector and the reference implementation.
- Calculated precision, recall, and F1-score.

### Results

| Metric | Result |
|---|---:|
| True-positive pairs | 262,464 |
| False-positive pairs | 2,525 |
| False-negative pairs | 105,160 |
| Precision | 99.05% |
| Recall | 71.39% |
| F1-score | 82.98% |

### Runtime Comparison

| Detector | Runtime |
|---|---:|
| Candidate detector | 0.7926 sec |
| Gardner–Knopoff reference | 1.0680 sec |

The candidate detector was approximately 1.35× faster on this evaluation sample.

### Interpretation

The candidate detector achieved high precision, indicating strong agreement among the event pairs it identified.

Its lower recall indicates that it did not identify all the event pairs grouped by the reference implementation.

### Limitation

The simplified Gardner–Knopoff implementation is a reference for algorithmic comparison, not independently verified scientific ground truth.

Therefore, these metrics represent agreement with the reference implementation rather than true scientific precision and recall.

The held-out sample also covers only the final 10% of 2025, and its limited time window may introduce boundary effects.

---

## 6. Machine Learning Prediction Benchmark

### Objective

Evaluate whether a machine learning model can predict the number of smaller earthquakes occurring within 100 km and seven days after a given earthquake event.

### Dataset and Methodology

- Dataset: Historical earthquake catalogue from 2022 to December 2026.
- Training period: 2022–2024.
- Testing period: 2025.
- Training events: 79,365.
- Testing events: 29,324.

The target variable was defined as the number of smaller earthquakes occurring within 100 km and seven days after an event.

Features included:

- Earthquake magnitude
- Depth
- Latitude
- Longitude
- Month-based cyclical features
- Day-of-year cyclical features

A HistGradientBoostingRegressor was compared against a DummyRegressor using the training-set mean.

### Results

| Metric | Mean baseline | ML model |
|---|---:|---:|
| MAE | 25.3358 | 23.7113 |
| RMSE | 78.3338 | 78.4052 |
| R² | -0.0543 | -0.0563 |

### MAE Improvement

The ML model achieved a 6.41% reduction in MAE compared with the mean baseline.

However:

- RMSE was slightly worse.
- R² remained negative.
- The model did not demonstrate strong predictive performance.

### Target Distribution Analysis

The target distribution varied substantially between years.

| Year | Mean target count | Median | 95th percentile |
|---|---:|---:|---:|
| 2022 | 4.08 | 1 | 17 |
| 2023 | 8.25 | 1 | 29 |
| 2024 | 5.35 | 0 | 24 |
| 2025 | 23.70 | 1 | 143 |
| 2026 | 8.50 | 1 | 45 |

The 2025 distribution contained unusually high target counts associated with dense earthquake sequences, including sequences in Alaska.

### Conclusion

The model achieved a modest MAE improvement but did not outperform the baseline on RMSE or R².

The target is a rule-defined proxy for future earthquake activity, not a scientifically confirmed aftershock count.

The substantial difference between the training and testing target distributions indicates a distribution-shift problem.

Further work is required before considering the model suitable for reliable earthquake prediction.

---

## 7. Historical Data Quality Evaluation

### Objective

Evaluate the historical earthquake catalogue against the validation and deduplication rules used by the platform's Silver processing stage.

### Validation Rules

The evaluation checked:

- Missing earthquake IDs
- Missing timestamps
- Missing magnitudes
- Invalid longitude values
- Invalid latitude values
- Invalid depth values
- Duplicate earthquake IDs

The Silver-stage rules reject records with missing IDs or timestamps, invalid coordinates, and non-null depths below -10 km. Duplicate IDs are removed.

Missing magnitudes are measured but are not rejected by the current Silver filtering rules.

### Results

| Data quality metric | Result |
|---|---:|
| Total records | 136,891 |
| Missing IDs | 0 |
| Missing timestamps | 0 |
| Missing magnitudes | 0 |
| Invalid longitudes | 0 |
| Invalid latitudes | 0 |
| Invalid depths | 0 |
| Duplicate IDs | 0 |
| Retained after validation | 136,891 |
| Retained after deduplication | 136,891 |
| Rejected records | 0 |
| Retention percentage | 100% |
| Rejection percentage | 0% |

### Conclusion

The historical dataset contained no records violating the measured validation rules.

All 136,891 records were retained after validation and deduplication.

**Limitation:** This benchmark evaluates the historical input dataset against Silver-stage rules. It does not measure actual production Bronze-to-Silver or Silver-to-Gold record losses.

---

## 8. Overall Benchmark Summary

| Benchmark | Key result | Status |
|---|---|---|
| Kafka throughput | 12,640.31 events/sec | Completed |
| End-to-end benchmark latency | 24.21 sec average | Completed |
| Clustering scalability | 29.55× speedup at 10K; 100K benchmark completed | Partially completed |
| Detector quality | 99.05% precision, 71.39% recall | Completed |
| ML prediction | 6.41% MAE improvement | Completed, limited performance |
| Data quality | 100% historical record retention | Completed |

---

## 9. Limitations and Future Improvements

The experiments have several limitations:

1. The clustering algorithm is a simplified Gardner–Knopoff-inspired implementation, not a complete reproduction of every published declustering method.
2. Detector quality is measured against an internal reference implementation rather than independently verified aftershock labels.
3. The 1M-event clustering benchmark remains pending.
4. The latency benchmark measures benchmark Gold event-table availability, not complete production cluster-membership availability.
5. The ML target is a rule-defined proxy, and the 2025 test distribution differs substantially from the training distribution.
6. The data-quality benchmark evaluates historical input records rather than measuring actual production-stage losses.

Future work includes:

- Completing the 1M-event scalability experiment.
- Evaluating clustering against independently validated earthquake catalogues.
- Improving ML training data coverage and handling target-distribution shifts.
- Measuring production-stage Bronze-to-Gold latency and record retention.
- Evaluating streaming performance under sustained and burst workloads.

---

## 10. Reproducibility

Benchmark scripts and generated result files are maintained in the project repository.

The benchmark outputs are stored under:

`data/benchmarks/`

The clustering scalability experiments are also documented under:

`data/experiments/`

Large historical datasets and generated Parquet files are not required to be committed to GitHub. The scripts, methodology, and benchmark summaries should remain version-controlled so the experiments can be reproduced when the required data and environment are available.

---

## Final Conclusion

The experiments demonstrate that the platform can ingest and process a large historical earthquake catalogue, and that spatial indexing substantially improves the execution time of its clustering implementation.

The Kafka replay benchmark achieved over 12,000 events per second, while the optimized clustering implementation showed a substantial speedup over the original implementation.

The detector evaluation showed high agreement precision with the simplified reference, while the machine learning experiment highlighted the challenges of predicting highly skewed earthquake follow-up counts.

Together, these benchmarks provide an initial quantitative evaluation of the platform's ingestion, processing, clustering, and data-quality components, while identifying areas that require further validation and optimization.