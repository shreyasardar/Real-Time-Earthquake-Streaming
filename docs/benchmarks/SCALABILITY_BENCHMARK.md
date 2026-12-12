# Earthquake Declustering: Scalability Benchmark

## Objective

Compare the original Gardner-Knopoff-inspired implementation
with its BallTree-optimized implementation.

## Experimental methodology

- Dataset sizes: 1,000, 2,000, 3,000, 5,000 and 10,000 events.
- Five repetitions for the first three dataset sizes.
- Three repetitions for 5,000 and 10,000 events.
- Median runtime used for comparison.
- Random samples generated with random_state=42.
- Exact event-to-mainshock membership compared.

## Benchmark results

|   sample_size |   original_median_seconds |   optimized_median_seconds |   speedup |   runtime_reduction_percent | exact_membership_match   |
|--------------:|--------------------------:|---------------------------:|----------:|----------------------------:|:-------------------------|
|          1000 |                  0.177495 |                   0.076222 |   2.32866 |                     57.0569 | True                     |
|          2000 |                  0.517643 |                   0.093139 |   5.55773 |                     82.0071 | True                     |
|          3000 |                  1.18783  |                   0.139658 |   8.50528 |                     88.2426 | True                     |
|          5000 |                  3.29092  |                   0.257958 |  12.7576  |                     92.1615 | True                     |
|         10000 |                 14.7062   |                   0.497697 |  29.5486  |                     96.6157 | True                     |

## Full-catalogue optimized benchmark

- Input events: 136,891
- Runtime: 6.594 seconds
- Peak process memory: 413.23 MB
- Detected clusters: 11,972
- Clustered events: 109,742
- Unclustered events: 27,149

## Key findings

- The optimized implementation was faster at all five tested sample sizes.
- Maximum observed speedup was approximately 29.55x at 10,000 events.
- Median runtime reduction at 10,000 events was approximately 96.62%.
- Exact event-to-mainshock assignments matched at all five sample sizes.
- The optimized implementation processed the full 136,891-event catalogue
  in approximately 6.59 seconds.

## Limitations

- The sample benchmarks use random subsets of the catalogue.
- Membership equivalence was tested on these five samples, not every
  possible input.
- Full-catalogue runtime and memory were measured for the optimized
  implementation only.
- Peak process memory includes the loaded dataset and Python process.
- The clustering method is a simplified Gardner-Knopoff-inspired
  implementation, not a validated reproduction of the original method.
- Benchmark results depend on hardware and system load.
