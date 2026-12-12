
import os
import pandas as pd
import matplotlib.pyplot as plt

OUTPUT_DIR = "data/experiments"
os.makedirs(OUTPUT_DIR, exist_ok=True)

# Median results from the five-run and three-run experiments.
data = [
    [1000, 0.177495, 0.076222, 2.328664, 57.056915, True],
    [2000, 0.517643, 0.093139, 5.557734, 82.007055, True],
    [3000, 1.187829, 0.139658, 8.505282, 88.242601, True],
    [5000, 3.290921, 0.257958, 12.757587, 92.161527, True],
    [10000, 14.706249, 0.497697, 29.548581, 96.615743, True],
]

columns = [
    "sample_size",
    "original_median_seconds",
    "optimized_median_seconds",
    "speedup",
    "runtime_reduction_percent",
    "exact_membership_match",
]

df = pd.DataFrame(data, columns=columns)

# Save consolidated benchmark data.
csv_path = f"{OUTPUT_DIR}/final_scalability_benchmark.csv"
df.to_csv(csv_path, index=False)

# Graph 1: Execution time comparison.
plt.figure(figsize=(9, 5))

plt.plot(
    df["sample_size"],
    df["original_median_seconds"],
    marker="o",
    label="Original algorithm",
)

plt.plot(
    df["sample_size"],
    df["optimized_median_seconds"],
    marker="o",
    label="Optimized algorithm",
)

plt.xlabel("Number of earthquake events")
plt.ylabel("Median execution time (seconds)")
plt.title("Original vs Optimized Algorithm")
plt.legend()
plt.grid(True)
plt.tight_layout()

plt.savefig(
    f"{OUTPUT_DIR}/execution_time_comparison.png",
    dpi=300,
)
plt.close()

# Graph 2: Speedup.
plt.figure(figsize=(9, 5))

plt.plot(
    df["sample_size"],
    df["speedup"],
    marker="o",
)

plt.xlabel("Number of earthquake events")
plt.ylabel("Speedup (times)")
plt.title("Performance Improvement with BallTree")
plt.grid(True)
plt.tight_layout()

plt.savefig(
    f"{OUTPUT_DIR}/speedup_comparison.png",
    dpi=300,
)
plt.close()

# Full-catalogue optimized benchmark.
full_catalogue = {
    "total_events": 136891,
    "optimized_runtime_seconds": 6.594,
    "peak_process_memory_mb": 413.23,
    "total_clusters": 11972,
    "clustered_events": 109742,
    "unclustered_events": 27149,
}

# Write Markdown report.
report = f"""# Earthquake Declustering: Scalability Benchmark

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

{df.to_markdown(index=False)}

## Full-catalogue optimized benchmark

- Input events: {full_catalogue['total_events']:,}
- Runtime: {full_catalogue['optimized_runtime_seconds']} seconds
- Peak process memory: {full_catalogue['peak_process_memory_mb']} MB
- Detected clusters: {full_catalogue['total_clusters']:,}
- Clustered events: {full_catalogue['clustered_events']:,}
- Unclustered events: {full_catalogue['unclustered_events']:,}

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
"""

with open(
    f"{OUTPUT_DIR}/SCALABILITY_BENCHMARK.md",
    "w",
    encoding="utf-8",
) as file:
    file.write(report)

print("Benchmark report generated successfully!")
print("\nGenerated files:")
print(csv_path)
print(f"{OUTPUT_DIR}/execution_time_comparison.png")
print(f"{OUTPUT_DIR}/speedup_comparison.png")
print(f"{OUTPUT_DIR}/SCALABILITY_BENCHMARK.md")

print("\nFinal benchmark table:")
print(df.to_string(index=False))
