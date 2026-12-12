
import sys
import time
import gc
import statistics
import pandas as pd

sys.path.insert(0, "src")

from earthquake_platform.declustering import (
    gardner_knopoff_declustering,
)

from earthquake_platform.declustering_optimized import (
    gardner_knopoff_declustering_optimized,
)

INPUT_FILE = "data/historical/earthquakes_2022_2028_context.parquet"

SAMPLE_SIZES = [5000, 10000]
REPEATS = 3


def get_membership_map(clusters):
    membership = {}

    for cluster in clusters:
        mainshock_id = cluster["mainshock_id"]

        for event in cluster["events"]:
            membership[event["id"]] = mainshock_id

    return membership


def benchmark_algorithm(function, events):
    runtimes = []
    final_membership = None
    final_cluster_count = 0

    for run in range(REPEATS):
        gc.collect()

        start = time.perf_counter()
        clusters = function(events)
        elapsed = time.perf_counter() - start

        runtimes.append(elapsed)

        membership = get_membership_map(clusters)

        if final_membership is not None:
            if membership != final_membership:
                raise RuntimeError(
                    "Membership changed between repeated runs!"
                )

        final_membership = membership
        final_cluster_count = len(clusters)

        print(
            f"  Run {run + 1}: {elapsed:.4f} seconds"
        )

        del clusters
        del membership

    return {
        "median_runtime": statistics.median(runtimes),
        "mean_runtime": statistics.mean(runtimes),
        "min_runtime": min(runtimes),
        "max_runtime": max(runtimes),
        "cluster_count": final_cluster_count,
        "clustered_events": len(final_membership),
        "membership": final_membership,
    }


def main():
    print("Loading catalogue...")

    df = pd.read_parquet(INPUT_FILE)

    for col in ["time", "magnitude", "longitude", "latitude"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df = df.dropna(
        subset=["id", "time", "magnitude", "longitude", "latitude"]
    )

    df = df.drop_duplicates(subset=["id"])

    results = []

    for size in SAMPLE_SIZES:

        print("\n" + "=" * 55)
        print(f"DATASET SIZE: {size}")
        print("=" * 55)

        sample = (
            df.sample(n=size, random_state=42)
            .sort_values("time")
            .reset_index(drop=True)
        )

        events = sample.to_dict(orient="records")

        print("\nOriginal algorithm:")
        original = benchmark_algorithm(
            gardner_knopoff_declustering,
            events,
        )

        print("\nOptimized algorithm:")
        optimized = benchmark_algorithm(
            gardner_knopoff_declustering_optimized,
            events,
        )

        exact_match = (
            original["membership"] == optimized["membership"]
        )

        speedup = (
            original["median_runtime"]
            / optimized["median_runtime"]
        )

        runtime_reduction = (
            1 - optimized["median_runtime"]
            / original["median_runtime"]
        ) * 100

        print("\nCOMPARISON")
        print("Original median:", round(original["median_runtime"], 4))
        print("Optimized median:", round(optimized["median_runtime"], 4))
        print("Speedup:", round(speedup, 2), "x")
        print("Runtime reduction:", round(runtime_reduction, 2), "%")
        print("Original clusters:", original["cluster_count"])
        print("Optimized clusters:", optimized["cluster_count"])
        print("Original clustered events:", original["clustered_events"])
        print("Optimized clustered events:", optimized["clustered_events"])
        print("Exact membership match:", exact_match)

        results.append({
            "sample_size": size,
            "original_median_seconds": original["median_runtime"],
            "optimized_median_seconds": optimized["median_runtime"],
            "original_mean_seconds": original["mean_runtime"],
            "optimized_mean_seconds": optimized["mean_runtime"],
            "original_min_seconds": original["min_runtime"],
            "original_max_seconds": original["max_runtime"],
            "optimized_min_seconds": optimized["min_runtime"],
            "optimized_max_seconds": optimized["max_runtime"],
            "speedup": speedup,
            "runtime_reduction_percent": runtime_reduction,
            "original_clusters": original["cluster_count"],
            "optimized_clusters": optimized["cluster_count"],
            "exact_membership_match": exact_match,
        })

    results_df = pd.DataFrame(results)

    results_df.to_csv(
        "data/experiments/repeatability_benchmark.csv",
        index=False,
    )

    print("\n" + "=" * 55)
    print("FINAL REPEATABILITY BENCHMARK")
    print("=" * 55)

    print(results_df.to_string(index=False))

    print("\nSaved: data/experiments/repeatability_benchmark.csv")


if __name__ == "__main__":
    main()
