
import os
import sys
import time
import gc
import threading
import argparse

import numpy as np
import pandas as pd
import psutil

sys.path.insert(0, "src")

from earthquake_platform.declustering_optimized import (
    gardner_knopoff_declustering_optimized,
)

INPUT_FILE = "data/historical/earthquakes_2022_2028_context.parquet"
OUTPUT_FILE = "data/experiments/scalability_100k_1m.csv"

RANDOM_SEED = 42
MIN_AVAILABLE_GB = 4


def monitor_peak_memory(function):
    """Measure runtime and peak process RSS."""
    process = psutil.Process(os.getpid())

    baseline_mb = process.memory_info().rss / (1024 ** 2)
    peak_mb = [baseline_mb]
    stop_event = threading.Event()

    def monitor():
        while not stop_event.is_set():
            current_mb = process.memory_info().rss / (1024 ** 2)
            peak_mb[0] = max(peak_mb[0], current_mb)
            stop_event.wait(0.01)

    thread = threading.Thread(target=monitor)
    thread.start()

    start = time.perf_counter()

    try:
        result = function()
    finally:
        elapsed = time.perf_counter() - start
        stop_event.set()
        thread.join()

        peak_mb[0] = max(
            peak_mb[0],
            process.memory_info().rss / (1024 ** 2),
        )

    return result, elapsed, baseline_mb, peak_mb[0]


def load_historical_data():
    print("Loading historical earthquake catalogue...")

    df = pd.read_parquet(INPUT_FILE)

    for column in ["time", "magnitude", "longitude", "latitude"]:
        df[column] = pd.to_numeric(
            df[column], errors="coerce"
        )

    df = df.dropna(
        subset=["id", "time", "magnitude", "longitude", "latitude"]
    )

    df = df.drop_duplicates(subset=["id"])
    df = df.reset_index(drop=True)

    print("Available historical events:", len(df))

    return df


def make_historical_sample(df, size):
    if size > len(df):
        raise ValueError(
            f"Requested {size} events, but only {len(df)} are available."
        )

    sample = (
        df.sample(n=size, random_state=RANDOM_SEED)
        .reset_index(drop=True)
    )

    return sample.to_dict(orient="records")


def make_synthetic_events(df, size):
    """
    Generate reproducible synthetic events using the historical
    catalogue's magnitude, time and geographic distributions.

    Each event gets a unique ID. Small spatial and temporal
    perturbations avoid simply duplicating source records.
    """
    print(f"Generating {size:,} synthetic events...")

    rng = np.random.default_rng(RANDOM_SEED)

    source = df[
        ["time", "magnitude", "longitude", "latitude"]
    ]

    indices = rng.integers(
        low=0,
        high=len(source),
        size=size,
    )

    sampled = source.iloc[indices]

    times = sampled["time"].to_numpy(dtype=np.int64).copy()
    magnitudes = sampled["magnitude"].to_numpy(dtype=np.float64)
    longitudes = sampled["longitude"].to_numpy(dtype=np.float64).copy()
    latitudes = sampled["latitude"].to_numpy(dtype=np.float64).copy()

    # Apply reproducible perturbations.
    times += rng.integers(
        -365 * 86400000,
        365 * 86400000,
        size=size,
        dtype=np.int64,
    )

    longitudes += rng.normal(0, 0.05, size)
    latitudes += rng.normal(0, 0.05, size)

    longitudes = np.clip(longitudes, -180, 180)
    latitudes = np.clip(latitudes, -90, 90)

    events = [
        {
            "id": f"synthetic-{i:07d}",
            "time": int(times[i]),
            "magnitude": float(magnitudes[i]),
            "longitude": float(longitudes[i]),
            "latitude": float(latitudes[i]),
        }
        for i in range(size)
    ]

    return events


def run_benchmark(events, dataset_type):
    print("\n" + "=" * 65)
    print(f"DATASET: {dataset_type}")
    print(f"EVENT COUNT: {len(events):,}")
    print("=" * 65)

    gc.collect()

    clusters, elapsed, baseline_mb, peak_mb = monitor_peak_memory(
        lambda: gardner_knopoff_declustering_optimized(events)
    )

    clustered_events = sum(
        cluster["event_count"] for cluster in clusters
    )

    unclustered_events = len(events) - clustered_events

    throughput = len(events) / elapsed

    result = {
        "dataset_type": dataset_type,
        "input_events": len(events),
        "execution_seconds": elapsed,
        "events_per_second": throughput,
        "baseline_memory_mb": baseline_mb,
        "peak_process_memory_mb": peak_mb,
        "additional_peak_memory_mb": max(0, peak_mb - baseline_mb),
        "cluster_count": len(clusters),
        "clustered_events": clustered_events,
        "unclustered_events": unclustered_events,
    }

    print("\nRESULTS")
    for key, value in result.items():
        if isinstance(value, float):
            print(f"{key}: {value:.3f}")
        else:
            print(f"{key}: {value:,}" if isinstance(value, int) else f"{key}: {value}")

    del clusters
    gc.collect()

    return result


def save_results(results):
    os.makedirs("data/experiments", exist_ok=True)

    new_df = pd.DataFrame(results)

    if os.path.exists(OUTPUT_FILE):
        old_df = pd.read_csv(OUTPUT_FILE)
        new_df = pd.concat(
            [old_df, new_df],
            ignore_index=True,
        )

    new_df.to_csv(OUTPUT_FILE, index=False)

    print(f"\nResults saved to: {OUTPUT_FILE}")


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--sizes",
        nargs="+",
        type=int,
        default=[100000, 1000000],
        help="Dataset sizes to benchmark.",
    )

    args = parser.parse_args()

    available_gb = (
        psutil.virtual_memory().available / (1024 ** 3)
    )

    print(f"Available system memory: {available_gb:.2f} GB")

    df = load_historical_data()
    results = []

    for size in args.sizes:

        gc.collect()

        available_gb = (
            psutil.virtual_memory().available / (1024 ** 3)
        )

        print(f"\nPreparing {size:,} events...")
        print(f"Available memory: {available_gb:.2f} GB")

        if size == 100000:
            events = make_historical_sample(df, size)
            dataset_type = "historical"

        elif size == 1000000:
            if available_gb < MIN_AVAILABLE_GB:
                print(
                    "Skipping 1M benchmark: insufficient available "
                    "memory. At least 4 GB is required by this script."
                )
                continue

            events = make_synthetic_events(df, size)
            dataset_type = "synthetic"

        else:
            print(f"Unsupported dataset size: {size:,}")
            continue

        result = run_benchmark(events, dataset_type)
        results.append(result)

        del events
        gc.collect()

        if results:
            save_results(results)
            results = []

    print("\nScalability benchmark finished.")


if __name__ == "__main__":
    main()
