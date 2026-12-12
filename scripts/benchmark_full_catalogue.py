
import os
import sys
import time
import threading
import psutil
import pandas as pd

sys.path.insert(0, "src")

from earthquake_platform.declustering_optimized import (
    gardner_knopoff_declustering_optimized,
)

INPUT_FILE = "data/historical/earthquakes_2022_2028_context.parquet"


def measure_peak_memory(function):
    process = psutil.Process(os.getpid())
    peak_memory = [process.memory_info().rss / (1024 ** 2)]
    stop_monitoring = threading.Event()

    def monitor():
        while not stop_monitoring.is_set():
            memory = process.memory_info().rss / (1024 ** 2)
            peak_memory[0] = max(peak_memory[0], memory)
            stop_monitoring.wait(0.01)

    thread = threading.Thread(target=monitor)
    thread.start()

    start = time.perf_counter()

    try:
        result = function()
    finally:
        elapsed = time.perf_counter() - start
        stop_monitoring.set()
        thread.join()

    return result, elapsed, peak_memory[0]


def main():
    print("Loading catalogue...")

    df = pd.read_parquet(INPUT_FILE)

    for col in ["time", "magnitude", "longitude", "latitude"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df = df.dropna(
        subset=["id", "time", "magnitude", "longitude", "latitude"]
    )

    df = df.drop_duplicates(subset=["id"])
    df = df.sort_values("time").reset_index(drop=True)

    events = df.to_dict(orient="records")

    print("Total events:", len(events))

    print("\nRunning optimized algorithm...")

    clusters, elapsed, peak_memory = measure_peak_memory(
        lambda: gardner_knopoff_declustering_optimized(events)
    )

    clustered_events = sum(
        cluster["event_count"] for cluster in clusters
    )

    print("\n========== FULL CATALOGUE BENCHMARK ==========")
    print("Algorithm: Optimized Gardner-Knopoff")
    print("Input events:", len(events))
    print("Execution time:", round(elapsed, 3), "seconds")
    print("Peak process memory:", round(peak_memory, 2), "MB")
    print("Total clusters:", len(clusters))
    print("Clustered events:", clustered_events)
    print("Unclustered events:", len(events) - clustered_events)

    print("\nBenchmark completed.")


if __name__ == "__main__":
    main()
