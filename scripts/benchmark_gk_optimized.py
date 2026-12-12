
import sys
import time
import pandas as pd

sys.path.insert(0, "src")

from earthquake_platform.declustering import (
    gardner_knopoff_declustering,
)

from earthquake_platform.declustering_optimized import (
    gardner_knopoff_declustering_optimized,
)

df = pd.read_parquet("data/historical/earthquakes_2025.parquet")
def get_membership_map(clusters):
    return {
        event["id"]: cluster["mainshock_id"]
        for cluster in clusters
        for event in cluster["events"]
    }
for size in [1000, 2000, 3000]:

    sample = df.sample(n=size, random_state=42)
    events = sample.to_dict(orient="records")

    print(f"\nDataset size: {size}")

    start = time.perf_counter()
    original = gardner_knopoff_declustering(events)
    original_time = time.perf_counter() - start

    start = time.perf_counter()
    optimized = gardner_knopoff_declustering_optimized(events)
    optimized_time = time.perf_counter() - start

    original_map = get_membership_map(original)
    optimized_map = get_membership_map(optimized)

    print("Exact membership match:", original_map == optimized_map)

    print("Original clusters:", len(original))
    print("Optimized clusters:", len(optimized))

    print(
        "Original clustered events:",
        sum(c["event_count"] for c in original)
    )

    print(
        "Optimized clustered events:",
        sum(c["event_count"] for c in optimized)
    )

    print(f"Original time: {original_time:.4f}s")
    print(f"Optimized time: {optimized_time:.4f}s")

    print(
        "Same cluster count:",
        len(original) == len(optimized)
    )
