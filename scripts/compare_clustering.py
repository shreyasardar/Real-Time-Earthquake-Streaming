
import sys
import time
import pandas as pd

sys.path.insert(0, "src")

from earthquake_platform.clustering import candidate_clusters
from earthquake_platform.declustering import gardner_knopoff_declustering

df = pd.read_parquet("data/historical/earthquakes_2025.parquet")

sample = df.sample(n=1000, random_state=42)
events = sample.to_dict(orient="records")

print("Events selected:", len(events))

start = time.perf_counter()
baseline_clusters = candidate_clusters(events)
baseline_time = time.perf_counter() - start

start = time.perf_counter()
gk_clusters = gardner_knopoff_declustering(events)
gk_time = time.perf_counter() - start

print("\n========== COMPARISON ==========")

print("Baseline clusters:", len(baseline_clusters))
print("Gardner-Knopoff clusters:", len(gk_clusters))

print(
    "Baseline clustered events:",
    sum(c["event_count"] for c in baseline_clusters)
)

print(
    "Gardner-Knopoff clustered events:",
    sum(c["event_count"] for c in gk_clusters)
)

print("\nExecution time:")
print(f"Baseline: {baseline_time:.4f} seconds")
print(f"Gardner-Knopoff: {gk_time:.4f} seconds")
