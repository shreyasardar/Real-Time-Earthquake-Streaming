
import sys
import time
import pandas as pd

sys.path.insert(0, "src")

from earthquake_platform.clustering import candidate_clusters
from earthquake_platform.declustering import gardner_knopoff_declustering

df = pd.read_parquet("data/historical/earthquakes_2025.parquet")

for size in [1000, 2000, 3000]:

    sample = df.sample(n=size, random_state=42)
    events = sample.to_dict(orient="records")

    print(f"\nDataset size: {size}")

    start = time.perf_counter()
    baseline = candidate_clusters(events)
    baseline_time = time.perf_counter() - start

    start = time.perf_counter()
    gk = gardner_knopoff_declustering(events)
    gk_time = time.perf_counter() - start

    print("Baseline clusters:", len(baseline))
    print("GK clusters:", len(gk))

    print(f"Baseline time: {baseline_time:.4f}s")
    print(f"GK time: {gk_time:.4f}s")
