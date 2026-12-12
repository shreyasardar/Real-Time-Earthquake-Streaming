import pandas as pd

df = pd.read_parquet(
    "data/historical/earthquakes_2022_2028_context.parquet"
)

df["time"] = pd.to_numeric(df["time"], errors="coerce")
for col in ["magnitude", "latitude", "longitude"]:
    df[col] = pd.to_numeric(df[col], errors="coerce")

df = df.dropna(
    subset=["id", "time", "magnitude", "latitude", "longitude"]
)

df = df.sort_values("time").reset_index(drop=True)

# Recalculate the same seven-day, 100-km target.
import numpy as np
from sklearn.neighbors import BallTree

radius = 100 / 6371.0088
coords = np.radians(df[["latitude", "longitude"]].to_numpy())
tree = BallTree(coords, metric="haversine")

times = df["time"].to_numpy()
magnitudes = df["magnitude"].to_numpy()
targets = np.zeros(len(df), dtype=int)

lookahead = 7 * 24 * 60 * 60 * 1000

for start in range(0, len(df), 1000):
    end = min(start + 1000, len(df))
    neighbors = tree.query_radius(coords[start:end], r=radius)

    for offset, candidates in enumerate(neighbors):
        i = start + offset
        targets[i] = np.sum(
            (times[candidates] > times[i])
            & (times[candidates] <= times[i] + lookahead)
            & (magnitudes[candidates] < magnitudes[i])
        )

df["target"] = targets
df["year"] = pd.to_datetime(df["time"], unit="ms", utc=True).dt.year

print(df.groupby("year")["target"].agg(
    ["count", "mean", "median", "max"]
).to_string())

print("\nTarget quantiles:")
print(df.groupby("year")["target"].quantile(
    [0.50, 0.90, 0.95, 0.99]
).unstack().to_string())