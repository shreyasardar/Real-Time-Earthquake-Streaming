
import pandas as pd
import numpy as np
from sklearn.neighbors import BallTree

df = pd.read_parquet(
    "data/historical/earthquakes_2022_2028_context.parquet"
)

for col in ["time", "magnitude", "latitude", "longitude"]:
    df[col] = pd.to_numeric(df[col], errors="coerce")

df = df.dropna(
    subset=["id", "time", "magnitude", "latitude", "longitude"]
).copy()

df = df.sort_values("time").reset_index(drop=True)

latest_time = df["time"].max() - 7 * 24 * 60 * 60 * 1000
df = df[df["time"] <= latest_time].reset_index(drop=True)

coords = np.radians(df[["latitude", "longitude"]].to_numpy())
tree = BallTree(coords, metric="haversine")

times = df["time"].to_numpy()
mags = df["magnitude"].to_numpy()
targets = np.zeros(len(df), dtype=int)

lookahead = 7 * 24 * 60 * 60 * 1000
radius = 100 / 6371.0088

for start in range(0, len(df), 1000):
    end = min(start + 1000, len(df))
    neighbors = tree.query_radius(coords[start:end], r=radius)

    for offset, candidates in enumerate(neighbors):
        i = start + offset
        targets[i] = np.sum(
            (times[candidates] > times[i])
            & (times[candidates] <= times[i] + lookahead)
            & (mags[candidates] < mags[i])
        )

df["future_candidate_count"] = targets
df["event_datetime"] = pd.to_datetime(
    df["time"], unit="ms", utc=True
)

top = (
    df[df["event_datetime"].dt.year == 2025]
    .nlargest(20, "future_candidate_count")
)

columns = [
    "id", "event_datetime", "magnitude", "place",
    "latitude", "longitude", "future_candidate_count"
]

print(top[columns].to_string(index=False))
