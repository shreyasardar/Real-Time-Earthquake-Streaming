
import pandas as pd
import sys

INPUT_FILE = "data/historical/earthquakes_2022_2028_context.parquet"
MAINSHOCK_ID = "us6000qw60"

sys.path.insert(0, "src")

from earthquake_platform.declustering_optimized import (
    gardner_knopoff_declustering_optimized,
)

print("Loading earthquake catalogue...")

df = pd.read_parquet(INPUT_FILE)

df["time"] = pd.to_numeric(df["time"], errors="coerce")
df["magnitude"] = pd.to_numeric(df["magnitude"], errors="coerce")

df = df.dropna(
    subset=["id", "time", "magnitude", "longitude", "latitude"]
)
df = df.drop_duplicates(subset=["id"])

events = df.to_dict(orient="records")

print("Running declustering...")
clusters = gardner_knopoff_declustering_optimized(events)

# Find the cluster using its mainshock_id
cluster = next(
    (c for c in clusters if c["mainshock_id"] == MAINSHOCK_ID),
    None
)

if cluster is None:
    raise ValueError("Cluster not found!")

print("\nCLUSTER KEYS:")
print(cluster.keys())

# Extract member events
member_df = pd.DataFrame(cluster["events"])

print("\nTOTAL MEMBERS:", len(member_df))

member_df["datetime"] = pd.to_datetime(
    member_df["time"], unit="ms", utc=True
)

print("\nMAGNITUDE STATISTICS:")
print(member_df["magnitude"].describe())

print("\nYEARLY DISTRIBUTION:")
member_df["year"] = member_df["datetime"].dt.year
print(member_df["year"].value_counts().sort_index())

print("\nEARLIEST 10 EVENTS:")
print(
    member_df.sort_values("time")[
        ["id", "magnitude", "datetime", "latitude", "longitude"]
    ].head(10).to_string(index=False)
)

print("\nLATEST 10 EVENTS:")
print(
    member_df.sort_values("time", ascending=False)[
        ["id", "magnitude", "datetime", "latitude", "longitude"]
    ].head(10).to_string(index=False)
)

print("\nTOP 20 EVENTS BY MAGNITUDE:")
print(
    member_df.nlargest(20, "magnitude")[
        ["id", "magnitude", "datetime", "latitude", "longitude"]
    ].to_string(index=False)
)
