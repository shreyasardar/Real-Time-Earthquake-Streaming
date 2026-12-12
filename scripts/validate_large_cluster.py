
import pandas as pd
import numpy as np
import sys

INPUT_FILE = "data/historical/earthquakes_2022_2028_context.parquet"
MAINSHOCK_ID = "us6000qw60"

sys.path.insert(0, "src")

from earthquake_platform.declustering_optimized import (
    gardner_knopoff_declustering_optimized,
)

def haversine_km(lat1, lon1, lat2, lon2):
    earth_radius = 6371.0

    lat1, lon1, lat2, lon2 = np.radians(
        [lat1, lon1, lat2, lon2]
    )

    dlat = lat2 - lat1
    dlon = lon2 - lon1

    a = (
        np.sin(dlat / 2) ** 2
        + np.cos(lat1) * np.cos(lat2)
        * np.sin(dlon / 2) ** 2
    )

    return 2 * earth_radius * np.arcsin(np.sqrt(a))


print("Loading catalogue...")
df = pd.read_parquet(INPUT_FILE)

for col in ["time", "magnitude", "longitude", "latitude"]:
    df[col] = pd.to_numeric(df[col], errors="coerce")

df = df.dropna(
    subset=["id", "time", "magnitude", "longitude", "latitude"]
)
df = df.drop_duplicates(subset=["id"])

print("Running declustering...")
events = df.to_dict(orient="records")

clusters = gardner_knopoff_declustering_optimized(events)

cluster = next(
    c for c in clusters
    if c["mainshock_id"] == MAINSHOCK_ID
)

members = pd.DataFrame(cluster["events"])

mainshock = members.loc[
    members["id"] == MAINSHOCK_ID
].iloc[0]

members["distance_from_mainshock_km"] = members.apply(
    lambda row: haversine_km(
        mainshock["latitude"],
        mainshock["longitude"],
        row["latitude"],
        row["longitude"],
    ),
    axis=1,
)

members["time_difference_days"] = (
    members["time"] - mainshock["time"]
).abs() / (1000 * 60 * 60 * 24)

distance_limit = cluster["distance_window_km"]
time_limit = cluster["time_window_days"]

members["distance_valid"] = (
    members["distance_from_mainshock_km"] <= distance_limit
)

members["time_valid"] = (
    members["time_difference_days"] <= time_limit
)

print("\nMAINSHOCK")
print("ID:", MAINSHOCK_ID)
print("Magnitude:", mainshock["magnitude"])
print("Distance limit:", distance_limit, "km")
print("Time limit:", time_limit, "days")

print("\nVALIDATION RESULTS")
print("Total members:", len(members))
print("Outside distance limit:", (~members["distance_valid"]).sum())
print("Outside time limit:", (~members["time_valid"]).sum())
print(
    "Outside either limit:",
    (~(members["distance_valid"] & members["time_valid"])).sum()
)

print("\nMAXIMUM OBSERVED DISTANCE:")
print(members["distance_from_mainshock_km"].max(), "km")

print("\nMAXIMUM TIME DIFFERENCE:")
print(members["time_difference_days"].max(), "days")

print("\nEVENTS OUTSIDE THRESHOLDS:")
invalid = members[
    ~(members["distance_valid"] & members["time_valid"])
]

print(
    invalid[
        ["id", "magnitude", "distance_from_mainshock_km",
         "time_difference_days"]
    ].head(20).to_string(index=False)
)

members.to_parquet(
    "data/experiments/kamchatka_cluster_validation.parquet",
    index=False,
)

print("\nSaved validation results.")
