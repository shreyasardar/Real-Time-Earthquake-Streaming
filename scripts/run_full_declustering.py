
import os
import sys
import time
import math

import pandas as pd

sys.path.insert(0, "src")

from earthquake_platform.declustering_optimized import (
    gardner_knopoff_declustering_optimized,
)

INPUT_FILE = "data/historical/earthquakes_2022_2028_context.parquet"
OUTPUT_DIR = "data/experiments"

START_2025 = pd.Timestamp("2025-01-01", tz="UTC")
END_2025 = pd.Timestamp("2026-01-01", tz="UTC")


def haversine_km(lat1, lon1, lat2, lon2):
    """Calculate great-circle distance between two coordinates."""

    earth_radius = 6371.0

    lat1, lon1, lat2, lon2 = map(
        math.radians, [lat1, lon1, lat2, lon2]
    )

    dlat = lat2 - lat1
    dlon = lon2 - lon1

    a = (
        math.sin(dlat / 2) ** 2
        + math.cos(lat1)
        * math.cos(lat2)
        * math.sin(dlon / 2) ** 2
    )

    return 2 * earth_radius * math.asin(math.sqrt(a))


def main():
    print("Loading historical earthquake catalogue...")

    df = pd.read_parquet(INPUT_FILE)

    # Convert numeric columns.
    numeric_columns = [
        "time",
        "magnitude",
        "longitude",
        "latitude",
    ]

    for col in numeric_columns:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # Remove invalid records.
    df = df.dropna(
        subset=[
            "id",
            "time",
            "magnitude",
            "longitude",
            "latitude",
        ]
    )

    df = df[
        df["longitude"].between(-180, 180)
        & df["latitude"].between(-90, 90)
    ]

    df = df.drop_duplicates(subset=["id"])
    df = df.sort_values("time").reset_index(drop=True)

    print("Total valid events:", len(df))

    catalogue_start_ms = int(df["time"].min())
    catalogue_end_ms = int(df["time"].max())

    catalogue_start = pd.to_datetime(
        catalogue_start_ms, unit="ms", utc=True
    )

    catalogue_end = pd.to_datetime(
        catalogue_end_ms, unit="ms", utc=True
    )

    print("Catalogue start:", catalogue_start)
    print("Catalogue end:", catalogue_end)

    events = df.to_dict(orient="records")

    print("\nRunning optimized Gardner-Knopoff...")

    start = time.perf_counter()

    clusters = gardner_knopoff_declustering_optimized(events)

    elapsed = time.perf_counter() - start

    print("Execution time:", round(elapsed, 2), "seconds")
    print("Total clusters:", len(clusters))

    os.makedirs(OUTPUT_DIR, exist_ok=True)

    # --------------------------------------------------
    # 1. Build cluster summaries and event memberships
    # --------------------------------------------------

    summary_rows = []
    membership_rows = []

    print("\nBuilding cluster summaries and memberships...")

    for cluster in clusters:

        mainshock_id = cluster["mainshock_id"]

        cluster_events = cluster["events"]

        # Find the mainshock event record.
        mainshock = next(
            event
            for event in cluster_events
            if event["id"] == mainshock_id
        )

        mainshock_time = float(mainshock["time"])
        mainshock_lat = float(mainshock["latitude"])
        mainshock_lon = float(mainshock["longitude"])

        time_window_ms = (
            float(cluster["time_window_days"])
            * 24 * 60 * 60 * 1000
        )

        # Theoretical time-window boundaries.
        theoretical_start_ms = (
            mainshock_time - time_window_ms
        )

        theoretical_end_ms = (
            mainshock_time + time_window_ms
        )

        # Identify incomplete observation windows.
        left_censored = (
            theoretical_start_ms < catalogue_start_ms
        )

        right_censored = (
            theoretical_end_ms > catalogue_end_ms
        )

        # Cluster summary.
        summary_row = {
            key: value
            for key, value in cluster.items()
            if key != "events"
        }

        summary_row.update({
            "theoretical_start_ms": theoretical_start_ms,
            "theoretical_end_ms": theoretical_end_ms,
            "left_censored": left_censored,
            "right_censored": right_censored,
            "has_2025_member": False,
            "actual_2025_member_count": 0,
        })

        # Build event-level membership records.
        cluster_2025_count = 0

        for event in cluster_events:

            event_time = float(event["time"])

            distance = haversine_km(
                mainshock_lat,
                mainshock_lon,
                float(event["latitude"]),
                float(event["longitude"]),
            )

            time_difference_days = (
                abs(event_time - mainshock_time)
                / (24 * 60 * 60 * 1000)
            )

            event_datetime = pd.to_datetime(
                event_time, unit="ms", utc=True
            )

            is_2025 = (
                START_2025 <= event_datetime < END_2025
            )

            if is_2025:
                cluster_2025_count += 1

            membership_rows.append({
                "mainshock_id": mainshock_id,
                "mainshock_magnitude": cluster[
                    "mainshock_magnitude"
                ],
                "event_id": event["id"],
                "event_magnitude": event["magnitude"],
                "event_time_ms": event_time,
                "event_datetime": event_datetime,
                "distance_km": distance,
                "time_difference_days": time_difference_days,
                "is_mainshock": (
                    event["id"] == mainshock_id
                ),
                "is_2025_event": is_2025,
                "distance_window_km": cluster[
                    "distance_window_km"
                ],
                "time_window_days": cluster[
                    "time_window_days"
                ],
                "left_censored": left_censored,
                "right_censored": right_censored,
            })

        summary_row["has_2025_member"] = (
            cluster_2025_count > 0
        )

        summary_row["actual_2025_member_count"] = (
            cluster_2025_count
        )

        summary_rows.append(summary_row)

    summary_df = pd.DataFrame(summary_rows)
    membership_df = pd.DataFrame(membership_rows)

    # --------------------------------------------------
    # 2. Select clusters with actual 2025 members
    # --------------------------------------------------

    clusters_2025 = summary_df[
        summary_df["has_2025_member"]
    ].copy()

    memberships_2025 = membership_df[
        membership_df["is_2025_event"]
    ].copy()

    # All members belonging to clusters that contain
    # at least one 2025 event.
    members_of_2025_clusters = membership_df[
        membership_df["mainshock_id"].isin(
            clusters_2025["mainshock_id"]
        )
    ].copy()

    # --------------------------------------------------
    # 3. Calculate clustered and unclustered 2025 events
    # --------------------------------------------------

    events_2025 = df[
        (df["time"] >= int(START_2025.timestamp() * 1000))
        & (df["time"] < int(END_2025.timestamp() * 1000))
    ]

    all_2025_ids = set(events_2025["id"])

    clustered_2025_ids = set(
        memberships_2025["event_id"]
    )

    unclustered_2025_ids = (
        all_2025_ids - clustered_2025_ids
    )

    # --------------------------------------------------
    # 4. Print experiment results
    # --------------------------------------------------

    print("\n========== EXPERIMENT RESULTS ==========")

    print("\nTotal clusters:", len(summary_df))

    print(
        "Total events assigned to clusters:",
        len(membership_df)
    )

    print(
        "Clusters containing actual 2025 events:",
        len(clusters_2025)
    )

    print(
        "2025 earthquakes in clusters:",
        len(clustered_2025_ids)
    )

    print(
        "Total valid 2025 earthquakes:",
        len(all_2025_ids)
    )

    print(
        "Unclustered 2025 earthquakes:",
        len(unclustered_2025_ids)
    )

    if len(all_2025_ids) > 0:
        clustered_percentage = (
            len(clustered_2025_ids)
            / len(all_2025_ids)
            * 100
        )

        print(
            "Percentage of 2025 events clustered:",
            round(clustered_percentage, 2),
            "%"
        )

    print("\n========== CENSORING ANALYSIS ==========")

    print(
        "Left-censored clusters:",
        int(summary_df["left_censored"].sum())
    )

    print(
        "Right-censored clusters:",
        int(summary_df["right_censored"].sum())
    )

    print(
        "2025 clusters that are right-censored:",
        int(clusters_2025["right_censored"].sum())
    )

    print("\n========== TOP 10 LARGEST CLUSTERS ==========")

    top_clusters = summary_df.nlargest(
        10, "event_count"
    )

    print(
        top_clusters[
            [
                "mainshock_id",
                "mainshock_magnitude",
                "event_count",
                "actual_2025_member_count",
                "left_censored",
                "right_censored",
            ]
        ].to_string(index=False)
    )

    print("\n========== 2025 CLUSTER SIZE STATISTICS ==========")

    if not clusters_2025.empty:
        print(
            clusters_2025["event_count"].describe()
        )

    # --------------------------------------------------
    # 5. Save all experiment outputs
    # --------------------------------------------------

    summary_df.to_parquet(
        f"{OUTPUT_DIR}/all_cluster_summaries.parquet",
        index=False,
    )

    membership_df.to_parquet(
        f"{OUTPUT_DIR}/cluster_memberships.parquet",
        index=False,
    )

    clusters_2025.to_parquet(
        f"{OUTPUT_DIR}/clusters_related_to_2025.parquet",
        index=False,
    )

    memberships_2025.to_parquet(
        f"{OUTPUT_DIR}/2025_cluster_memberships.parquet",
        index=False,
    )

    members_of_2025_clusters.to_parquet(
        f"{OUTPUT_DIR}/all_members_of_2025_clusters.parquet",
        index=False,
    )

    unclustered_2025_df = events_2025[
        events_2025["id"].isin(unclustered_2025_ids)
    ].copy()

    unclustered_2025_df.to_parquet(
        f"{OUTPUT_DIR}/unclustered_2025_events.parquet",
        index=False,
    )

    print("\nSaved experiment outputs:")
    print("- all_cluster_summaries.parquet")
    print("- cluster_memberships.parquet")
    print("- clusters_related_to_2025.parquet")
    print("- 2025_cluster_memberships.parquet")
    print("- all_members_of_2025_clusters.parquet")
    print("- unclustered_2025_events.parquet")

    print("\nExperiment completed successfully.")


if __name__ == "__main__":
    main()
