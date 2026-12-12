
"""Spatially indexed Gardner-Knopoff declustering."""

import numpy as np
from sklearn.neighbors import BallTree

from earthquake_platform.declustering import gardner_knopoff_windows

EARTH_RADIUS_KM = 6371.0088


def gardner_knopoff_declustering_optimized(events):
    """
    Use BallTree to reduce unnecessary spatial distance checks.

    Keeps the same simplified greedy assignment rules as the
    original Gardner-Knopoff implementation.
    """

    valid = []

    for event in events:
        try:
            if not event.get("id"):
                continue

            if any(
                event.get(field) is None
                for field in ("time", "longitude", "latitude", "magnitude")
            ):
                continue

            magnitude = float(event["magnitude"])
            longitude = float(event["longitude"])
            latitude = float(event["latitude"])
            event_time = int(event["time"])

            if not np.isfinite([magnitude, longitude, latitude]).all():
                continue

            if not (-180 <= longitude <= 180):
                continue

            if not (-90 <= latitude <= 90):
                continue

            valid.append(event)

        except (TypeError, ValueError, OverflowError):
            continue

    if len(valid) < 2:
        return []

    # Sort largest earthquakes first.
    ordered = sorted(
        valid,
        key=lambda event: float(event["magnitude"]),
        reverse=True
    )

    # BallTree expects coordinates in radians: [latitude, longitude].
    coordinates = np.radians([
        [float(event["latitude"]), float(event["longitude"])]
        for event in ordered
    ])

    tree = BallTree(coordinates, metric="haversine")

    assigned = set()
    clusters = []

    for mainshock_index, mainshock in enumerate(ordered):

        mainshock_id = mainshock["id"]

        if mainshock_id in assigned:
            continue

        mainshock_mag = float(mainshock["magnitude"])
        mainshock_time = int(mainshock["time"])

        distance_window_km, time_window_days = (
            gardner_knopoff_windows(mainshock_mag)
        )

        radius_radians = distance_window_km / EARTH_RADIUS_KM

        time_window_ms = (
            time_window_days * 24 * 60 * 60 * 1000
        )

        nearby_indices = tree.query_radius(
            coordinates[mainshock_index:mainshock_index + 1],
            r=radius_radians
        )[0]

        members = [mainshock]

        for candidate_index in nearby_indices:

            if candidate_index == mainshock_index:
                continue

            event = ordered[candidate_index]
            event_id = event["id"]

            if event_id in assigned:
                continue

            event_mag = float(event["magnitude"])

            if event_mag >= mainshock_mag:
                continue

            time_difference = abs(
                int(event["time"]) - mainshock_time
            )

            if time_difference > time_window_ms:
                continue

            members.append(event)

        if len(members) < 2:
            assigned.add(mainshock_id)
            continue

        for event in members:
            assigned.add(event["id"])

        longitudes = [
            float(event["longitude"]) for event in members
        ]
        latitudes = [
            float(event["latitude"]) for event in members
        ]
        times = [
            int(event["time"]) for event in members
        ]

        clusters.append({
            "mainshock_id": mainshock_id,
            "mainshock_magnitude": mainshock_mag,
            "event_count": len(members),
            "potential_aftershock_count": len(members) - 1,
            "distance_window_km": distance_window_km,
            "time_window_days": time_window_days,
            "min_longitude": min(longitudes),
            "max_longitude": max(longitudes),
            "min_latitude": min(latitudes),
            "max_latitude": max(latitudes),
            "start_time_ms": min(times),
            "end_time_ms": max(times),
            "events": members,
        })

    return clusters
