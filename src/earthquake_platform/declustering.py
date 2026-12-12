
"""Magnitude-dependent Gardner-Knopoff earthquake declustering."""

from math import radians, sin, cos, asin, sqrt


def haversine_km(lon1, lat1, lon2, lat2):
    """Calculate great-circle distance between two coordinates."""
    lon1, lat1, lon2, lat2 = map(
        radians, [lon1, lat1, lon2, lat2]
    )

    dlon = lon2 - lon1
    dlat = lat2 - lat1

    a = (
        sin(dlat / 2) ** 2
        + cos(lat1) * cos(lat2) * sin(dlon / 2) ** 2
    )

    return 6371.0088 * 2 * asin(sqrt(a))


def gardner_knopoff_windows(magnitude):
    """
    Calculate the original Gardner-Knopoff magnitude-dependent
    spatial and temporal windows.

    Returns:
        distance_km: Spatial window in kilometres.
        time_days: Temporal window in days.
    """

    magnitude = float(magnitude)

    distance_km = 10 ** (0.1238 * magnitude + 0.983)

    if magnitude < 6.5:
        time_days = 10 ** (0.5409 * magnitude - 0.547)
    else:
        time_days = 10 ** (0.032 * magnitude + 2.7389)

    return distance_km, time_days


def gardner_knopoff_declustering(events):
    """
    Apply a simplified Gardner-Knopoff window-based
    declustering procedure.

    The largest remaining earthquake is selected as a
    mainshock. Smaller events within its magnitude-dependent
    space-time window are assigned to its cluster.

    Events are assigned at most once.

    Returns:
        List of clusters, each containing a mainshock and
        its dependent events.

    Note:
        This is a simplified implementation. It is not a
        complete reproduction of every published GK variant.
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

            if not all(map(
                lambda value: value == value
                and abs(value) != float("inf"),
                [magnitude, longitude, latitude]
            )):
                continue

            if not (-180 <= longitude <= 180):
                continue

            if not (-90 <= latitude <= 90):
                continue

            valid.append(event)

        except (TypeError, ValueError, OverflowError):
            continue

    # Process largest events first.
    ordered = sorted(
        valid,
        key=lambda event: float(event["magnitude"]),
        reverse=True
    )

    assigned = set()
    clusters = []

    for mainshock in ordered:

        mainshock_id = mainshock["id"]

        if mainshock_id in assigned:
            continue

        mainshock_mag = float(mainshock["magnitude"])
        mainshock_time = int(mainshock["time"])

        distance_window, time_window_days = (
            gardner_knopoff_windows(mainshock_mag)
        )

        time_window_ms = (
            time_window_days * 24 * 60 * 60 * 1000
        )

        members = [mainshock]

        for event in ordered:

            event_id = event["id"]

            if event_id in assigned or event_id == mainshock_id:
                continue

            event_mag = float(event["magnitude"])

            # Only smaller events can be dependent events.
            if event_mag >= mainshock_mag:
                continue

            event_time = int(event["time"])

            # Use absolute time difference.
            time_difference = abs(
                event_time - mainshock_time
            )

            if time_difference > time_window_ms:
                continue

            distance = haversine_km(
                float(mainshock["longitude"]),
                float(mainshock["latitude"]),
                float(event["longitude"]),
                float(event["latitude"])
            )

            if distance <= distance_window:
                members.append(event)

        # Assign only clusters with at least two events.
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
            "distance_window_km": distance_window,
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
