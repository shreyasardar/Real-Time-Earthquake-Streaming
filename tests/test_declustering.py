
from earthquake_platform.declustering import (
    gardner_knopoff_windows,
    gardner_knopoff_declustering,
)


def test_gardner_knopoff_windows():
    distance, days = gardner_knopoff_windows(5.0)
    assert distance > 0
    assert days > 0


def test_larger_magnitude_has_larger_spatial_window():
    small, _ = gardner_knopoff_windows(3.0)
    large, _ = gardner_knopoff_windows(6.0)
    assert large > small


def test_larger_magnitude_has_larger_time_window():
    _, small = gardner_knopoff_windows(3.0)
    _, large = gardner_knopoff_windows(6.0)
    assert large > small


def test_gardner_knopoff_detects_cluster():
    events = [
        {
            "id": "mainshock",
            "magnitude": 5.0,
            "time": 1000000000000,
            "longitude": 70.0,
            "latitude": 30.0,
        },
        {
            "id": "aftershock",
            "magnitude": 3.5,
            "time": 1000003600000,
            "longitude": 70.1,
            "latitude": 30.1,
        },
        {
            "id": "unrelated",
            "magnitude": 3.0,
            "time": 1000003600000,
            "longitude": 120.0,
            "latitude": 40.0,
        },
    ]

    clusters = gardner_knopoff_declustering(events)

    assert len(clusters) == 1
    assert clusters[0]["mainshock_id"] == "mainshock"
    assert clusters[0]["event_count"] == 2


def test_each_event_is_assigned_at_most_once():
    events = [
        {
            "id": "mainshock",
            "magnitude": 6.0,
            "time": 1000000000000,
            "longitude": 70.0,
            "latitude": 30.0,
        },
        {
            "id": "aftershock",
            "magnitude": 3.0,
            "time": 1000003600000,
            "longitude": 70.1,
            "latitude": 30.1,
        },
    ]

    clusters = gardner_knopoff_declustering(events)

    all_ids = [
        event["id"]
        for cluster in clusters
        for event in cluster["events"]
    ]

    assert len(all_ids) == len(set(all_ids))
