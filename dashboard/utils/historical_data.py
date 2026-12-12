
import os
from pathlib import Path

import pandas as pd


def get_data_directory():
    """
    Resolve the data directory for local and Docker execution.
    """
    configured_path = os.getenv("HISTORICAL_DATA_DIR")

    if configured_path:
        return Path(configured_path)

    # Project root is two levels above this file.
    return Path(__file__).resolve().parents[2] / "data"


def load_parquet(filename, subdirectory):
    """
    Load a Parquet file from the historical data directory.
    """
    file_path = get_data_directory() / subdirectory / filename

    if not file_path.exists():
        raise FileNotFoundError(
            f"Required data file not found: {file_path}"
        )

    return pd.read_parquet(file_path)


def load_historical_catalogue():
    return load_parquet(
        "earthquakes_2022_2028_context.parquet",
        "historical"
    )


def load_2025_catalogue():
    return load_parquet(
        "earthquakes_2025.parquet",
        "historical"
    )


def load_2025_cluster_memberships():
    return load_parquet(
        "2025_cluster_memberships.parquet",
        "experiments"
    )


def load_2025_cluster_summaries():
    return load_parquet(
        "clusters_related_to_2025.parquet",
        "experiments"
    )


def load_all_members_of_2025_clusters():
    return load_parquet(
        "all_members_of_2025_clusters.parquet",
        "experiments"
    )


def load_unclustered_2025_events():
    return load_parquet(
        "unclustered_2025_events.parquet",
        "experiments"
    )


def attach_event_coordinates(memberships, catalogue=None):
    """
    Attach latitude and longitude to cluster memberships
    using the original earthquake catalogue.
    """
    if catalogue is None:
        catalogue = load_historical_catalogue()

    coordinates = catalogue[
        ["id", "latitude", "longitude"]
    ].drop_duplicates(subset=["id"])

    return memberships.merge(
        coordinates,
        left_on="event_id",
        right_on="id",
        how="left"
    ).drop(columns=["id"], errors="ignore")
