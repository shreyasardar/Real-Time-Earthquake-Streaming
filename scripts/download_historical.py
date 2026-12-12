
"""
Download historical earthquake records from the USGS FDSN Event API.
Save normalized records as Parquet for offline research.
"""

import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

USGS_API = "https://earthquake.usgs.gov/fdsnws/event/1/query"

START_DATE = datetime(2022, 1, 1, tzinfo=timezone.utc)
END_DATE = datetime(2029, 1, 1, tzinfo=timezone.utc)

MIN_MAGNITUDE = 2.5
WINDOW_DAYS = 30

OUTPUT_DIR = Path("data/historical")
OUTPUT_FILE = OUTPUT_DIR / "earthquakes_2022_2028_context.parquet"

TIMEOUT = 60

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

LOG = logging.getLogger("historical-downloader")


def fetch_window(session, start, end):
    """Fetch one date window from the USGS API."""

    params = {
        "format": "geojson",
        "starttime": start.strftime("%Y-%m-%dT%H:%M:%S"),
        "endtime": end.strftime("%Y-%m-%dT%H:%M:%S"),
        "minmagnitude": MIN_MAGNITUDE,
        "orderby": "time-asc",
        "limit": 20000,
    }

    response = session.get(
        USGS_API,
        params=params,
        timeout=TIMEOUT,
    )

    response.raise_for_status()

    payload = response.json()

    if payload.get("metadata", {}).get("status") != 200:
        raise RuntimeError("USGS API returned an unsuccessful status")

    records = []

    for feature in payload.get("features", []):
        properties = feature.get("properties") or {}
        geometry = feature.get("geometry") or {}
        coordinates = geometry.get("coordinates") or []

        if len(coordinates) < 3:
            continue

        records.append({
            "id": feature.get("id"),
            "magnitude": properties.get("mag"),
            "place": properties.get("place"),
            "time": properties.get("time"),
            "longitude": coordinates[0],
            "latitude": coordinates[1],
            "depth": coordinates[2],
            "event_type": properties.get("type"),
            "status": properties.get("status"),
            "url": properties.get("url"),
            "source_updated": properties.get("updated"),
        })

    return records


def download_historical_data():
    """Download the complete configured date range in windows."""

    all_records = []

    current = START_DATE

    with requests.Session() as session:
        while current < END_DATE:
            window_end = min(
                current + timedelta(days=WINDOW_DAYS),
                END_DATE,
            )

            LOG.info(
                "Downloading %s to %s",
                current.date(),
                window_end.date(),
            )

            records = fetch_window(
                session,
                current,
                window_end,
            )

            LOG.info("Received %d records", len(records))

            all_records.extend(records)

            current = window_end

    if not all_records:
        raise RuntimeError("No earthquake records were downloaded")

    df = pd.DataFrame(all_records)

    # Remove duplicate events at adjacent window boundaries.
    df = df.drop_duplicates(subset=["id"])

    # Keep events with valid identifiers.
    df = df.dropna(subset=["id"])

    df["time"] = pd.to_numeric(df["time"], errors="coerce")
    df["magnitude"] = pd.to_numeric(
        df["magnitude"], errors="coerce"
    )

    df = df.dropna(subset=["time", "magnitude"])

    df = df.sort_values("time").reset_index(drop=True)

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    df.to_parquet(
        OUTPUT_FILE,
        index=False,
        compression="snappy",
    )

    LOG.info("Download complete")
    LOG.info("Total unique events: %d", len(df))
    LOG.info("Saved dataset: %s", OUTPUT_FILE.resolve())

    print("\nDataset summary")
    print("-------------------------")
    print("Total earthquakes:", len(df))
    print("Minimum magnitude:", df["magnitude"].min())
    print("Maximum magnitude:", df["magnitude"].max())
    print("Date range:", df["time"].min(), "to", df["time"].max())
    print("Output:", OUTPUT_FILE)


if __name__ == "__main__":
    download_historical_data()
