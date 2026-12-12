
from pathlib import Path
import csv
import json
import math
import pyarrow.parquet as pq

# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

INPUT_FILE = Path(
    "data/historical/earthquakes_2022_2028_context.parquet"
)

OUTPUT_DIR = Path("data/benchmarks")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

BATCH_SIZE = 5000


def is_null(value):
    if value is None:
        return True

    if isinstance(value, float) and math.isnan(value):
        return True

    return False


def is_valid_coordinate(value, lower, upper):
    return (
        not is_null(value)
        and lower <= value <= upper
    )


# --------------------------------------------------
# INITIALIZE METRICS
# --------------------------------------------------

def main():

    parquet = pq.ParquetFile(INPUT_FILE)

    metrics = {
        "total_records": 0,
        "null_ids": 0,
        "null_timestamps": 0,
        "null_magnitudes": 0,
        "invalid_longitudes": 0,
        "invalid_latitudes": 0,
        "invalid_depths": 0,
        "duplicates": 0,
        "retained_after_validation": 0,
        "retained_after_deduplication": 0,
    }

    seen_ids = set()

    # --------------------------------------------------
    # PROCESS DATA IN SMALL BATCHES
    # --------------------------------------------------

    for batch in parquet.iter_batches(
        batch_size=BATCH_SIZE
    ):

        rows = batch.to_pylist()

        for row in rows:

            metrics["total_records"] += 1

            event_id = row["id"]
            event_time = row["time"]
            magnitude = row["magnitude"]
            longitude = row["longitude"]
            latitude = row["latitude"]
            depth = row["depth"]

            # Independent quality checks
            if is_null(event_id):
                metrics["null_ids"] += 1

            if is_null(event_time):
                metrics["null_timestamps"] += 1

            if is_null(magnitude):
                metrics["null_magnitudes"] += 1

            if not is_valid_coordinate(
                longitude, -180, 180
            ):
                metrics["invalid_longitudes"] += 1

            if not is_valid_coordinate(
                latitude, -90, 90
            ):
                metrics["invalid_latitudes"] += 1

            if (
                not is_null(depth)
                and depth < -10
            ):
                metrics["invalid_depths"] += 1

            # Apply the actual Silver validation rules.
            # Note: magnitude is intentionally NOT filtered.

            if is_null(event_id):
                continue

            if is_null(event_time):
                continue

            if not is_valid_coordinate(
                longitude, -180, 180
            ):
                continue

            if not is_valid_coordinate(
                latitude, -90, 90
            ):
                continue

            if (
                not is_null(depth)
                and depth < -10
            ):
                continue

            metrics["retained_after_validation"] += 1

            # Match dropDuplicates(["id"]) semantics
            if event_id in seen_ids:
                metrics["duplicates"] += 1
                continue

            seen_ids.add(event_id)

            metrics["retained_after_deduplication"] += 1

    # --------------------------------------------------
    # CALCULATE FINAL METRICS
    # --------------------------------------------------

    total = metrics["total_records"]
    retained = metrics["retained_after_deduplication"]

    rejected = total - retained

    metrics["rejected_records"] = rejected

    metrics["retention_percentage"] = (
        retained / total * 100 if total else 0
    )

    metrics["rejection_percentage"] = (
        rejected / total * 100 if total else 0
    )

    metrics["duplicate_removal_percentage"] = (
        metrics["duplicates"]
        / metrics["retained_after_validation"] * 100
        if metrics["retained_after_validation"] else 0
    )

    # --------------------------------------------------
    # SAVE CSV
    # --------------------------------------------------

    csv_path = OUTPUT_DIR / "data_quality_benchmark.csv"

    with open(
        csv_path,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.writer(file)

        writer.writerow(["metric", "value"])

        for key, value in metrics.items():
            writer.writerow([key, value])

    # --------------------------------------------------
    # SAVE JSON
    # --------------------------------------------------

    json_path = OUTPUT_DIR / "data_quality_benchmark.json"

    with open(
        json_path,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(metrics, file, indent=4)

    # --------------------------------------------------
    # DISPLAY RESULTS
    # --------------------------------------------------

    print("\n========== DATA QUALITY BENCHMARK ==========\n")

    for key, value in metrics.items():

        if isinstance(value, float):
            print(f"{key}: {value:.2f}")
        else:
            print(f"{key}: {value}")

    print("\nCSV saved:", csv_path)
    print("JSON saved:", json_path)

    print("\n============================================")


if __name__ == "__main__":
    main()
