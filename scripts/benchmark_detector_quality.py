
import sys
import json
import math
import time
from pathlib import Path
from collections import defaultdict

import pandas as pd

sys.path.insert(0, "src")

from earthquake_platform.clustering import candidate_clusters
from earthquake_platform.declustering import (
    gardner_knopoff_declustering
)

# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

INPUT_FILE = Path("data/historical/earthquakes_2025.parquet")
OUTPUT_DIR = Path("data/benchmarks")

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

HOLDOUT_FRACTION = 0.10


# --------------------------------------------------
# PAIR-LEVEL EVALUATION
# --------------------------------------------------

def choose_two(n):
    return n * (n - 1) // 2


def build_event_cluster_map(clusters):
    event_to_cluster = {}

    for cluster_index, cluster in enumerate(clusters):
        for event in cluster["events"]:
            event_to_cluster[event["id"]] = cluster_index

    return event_to_cluster


def evaluate_pair_agreement(predicted, reference):

    predicted_map = build_event_cluster_map(predicted)
    reference_map = build_event_cluster_map(reference)

    predicted_pairs = sum(
        choose_two(cluster["event_count"])
        for cluster in predicted
    )

    reference_pairs = sum(
        choose_two(cluster["event_count"])
        for cluster in reference
    )

    # Count event overlaps between predicted and reference clusters.
    intersections = defaultdict(int)

    for event_id, predicted_cluster in predicted_map.items():

        reference_cluster = reference_map.get(event_id)

        if reference_cluster is not None:
            intersections[
                (predicted_cluster, reference_cluster)
            ] += 1

    # Pairs grouped together by both algorithms.
    true_positive = sum(
        choose_two(overlap)
        for overlap in intersections.values()
    )

    false_positive = predicted_pairs - true_positive
    false_negative = reference_pairs - true_positive

    precision = (
        true_positive / predicted_pairs
        if predicted_pairs else 0.0
    )

    recall = (
        true_positive / reference_pairs
        if reference_pairs else 0.0
    )

    f1 = (
        2 * precision * recall / (precision + recall)
        if precision + recall else 0.0
    )

    return {
        "true_positive_pairs": true_positive,
        "false_positive_pairs": false_positive,
        "false_negative_pairs": false_negative,
        "predicted_pairs": predicted_pairs,
        "reference_pairs": reference_pairs,
        "precision": precision,
        "recall": recall,
        "f1_score": f1,
        "predicted_cluster_count": len(predicted),
        "reference_cluster_count": len(reference),
        "predicted_clustered_events": len(predicted_map),
        "reference_clustered_events": len(reference_map),
    }


# --------------------------------------------------
# MAIN BENCHMARK
# --------------------------------------------------

def main():

    print("Loading 2025 earthquake dataset...")

    df = pd.read_parquet(INPUT_FILE)

    df["time"] = pd.to_numeric(
        df["time"], errors="coerce"
    )

    df = df.dropna(
        subset=[
            "id",
            "time",
            "magnitude",
            "longitude",
            "latitude"
        ]
    )

    df = df.sort_values("time").reset_index(drop=True)

    # Latest chronological 10% is held out.
    holdout_size = max(
        1000,
        math.ceil(len(df) * HOLDOUT_FRACTION)
    )

    holdout = df.tail(holdout_size).copy()

    events = holdout.to_dict(orient="records")

    print("\n========== EVALUATION DATA ==========")
    print("Total valid 2025 records:", len(df))
    print("Held-out events:", len(events))

    print(
        "Holdout start:",
        pd.to_datetime(
            holdout["time"].min(), unit="ms", utc=True
        )
    )

    print(
        "Holdout end:",
        pd.to_datetime(
            holdout["time"].max(), unit="ms", utc=True
        )
    )

    # --------------------------------------------------
    # CANDIDATE DETECTOR
    # --------------------------------------------------

    print("\nRunning candidate detector...")

    start = time.perf_counter()

    predicted = candidate_clusters(events)

    candidate_time = time.perf_counter() - start

    # --------------------------------------------------
    # REFERENCE DETECTOR
    # --------------------------------------------------

    print("Running Gardner-Knopoff reference...")

    start = time.perf_counter()

    reference = gardner_knopoff_declustering(events)

    reference_time = time.perf_counter() - start

    # --------------------------------------------------
    # METRICS
    # --------------------------------------------------

    results = evaluate_pair_agreement(
        predicted,
        reference
    )

    results.update({
        "dataset": str(INPUT_FILE),
        "evaluation_method": "event-pair agreement",
        "reference_method": "simplified Gardner-Knopoff",
        "holdout_fraction": HOLDOUT_FRACTION,
        "holdout_events": len(events),
        "holdout_start_time_ms": int(holdout["time"].min()),
        "holdout_end_time_ms": int(holdout["time"].max()),
        "candidate_execution_seconds": candidate_time,
        "reference_execution_seconds": reference_time,
    })

    # --------------------------------------------------
    # SAVE RESULTS
    # --------------------------------------------------

    csv_path = OUTPUT_DIR / "detector_quality_benchmark.csv"
    json_path = OUTPUT_DIR / "detector_quality_benchmark.json"

    pd.DataFrame([results]).to_csv(
        csv_path, index=False
    )

    with open(json_path, "w", encoding="utf-8") as file:
        json.dump(results, file, indent=4)

    # --------------------------------------------------
    # DISPLAY RESULTS
    # --------------------------------------------------

    print("\n========== DETECTOR QUALITY RESULTS ==========")

    for key, value in results.items():

        if isinstance(value, float):
            print(f"{key}: {value:.4f}")
        else:
            print(f"{key}: {value}")

    print("\nCSV saved:", csv_path)
    print("JSON saved:", json_path)

    print("\n==============================================")


if __name__ == "__main__":
    main()
