
import argparse
import csv
import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_DATA = (
    PROJECT_ROOT
    / "data"
    / "historical"
    / "earthquakes_2022_2028_context.parquet"
)

DEFAULT_OUTPUT = (
    PROJECT_ROOT
    / "data"
    / "benchmarks"
    / "kafka_throughput.csv"
)

DEFAULT_TOPIC = "earthquakes-benchmark"


def clean_value(value):
    """Convert Pandas/NumPy values into JSON-compatible values."""
    if pd.isna(value):
        return None

    if hasattr(value, "item"):
        return value.item()

    return value


def load_events(path, limit=None):
    print(f"Loading historical catalogue: {path}")

    df = pd.read_parquet(path)

    required_columns = [
        "id",
        "magnitude",
        "place",
        "time",
        "longitude",
        "latitude",
        "depth",
        "event_type",
        "status",
        "url",
        "source_updated",
    ]

    missing = [
        column for column in required_columns
        if column not in df.columns
    ]

    if missing:
        raise ValueError(f"Missing columns: {missing}")

    df = df.dropna(subset=["id", "time"])
    df = df.sort_values("time").reset_index(drop=True)

    if limit:
        df = df.head(limit)

    print(f"Events selected: {len(df):,}")

    return df


def create_producer(bootstrap_servers):
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        value_serializer=lambda value: json.dumps(
            value,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8"),
        acks="all",
        retries=10,
        max_in_flight_requests_per_connection=5,
        linger_ms=5,
        batch_size=32768,
    )


def replay(args):
    events = load_events(args.input, args.limit)

    run_id = str(uuid.uuid4())

    producer = create_producer(args.bootstrap_servers)

    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    successful = 0
    failed = 0
    pending = []

    start_time = time.perf_counter()
    next_send_time = start_time

    print("\nStarting Kafka replay")
    print(f"Topic: {args.topic}")
    print(f"Run ID: {run_id}")
    print(f"Target rate: {args.target_rate or 'Maximum available'} events/sec")

    try:
        for row in events.itertuples(index=False):
            if args.target_rate:
                now = time.perf_counter()

                if now < next_send_time:
                    time.sleep(next_send_time - now)

                next_send_time += 1.0 / args.target_rate

            event = {
                "id": str(row.id),
                "magnitude": clean_value(row.magnitude),
                "place": clean_value(row.place),
                "time": int(row.time),
                "longitude": clean_value(row.longitude),
                "latitude": clean_value(row.latitude),
                "depth": clean_value(row.depth),
                "event_type": clean_value(row.event_type),
                "status": clean_value(row.status),
                "url": clean_value(row.url),
                "source_updated": clean_value(row.source_updated),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "source_feed": f"historical-benchmark:{run_id}",
            }

            try:
                future = producer.send(
                    args.topic,
                    value=event,
                )
                pending.append(future)

            except Exception as error:
                failed += 1
                print(f"Publish error for {row.id}: {error}")

            if len(pending) >= args.batch_size:
                for future in pending:
                    try:
                        future.get(timeout=60)
                        successful += 1
                    except Exception as error:
                        failed += 1
                        print(f"Kafka acknowledgement error: {error}")

                pending.clear()

                elapsed = time.perf_counter() - start_time
                print(
                    f"Progress: {successful + failed:,}/"
                    f"{len(events):,} | "
                    f"Successful: {successful:,} | "
                    f"Failed: {failed:,} | "
                    f"Elapsed: {elapsed:.2f}s"
                )

        producer.flush()

        for future in pending:
            try:
                future.get(timeout=60)
                successful += 1
            except Exception as error:
                failed += 1
                print(f"Kafka acknowledgement error: {error}")

    finally:
        producer.close()

    elapsed = time.perf_counter() - start_time

    throughput = successful / elapsed if elapsed > 0 else 0

    result = {
        "run_id": run_id,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "topic": args.topic,
        "target_rate_events_per_sec": args.target_rate or "maximum",
        "events_selected": len(events),
        "events_published": successful,
        "events_failed": failed,
        "duration_seconds": round(elapsed, 4),
        "throughput_events_per_sec": round(throughput, 4),
        "success_rate_percent": round(
            successful / len(events) * 100, 4
        ) if len(events) else 0,
    }

    write_header = not output_path.exists()

    with output_path.open(
        "a",
        newline="",
        encoding="utf-8",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=result.keys(),
        )

        if write_header:
            writer.writeheader()

        writer.writerow(result)

    print("\n========== BENCHMARK RESULT ==========")

    for key, value in result.items():
        print(f"{key}: {value}")

    print(f"\nResults saved to: {output_path}")


def main():
    parser = argparse.ArgumentParser(
        description="Replay historical earthquakes into Kafka."
    )

    parser.add_argument(
        "--input",
        default=str(DEFAULT_DATA),
    )

    parser.add_argument(
        "--output",
        default=str(DEFAULT_OUTPUT),
    )

    parser.add_argument(
        "--topic",
        default=DEFAULT_TOPIC,
    )

    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            "localhost:9092",
        ),
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional maximum number of events.",
    )

    parser.add_argument(
        "--target-rate",
        type=float,
        default=None,
        help="Optional publishing rate in events per second.",
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
    )

    args = parser.parse_args()

    if args.target_rate is not None and args.target_rate <= 0:
        parser.error("--target-rate must be positive")

    if args.batch_size <= 0:
        parser.error("--batch-size must be positive")

    replay(args)


if __name__ == "__main__":
    main()
