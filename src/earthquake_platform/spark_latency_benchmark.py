
"""Separate Kafka-to-Gold latency benchmark using Spark Structured Streaming."""

import logging
import os
import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    current_timestamp,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    TimestampType,
)

from delta import configure_spark_with_delta_pip
from earthquake_platform.schemas import EARTHQUAKE_SCHEMA


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

KAFKA_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC", "earthquakes-latency-benchmark"
)

MINIO_ENDPOINT = os.getenv(
    "MINIO_ENDPOINT", "http://minio:9000"
)

MINIO_ACCESS_KEY = os.getenv(
    "MINIO_ACCESS_KEY", "minioadmin"
)

MINIO_SECRET_KEY = os.getenv(
    "MINIO_SECRET_KEY", "minioadmin"
)

BUCKET = os.getenv(
    "MINIO_BUCKET", "earthquake-data"
)

RUN_ID = os.getenv(
    "BENCHMARK_RUN_ID", str(uuid.uuid4())
)

ROOT = f"s3a://{BUCKET}/lakehouse/benchmark_latency/{RUN_ID}"

BRONZE_PATH = f"{ROOT}/bronze"
SILVER_PATH = f"{ROOT}/silver"
GOLD_PATH = f"{ROOT}/gold"
METRICS_PATH = f"{ROOT}/latency_metrics"

CHECKPOINT_PATH = (
    f"s3a://{BUCKET}/checkpoints/latency-benchmark/{RUN_ID}"
)

LOG = logging.getLogger("earthquake-latency-benchmark")


# --------------------------------------------------
# LATENCY METRICS SCHEMA
# --------------------------------------------------

METRICS_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("event_id", StringType(), True),
    StructField("kafka_partition", LongType(), True),
    StructField("kafka_offset", LongType(), True),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("gold_commit_completed_at", TimestampType(), False),
    StructField("latency_ms", DoubleType(), True),
])


# --------------------------------------------------
# SPARK SESSION
# --------------------------------------------------

def build_spark():

    builder = (
        SparkSession.builder
        .appName("EarthquakeLatencyBenchmark")

        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )

        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )

        .config(
            "spark.hadoop.fs.s3a.endpoint",
            MINIO_ENDPOINT
        )

        .config(
            "spark.hadoop.fs.s3a.access.key",
            MINIO_ACCESS_KEY
        )

        .config(
            "spark.hadoop.fs.s3a.secret.key",
            MINIO_SECRET_KEY
        )

        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true"
        )

        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            "false"
        )

        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem"
        )

        .config(
            "spark.sql.shuffle.partitions",
            "4"
        )
    )

    extra_packages = [
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0",
        "org.apache.hadoop:hadoop-aws:3.4.1",
    ]

    return configure_spark_with_delta_pip(
        builder,
        extra_packages=extra_packages
    ).getOrCreate()


# --------------------------------------------------
# PROCESS EACH MICRO-BATCH
# --------------------------------------------------

def process_batch(batch_df, batch_id, spark):

    if batch_df.isEmpty():
        LOG.info("Batch %s is empty.", batch_id)
        return

    LOG.info("Processing benchmark batch %s", batch_id)

    # 1. BRONZE: Persist parsed events and Kafka metadata.

    (
        batch_df.write
        .format("delta")
        .mode("append")
        .save(BRONZE_PATH)
    )

    # 2. SILVER: Validate and deduplicate.

    cleaned = (
        batch_df
        .filter(col("id").isNotNull())
        .filter(col("time").isNotNull())
        .filter(col("magnitude").isNotNull())
        .filter(col("longitude").between(-180, 180))
        .filter(col("latitude").between(-90, 90))
        .filter(
            col("depth").isNull()
            | (col("depth") >= -10)
        )
        .dropDuplicates(["id"])
        .withColumn(
            "silver_processed_at",
            current_timestamp()
        )
    )

    (
        cleaned.write
        .format("delta")
        .mode("append")
        .save(SILVER_PATH)
    )

    # 3. GOLD: Write validated event records.
    # This is a benchmark Gold event table, not the
    # production candidate-cluster Gold table.

    gold = cleaned

    # Capture event metadata before the Gold write.
    event_metadata = (
        gold.select(
            col("id").alias("event_id"),
            col("kafka_partition"),
            col("kafka_offset"),
            col("kafka_timestamp"),
        )
        .collect()
    )

    (
        gold.write
        .format("delta")
        .mode("append")
        .save(GOLD_PATH)
    )

    # The Gold Delta write has completed successfully.
    gold_completed_at = datetime.now(timezone.utc)

    # 4. Calculate Kafka-to-Gold latency for each event.

    metric_rows = []

    for event in event_metadata:

        kafka_timestamp = event["kafka_timestamp"]

        if kafka_timestamp is None:
            continue

        if kafka_timestamp.tzinfo is None:
            kafka_timestamp = kafka_timestamp.replace(
                tzinfo=timezone.utc
            )

        latency_ms = (
            gold_completed_at - kafka_timestamp
        ).total_seconds() * 1000

        metric_rows.append((
            RUN_ID,
            event["event_id"],
            int(event["kafka_partition"]),
            int(event["kafka_offset"]),
            kafka_timestamp,
            gold_completed_at,
            float(latency_ms),
        ))

    if metric_rows:

        metrics_df = spark.createDataFrame(
            metric_rows,
            schema=METRICS_SCHEMA
        )

        (
            metrics_df.write
            .format("delta")
            .mode("append")
            .save(METRICS_PATH)
        )

    LOG.info(
        "Batch %s completed | Valid events: %d | "
        "Gold commit: %s | Metrics recorded: %d",
        batch_id,
        len(event_metadata),
        gold_completed_at.isoformat(),
        len(metric_rows),
    )


# --------------------------------------------------
# MAIN STREAMING APPLICATION
# --------------------------------------------------

def main():

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s"
    )

    LOG.info("Starting latency benchmark")
    LOG.info("Run ID: %s", RUN_ID)
    LOG.info("Kafka topic: %s", KAFKA_TOPIC)
    LOG.info("Gold path: %s", GOLD_PATH)

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("kafka.group.id", f"earthquake-latency-{RUN_ID}")
        .load()
    )

    parsed = (
        kafka.select(
            from_json(
                col("value").cast("string"),
                EARTHQUAKE_SCHEMA
            ).alias("event"),
            col("timestamp").alias("kafka_timestamp"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
        )
        .filter(col("event").isNotNull())
        .select(
            "event.*",
            "kafka_timestamp",
            "kafka_partition",
            "kafka_offset",
        )
    )

    query = (
        parsed.writeStream
        .foreachBatch(
            lambda df, batch_id:
                process_batch(df, batch_id, spark)
        )
        .option(
            "checkpointLocation",
            CHECKPOINT_PATH
        )
        .trigger(processingTime="5 seconds")
        .start()
    )

    LOG.info("Latency benchmark Spark stream is running.")

    query.awaitTermination()


if __name__ == "__main__":
    main()
