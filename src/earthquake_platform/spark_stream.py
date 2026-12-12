
"""Kafka -> Bronze -> Silver -> Gold using Spark Structured Streaming and Delta."""

import logging
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    current_timestamp,
    to_date,
    when,
    lit,
    expr,
    count,
    sum as spark_sum,
    countDistinct,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    LongType,
)
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable

from earthquake_platform.clustering import candidate_clusters
from earthquake_platform.schemas import EARTHQUAKE_SCHEMA


# --------------------------------------------------
# LOGGING
# --------------------------------------------------

LOG = logging.getLogger("earthquake-spark")


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

KAFKA_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC", "earthquakes"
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

ROOT = f"s3a://{BUCKET}/lakehouse"

CHECKPOINT = os.getenv(
    "SPARK_CHECKPOINT",
    f"s3a://{BUCKET}/checkpoints/earthquakes"
)

MAX_DAYS = int(os.getenv("MAX_TIME_DAYS", "7"))

MAX_DISTANCE_KM = float(
    os.getenv("MAX_DISTANCE_KM", "100")
)

MIN_CLUSTER_EVENTS = int(
    os.getenv("MINIMUM_CLUSTER_EVENTS", "2")
)


# --------------------------------------------------
# EXPLICIT GOLD SCHEMAS
# --------------------------------------------------

CLUSTER_SCHEMA = StructType([
    StructField("cluster_id", StringType(), False),
    StructField("mainshock_id", StringType(), False),
    StructField("mainshock_magnitude", DoubleType(), True),
    StructField("event_count", LongType(), True),
    StructField("potential_aftershock_count", LongType(), True),
    StructField("min_longitude", DoubleType(), True),
    StructField("max_longitude", DoubleType(), True),
    StructField("min_latitude", DoubleType(), True),
    StructField("max_latitude", DoubleType(), True),
    StructField("start_time_ms", LongType(), True),
    StructField("end_time_ms", LongType(), True),
    StructField("refreshed_at", StringType(), True),
])

MEMBERSHIP_SCHEMA = StructType([
    StructField("cluster_id", StringType(), False),
    StructField("event_id", StringType(), False),
    StructField("magnitude", DoubleType(), True),
    StructField("event_time_ms", LongType(), True),
    StructField("place", StringType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("depth", DoubleType(), True),
])


# --------------------------------------------------
# SPARK SESSION
# --------------------------------------------------

def build_spark():

    builder = (
        SparkSession.builder
        .appName("EarthquakeLakehouse")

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
# DATA QUALITY MONITORING
# --------------------------------------------------

def log_data_quality(batch_df, batch_id):

    metrics = batch_df.agg(

        count("*").alias("total"),

        spark_sum(
            when(col("id").isNull(), 1).otherwise(0)
        ).alias("null_ids"),

        spark_sum(
            when(col("time").isNull(), 1).otherwise(0)
        ).alias("null_times"),

        spark_sum(
            when(col("magnitude").isNull(), 1).otherwise(0)
        ).alias("null_magnitudes"),

        spark_sum(
            when(
                col("longitude").isNull()
                | ~col("longitude").between(-180, 180),
                1
            ).otherwise(0)
        ).alias("invalid_longitudes"),

        spark_sum(
            when(
                col("latitude").isNull()
                | ~col("latitude").between(-90, 90),
                1
            ).otherwise(0)
        ).alias("invalid_latitudes"),

        spark_sum(
            when(
                col("depth").isNotNull()
                & (col("depth") < -10),
                1
            ).otherwise(0)
        ).alias("invalid_depths"),

        countDistinct("id").alias("unique_ids"),

    ).first()

    total = metrics["total"] or 0
    unique_ids = metrics["unique_ids"] or 0

    duplicates = total - unique_ids

    LOG.info(
        """
        DATA QUALITY REPORT
        Batch ID: %s
        Total records: %s
        Null IDs: %s
        Null timestamps: %s
        Null magnitudes: %s
        Invalid longitudes: %s
        Invalid latitudes: %s
        Invalid depths: %s
        Duplicate records: %s
        """,
        batch_id,
        total,
        metrics["null_ids"] or 0,
        metrics["null_times"] or 0,
        metrics["null_magnitudes"] or 0,
        metrics["invalid_longitudes"] or 0,
        metrics["invalid_latitudes"] or 0,
        metrics["invalid_depths"] or 0,
        duplicates,
    )


# --------------------------------------------------
# GOLD LAYER REFRESH
# --------------------------------------------------

def refresh_gold(
    silver_path,
    gold_cluster_path,
    gold_membership_path,
    spark
):

    """Recompute candidate clusters from recent Silver events."""

    try:

        rows = (
            spark.read.format("delta")
            .load(silver_path)

            .where(
                col("event_time")
                >= expr(
                    f"current_timestamp() - INTERVAL {MAX_DAYS} DAYS"
                )
            )

            .where(col("event_type") == "earthquake")

            .select(
                "id",
                "magnitude",
                "time",
                "longitude",
                "latitude",
                "depth",
                "place"
            )

            .where(
                col("time").isNotNull()
                & col("longitude").isNotNull()
                & col("latitude").isNotNull()
                & col("magnitude").isNotNull()
            )

            .collect()
        )

    except Exception:

        LOG.exception(
            "Could not read Silver table for Gold refresh"
        )

        return

    events = [
        row.asDict(recursive=True)
        for row in rows
    ]

    LOG.info(
        "Processing %d events for Gold clustering",
        len(events)
    )

    clusters = candidate_clusters(
        events,
        MAX_DAYS,
        MAX_DISTANCE_KM,
        MIN_CLUSTER_EVENTS
    )

    cluster_rows = []
    membership_rows = []

    refreshed_at = datetime.now(
        timezone.utc
    ).isoformat()

    for cluster in clusters:

        cluster_id = str(cluster["mainshock_id"])

        cluster_rows.append({

            "cluster_id": cluster_id,

            "mainshock_id": cluster["mainshock_id"],

            "mainshock_magnitude": cluster["mainshock_magnitude"],

            "event_count": cluster["event_count"],

            "potential_aftershock_count":
                cluster["potential_aftershock_count"],

            "min_longitude": cluster["min_longitude"],

            "max_longitude": cluster["max_longitude"],

            "min_latitude": cluster["min_latitude"],

            "max_latitude": cluster["max_latitude"],

            "start_time_ms": cluster["start_time_ms"],

            "end_time_ms": cluster["end_time_ms"],

            "refreshed_at": refreshed_at,

        })

        for event in cluster["events"]:

            membership_rows.append({

                "cluster_id": cluster_id,

                "event_id": event["id"],

                "magnitude": event.get("magnitude"),

                "event_time_ms": event.get("time"),

                "place": event.get("place"),

                "longitude": event.get("longitude"),

                "latitude": event.get("latitude"),

                "depth": event.get("depth"),

            })

    # Explicit schemas also support empty DataFrames.

    cluster_df = spark.createDataFrame(
        cluster_rows,
        schema=CLUSTER_SCHEMA
    )

    membership_df = spark.createDataFrame(
        membership_rows,
        schema=MEMBERSHIP_SCHEMA
    )

    # Refresh Gold snapshots.

    (
        cluster_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(gold_cluster_path)
    )

    (
        membership_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(gold_membership_path)
    )

    LOG.info(
        "Gold refreshed: %d clusters, %d memberships",
        len(cluster_rows),
        len(membership_rows)
    )


# --------------------------------------------------
# PROCESS EACH MICRO-BATCH
# --------------------------------------------------

def process_batch(batch_df, batch_id, spark):

    if batch_df.isEmpty():

        LOG.info(
            "Batch %s is empty. Skipping.",
            batch_id
        )

        return

    LOG.info(
        "Processing micro-batch: %s",
        batch_id
    )

    bronze_path = f"{ROOT}/bronze/earthquakes"

    silver_path = f"{ROOT}/silver/earthquakes"

    gold_cluster_path = f"{ROOT}/gold/clusters"

    gold_membership_path = f"{ROOT}/gold/cluster_events"

    # ----------------------------------------------
    # 1. BRONZE: Store raw incoming records
    # ----------------------------------------------

    raw = batch_df.withColumn(
        "ingest_batch_id",
        lit(batch_id)
    )

    (
        raw.write
        .format("delta")
        .mode("append")
        .save(bronze_path)
    )

    LOG.info(
        "Bronze write completed for batch %s",
        batch_id
    )

    # ----------------------------------------------
    # 2. DATA QUALITY REPORT
    # ----------------------------------------------

    log_data_quality(
        batch_df,
        batch_id
    )

    # ----------------------------------------------
    # 3. SILVER: Clean and validate records
    # ----------------------------------------------

    cleaned = (

        batch_df

        .filter(col("id").isNotNull())

        .filter(col("time").isNotNull())

        .filter(
            col("longitude").between(-180, 180)
        )

        .filter(
            col("latitude").between(-90, 90)
        )

        .filter(
            col("depth").isNull()
            | (col("depth") >= -10)
        )

        .withColumn(
            "event_time",
            (col("time") / 1000).cast("timestamp")
        )

        .withColumn(
            "event_date",
            to_date(col("event_time"))
        )

        .withColumn(
            "is_unusual_magnitude",
            when(col("magnitude") >= 7.0, True)
            .otherwise(False)
        )

        .withColumn(
            "processed_at",
            current_timestamp()
        )

        .dropDuplicates(["id"])
    )

    # ----------------------------------------------
    # 4. SILVER: Idempotent Delta upsert
    # ----------------------------------------------

    if DeltaTable.isDeltaTable(
        spark,
        silver_path
    ):

        target = DeltaTable.forPath(
            spark,
            silver_path
        )

        (
            target.alias("t")

            .merge(
                cleaned.alias("s"),
                "t.id = s.id"
            )

            .whenMatchedUpdateAll()

            .whenNotMatchedInsertAll()

            .execute()
        )

        LOG.info(
            "Silver Delta MERGE completed for batch %s",
            batch_id
        )

    else:

        (
            cleaned.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("event_date")
            .save(silver_path)
        )

        LOG.info(
            "Silver Delta table initialized"
        )

    # ----------------------------------------------
    # 5. GOLD: Generate earthquake clusters
    # ----------------------------------------------

    refresh_gold(
        silver_path,
        gold_cluster_path,
        gold_membership_path,
        spark
    )

    LOG.info(
        "Micro-batch %s processing completed",
        batch_id
    )


# --------------------------------------------------
# MAIN STREAMING APPLICATION
# --------------------------------------------------

def main():

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s"
    )

    spark = build_spark()

    spark.sparkContext.setLogLevel("WARN")

    # ----------------------------------------------
    # Read Kafka stream
    # ----------------------------------------------

    kafka = (

        spark.readStream

        .format("kafka")

        .option(
            "kafka.bootstrap.servers",
            KAFKA_SERVERS
        )

        .option(
            "subscribe",
            KAFKA_TOPIC
        )

        .option(
            "startingOffsets",
            "earliest"
        )

        .option(
            "failOnDataLoss",
            "false"
        )

        .load()
    )

    # ----------------------------------------------
    # Parse JSON earthquake events
    # ----------------------------------------------

    parsed = (

        kafka.select(

            from_json(
                col("value").cast("string"),
                EARTHQUAKE_SCHEMA
            ).alias("event")

        )

        .select("event.*")

        .withColumn(
            "kafka_received_at",
            current_timestamp()
        )
    )

    # ----------------------------------------------
    # Start Spark Structured Streaming
    # ----------------------------------------------

    query = (

        parsed.writeStream

        .foreachBatch(
            lambda df, batch_id:
                process_batch(df, batch_id, spark)
        )

        .option(
            "checkpointLocation",
            CHECKPOINT
        )

        .trigger(
            processingTime="30 seconds"
        )

        .start()
    )

    LOG.info(
        "Spark Structured Streaming started"
    )

    query.awaitTermination()


if __name__ == "__main__":

    main()
