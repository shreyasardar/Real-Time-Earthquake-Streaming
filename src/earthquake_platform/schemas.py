from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, MapType
)

EARTHQUAKE_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("magnitude", DoubleType(), True),
    StructField("place", StringType(), True),
    StructField("time", LongType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("depth", DoubleType(), True),
    StructField("event_type", StringType(), True),
    StructField("status", StringType(), True),
    StructField("url", StringType(), True),
    StructField("source_updated", LongType(), True),
    StructField("ingested_at", StringType(), True),
    StructField("source_feed", StringType(), True),
])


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
