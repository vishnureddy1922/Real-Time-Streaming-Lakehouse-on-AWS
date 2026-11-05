"""Kafka -> Bronze Delta tables (raw, append only).

Bronze keeps the payload exactly as it arrived plus Kafka metadata, so any
downstream bug can be fixed and replayed from here without re-reading Kafka.

Run:  python -m lakehouse.jobs.bronze_ingest
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import settings
from lakehouse.spark_session import build_spark

log = logging.getLogger(__name__)


def read_topic(spark: SparkSession, topic: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 50_000)
        .load()
    )


def to_bronze(kafka_df: DataFrame) -> DataFrame:
    return kafka_df.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingest_ts"),
    ).withColumn("ingest_date", F.to_date("ingest_ts"))


def start_stream(spark: SparkSession, topic: str, path: str, checkpoint: str):
    query = (
        to_bronze(read_topic(spark, topic))
        .writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .partitionBy("ingest_date")
        .trigger(processingTime=settings.trigger_interval)
        .queryName(f"bronze_{topic}")
        .start(path)
    )
    log.info("Started bronze stream %s -> %s", topic, path)
    return query


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = build_spark("bronze-ingest")
    start_stream(spark, settings.events_topic, settings.bronze_events, settings.checkpoint("bronze_events"))
    start_stream(spark, settings.customers_topic, settings.bronze_customers, settings.checkpoint("bronze_customers"))
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
