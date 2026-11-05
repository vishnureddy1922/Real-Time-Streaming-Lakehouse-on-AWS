"""Bronze -> Silver: parse, validate, deduplicate (streaming).

* Typed columns parsed from the JSON payload
* Bad records routed to a quarantine table with the rule they broke
* Duplicates removed within the watermark window (producers can retry)
* Exactly-once into Delta through checkpointing

Run:  python -m lakehouse.jobs.silver_stream
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame

from lakehouse.config import settings
from lakehouse.spark_session import build_spark
from lakehouse.transforms import parse_events, quarantined_events, valid_events

log = logging.getLogger(__name__)


def write_batch(batch_df: DataFrame, batch_id: int) -> None:
    """foreachBatch sink: one micro-batch fans out to silver and quarantine."""
    batch_df.persist()
    try:
        clean = valid_events(batch_df).dropDuplicates(["event_id"])
        bad = quarantined_events(batch_df)

        clean.write.format("delta").mode("append").partitionBy("event_date").option("txnAppId", "silver_events").option(
            "txnVersion", batch_id
        ).save(settings.silver_events)

        bad.write.format("delta").mode("append").option("txnAppId", "silver_quarantine").option(
            "txnVersion", batch_id
        ).save(settings.silver_quarantine)

        log.info("batch %s written", batch_id)
    finally:
        batch_df.unpersist()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = build_spark("silver-stream")

    bronze = spark.readStream.format("delta").option("ignoreChanges", "true").load(settings.bronze_events)
    parsed = (
        parse_events(bronze)
        # Watermark bounds the dedup state; events later than this go nowhere.
        .withWatermark("event_ts", settings.watermark_delay)
        .dropDuplicatesWithinWatermark(["event_id"])
    )

    query = (
        parsed.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", settings.checkpoint("silver_events"))
        .trigger(processingTime=settings.trigger_interval)
        .queryName("silver_events")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
