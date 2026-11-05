"""Silver -> Gold aggregates (incremental batch, idempotent).

Only the last N days are recomputed (late data lands inside that window) and
then MERGEd into the gold tables, so re-running the job never double counts.

Run:  python -m lakehouse.jobs.gold_batch
"""

from __future__ import annotations

import logging

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import settings
from lakehouse.spark_session import build_spark
from lakehouse.transforms import build_daily_funnel, build_daily_sales

log = logging.getLogger(__name__)


def upsert(spark: SparkSession, df: DataFrame, path: str, keys: list[str]) -> None:
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").partitionBy("event_date").save(path)
        log.info("created %s with %s rows", path, df.count())
        return

    cond = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(df.alias("s"), cond)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    log.info("merged into %s", path)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = build_spark("gold-batch")

    cutoff = F.date_sub(F.current_date(), settings.gold_lookback_days)
    events = spark.read.format("delta").load(settings.silver_events).filter(F.col("event_date") >= cutoff)

    upsert(spark, build_daily_sales(events), settings.gold_daily_sales, ["event_date", "country"])
    upsert(spark, build_daily_funnel(events), settings.gold_funnel, ["event_date"])

    # Keep small files under control on the hot tables.
    for path in (settings.gold_daily_sales, settings.gold_funnel):
        DeltaTable.forPath(spark, path).optimize().executeCompaction()

    spark.stop()


if __name__ == "__main__":
    main()
