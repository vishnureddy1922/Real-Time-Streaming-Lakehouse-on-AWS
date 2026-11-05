"""Pure DataFrame transformations.

Everything here takes and returns DataFrames with no I/O, so it can be unit
tested with a local SparkSession and reused by both streaming and batch jobs.
"""

from __future__ import annotations

from collections.abc import Iterable
from functools import reduce

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from lakehouse.schemas import CUSTOMER_SCHEMA, EVENT_SCHEMA, VALID_EVENT_TYPES

# --------------------------------------------------------------------------
# Bronze -> Silver
# --------------------------------------------------------------------------


def _event_dq_error() -> Column:
    """Return the first data quality rule an event breaks, or null if clean."""
    is_order = F.col("event_type") == "order_placed"
    bad_order = is_order & (
        F.col("order_id").isNull()
        | F.col("price").isNull()
        | (F.col("price") <= 0)
        | F.col("quantity").isNull()
        | (F.col("quantity") <= 0)
    )
    return (
        F.when(F.col("event_id").isNull(), F.lit("missing_event_id"))
        .when(F.col("event_ts").isNull(), F.lit("bad_timestamp"))
        .when(~F.col("event_type").isin(*VALID_EVENT_TYPES), F.lit("unknown_event_type"))
        .when(F.col("user_id").isNull(), F.lit("missing_user_id"))
        .when(bad_order, F.lit("invalid_order"))
        .otherwise(F.lit(None).cast("string"))
    )


def parse_events(bronze: DataFrame) -> DataFrame:
    """Parse the raw Kafka JSON payload into typed columns plus a dq_error flag.

    Expects bronze columns: value (string), topic, partition, offset, ingest_ts.
    """
    parsed = bronze.withColumn("e", F.from_json(F.col("value"), EVENT_SCHEMA))
    return (
        parsed.select(
            "e.*",
            "value",
            F.col("topic").alias("source_topic"),
            F.col("partition").alias("source_partition"),
            F.col("offset").alias("source_offset"),
            "ingest_ts",
        )
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("country", F.upper(F.trim("country")))
        .withColumn("dq_error", _event_dq_error())
    )


def valid_events(parsed: DataFrame) -> DataFrame:
    return parsed.filter(F.col("dq_error").isNull()).drop("dq_error", "value")


def quarantined_events(parsed: DataFrame) -> DataFrame:
    return parsed.filter(F.col("dq_error").isNotNull()).select(
        "value", "dq_error", "source_topic", "source_partition", "source_offset", "ingest_ts"
    )


def parse_customers(bronze: DataFrame) -> DataFrame:
    parsed = bronze.withColumn("c", F.from_json(F.col("value"), CUSTOMER_SCHEMA))
    return (
        parsed.select("c.*", "ingest_ts")
        .withColumn("updated_at", F.to_timestamp("updated_at"))
        .withColumn("email", F.lower(F.trim("email")))
        .filter(F.col("customer_id").isNotNull() & F.col("updated_at").isNotNull())
    )


# --------------------------------------------------------------------------
# Silver -> Gold aggregates
# --------------------------------------------------------------------------


def build_daily_sales(events: DataFrame) -> DataFrame:
    """Revenue, orders, units and AOV per day and country."""
    orders = events.filter(F.col("event_type") == "order_placed")
    agg = orders.groupBy("event_date", "country").agg(
        F.countDistinct("order_id").alias("orders"),
        F.round(F.sum(F.col("price") * F.col("quantity")), 2).alias("revenue"),
        F.sum("quantity").cast("long").alias("units"),
        F.countDistinct("user_id").alias("customers"),
    )
    return agg.withColumn("avg_order_value", F.round(F.col("revenue") / F.col("orders"), 2)).withColumn(
        "updated_at", F.current_timestamp()
    )


def build_daily_funnel(events: DataFrame) -> DataFrame:
    """Session level funnel: viewed -> added to cart -> ordered, per day."""

    def sessions_with(event_type: str) -> Column:
        return F.countDistinct(F.when(F.col("event_type") == event_type, F.col("session_id")))

    agg = events.groupBy("event_date").agg(
        sessions_with("page_view").alias("sessions_viewed"),
        sessions_with("add_to_cart").alias("sessions_added_to_cart"),
        sessions_with("order_placed").alias("sessions_ordered"),
    )

    def rate(numerator: str) -> Column:
        viewed = F.col("sessions_viewed")
        return F.when(viewed > 0, F.round(F.col(numerator) / viewed, 4))

    return (
        agg.withColumn("cart_rate", rate("sessions_added_to_cart"))
        .withColumn("conversion_rate", rate("sessions_ordered"))
        .withColumn("updated_at", F.current_timestamp())
    )


# --------------------------------------------------------------------------
# SCD Type 2
# --------------------------------------------------------------------------


def latest_per_key(df: DataFrame, key: str, order_col: str = "updated_at") -> DataFrame:
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def prepare_scd2_updates(
    current_dim: DataFrame,
    incoming: DataFrame,
    key: str,
    tracked: Iterable[str],
) -> DataFrame:
    """Build the staged rows for a single Delta MERGE that implements SCD2.

    Classic "merge key" pattern:
      * a changed customer appears twice:
          - merge_key = <key>  -> matches the current row, which gets closed
          - merge_key = null   -> never matches, so the new version is inserted
      * a brand new customer appears once with merge_key = null
      * unchanged customers are dropped
    """
    tracked = list(tracked)
    latest = latest_per_key(incoming, key)
    current = current_dim.filter(F.col("is_current"))

    joined = latest.alias("s").join(current.alias("t"), F.col(f"s.{key}") == F.col(f"t.{key}"), "left")
    is_new = F.col(f"t.{key}").isNull()
    changed = reduce(
        lambda a, b: a | b,
        [~F.col(f"s.{c}").eqNullSafe(F.col(f"t.{c}")) for c in tracked],
    )
    # Ignore late events that are older than the version we already have.
    not_stale = is_new | (F.col("s.updated_at") > F.col("t.valid_from"))

    to_apply = joined.filter((is_new | changed) & not_stale).select("s.*", is_new.alias("_is_new"))
    close_rows = to_apply.filter(~F.col("_is_new")).withColumn("merge_key", F.col(key))
    insert_rows = to_apply.withColumn("merge_key", F.lit(None).cast("string"))
    return close_rows.unionByName(insert_rows).drop("_is_new")


def initial_dimension(incoming: DataFrame, key: str) -> DataFrame:
    """First load of the dimension when the Delta table does not exist yet."""
    latest = latest_per_key(incoming, key)
    return add_scd2_columns(latest, key)


def add_scd2_columns(df: DataFrame, key: str) -> DataFrame:
    return (
        df.withColumn(
            f"{key.replace('_id', '')}_sk",
            F.sha2(F.concat_ws("||", F.col(key), F.col("updated_at").cast("string")), 256),
        )
        .withColumn("valid_from", F.col("updated_at"))
        .withColumn("valid_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
        .drop("updated_at", "ingest_ts", "merge_key")
    )
