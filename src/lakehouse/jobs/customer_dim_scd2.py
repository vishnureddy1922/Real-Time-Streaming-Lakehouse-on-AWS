"""Bronze customers -> gold.dim_customer as an SCD Type 2 dimension.

Each change to a tracked attribute (email, name, city, country, tier) closes
the current row (valid_to, is_current = false) and inserts a new version, so
orders can always be joined to the customer as they looked at order time.

Run:  python -m lakehouse.jobs.customer_dim_scd2
"""

from __future__ import annotations

import logging

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.config import settings
from lakehouse.schemas import CUSTOMER_TRACKED_COLUMNS
from lakehouse.spark_session import build_spark
from lakehouse.transforms import initial_dimension, parse_customers, prepare_scd2_updates

log = logging.getLogger(__name__)
KEY = "customer_id"


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = build_spark("dim-customer-scd2")

    incoming = parse_customers(spark.read.format("delta").load(settings.bronze_customers))
    path = settings.gold_dim_customer

    if not DeltaTable.isDeltaTable(spark, path):
        initial_dimension(incoming, KEY).write.format("delta").save(path)
        log.info("dim_customer created")
        return

    dim = DeltaTable.forPath(spark, path)
    staged = prepare_scd2_updates(dim.toDF(), incoming, KEY, CUSTOMER_TRACKED_COLUMNS)

    insert_values = {c: f"s.{c}" for c in [KEY, *CUSTOMER_TRACKED_COLUMNS]}
    insert_values.update(
        {
            "customer_sk": "sha2(concat_ws('||', s.customer_id, cast(s.updated_at as string)), 256)",
            "valid_from": "s.updated_at",
            "valid_to": "cast(null as timestamp)",
            "is_current": "true",
        }
    )

    (
        dim.alias("t")
        .merge(staged.alias("s"), f"t.{KEY} = s.merge_key AND t.is_current = true")
        .whenMatchedUpdate(set={"is_current": F.lit(False), "valid_to": F.col("s.updated_at")})
        .whenNotMatchedInsert(values=insert_values)
        .execute()
    )
    log.info("dim_customer merged")
    spark.stop()


if __name__ == "__main__":
    main()
