"""Great Expectations data quality gate for the silver layer.

Runs as an Airflow task before gold is built. If any expectation fails the
task fails, gold is not refreshed and the on-call gets an alert.

Run:  python -m lakehouse.quality.checks
"""

from __future__ import annotations

import json
import logging
import sys

import great_expectations as gx
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.config import settings
from lakehouse.schemas import VALID_EVENT_TYPES

log = logging.getLogger(__name__)


def silver_events_suite() -> gx.ExpectationSuite:
    suite = gx.ExpectationSuite(name="silver_events")
    e = gx.expectations
    for col in ("event_id", "event_type", "event_ts", "user_id", "session_id"):
        suite.add_expectation(e.ExpectColumnValuesToNotBeNull(column=col))
    suite.add_expectation(e.ExpectColumnValuesToBeUnique(column="event_id"))
    suite.add_expectation(e.ExpectColumnValuesToBeInSet(column="event_type", value_set=list(VALID_EVENT_TYPES)))
    suite.add_expectation(e.ExpectColumnValuesToBeBetween(column="price", min_value=0, max_value=10_000, mostly=0.999))
    suite.add_expectation(e.ExpectColumnValuesToBeBetween(column="quantity", min_value=1, max_value=100, mostly=0.999))
    suite.add_expectation(e.ExpectColumnValueLengthsToEqual(column="country", value=2))
    return suite


def validate(df: DataFrame, suite: gx.ExpectationSuite) -> dict:
    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_spark(name="spark")
    asset = source.add_dataframe_asset(name=suite.name)
    batch = asset.add_batch_definition_whole_dataframe("whole").get_batch(batch_parameters={"dataframe": df})
    result = batch.validate(suite)

    failed = [
        {
            "expectation": r.expectation_config.type,
            "column": r.expectation_config.kwargs.get("column"),
            "unexpected_percent": r.result.get("unexpected_percent"),
        }
        for r in result.results
        if not r.success
    ]
    return {"success": result.success, "evaluated": len(result.results), "failed": failed}


def main() -> None:
    from lakehouse.spark_session import build_spark

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = build_spark("silver-quality-gate")
    recent = (
        spark.read.format("delta")
        .load(settings.silver_events)
        .filter(F.col("event_date") >= F.date_sub(F.current_date(), 1))
    )
    summary = validate(recent, silver_events_suite())
    print(json.dumps(summary, indent=2, default=str))
    spark.stop()
    if not summary["success"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
