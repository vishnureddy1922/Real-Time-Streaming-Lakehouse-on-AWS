"""Spark schemas for the events that flow through the lakehouse."""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Raw clickstream / order event as produced to Kafka (JSON).
EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("event_ts", StringType()),
        StructField("user_id", StringType()),
        StructField("session_id", StringType()),
        StructField("product_id", StringType()),
        StructField("category", StringType()),
        StructField("price", DoubleType()),
        StructField("quantity", IntegerType()),
        StructField("order_id", StringType()),
        StructField("country", StringType()),
        StructField("device", StringType()),
    ]
)

# Customer profile change event (feeds the SCD Type 2 dimension).
CUSTOMER_SCHEMA = StructType(
    [
        StructField("customer_id", StringType()),
        StructField("email", StringType()),
        StructField("full_name", StringType()),
        StructField("city", StringType()),
        StructField("country", StringType()),
        StructField("tier", StringType()),
        StructField("updated_at", StringType()),
    ]
)

VALID_EVENT_TYPES = ("page_view", "add_to_cart", "order_placed")

# Columns whose change creates a new version of a customer in dim_customer.
CUSTOMER_TRACKED_COLUMNS = ("email", "full_name", "city", "country", "tier")
