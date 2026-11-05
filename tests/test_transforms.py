import json
from datetime import datetime

from pyspark.sql import Row
from pyspark.sql import functions as F

from lakehouse.transforms import (
    build_daily_funnel,
    build_daily_sales,
    parse_events,
    prepare_scd2_updates,
    quarantined_events,
    valid_events,
)


def bronze_rows(spark, events):
    rows = [
        Row(value=json.dumps(e), topic="ecommerce.events", partition=0, offset=i, ingest_ts=datetime(2026, 10, 1, 12))
        for i, e in enumerate(events)
    ]
    return spark.createDataFrame(rows)


def event(**overrides):
    base = {
        "event_id": "e1",
        "event_type": "page_view",
        "event_ts": "2026-10-01T10:00:00+00:00",
        "user_id": "U1",
        "session_id": "S1",
        "product_id": "P1",
        "category": "books",
        "price": 10.0,
        "quantity": None,
        "order_id": None,
        "country": "us",
        "device": "web",
    }
    base.update(overrides)
    return base


def test_parse_events_types_and_normalises(spark):
    df = parse_events(bronze_rows(spark, [event()]))
    row = df.collect()[0]
    assert row.event_ts == datetime(2026, 10, 1, 10, 0)
    assert str(row.event_date) == "2026-10-01"
    assert row.country == "US"
    assert row.dq_error is None


def test_bad_records_are_quarantined_with_reason(spark):
    events = [
        event(event_id="ok"),
        event(event_id=None),
        event(event_id="ts", event_ts="garbage"),
        event(event_id="type", event_type="mystery"),
        event(event_id="neg", event_type="order_placed", order_id="O1", price=-5.0, quantity=1),
    ]
    parsed = parse_events(bronze_rows(spark, events))
    raw = bronze_rows(spark, ["{not json"])
    parsed = parsed.unionByName(parse_events(raw))

    assert [r.event_id for r in valid_events(parsed).collect()] == ["ok"]
    reasons = sorted(r.dq_error for r in quarantined_events(parsed).collect())
    assert reasons == [
        "bad_timestamp",
        "invalid_order",
        "missing_event_id",
        "missing_event_id",
        "unknown_event_type",
    ]


def test_daily_sales_aggregates_revenue_and_aov(spark):
    events = [
        event(event_id="1", event_type="order_placed", order_id="O1", price=20.0, quantity=2, user_id="U1"),
        event(event_id="2", event_type="order_placed", order_id="O2", price=5.5, quantity=1, user_id="U2"),
        event(event_id="3", event_type="page_view"),
    ]
    clean = valid_events(parse_events(bronze_rows(spark, events)))
    row = build_daily_sales(clean).collect()[0]
    assert row.orders == 2
    assert row.revenue == 45.5
    assert row.units == 3
    assert row.customers == 2
    assert row.avg_order_value == 22.75


def test_daily_funnel_counts_sessions(spark):
    events = [
        event(event_id="1", session_id="S1"),
        event(event_id="2", session_id="S2"),
        event(event_id="3", session_id="S1", event_type="add_to_cart", quantity=1),
        event(event_id="4", session_id="S1", event_type="order_placed", order_id="O1", quantity=1),
    ]
    clean = valid_events(parse_events(bronze_rows(spark, events)))
    row = build_daily_funnel(clean).collect()[0]
    assert (row.sessions_viewed, row.sessions_added_to_cart, row.sessions_ordered) == (2, 1, 1)
    assert row.conversion_rate == 0.5


def test_scd2_staging_closes_changed_and_inserts_new(spark):
    current = spark.createDataFrame(
        [
            Row(
                customer_id="C1",
                email="a@x.com",
                full_name="A",
                city="Austin",
                country="US",
                tier="gold",
                valid_from=datetime(2026, 1, 1),
                is_current=True,
            ),
            Row(
                customer_id="C2",
                email="b@x.com",
                full_name="B",
                city="Boston",
                country="US",
                tier="silver",
                valid_from=datetime(2026, 1, 1),
                is_current=True,
            ),
        ]
    )
    incoming = spark.createDataFrame(
        [
            # C1 moved city -> close + insert
            Row(
                customer_id="C1",
                email="a@x.com",
                full_name="A",
                city="Denver",
                country="US",
                tier="gold",
                updated_at=datetime(2026, 5, 1),
            ),
            # C2 unchanged -> ignored
            Row(
                customer_id="C2",
                email="b@x.com",
                full_name="B",
                city="Boston",
                country="US",
                tier="silver",
                updated_at=datetime(2026, 5, 1),
            ),
            # C3 brand new -> insert only
            Row(
                customer_id="C3",
                email="c@x.com",
                full_name="C",
                city="Chicago",
                country="US",
                tier="bronze",
                updated_at=datetime(2026, 5, 1),
            ),
        ]
    )
    staged = prepare_scd2_updates(current, incoming, "customer_id", ["email", "full_name", "city", "country", "tier"])
    rows = sorted((r.customer_id, r.merge_key or "") for r in staged.collect())
    assert rows == [("C1", ""), ("C1", "C1"), ("C3", "")]


def test_scd2_ignores_stale_updates(spark):
    current = spark.createDataFrame(
        [
            Row(
                customer_id="C1",
                email="a@x.com",
                full_name="A",
                city="Denver",
                country="US",
                tier="gold",
                valid_from=datetime(2026, 5, 1),
                is_current=True,
            )
        ]
    )
    late = spark.createDataFrame(
        [
            Row(
                customer_id="C1",
                email="a@x.com",
                full_name="A",
                city="Austin",
                country="US",
                tier="gold",
                updated_at=datetime(2026, 4, 1),
            )
        ]
    )
    staged = prepare_scd2_updates(current, late, "customer_id", ["city"])
    assert staged.filter(F.col("customer_id") == "C1").count() == 0
