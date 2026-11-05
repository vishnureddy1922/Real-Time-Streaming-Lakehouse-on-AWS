"""Synthetic e-commerce event producer.

Simulates user sessions (view -> cart -> order) plus customer profile updates.
A small share of events is deliberately broken or duplicated so the silver
layer's quarantine and dedup logic has something real to do.

Run:  python -m producer.event_producer --rate 50
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import signal
import time
import uuid
from datetime import UTC, datetime

from confluent_kafka import Producer
from faker import Faker

log = logging.getLogger("producer")
fake = Faker()

COUNTRIES = ["US", "CA", "GB", "DE", "IN", "AU"]
DEVICES = ["web", "ios", "android"]
TIERS = ["bronze", "silver", "gold", "platinum"]
CATALOG = [
    {"product_id": f"P{i:04d}", "category": cat, "price": round(random.uniform(5, 400), 2)}
    for i, cat in enumerate(["electronics", "books", "home", "beauty", "sports", "toys", "grocery", "fashion"] * 25)
]


def now_iso() -> str:
    return datetime.now(UTC).isoformat()


def generate_session(user_id: str, rng: random.Random = random) -> list[dict]:
    """One browsing session; roughly 35% add to cart and 12% buy."""
    session_id = str(uuid.uuid4())
    country = rng.choice(COUNTRIES)
    device = rng.choice(DEVICES)
    base = {"user_id": user_id, "session_id": session_id, "country": country, "device": device}
    events: list[dict] = []

    viewed = rng.sample(CATALOG, k=rng.randint(1, 6))
    for product in viewed:
        events.append(_event("page_view", base, product))

    if rng.random() < 0.35:
        product = rng.choice(viewed)
        qty = rng.randint(1, 3)
        events.append(_event("add_to_cart", base, product, quantity=qty))
        if rng.random() < 0.35:
            events.append(_event("order_placed", base, product, quantity=qty, order_id=f"O-{uuid.uuid4().hex[:12]}"))
    return events


def _event(
    event_type: str, base: dict, product: dict, quantity: int | None = None, order_id: str | None = None
) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_ts": now_iso(),
        **base,
        "product_id": product["product_id"],
        "category": product["category"],
        "price": product["price"],
        "quantity": quantity,
        "order_id": order_id,
    }


def corrupt(event: dict, rng: random.Random = random) -> dict:
    """Break an event in one of the ways real producers do."""
    bad = dict(event)
    choice = rng.choice(["no_id", "bad_ts", "bad_type", "neg_price"])
    if choice == "no_id":
        bad["event_id"] = None
    elif choice == "bad_ts":
        bad["event_ts"] = "not-a-timestamp"
    elif choice == "bad_type":
        bad["event_type"] = "mystery_event"
    else:
        bad.update(event_type="order_placed", order_id="O-bad", price=-10.0, quantity=1)
    return bad


def generate_customer(customer_id: str, rng: random.Random = random) -> dict:
    return {
        "customer_id": customer_id,
        "email": fake.email(),
        "full_name": fake.name(),
        "city": fake.city(),
        "country": rng.choice(COUNTRIES),
        "tier": rng.choice(TIERS),
        "updated_at": now_iso(),
    }


def delivery_report(err, msg) -> None:
    if err is not None:
        log.error("delivery failed for key %s: %s", msg.key(), err)


def run(rate: float, bad_ratio: float, dup_ratio: float) -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
    events_topic = os.getenv("EVENTS_TOPIC", "ecommerce.events")
    customers_topic = os.getenv("CUSTOMERS_TOPIC", "ecommerce.customers")

    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 20,
            "compression.type": "lz4",
        }
    )
    users = [f"U{i:05d}" for i in range(2_000)]
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    # Seed the customer dimension once, then send occasional profile changes.
    for uid in users:
        producer.produce(customers_topic, key=uid, value=json.dumps(generate_customer(uid)))
    producer.flush()
    log.info("seeded %s customers", len(users))

    sent = 0
    while running:
        started = time.time()
        user = random.choice(users)
        for event in generate_session(user):
            if random.random() < bad_ratio:
                event = corrupt(event)
            payload = json.dumps(event)
            producer.produce(events_topic, key=user, value=payload, callback=delivery_report)
            if random.random() < dup_ratio:  # simulate an at-least-once retry
                producer.produce(events_topic, key=user, value=payload, callback=delivery_report)
            sent += 1

        if random.random() < 0.02:
            changed = random.choice(users)
            producer.produce(customers_topic, key=changed, value=json.dumps(generate_customer(changed)))

        producer.poll(0)
        if sent and sent % 1_000 < 6:
            log.info("sent ~%s events", sent)
        time.sleep(max(0.0, (1.0 / rate) - (time.time() - started)))

    producer.flush(10)
    log.info("producer stopped after %s events", sent)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rate", type=float, default=float(os.getenv("SESSIONS_PER_SECOND", "20")))
    parser.add_argument("--bad-ratio", type=float, default=0.01)
    parser.add_argument("--dup-ratio", type=float, default=0.005)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(args.rate, args.bad_ratio, args.dup_ratio)


if __name__ == "__main__":
    main()
