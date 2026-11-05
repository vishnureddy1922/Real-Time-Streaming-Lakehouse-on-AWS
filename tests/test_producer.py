import random

from producer.event_producer import corrupt, generate_customer, generate_session

REQUIRED = {"event_id", "event_type", "event_ts", "user_id", "session_id", "product_id", "price", "country"}


def test_session_events_have_required_fields():
    rng = random.Random(7)
    for _ in range(50):
        for e in generate_session("U1", rng):
            assert REQUIRED <= e.keys()
            assert e["event_type"] in {"page_view", "add_to_cart", "order_placed"}
            if e["event_type"] == "order_placed":
                assert e["order_id"] and e["quantity"] >= 1


def test_sessions_share_one_session_id():
    events = generate_session("U1", random.Random(1))
    assert len({e["session_id"] for e in events}) == 1


def test_corrupt_changes_event():
    original = generate_session("U1", random.Random(3))[0]
    assert corrupt(original, random.Random(3)) != original


def test_customer_has_tracked_fields():
    c = generate_customer("C1", random.Random(2))
    assert {"email", "full_name", "city", "country", "tier", "updated_at"} <= c.keys()
