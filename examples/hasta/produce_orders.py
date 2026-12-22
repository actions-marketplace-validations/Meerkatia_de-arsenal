"""Synthetic shop orders into a Kafka/Redpanda topic, for trying Hasta's kafka source.

    uv run --with confluent-kafka python examples/hasta/produce_orders.py --rate 2000

Writes JSON orders (order_id, customer, amount, status, created_at) at roughly
``--rate`` messages per second until stopped, or ``--count`` messages and exit.
About one order in a hundred arrives late (``created_at`` 30 minutes back) so
``event_time.on_late`` in examples/hasta/kafka-orders.yaml has something to do.
Standard library plus confluent-kafka; no Faker needed.
"""

from __future__ import annotations

import argparse
import json
import random
import time
from datetime import UTC, datetime, timedelta

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

STATUSES = ("paid", "paid", "paid", "shipped", "refunded")


def ensure_topic(bootstrap: str, topic: str, partitions: int) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        return
    for future in admin.create_topics([NewTopic(topic, partitions, 1)]).values():
        future.result()
    print(f"created topic {topic} with {partitions} partitions")


def order(order_id: int, rng: random.Random) -> dict[str, object]:
    now = datetime.now(UTC)
    if rng.random() < 0.01:
        now -= timedelta(minutes=30)
    return {
        "order_id": order_id,
        "customer": f"c{rng.randrange(5000):04d}",
        "amount": round(rng.lognormvariate(3.5, 0.8), 2),
        "status": rng.choice(STATUSES),
        "created_at": now.isoformat(timespec="milliseconds"),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("--bootstrap", default="localhost:19092")
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--partitions", type=int, default=3)
    parser.add_argument("--rate", type=float, default=1000, help="messages per second")
    parser.add_argument("--count", type=int, default=0, help="stop after N messages (0: never)")
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()

    ensure_topic(args.bootstrap, args.topic, args.partitions)
    producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 20})
    rng = random.Random(args.seed)
    sent = 0
    started = time.monotonic()
    try:
        while args.count == 0 or sent < args.count:
            record = order(sent + 1, rng)
            key = str(record["customer"]).encode()
            producer.produce(args.topic, json.dumps(record).encode(), key=key)
            sent += 1
            producer.poll(0)
            ahead = sent / args.rate - (time.monotonic() - started)
            if ahead > 0:
                time.sleep(ahead)
            if sent % 10_000 == 0:
                print(f"sent {sent:,}")
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        print(f"sent {sent:,} orders to {args.topic}")


if __name__ == "__main__":
    main()
