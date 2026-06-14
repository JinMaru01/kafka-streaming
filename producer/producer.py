"""
Kafka producer -> Oracle (via the Confluent JDBC sink connector).

Each Kafka message is a JSON document with an embedded Connect schema:

    {"schema": {...}, "payload": {...}}

The JDBC sink reads that schema to create/populate the Oracle table
PY_CUSTOMERS. No Schema Registry is required because the schema travels
inside every message (value.converter.schemas.enable=true).

Usage:
    pip install -r requirements.txt
    python producer.py                 # send the built-in sample rows
    python producer.py --count 20      # generate 20 random rows
    python producer.py --count 100 --interval 1   # stream 1 row/sec
"""
import argparse
import json
import random
import time

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"   # Kafka EXTERNAL listener (host access)
TOPIC = "py.customers"

# Connect schema describing the message payload. Field types are Kafka Connect
# logical types; the JDBC sink maps them to Oracle column types.
VALUE_SCHEMA = {
    "type": "struct",
    "optional": False,
    "name": "py_customer",
    "fields": [
        {"field": "id",         "type": "int32",  "optional": False},
        {"field": "first_name", "type": "string", "optional": True},
        {"field": "last_name",  "type": "string", "optional": True},
        {"field": "email",      "type": "string", "optional": True},
    ],
}

FIRST_NAMES = ["Ada", "Alan", "Grace", "Linus", "Margaret", "Dennis",
               "Barbara", "Ken", "Katherine", "Tim"]
LAST_NAMES = ["Lovelace", "Turing", "Hopper", "Torvalds", "Hamilton",
              "Ritchie", "Liskov", "Thompson", "Johnson", "Berners-Lee"]


def envelope(row: dict) -> dict:
    """Wrap a payload row in the schema+payload structure the sink expects."""
    return {"schema": VALUE_SCHEMA, "payload": row}


def send(producer: KafkaProducer, row: dict) -> None:
    # key is the primary key as a string (StringConverter on the sink side)
    producer.send(TOPIC, key=str(row["id"]), value=envelope(row))
    print(f"  produced -> id={row['id']:<5} {row['first_name']} {row['last_name']} <{row['email']}>")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=0,
                    help="number of random rows to generate (0 = use sample rows)")
    ap.add_argument("--interval", type=float, default=0.0,
                    help="seconds to sleep between messages (streaming demo)")
    ap.add_argument("--start-id", type=int, default=3001,
                    help="first id to use for generated rows")
    args = ap.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )

    if args.count > 0:
        rows = []
        for i in range(args.count):
            fn = random.choice(FIRST_NAMES)
            ln = random.choice(LAST_NAMES)
            rows.append({
                "id": args.start_id + i,
                "first_name": fn,
                "last_name": ln,
                "email": f"{fn.lower()}.{ln.lower().replace(' ', '')}@example.com",
            })
    else:
        rows = [
            {"id": 3001, "first_name": "Margaret", "last_name": "Hamilton", "email": "margaret@example.com"},
            {"id": 3002, "first_name": "Dennis",   "last_name": "Ritchie",  "email": "dennis@example.com"},
            {"id": 3003, "first_name": "Barbara",  "last_name": "Liskov",   "email": "barbara@example.com"},
        ]

    print(f"Producing {len(rows)} message(s) to topic '{TOPIC}' at {BOOTSTRAP_SERVERS} ...")
    for row in rows:
        send(producer, row)
        if args.interval:
            producer.flush()
            time.sleep(args.interval)

    producer.flush()
    producer.close()
    print("Done. The JDBC sink connector will upsert these into Oracle table PY_CUSTOMERS.")


if __name__ == "__main__":
    main()
