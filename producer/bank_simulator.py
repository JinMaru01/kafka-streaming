"""
Banking transaction simulator -- drives Pattern B and Pattern C together.

For each generated transaction it:
  B) produces the transaction event to Kafka topic `bank.transactions`
     (keyed by account_id so a single account's events stay ordered),
     which the oracle-sink-transactions connector lands in Oracle TRANSACTIONS;
  C) calls the fraud-scoring API (POST /score) and produces the result to
     `fraud.scores`, which oracle-sink-fraud lands in Oracle FRAUD_SCORES.

Account ids are read from Postgres so transactions reference real accounts
(seed them first with: python seed_accounts.py --accounts 8).

Usage:
    python bank_simulator.py                  # stream until Ctrl+C
    python bank_simulator.py --count 25       # 25 transactions then stop
    python bank_simulator.py --count 100 --interval 0.5
"""
import argparse
import json
import random
import uuid
from datetime import datetime, timezone

import psycopg2
import requests
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TXN_TOPIC = "bank.transactions"
SCORE_TOPIC = "fraud.scores"
FRAUD_API = "http://localhost:8001/score"
DSN = dict(host="localhost", port=5432, dbname="sourcedb",
           user="postgres", password="postgres")

MERCHANTS = ["Amazon", "Walmart", "Shell", "Apple", "Steam", "Uber",
             "Best Buy", "Netflix", "CryptoX", "QuickCash ATM"]
COUNTRIES = ["US", "US", "US", "US", "GB", "NG", "RU", "BR"]   # weighted to US
CHANNELS = ["POS", "ONLINE", "ATM", "MOBILE"]
TXN_TYPES = ["PURCHASE", "WITHDRAWAL", "TRANSFER", "DEPOSIT"]

TXN_SCHEMA = {
    "type": "struct", "optional": False, "name": "bank_transaction",
    "fields": [
        {"field": "txn_id",     "type": "string", "optional": False},
        {"field": "account_id", "type": "int32",  "optional": False},
        {"field": "ts",         "type": "string", "optional": False},
        {"field": "amount",     "type": "double", "optional": False},
        {"field": "currency",   "type": "string", "optional": True},
        {"field": "txn_type",   "type": "string", "optional": True},
        {"field": "merchant",   "type": "string", "optional": True},
        {"field": "country",    "type": "string", "optional": True},
        {"field": "channel",    "type": "string", "optional": True},
    ],
}

SCORE_SCHEMA = {
    "type": "struct", "optional": False, "name": "fraud_score",
    "fields": [
        {"field": "txn_id",        "type": "string", "optional": False},
        {"field": "account_id",    "type": "int32",  "optional": False},
        {"field": "ts",            "type": "string", "optional": False},
        {"field": "amount",        "type": "double", "optional": False},
        {"field": "fraud_score",   "type": "double", "optional": False},
        {"field": "decision",      "type": "string", "optional": False},
        {"field": "reason",        "type": "string", "optional": True},
        {"field": "model_version", "type": "string", "optional": True},
    ],
}


def load_account_ids() -> list[int]:
    conn = psycopg2.connect(**DSN)
    cur = conn.cursor()
    cur.execute("SELECT account_id FROM accounts ORDER BY account_id;")
    ids = [r[0] for r in cur.fetchall()]
    cur.close()
    conn.close()
    if not ids:
        raise SystemExit("No accounts found. Run: python seed_accounts.py --accounts 8")
    return ids


def make_txn(account_ids: list[int]) -> dict:
    # ~15% of transactions are deliberately "risky" (big and/or foreign)
    risky = random.random() < 0.15
    amount = round(random.uniform(2000, 12000) if risky else random.uniform(2, 800), 2)
    return {
        "txn_id": str(uuid.uuid4()),
        "account_id": random.choice(account_ids),
        "ts": datetime.now(timezone.utc).isoformat(),
        "amount": amount,
        "currency": "USD",
        "txn_type": random.choice(TXN_TYPES),
        "merchant": random.choice(MERCHANTS),
        "country": random.choice(COUNTRIES) if risky else "US",
        "channel": random.choice(CHANNELS),
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=0, help="transactions to generate (0 = endless)")
    ap.add_argument("--interval", type=float, default=1.0, help="seconds between transactions")
    args = ap.parse_args()

    account_ids = load_account_ids()
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: str(k).encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )

    print(f"Simulating transactions over {len(account_ids)} accounts "
          f"(Ctrl+C to stop) ...\n")
    n = 0
    try:
        while args.count == 0 or n < args.count:
            txn = make_txn(account_ids)

            # Pattern B: transaction event, keyed by account_id (ordering per account)
            producer.send(TXN_TOPIC, key=txn["account_id"],
                          value={"schema": TXN_SCHEMA, "payload": txn})

            # Pattern C: score the transaction via the fraud API
            resp = requests.post(FRAUD_API, json=txn, timeout=5)
            result = resp.json()
            score_row = {
                "txn_id": txn["txn_id"],
                "account_id": txn["account_id"],
                "ts": txn["ts"],
                "amount": txn["amount"],
                "fraud_score": result["fraud_score"],
                "decision": result["decision"],
                "reason": result["reason"],
                "model_version": result["model_version"],
            }
            producer.send(SCORE_TOPIC, key=txn["txn_id"],
                          value={"schema": SCORE_SCHEMA, "payload": score_row})
            producer.flush()

            n += 1
            flag = {"APPROVE": "  ", "REVIEW": "??", "DECLINE": "!!"}[result["decision"]]
            print(f"{flag} [{n}] acct={txn['account_id']} ${txn['amount']:>9.2f} "
                  f"{txn['channel']:<6} {txn['country']:<2} {txn['merchant']:<14} "
                  f"-> {result['decision']:<7} score={result['fraud_score']} "
                  f"({result['reason']})")

            if args.interval:
                import time
                time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.flush()
        producer.close()
        print(f"\nDone. {n} transaction(s) -> Oracle TRANSACTIONS + FRAUD_SCORES.")


if __name__ == "__main__":
    main()
