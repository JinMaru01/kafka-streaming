"""
Pattern A driver: manage the core-banking `accounts` table in Postgres.
Every change here is replicated to Oracle ACCOUNTS by Debezium (oracle-sink-accounts).

Usage:
    python seed_accounts.py --ddl-only          # just create the table
    python seed_accounts.py --accounts 8        # create + seed 8 accounts
    python seed_accounts.py --updates 5         # apply 5 random balance changes
"""
import argparse
import random

import psycopg2

DSN = dict(host="localhost", port=5432, dbname="sourcedb",
           user="postgres", password="postgres")

NAMES = ["Ada Lovelace", "Alan Turing", "Grace Hopper", "Linus Torvalds",
         "Margaret Hamilton", "Dennis Ritchie", "Barbara Liskov", "Ken Thompson",
         "Katherine Johnson", "Radia Perlman", "Leslie Lamport", "Tim Berners-Lee"]
TYPES = ["CHECKING", "SAVINGS", "CREDIT"]

DDL = """
CREATE TABLE IF NOT EXISTS accounts (
    account_id    INTEGER PRIMARY KEY,
    customer_name VARCHAR(120)  NOT NULL,
    account_type  VARCHAR(20)   NOT NULL,
    balance       NUMERIC(14,2) NOT NULL DEFAULT 0,
    status        VARCHAR(16)   NOT NULL DEFAULT 'ACTIVE',
    updated_at    TIMESTAMP     NOT NULL DEFAULT now()
);
ALTER TABLE accounts REPLICA IDENTITY FULL;
"""


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ddl-only", action="store_true", help="only create the table")
    ap.add_argument("--accounts", type=int, default=8, help="number of accounts to seed")
    ap.add_argument("--updates", type=int, default=0, help="random balance updates to apply")
    args = ap.parse_args()

    conn = psycopg2.connect(**DSN)
    conn.autocommit = True
    cur = conn.cursor()

    cur.execute(DDL)
    print("accounts table ready (REPLICA IDENTITY FULL).")
    if args.ddl_only:
        return

    print(f"Seeding {args.accounts} account(s) ...")
    for i in range(args.accounts):
        acc_id = 9001 + i
        cur.execute(
            "INSERT INTO accounts (account_id, customer_name, account_type, balance, status) "
            "VALUES (%s, %s, %s, %s, 'ACTIVE') ON CONFLICT (account_id) DO NOTHING",
            (acc_id, NAMES[i % len(NAMES)], random.choice(TYPES),
             round(random.uniform(500, 50000), 2)),
        )
        print(f"  account_id={acc_id} {NAMES[i % len(NAMES)]}")

    for _ in range(args.updates):
        cur.execute("SELECT account_id FROM accounts ORDER BY random() LIMIT 1;")
        acc_id = cur.fetchone()[0]
        delta = round(random.uniform(-2000, 5000), 2)
        cur.execute(
            "UPDATE accounts SET balance = balance + %s, updated_at = now() WHERE account_id = %s",
            (delta, acc_id),
        )
        print(f"  UPDATE account_id={acc_id} balance {'+' if delta >= 0 else ''}{delta}")

    cur.close()
    conn.close()
    print("Done. Changes are streaming to Oracle ACCOUNTS via Debezium.")


if __name__ == "__main__":
    main()
